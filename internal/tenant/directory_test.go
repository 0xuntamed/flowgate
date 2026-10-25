package tenant

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var t0 = time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)

func sample() (*Directory, string, string) {
	a := Tenant{ID: uuid.New(), Name: "team-a"}
	b := Tenant{ID: uuid.New(), Name: "team-b", AllowedModels: []string{"chat-small"}}
	keyA, prefixA, hashA := NewKey()
	keyB, prefixB, hashB := NewKey()
	_, _, revokedHash := NewKey()
	revoked := t0
	keys := []Key{
		{ID: uuid.New(), TenantID: a.ID, Prefix: prefixA, Hash: hashA},
		{ID: uuid.New(), TenantID: b.ID, Prefix: prefixB, Hash: hashB},
		{ID: uuid.New(), TenantID: a.ID, Hash: revokedHash, RevokedAt: &revoked},
	}
	aliases := []Alias{{Name: "chat-small", BackendModel: "m1"}, {Name: "chat-large", BackendModel: "m2"}}
	prices := []Price{
		{Alias: "chat-large", InputPicoUSD: 2, OutputPicoUSD: 20, EffectiveFrom: t0.Add(time.Hour)},
		{Alias: "chat-large", InputPicoUSD: 1, OutputPicoUSD: 10, EffectiveFrom: t0},
		{Alias: "unknown", InputPicoUSD: 9, EffectiveFrom: t0},
	}
	return NewDirectory([]Tenant{a, b}, keys, aliases, prices, t0), keyA, keyB
}

func TestAuthenticate(t *testing.T) {
	d, keyA, keyB := sample()
	ta, ok := d.Authenticate(keyA)
	require.True(t, ok)
	assert.Equal(t, "team-a", ta.Name)
	tb, ok := d.Authenticate(keyB)
	require.True(t, ok)
	assert.Equal(t, "team-b", tb.Name)

	unknown, _, _ := NewKey()
	_, ok = d.Authenticate(unknown)
	assert.False(t, ok)
	_, ok = d.Authenticate("")
	assert.False(t, ok)
	tenants, keys, aliases := d.Counts()
	assert.Equal(t, [3]int{2, 2, 2}, [3]int{tenants, keys, aliases}, "the revoked key is left out")
}

// T2-05 (directory part): allow-lists.
func TestAllowList(t *testing.T) {
	d, keyA, keyB := sample()
	ta, _ := d.Authenticate(keyA)
	tb, _ := d.Authenticate(keyB)
	assert.Equal(t, []string{"chat-large", "chat-small"}, d.AllowedAliases(ta), "an empty allow-list means every alias")
	assert.Equal(t, []string{"chat-small"}, d.AllowedAliases(tb))
	assert.True(t, tb.Allows("chat-small"))
	assert.False(t, tb.Allows("chat-large"))
}

func TestPriceAt(t *testing.T) {
	d, _, _ := sample()
	a, ok := d.Alias("chat-large")
	require.True(t, ok)

	_, ok = a.PriceAt(t0.Add(-time.Nanosecond))
	assert.False(t, ok, "no price before the first entry")
	p, ok := a.PriceAt(t0)
	require.True(t, ok)
	assert.Equal(t, int64(1), p.InputPicoUSD, "an entry applies from its effective_from on")
	p, _ = a.PriceAt(t0.Add(time.Hour - time.Nanosecond))
	assert.Equal(t, int64(1), p.InputPicoUSD)
	p, _ = a.PriceAt(t0.Add(time.Hour))
	assert.Equal(t, int64(2), p.InputPicoUSD, "the later entry replaces it")

	small, _ := d.Alias("chat-small")
	_, ok = small.PriceAt(t0.Add(time.Hour))
	assert.False(t, ok, "an alias with no entries has no price")
}

func TestDirectoryCopiesItsInputs(t *testing.T) {
	allowed := []string{"chat-small"}
	tn := Tenant{ID: uuid.New(), AllowedModels: allowed}
	key, _, hash := NewKey()
	d := NewDirectory([]Tenant{tn}, []Key{{TenantID: tn.ID, Hash: hash}}, nil, nil, t0)
	allowed[0] = "chat-large"
	got, _ := d.Authenticate(key)
	assert.Equal(t, []string{"chat-small"}, got.AllowedModels)
}

type fakeSource struct {
	mu  sync.Mutex
	d   *Directory
	err error
}

func (f *fakeSource) Load(context.Context) (*Directory, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.d, f.err
}

func (f *fakeSource) set(d *Directory, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.d, f.err = d, err
}

// T2-04: the loader swaps snapshots and keeps the last good one.
func TestLoader(t *testing.T) {
	first, keyA, _ := sample()
	src := &fakeSource{err: errors.New("postgres is down")}
	reg := prometheus.NewRegistry()
	l := NewLoader(src, slog.New(slog.DiscardHandler), reg, 10*time.Millisecond)

	assert.Error(t, l.LoadNow(t.Context()))
	assert.False(t, l.Ready(), "not ready before the first load")
	assert.Nil(t, l.Current())

	src.set(first, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go l.Run(ctx)
	require.Eventually(t, l.Ready, time.Second, time.Millisecond)
	assert.Same(t, first, l.Current())

	src.set(nil, errors.New("postgres is down again"))
	time.Sleep(50 * time.Millisecond)
	assert.Same(t, first, l.Current(), "a failed load keeps the last directory (FR-CFG-04)")
	_, ok := l.Current().Authenticate(keyA)
	assert.True(t, ok)
	assert.GreaterOrEqual(t, testutil.ToFloat64(l.errors), float64(2))

	second := NewDirectory(nil, nil, nil, nil, time.Now())
	src.set(second, nil)
	require.Eventually(t, func() bool { return l.Current() == second }, time.Second, time.Millisecond)
}

// OnLoad sees each snapshot before requests do; if it fails, the last one
// stays.
func TestLoaderOnLoad(t *testing.T) {
	first, _, _ := sample()
	src := &fakeSource{d: first}
	l := NewLoader(src, slog.New(slog.DiscardHandler), prometheus.NewRegistry(), time.Hour)
	var seen []*Directory
	fail := false
	l.OnLoad(func(_ context.Context, d *Directory) error {
		assert.NotSame(t, d, l.Current(), "runs before the swap")
		seen = append(seen, d)
		if fail {
			return errors.New("cannot seed")
		}
		return nil
	})
	require.NoError(t, l.LoadNow(t.Context()))
	assert.Same(t, first, l.Current())

	second := NewDirectory(nil, nil, nil, nil, time.Now())
	src.set(second, nil)
	fail = true
	assert.Error(t, l.LoadNow(t.Context()))
	assert.Same(t, first, l.Current(), "a failed OnLoad keeps the last directory")
	assert.Equal(t, []*Directory{first, second}, seen)
}

func TestTenantsAreSorted(t *testing.T) {
	d, _, _ := sample()
	ts := d.Tenants()
	require.Len(t, ts, 2)
	assert.Negative(t, bytes.Compare(ts[0].ID[:], ts[1].ID[:]))
}
