package tenant

import (
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/platform/dbtest"
)

func ptr[T any](v T) *T { return &v }

// The store against a real Postgres: tenants, keys, aliases, prices.
func TestStore(t *testing.T) {
	pool, _ := dbtest.Pool(t)
	s := NewStore(pool)
	ctx := t.Context()

	_, err := s.CreateAlias(ctx, AliasSpec{Name: "chat-large", BackendModel: "model-v1"})
	require.NoError(t, err)
	_, err = s.CreateAlias(ctx, AliasSpec{Name: "chat-large", BackendModel: "x"})
	assert.ErrorIs(t, err, ErrConflict)
	_, err = s.CreateAlias(ctx, AliasSpec{Name: "Bad Name", BackendModel: "x"})
	assert.ErrorAs(t, err, &InvalidError{})

	a, err := s.CreateTenant(ctx, TenantSpec{Name: "team-a"})
	require.NoError(t, err)
	assert.Equal(t, 1, a.Weight)
	assert.Equal(t, PriorityNormal, a.PriorityClass)
	_, err = s.CreateTenant(ctx, TenantSpec{Name: "team-a"})
	assert.ErrorIs(t, err, ErrConflict)
	_, err = s.CreateTenant(ctx, TenantSpec{Name: "team-b", AllowedModels: &[]string{"chat-huge"}})
	assert.ErrorContains(t, err, `no model alias "chat-huge"`, "allow-lists name existing aliases")
	_, err = s.CreateTenant(ctx, TenantSpec{Name: "team-b", Weight: ptr(0)})
	assert.ErrorAs(t, err, &InvalidError{})

	b, err := s.CreateTenant(ctx, TenantSpec{Name: "team-b", Weight: ptr(3), PriorityClass: ptr(PriorityHigh)})
	require.NoError(t, err)
	b, err = s.UpdateTenant(ctx, b.ID, TenantSpec{AllowedModels: &[]string{"chat-large"}})
	require.NoError(t, err)
	assert.Equal(t, 3, b.Weight, "fields left out keep their value")
	assert.Equal(t, []string{"chat-large"}, b.AllowedModels)
	_, err = s.UpdateTenant(ctx, uuid.New(), TenantSpec{Weight: ptr(2)})
	assert.ErrorIs(t, err, ErrNotFound)

	keyInfo, plain, err := s.CreateKey(ctx, a.ID, "ci")
	require.NoError(t, err)
	assert.Equal(t, keyInfo.Prefix, plain[:11])
	_, _, err = s.CreateKey(ctx, uuid.New(), "")
	assert.ErrorIs(t, err, ErrNotFound)

	d, err := s.Load(ctx)
	require.NoError(t, err)
	got, ok := d.Authenticate(plain)
	require.True(t, ok)
	assert.Equal(t, a.ID, got.ID)

	keys, err := s.ListKeys(ctx, a.ID)
	require.NoError(t, err)
	require.Len(t, keys, 1)
	assert.Equal(t, [32]byte{}, keys[0].Hash, "listing never returns hashes")

	revoked, err := s.RevokeKey(ctx, keyInfo.ID)
	require.NoError(t, err)
	require.NotNil(t, revoked.RevokedAt)
	again, err := s.RevokeKey(ctx, keyInfo.ID)
	require.NoError(t, err)
	assert.Equal(t, revoked.RevokedAt, again.RevokedAt, "revoking twice keeps the first time")
	_, err = s.RevokeKey(ctx, uuid.New())
	assert.ErrorIs(t, err, ErrNotFound)

	d, err = s.Load(ctx)
	require.NoError(t, err)
	_, ok = d.Authenticate(plain)
	assert.False(t, ok, "a revoked key no longer authenticates")

	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	p, err := s.AddPrice(ctx, PriceSpec{Alias: "chat-large", InputPicoUSD: ptr(int64(37_500)), OutputPicoUSD: ptr(int64(500_000)), EffectiveFrom: from})
	require.NoError(t, err)
	assert.True(t, from.Equal(p.EffectiveFrom))
	_, err = s.AddPrice(ctx, PriceSpec{Alias: "chat-large", InputPicoUSD: ptr(int64(1)), OutputPicoUSD: ptr(int64(1)), EffectiveFrom: from})
	assert.ErrorIs(t, err, ErrConflict, "one entry per alias and effective_from")
	_, err = s.AddPrice(ctx, PriceSpec{Alias: "chat-huge", InputPicoUSD: ptr(int64(1)), OutputPicoUSD: ptr(int64(1))})
	assert.ErrorAs(t, err, &InvalidError{})

	d, err = s.Load(ctx)
	require.NoError(t, err)
	alias, _ := d.Alias("chat-large")
	price, ok := alias.PriceAt(from.Add(time.Minute))
	require.True(t, ok)
	assert.Equal(t, int64(37_500), price.InputPicoUSD)
}

// T3-17: quota policies live with the tenant and reach the directory.
func TestQuotaPolicy(t *testing.T) {
	pool, _ := dbtest.Pool(t)
	s := NewStore(pool)
	tn, err := s.CreateTenant(t.Context(), TenantSpec{Name: "team-a"})
	require.NoError(t, err)
	assert.Equal(t, DefaultQuota(), tn.Quota, "a new tenant gets the defaults")

	_, err = s.SetQuota(t.Context(), tn.ID, QuotaPolicy{TokensPerMinute: ptr(int64(6_000)), MaxQueueDepth: 10, QueueTimeoutMS: 1, DefaultMaxTokens: 1})
	assert.ErrorContains(t, err, "set together")

	q := DefaultQuota()
	q.TokensPerMinute, q.BurstTokens, q.MaxConcurrent, q.MaxTokensLimit = ptr(int64(6_000)), ptr(int64(10_000)), ptr(4), ptr(2_048)
	got, err := s.SetQuota(t.Context(), tn.ID, q)
	require.NoError(t, err)
	assert.Equal(t, q, got.Quota)
	_, err = s.SetQuota(t.Context(), uuid.New(), q)
	assert.ErrorIs(t, err, ErrNotFound)

	d, err := s.Load(t.Context())
	require.NoError(t, err)
	tenants, _, _ := d.Counts()
	require.Equal(t, 1, tenants)
	key, _, err := s.CreateKey(t.Context(), tn.ID, "")
	require.NoError(t, err)
	_ = key
	ts, err := s.ListTenants(t.Context())
	require.NoError(t, err)
	assert.Equal(t, q, ts[0].Quota, "listing carries the policy")
}

func TestEffectiveMaxTokens(t *testing.T) {
	q := DefaultQuota()
	assert.Equal(t, int64(1024), q.EffectiveMaxTokens(0), "no max_tokens: the default")
	assert.Equal(t, int64(5_000), q.EffectiveMaxTokens(5_000))
	q.MaxTokensLimit = ptr(2_048)
	assert.Equal(t, int64(2_048), q.EffectiveMaxTokens(5_000), "capped by the limit (P3-Q3)")
	assert.Equal(t, int64(1024), q.EffectiveMaxTokens(0))
}

// T2-07: price entries cannot be changed or removed (MR-4).
func TestPricesAreAppendOnly(t *testing.T) {
	pool, _ := dbtest.Pool(t)
	s := NewStore(pool)
	_, err := s.CreateAlias(t.Context(), AliasSpec{Name: "chat-large", BackendModel: "model-v1"})
	require.NoError(t, err)
	_, err = s.AddPrice(t.Context(), PriceSpec{Alias: "chat-large", InputPicoUSD: ptr(int64(1)), OutputPicoUSD: ptr(int64(2))})
	require.NoError(t, err)

	_, err = pool.Exec(t.Context(), `UPDATE price_entry SET input_pico_usd_per_token = 0`)
	assert.ErrorContains(t, err, "append-only")
	_, err = pool.Exec(t.Context(), `DELETE FROM price_entry`)
	assert.ErrorContains(t, err, "append-only")
}

// T2-03: a key revoked in Postgres fails within 5 s, through the loader.
func TestRevocationReachesTheLoader(t *testing.T) {
	pool, _ := dbtest.Pool(t)
	s := NewStore(pool)
	tn, err := s.CreateTenant(t.Context(), TenantSpec{Name: "team-a"})
	require.NoError(t, err)
	k, plain, err := s.CreateKey(t.Context(), tn.ID, "")
	require.NoError(t, err)

	l := NewLoader(s, slog.New(slog.DiscardHandler), prometheus.NewRegistry(), 2*time.Second)
	go l.Run(t.Context())
	require.Eventually(t, l.Ready, 5*time.Second, 10*time.Millisecond)
	_, ok := l.Current().Authenticate(plain)
	require.True(t, ok)

	_, err = s.RevokeKey(t.Context(), k.ID) // straight to Postgres, no reload
	require.NoError(t, err)
	revoked := time.Now()
	require.Eventually(t, func() bool {
		_, ok := l.Current().Authenticate(plain)
		return !ok
	}, 5*time.Second, 10*time.Millisecond, "FR-TEN-02: within 5 s")
	t.Logf("revocation took effect after %v", time.Since(revoked).Round(time.Millisecond))
}
