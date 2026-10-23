//go:build crash

package crashtest

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/mockbackend"
	"github.com/0xuntamed/flowgate/internal/platform/dbtest"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

const (
	flushEvery     = time.Second // the gateway's default, the documented window
	defaultWorkers = 16          // CRASH_WORKERS overrides it
	loadFor        = 3 * time.Second
)

// TestKillLosesOnlyTheFlushWindow: after a hard kill, the only ledger rows
// missing are those of requests that finished within one flush interval of
// the kill.
func TestKillLosesOnlyTheFlushWindow(t *testing.T) {
	r := setUp(t)
	completed, killedAt := r.loadThen(t, func(cmd *exec.Cmd) { require.NoError(t, cmd.Process.Kill()) })

	inDB := r.recordedIDs(t)
	var lost []time.Duration
	for id, at := range completed {
		if !inDB[id] {
			lost = append(lost, killedAt.Sub(at))
		}
	}
	window := time.Duration(0)
	for _, d := range lost {
		window = max(window, d)
	}
	t.Logf("kill: %d requests completed, %d rows written, %d lost (%.1f%%); the oldest lost request finished %v before the kill",
		len(completed), len(inDB), len(lost), 100*float64(len(lost))/float64(len(completed)), window.Round(time.Millisecond))
	assert.LessOrEqual(t, window, flushEvery+250*time.Millisecond,
		"only rows from the last flush interval (plus scheduling margin) may be lost")
	assert.Greater(t, len(inDB), 0)
}

// TestGracefulStopLosesNothing: on SIGTERM the gateway drains its requests
// and writes every buffered row.
func TestGracefulStopLosesNothing(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows cannot send SIGTERM to another process; CI runs this on Linux")
	}
	r := setUp(t)
	completed, _ := r.loadThen(t, func(cmd *exec.Cmd) { require.NoError(t, cmd.Process.Signal(syscall.SIGTERM)) })

	inDB := r.recordedIDs(t)
	missing := 0
	for id := range completed {
		if !inDB[id] {
			missing++
		}
	}
	t.Logf("SIGTERM: %d requests completed, %d rows written, %d missing", len(completed), len(inDB), missing)
	assert.Zero(t, missing)
}

type rig struct {
	pool  *pgxpool.Pool
	cmd   *exec.Cmd
	base  string
	key   string
	exits chan error
}

func setUp(t *testing.T) *rig {
	t.Helper()
	pool, dbURL := dbtest.Pool(t)
	store := tenant.NewStore(pool)
	_, err := store.CreateAlias(t.Context(), tenant.AliasSpec{Name: "chat-large", BackendModel: "model-v1"})
	require.NoError(t, err)
	tn, err := store.CreateTenant(t.Context(), tenant.TenantSpec{Name: "crash"})
	require.NoError(t, err)
	_, key, err := store.CreateKey(t.Context(), tn.ID, "")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	set := mockbackend.Settings{
		Seed: 1, Models: []string{"model-v1"}, DecodeTPS: 1000, MaxConcurrentDecodes: 64,
		KVCapacityTokens: 65536, KVOverridePermille: -1, CompletionMin: 5, CompletionMax: 5,
	}
	mock := httptest.NewServer(mockbackend.New(ctx, set, slog.New(slog.DiscardHandler)).Handler())
	t.Cleanup(mock.Close)

	addr := freeAddr(t)
	cmd := exec.Command(buildGateway(t), "serve")
	cmd.Env = append(os.Environ(),
		"FLOWGATE_LISTEN_ADDR="+addr,
		"FLOWGATE_DATABASE_URL="+dbURL,
		"FLOWGATE_BACKEND_URL="+mock.URL,
		"FLOWGATE_LEDGER_FLUSH_EVERY="+flushEvery.String(),
		"FLOWGATE_LOG_LEVEL=warn",
	)
	cmd.Stdout, cmd.Stderr = io.Discard, os.Stderr
	require.NoError(t, cmd.Start())
	r := &rig{pool: pool, cmd: cmd, base: "http://" + addr, key: key, exits: make(chan error, 1)}
	go func() { r.exits <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	require.Eventually(t, func() bool {
		resp, err := http.Get(r.base + "/readyz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 20*time.Second, 50*time.Millisecond, "the gateway did not become ready")
	return r
}

// loadThen runs the load, stops the gateway with stop while the load is still
// running, and returns when each request the client saw complete finished.
func (r *rig) loadThen(t *testing.T, stop func(*exec.Cmd)) (map[string]time.Time, time.Time) {
	t.Helper()
	var mu sync.Mutex
	completed := map[string]time.Time{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n := defaultWorkers
	if v, err := strconv.Atoi(os.Getenv("CRASH_WORKERS")); err == nil && v > 0 {
		n = v
	}
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: n}}
	body := `{"model":"chat-large","messages":[{"role":"user","content":"crash test"}],"stream":true}`

	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			for ctx.Err() == nil {
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, r.base+"/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("Authorization", "Bearer "+r.key)
				resp, err := client.Do(req)
				if err != nil {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				if done := readsDone(resp.Body); done && resp.StatusCode == http.StatusOK {
					mu.Lock()
					completed[resp.Header.Get("X-Flowgate-Request-Id")] = time.Now()
					mu.Unlock()
				}
				resp.Body.Close()
			}
		})
	}

	// A random phase, so repeated runs kill at every point of the flush cycle.
	time.Sleep(loadFor + rand.N(flushEvery))
	at := time.Now()
	stop(r.cmd)
	select {
	case err := <-r.exits:
		t.Logf("gateway exited: %v", err) // a kill reports an error; SIGTERM should not
	case <-time.After(30 * time.Second):
		t.Fatal("the gateway did not exit")
	}
	cancel()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	return completed, at
}

func readsDone(body io.Reader) bool {
	sc := bufio.NewScanner(body)
	for sc.Scan() {
		if sc.Text() == "data: [DONE]" {
			return true
		}
	}
	return false
}

func (r *rig) recordedIDs(t *testing.T) map[string]bool {
	t.Helper()
	rows, err := r.pool.Query(t.Context(), `SELECT request_id::text FROM request_record`)
	require.NoError(t, err)
	defer rows.Close()
	ids := map[string]bool{}
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids[id] = true
	}
	require.NoError(t, rows.Err())
	return ids
}

func buildGateway(t *testing.T) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "flowgate")
	if runtime.GOOS == "windows" {
		out += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", out, "github.com/0xuntamed/flowgate/cmd/flowgate")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, b)
	}
	return out
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}
