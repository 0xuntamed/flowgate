package httpserver

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadyz(t *testing.T) {
	ready := false
	h := Readyz(func() bool { return ready }, func() map[string]any { return map[string]any{"postgres": "unreachable"} })

	rec := httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)

	ready = true
	rec = httptest.NewRecorder()
	h(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	var body map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, map[string]string{"status": "ready", "postgres": "unreachable"}, body)
}

func TestServeShutsDownWhenContextEnds(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", Healthz)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, slog.New(slog.DiscardHandler), ln, mux, time.Second) }()

	require.NoError(t, Probe(t.Context(), ln.Addr().String(), "/healthz"))
	assert.Error(t, Probe(t.Context(), ln.Addr().String(), "/missing"), "non-200 fails the probe")

	cancel()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not return")
	}
}

func TestProbeUsesLoopbackForWildcardAddress(t *testing.T) {
	err := Probe(t.Context(), ":1", "/healthz")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "127.0.0.1:1")
}
