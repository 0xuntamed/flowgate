package db

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// scripted returns its results in order, then repeats the last one.
type scripted struct {
	mu      sync.Mutex
	results []error
	calls   int
}

func (s *scripted) Check(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.results[min(s.calls, len(s.results)-1)]
	s.calls++
	return 3, err
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestMonitorTracksStateChanges(t *testing.T) {
	down := errors.New("connection refused")
	var logs syncBuffer
	m := NewMonitor(&scripted{results: []error{down, down, nil}}, slog.New(slog.NewTextHandler(&logs, nil)))
	m.every, m.minBackoff = 20*time.Millisecond, time.Millisecond
	assert.Equal(t, "unknown", m.Status().State)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go m.Run(ctx)

	// The status changes before the log line is written, so wait for both.
	require.Eventually(t, func() bool {
		return m.Status().State == "ok" && strings.Contains(logs.String(), "database reachable")
	}, time.Second, time.Millisecond)
	assert.Equal(t, int64(3), m.Status().SchemaVersion)
	assert.Contains(t, logs.String(), "database unreachable")
	assert.Equal(t, 1, bytes.Count([]byte(logs.String()), []byte("database unreachable")), "logs changes only, not every failed check")
}

func TestPoolCheckerReportsUnreachableDatabase(t *testing.T) {
	pool, err := Open(t.Context(), "postgres://flowgate:x@127.0.0.1:1/flowgate?connect_timeout=1")
	require.NoError(t, err, "opening does not connect")
	defer pool.Close()
	_, err = PoolChecker{Pool: pool}.Check(t.Context())
	assert.Error(t, err)
}

func TestOpenRejectsBadURL(t *testing.T) {
	_, err := Open(t.Context(), "postgres://%zz")
	assert.ErrorContains(t, err, "database URL")
}
