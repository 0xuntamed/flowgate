// Package db connects to Postgres and watches whether it answers.
package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Open returns a connection pool for url. It does not connect yet: the pool
// connects on first use, so the gateway can start while Postgres is down
// (FR-CFG-04).
func Open(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("database URL: %w", err)
	}
	return pgxpool.NewWithConfig(ctx, cfg)
}

// Checker reports whether the database answers and which schema version it
// has.
type Checker interface {
	Check(ctx context.Context) (schemaVersion int64, err error)
}

// PoolChecker checks a pool with one query.
type PoolChecker struct{ Pool *pgxpool.Pool }

// Check returns the highest applied goose migration, or 0 if none has run.
func (c PoolChecker) Check(ctx context.Context) (int64, error) {
	var v int64
	err := c.Pool.QueryRow(ctx, `SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied`).Scan(&v)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "42P01" { // undefined_table
		return 0, nil
	}
	return v, err
}

// Status is the result of the last check.
type Status struct {
	State         string    `json:"state"` // ok, unreachable or unknown
	SchemaVersion int64     `json:"schema_version"`
	Error         string    `json:"error,omitempty"`
	CheckedAt     time.Time `json:"checked_at,omitzero"`
}

// Monitor checks the database in the background and logs every change of
// state. While the database is down it retries with backoff.
type Monitor struct {
	checker    Checker
	log        *slog.Logger
	every      time.Duration
	minBackoff time.Duration

	mu     sync.Mutex
	status Status
}

// NewMonitor returns a monitor that checks every 5 s, and retries from
// 250 ms up to 5 s while the database is down.
func NewMonitor(c Checker, log *slog.Logger) *Monitor {
	return &Monitor{checker: c, log: log, every: 5 * time.Second, minBackoff: 250 * time.Millisecond,
		status: Status{State: "unknown"}}
}

// Run checks until ctx ends.
func (m *Monitor) Run(ctx context.Context) {
	backoff := m.minBackoff
	for {
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		v, err := m.checker.Check(cctx)
		cancel()
		if ctx.Err() != nil {
			return
		}
		next, wait := Status{State: "ok", SchemaVersion: v, CheckedAt: time.Now()}, m.every
		if err != nil {
			next = Status{State: "unreachable", Error: err.Error(), CheckedAt: next.CheckedAt}
			wait, backoff = backoff, min(backoff*2, m.every)
		} else {
			backoff = m.minBackoff
		}
		m.set(next)

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// Status returns the result of the last check.
func (m *Monitor) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.status
}

func (m *Monitor) set(next Status) {
	m.mu.Lock()
	prev := m.status
	m.status = next
	m.mu.Unlock()
	if prev.State == next.State {
		return
	}
	if next.State == "ok" {
		m.log.Info("database reachable", "schema_version", next.SchemaVersion)
	} else {
		m.log.Warn("database unreachable", "err", next.Error)
	}
}
