package record

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeDB records inserts. While failing is set, every insert fails.
type fakeDB struct {
	mu      sync.Mutex
	rows    map[uuid.UUID]Row
	batches []int
	failing bool
}

func (f *fakeDB) Insert(ctx context.Context, rows []Row) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failing {
		return errors.New("postgres is down")
	}
	if f.rows == nil {
		f.rows = map[uuid.UUID]Row{}
	}
	for _, r := range rows {
		f.rows[r.RequestID] = r
	}
	f.batches = append(f.batches, len(rows))
	return nil
}

func (f *fakeDB) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.rows)
}

func (f *fakeDB) fail(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failing = on
}

func newWriter(t *testing.T, db Inserter, cfg WriterConfig) *Writer {
	t.Helper()
	w := NewWriter(db, cfg, slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	go w.Run()
	return w
}

func row() Row {
	return Row{TenantID: uuid.New(), RequestID: uuid.Must(uuid.NewV7()), Outcome: "completed"}
}

// T2-10: batches flush when full, and on the interval.
func TestWriterFlushes(t *testing.T) {
	db := &fakeDB{}
	w := newWriter(t, db, WriterConfig{Buffer: 100, Batch: 10, FlushEvery: time.Hour})
	for range 25 {
		w.Enqueue(row())
	}
	require.Eventually(t, func() bool { return db.count() == 20 }, time.Second, time.Millisecond, "two full batches, at once")
	require.NoError(t, w.Close(t.Context()))
	assert.Equal(t, 25, db.count(), "Close writes the rest")
	assert.Equal(t, []int{10, 10, 5}, db.batches)

	db2 := &fakeDB{}
	w2 := newWriter(t, db2, WriterConfig{Buffer: 100, Batch: 1000, FlushEvery: 20 * time.Millisecond})
	w2.Enqueue(row())
	require.Eventually(t, func() bool { return db2.count() == 1 }, time.Second, time.Millisecond, "a part batch waits at most FlushEvery")
	require.NoError(t, w2.Close(t.Context()))
}

// T2-10: while Postgres fails, rows are held, the buffer fills, Enqueue
// waits, and nothing is lost once Postgres is back.
func TestWriterHoldsRowsWhilePostgresIsDown(t *testing.T) {
	db := &fakeDB{failing: true}
	w := newWriter(t, db, WriterConfig{Buffer: 20, Batch: 5, FlushEvery: 5 * time.Millisecond})

	for range 25 { // one batch held for retry, 20 in the buffer
		w.Enqueue(row())
	}
	require.Eventually(t, func() bool { return w.Fill() == 1 }, time.Second, time.Millisecond)

	blocked := make(chan struct{})
	go func() {
		w.Enqueue(row()) // the 26th has to wait
		close(blocked)
	}()
	select {
	case <-blocked:
		t.Fatal("Enqueue returned although the buffer is full")
	case <-time.After(50 * time.Millisecond):
	}

	db.fail(false)
	<-blocked
	require.NoError(t, w.Close(t.Context()))
	assert.Equal(t, 26, db.count(), "nothing lost")
	assert.Zero(t, w.Lost())
}

func TestWriterCloseGivesUpAtTheDeadline(t *testing.T) {
	db := &fakeDB{failing: true}
	w := newWriter(t, db, WriterConfig{Buffer: 10, Batch: 5, FlushEvery: time.Millisecond})
	for range 7 {
		w.Enqueue(row())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := w.Close(ctx)
	require.Error(t, err)
	assert.Equal(t, int64(7), w.Lost(), "every unwritten row is reported")

	w.Enqueue(row())
	assert.Equal(t, int64(8), w.Lost(), "after Close, rows cannot be written")
}
