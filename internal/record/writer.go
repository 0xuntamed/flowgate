package record

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Inserter writes a batch of rows. It must be idempotent: the writer retries
// a batch whose result it did not see (FR-LED-02).
type Inserter interface {
	Insert(ctx context.Context, rows []Row) error
}

// WriterConfig sizes the writer.
type WriterConfig struct {
	Buffer     int           // rows waiting to be written
	Batch      int           // rows per insert
	FlushEvery time.Duration // the longest a row waits before a flush
}

// Writer writes ledger rows asynchronously, in batches (FR-LED-04). It never
// drops a row: while Postgres fails it holds the batch and retries, the
// buffer fills, and Enqueue starts to wait. The edge sheds new requests
// before that point (Fill).
type Writer struct {
	ins     Inserter
	cfg     WriterConfig
	log     *slog.Logger
	ch      chan Row
	closing chan struct{}
	done    chan struct{}
	abort   context.Context
	stop    context.CancelFunc
	failing bool
	pending atomic.Int64
	lost    atomic.Int64
	lastLog atomic.Int64 // unix nanos of the last "buffer full" alert

	written, flushErrors, blocked prometheus.Counter
	flushTime                     prometheus.Histogram
}

// NewWriter returns a writer. Call Run to start it and Close to stop it. Its
// metrics are registered on reg.
func NewWriter(ins Inserter, cfg WriterConfig, log *slog.Logger, reg prometheus.Registerer) *Writer {
	abort, stop := context.WithCancel(context.Background())
	w := &Writer{
		ins: ins, cfg: cfg, log: log,
		ch: make(chan Row, cfg.Buffer), closing: make(chan struct{}), done: make(chan struct{}),
		abort: abort, stop: stop,
		written: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flowgate_ledger_rows_written_total", Help: "Ledger rows written to Postgres.",
		}),
		flushErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flowgate_ledger_flush_errors_total", Help: "Failed ledger inserts; the batch is held and retried.",
		}),
		blocked: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flowgate_ledger_enqueue_blocked_total", Help: "Ledger rows that had to wait for room in a full buffer.",
		}),
		flushTime: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "flowgate_ledger_flush_seconds", Help: "Time to insert one batch of ledger rows.",
			Buckets: prometheus.ExponentialBucketsRange(0.0005, 10, 16),
		}),
	}
	reg.MustRegister(w.written, w.flushErrors, w.blocked, w.flushTime,
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "flowgate_ledger_buffer_rows", Help: "Ledger rows not yet written: buffered, or held for retry.",
		}, func() float64 { return float64(len(w.ch)) + float64(w.pending.Load()) }))
	return w
}

// Enqueue adds a row. If the buffer is full it waits for room
// (backpressure). It only gives up once the writer has stopped, and then
// counts the row as lost.
func (w *Writer) Enqueue(r Row) {
	select {
	case <-w.done:
		w.lost.Add(1)
		w.log.Error("ledger writer stopped; row lost", "request_id", r.RequestID)
		return
	default:
	}
	select {
	case w.ch <- r:
		return
	default:
	}
	w.blocked.Inc()
	if now := time.Now().UnixNano(); now-w.lastLog.Load() > int64(10*time.Second) {
		w.lastLog.Store(now)
		w.log.Error("ledger buffer full: requests wait until rows are written", "buffer", cap(w.ch))
	}
	select {
	case w.ch <- r:
	case <-w.done:
		w.lost.Add(1)
		w.log.Error("ledger writer stopped; row lost", "request_id", r.RequestID)
	}
}

// Fill is how full the buffer is, from 0 to 1.
func (w *Writer) Fill() float64 { return float64(len(w.ch)) / float64(cap(w.ch)) }

// Run writes rows until Close. A batch is written when it is full or
// FlushEvery has passed, whichever is first.
func (w *Writer) Run() {
	defer close(w.done)
	tick := time.NewTicker(w.cfg.FlushEvery)
	defer tick.Stop()
	batch := make([]Row, 0, w.cfg.Batch)
	closing := false
	for {
		if !closing {
			select {
			case r := <-w.ch:
				batch = append(batch, r)
				if len(batch) < w.cfg.Batch {
					continue
				}
			case <-tick.C:
				if len(batch) == 0 {
					continue
				}
			case <-w.closing:
				closing = true
			}
		}
		if closing {
		fill:
			for len(batch) < w.cfg.Batch {
				select {
				case r := <-w.ch:
					batch = append(batch, r)
				default:
					break fill
				}
			}
			if len(batch) == 0 {
				return
			}
		}
		if !w.flush(batch) {
			w.lost.Add(int64(len(batch))) // Close counts what is still buffered
			return
		}
		batch = batch[:0]
	}
}

// flush inserts batch, retrying with backoff until it succeeds. It returns
// false only if Close gave up waiting.
func (w *Writer) flush(batch []Row) bool {
	w.pending.Store(int64(len(batch)))
	defer w.pending.Store(0)
	backoff := 100 * time.Millisecond
	for {
		start := time.Now()
		ctx, cancel := context.WithTimeout(w.abort, 10*time.Second)
		err := w.ins.Insert(ctx, batch)
		cancel()
		if err == nil {
			w.written.Add(float64(len(batch)))
			w.flushTime.Observe(time.Since(start).Seconds())
			if w.failing {
				w.failing = false
				w.log.Info("ledger writes recovered")
			}
			return true
		}
		w.flushErrors.Inc()
		if !w.failing {
			w.failing = true
			w.log.Error("cannot write ledger rows; holding them and retrying", "rows", len(batch), "err", err)
		}
		select {
		case <-w.abort.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 2*time.Second)
	}
}

// Close writes every buffered row and stops the writer. Rows enqueued after
// Close starts are still written if they arrive before the buffer drains. If
// ctx ends first, the rest is lost and reported.
func (w *Writer) Close(ctx context.Context) error {
	close(w.closing)
	select {
	case <-w.done:
	case <-ctx.Done():
		w.stop()
		<-w.done
	}
	w.stop()
	w.lost.Add(int64(len(w.ch))) // enqueued after the last drain
	if n := w.lost.Load(); n > 0 {
		return fmt.Errorf("ledger: %d rows not written at shutdown: %w", n, errLost)
	}
	return nil
}

var errLost = errors.New("rows lost")

// Lost is the number of rows the writer could not write.
func (w *Writer) Lost() int64 { return w.lost.Load() }
