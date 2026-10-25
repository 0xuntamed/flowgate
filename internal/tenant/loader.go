package tenant

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Source loads a whole directory snapshot.
type Source interface {
	Load(ctx context.Context) (*Directory, error)
}

// Loader keeps the current directory: it loads a new snapshot every interval
// and swaps it in atomically. If a load fails, the last good snapshot stays
// (FR-CFG-04). A key revoked in Postgres stops working within one interval
// (FR-TEN-02 allows 5 s; the default interval is 2 s).
type Loader struct {
	src     Source
	log     *slog.Logger
	every   time.Duration
	cur     atomic.Pointer[Directory]
	loadMu  sync.Mutex // one load at a time
	failing bool
	errors  prometheus.Counter
	onLoad  func(context.Context, *Directory) error
}

// OnLoad makes fn run on each new snapshot before it is swapped in, so what
// fn sets up is in place before any request sees the snapshot. If fn fails,
// the load fails and the last snapshot stays. Call it before Run.
func (l *Loader) OnLoad(fn func(context.Context, *Directory) error) { l.onLoad = fn }

// NewLoader returns a loader. Its metrics are registered on reg.
func NewLoader(src Source, log *slog.Logger, reg prometheus.Registerer, every time.Duration) *Loader {
	l := &Loader{src: src, log: log, every: every,
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "flowgate_directory_reload_errors_total", Help: "Failed loads of the tenant directory from Postgres.",
		}),
	}
	reg.MustRegister(l.errors, prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "flowgate_directory_age_seconds", Help: "Age of the tenant directory in use; -1 before the first load.",
	}, func() float64 {
		if d := l.Current(); d != nil {
			return time.Since(d.LoadedAt).Seconds()
		}
		return -1
	}))
	return l
}

// Current returns the directory in use, or nil before the first load.
func (l *Loader) Current() *Directory { return l.cur.Load() }

// Ready reports whether a directory has been loaded.
func (l *Loader) Ready() bool { return l.cur.Load() != nil }

// Run loads at once, then every interval, until ctx ends.
func (l *Loader) Run(ctx context.Context) {
	t := time.NewTicker(l.every)
	defer t.Stop()
	for {
		_ = l.LoadNow(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// LoadNow loads and swaps in a new directory. The admin API calls it after a
// write, so the change works at once on this instance.
func (l *Loader) LoadNow(ctx context.Context) error {
	l.loadMu.Lock()
	defer l.loadMu.Unlock()
	lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	d, err := l.src.Load(lctx)
	if err == nil && l.onLoad != nil {
		err = l.onLoad(lctx, d)
	}
	if err != nil {
		l.errors.Inc()
		if !l.failing && ctx.Err() == nil {
			l.log.Warn("cannot load the tenant directory; keeping the last one", "err", err, "have_directory", l.Ready())
		}
		l.failing = true
		return err
	}
	if l.failing || !l.Ready() {
		tenants, keys, aliases := d.Counts()
		l.log.Info("tenant directory loaded", "tenants", tenants, "keys", keys, "aliases", aliases)
	}
	l.failing = false
	l.cur.Store(d)
	return nil
}
