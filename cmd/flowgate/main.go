// Command flowgate is the inference gateway. It authenticates tenants,
// enforces their quotas, schedules their requests fairly, proxies the OpenAI
// chat API to one static backend, records every request in the usage ledger,
// and serves the admin API, health and metrics.
//
//	flowgate [serve] [flags]
//	flowgate migrate up|status [flags]
//	flowgate admin-key             print a new admin key and its SHA-256
//	flowgate healthcheck [flags]   exit 0 if the running server's /healthz is OK
//	flowgate version
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path"
	"strings"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/0xuntamed/flowgate/internal/admin"
	"github.com/0xuntamed/flowgate/internal/admission"
	"github.com/0xuntamed/flowgate/internal/edge"
	"github.com/0xuntamed/flowgate/internal/platform/config"
	"github.com/0xuntamed/flowgate/internal/platform/db"
	"github.com/0xuntamed/flowgate/internal/platform/httpserver"
	"github.com/0xuntamed/flowgate/internal/platform/logging"
	"github.com/0xuntamed/flowgate/internal/platform/migrate"
	"github.com/0xuntamed/flowgate/internal/record"
	"github.com/0xuntamed/flowgate/internal/sched"
	"github.com/0xuntamed/flowgate/internal/tenant"
	"github.com/0xuntamed/flowgate/migrations"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const envPrefix = "FLOWGATE_"

const usage = `usage:
  flowgate [serve] [flags]
  flowgate migrate up|status [flags]
  flowgate admin-key
  flowgate healthcheck [flags]
  flowgate version
`

type options struct {
	ListenAddr      string        `env:"LISTEN_ADDR" default:":8080" usage:"address to listen on"`
	DatabaseURL     string        `env:"DATABASE_URL" usage:"Postgres URL (serve and migrate)"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" default:"10s" usage:"how long open requests, then the ledger flush, get on shutdown"`
	Log             logging.Settings

	BackendURL           string        `env:"BACKEND_URL" usage:"base URL of the one backend, without /v1 (serve only)"`
	BackendAPIKey        string        `env:"BACKEND_API_KEY" usage:"bearer token sent to the backend, if it needs one"`
	AdminKeySHA256       string        `env:"ADMIN_KEY_SHA256" usage:"hex SHA-256 of the admin key; empty turns the admin API off (see flowgate admin-key)"`
	MaxBodyBytes         int64         `env:"MAX_BODY_BYTES" default:"4194304" usage:"largest request body"`
	MaxResponseBytes     int64         `env:"MAX_RESPONSE_BYTES" default:"16777216" usage:"largest non-stream response from the backend"`
	MaxEventBytes        int           `env:"MAX_EVENT_BYTES" default:"1048576" usage:"largest single SSE event from the backend"`
	UpstreamStallTimeout time.Duration `env:"UPSTREAM_STALL_TIMEOUT" default:"60s" usage:"a stream that sends nothing this long fails"`
	UpstreamTimeout      time.Duration `env:"UPSTREAM_TIMEOUT" default:"10m" usage:"hard cap on one backend request"`

	DirectoryRefresh time.Duration `env:"DIRECTORY_REFRESH" default:"2s" usage:"how often tenants, keys, aliases and prices are reloaded"`
	LedgerBuffer     int           `env:"LEDGER_BUFFER" default:"50000" usage:"ledger rows held in memory before requests wait"`
	LedgerBatch      int           `env:"LEDGER_BATCH" default:"500" usage:"ledger rows per insert"`
	LedgerFlushEvery time.Duration `env:"LEDGER_FLUSH_EVERY" default:"1s" usage:"the longest a ledger row waits to be written"`
	LedgerHighWater  int           `env:"LEDGER_HIGH_WATER_PERMILLE" default:"800" usage:"ledger buffer fill (thousandths) above which new requests get 503"`

	// Scheduler settings, until Phase 4's config snapshots (P3-Q4).
	SchedPolicy     string        `env:"SCHED_POLICY" default:"drr" usage:"scheduling policy: drr, or fifo for the baseline (FR-SCH-12)"`
	SchedQuantum    int64         `env:"SCHED_QUANTUM" default:"256" usage:"DRR quantum, in tokens per unit of tenant weight; keep it near a typical request's reservation"`
	SchedAgingAfter time.Duration `env:"SCHED_AGING_AFTER" default:"10s" usage:"a queued request moves up one priority class per this much time its tenant goes unserved; 0 turns aging off"`
	PoolMaxInflight int           `env:"POOL_MAX_INFLIGHT" default:"512" usage:"requests the backend runs at once; more wait in their tenants' queues"`
	AdmissionBuffer int           `env:"ADMISSION_BUFFER" default:"4096" usage:"events waiting for the admission loop before senders wait"`
}

func (o options) Validate() error {
	var p config.Problems
	if err := o.Log.Validate(); err != nil {
		p.Add("%v", err)
	}
	if o.DirectoryRefresh <= 0 || o.DirectoryRefresh > 5*time.Second {
		p.Add("DIRECTORY_REFRESH must be above 0 and at most 5s, so revoked keys stop working within 5 s (FR-TEN-02)")
	}
	if o.LedgerBuffer < 1 || o.LedgerBatch < 1 || o.LedgerFlushEvery <= 0 || o.LedgerFlushEvery > time.Second {
		p.Add("LEDGER_BUFFER and LEDGER_BATCH must be at least 1, and LEDGER_FLUSH_EVERY above 0 and at most 1s (FR-LED-04)")
	}
	if o.LedgerHighWater < 1 || o.LedgerHighWater > 1000 {
		p.Add("LEDGER_HIGH_WATER_PERMILLE must be 1 to 1000")
	}
	if o.SchedPolicy != string(sched.DRR) && o.SchedPolicy != string(sched.FIFO) {
		p.Add("SCHED_POLICY must be drr or fifo")
	}
	if o.SchedQuantum < 1 || o.SchedQuantum > 1_000_000_000 {
		p.Add("SCHED_QUANTUM must be 1 to 1,000,000,000 tokens")
	}
	if o.SchedAgingAfter < 0 || (o.SchedAgingAfter > 0 && o.SchedAgingAfter < time.Millisecond) {
		p.Add("SCHED_AGING_AFTER must be 0 (off) or at least 1ms")
	}
	if o.PoolMaxInflight < 1 || o.AdmissionBuffer < 1 {
		p.Add("POOL_MAX_INFLIGHT and ADMISSION_BUFFER must be at least 1")
	}
	return p.Err()
}

func (o options) schedSettings() admission.Settings {
	return admission.Settings{
		Policy: sched.Policy(o.SchedPolicy), QuantumTokens: o.SchedQuantum, AgingAfterMs: o.SchedAgingAfter.Milliseconds(),
		PoolMaxInflight: o.PoolMaxInflight, EventBuffer: o.AdmissionBuffer,
	}
}

func (o options) edgeConfig() edge.Config {
	return edge.Config{
		MaxBodyBytes: o.MaxBodyBytes, MaxResponseBytes: o.MaxResponseBytes, MaxEventBytes: o.MaxEventBytes,
		StallTimeout: o.UpstreamStallTimeout, UpstreamTimeout: o.UpstreamTimeout,
		LedgerHighWater: float64(o.LedgerHighWater) / 1000,
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Environ(), os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args, environ []string, stdout, stderr io.Writer) int {
	cmd := "serve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		cmd, args = args[0], args[1:]
	}
	var sub string
	switch cmd {
	case "serve", "healthcheck":
	case "migrate":
		if len(args) == 0 || strings.HasPrefix(args[0], "-") {
			fmt.Fprint(stderr, usage)
			return 2
		}
		sub, args = args[0], args[1:]
	case "admin-key":
		key := tenant.NewAdminKey()
		fmt.Fprintf(stdout, "admin key (keep it secret; it is not stored): %s\nFLOWGATE_ADMIN_KEY_SHA256=%s\n", key, admin.KeyHash(key))
		return 0
	case "version":
		fmt.Fprintln(stdout, version)
		return 0
	default:
		fmt.Fprintf(stderr, "flowgate: unknown command %q\n%s", cmd, usage)
		return 2
	}

	var opts options
	warnings, err := config.Load(envPrefix, args, environ, &opts)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(stderr, "%s\nflags:\n%s", usage, config.Usage(envPrefix, &opts))
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "flowgate: bad configuration:\n%v\n", err)
		return 2
	}

	switch cmd {
	case "healthcheck":
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := httpserver.Probe(pctx, opts.ListenAddr, "/healthz"); err != nil {
			fmt.Fprintln(stderr, "flowgate: unhealthy:", err)
			return 1
		}
		return 0
	case "migrate":
		return migrateCmd(ctx, opts, sub, stdout, stderr)
	}

	var problems config.Problems
	up, err := edge.NewUpstream(opts.BackendURL, opts.BackendAPIKey)
	if err != nil {
		problems.Add("%v", err)
	}
	if opts.DatabaseURL == "" {
		problems.Add("%sDATABASE_URL is required: tenants, keys and the ledger live in Postgres", envPrefix)
	}
	var adminHash *[32]byte
	if opts.AdminKeySHA256 != "" {
		h, err := admin.ParseKeyHash(opts.AdminKeySHA256)
		if err != nil {
			problems.Add("%v", err)
		}
		adminHash = &h
	}
	if err := problems.Err(); err != nil {
		fmt.Fprintf(stderr, "flowgate: bad configuration:\n%v\n", err)
		return 2
	}

	log, _ := opts.Log.New(stdout)
	log = log.With("component", "flowgate")
	for _, w := range warnings {
		log.Warn(w)
	}
	if adminHash == nil {
		log.Warn("no " + envPrefix + "ADMIN_KEY_SHA256: the admin API is off")
	}
	if err := serve(ctx, opts, up, adminHash, log); err != nil {
		log.Error("server stopped", "err", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, opts options, up edge.Upstream, adminHash *[32]byte, log *slog.Logger) error {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	pool, err := db.Open(ctx, opts.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	mon := db.NewMonitor(db.PoolChecker{Pool: pool}, log)
	go mon.Run(ctx)

	ledger := record.PG{Pool: pool}
	writer := record.NewWriter(ledger, record.WriterConfig{
		Buffer: opts.LedgerBuffer, Batch: opts.LedgerBatch, FlushEvery: opts.LedgerFlushEvery,
	}, log, reg)
	go writer.Run()

	// The admission loop outlives ctx: requests still open at shutdown need
	// it to be dispatched and settled. It stops after the server has.
	adm := admission.New(opts.schedSettings(), reg)
	admCtx, stopAdm := context.WithCancel(context.Background())
	defer stopAdm()
	go adm.Run(admCtx)

	// Each snapshot reaches the scheduler before any request sees it. Before
	// the first, the daily caps are seeded from the ledger, so a restart does
	// not reset them (FR-QUO-04); until that works, nothing is served.
	store := tenant.NewStore(pool)
	loader := tenant.NewLoader(store, log, reg, opts.DirectoryRefresh)
	seeded := false
	loader.OnLoad(func(ctx context.Context, d *tenant.Directory) error {
		adm.Configure(d)
		if !seeded {
			used, err := ledger.UsedSince(ctx, time.Now().UTC().Truncate(24*time.Hour))
			if err != nil {
				return fmt.Errorf("today's token usage: %w", err)
			}
			adm.SeedDaily(used)
			seeded = true
		}
		return nil
	})
	go loader.Run(ctx)

	apis := []mounter{edge.New(opts.edgeConfig(), up, loader.Current, adm, writer, log, reg)}
	if adminHash != nil {
		apis = append(apis, admin.New(store, ledger, loader.LoadNow, *adminHash, log))
	}
	details := func() map[string]any {
		st := mon.Status()
		d := map[string]any{"version": version, "postgres": st.State, "schema_version": st.SchemaVersion,
			"ledger_buffer_fill": writer.Fill()}
		if st.Error != "" {
			d["postgres_error"] = st.Error
		}
		if dir := loader.Current(); dir != nil {
			d["directory_age_seconds"] = time.Since(dir.LoadedAt).Seconds()
		} else {
			d["directory"] = "not loaded"
		}
		return d
	}

	ln, err := net.Listen("tcp", opts.ListenAddr)
	if err != nil {
		return err
	}
	log.Info("listening", "addr", ln.Addr().String(), "version", version, "backend", opts.BackendURL)
	serveErr := httpserver.Serve(ctx, log, ln, newRouter(loader.Ready, details, reg, apis...), opts.ShutdownTimeout)
	stopAdm()

	// Every request has ended; write the ledger rows still buffered.
	fctx, cancel := context.WithTimeout(context.Background(), opts.ShutdownTimeout)
	defer cancel()
	if err := writer.Close(fctx); err != nil {
		log.Error("ledger rows lost at shutdown", "err", err)
		return errors.Join(serveErr, err)
	}
	log.Info("ledger flushed")
	return serveErr
}

type mounter interface{ Mount(chi.Router) }

// newRouter returns the gateway's routes.
//
// /readyz waits for the first tenant directory load: nothing can be
// authenticated before it. After that, Postgres being down does not make the
// gateway unready (FR-CFG-04). details reports the state for people and
// alerts.
func newRouter(ready func() bool, details func() map[string]any, reg *prometheus.Registry, apis ...mounter) http.Handler {
	r := chi.NewRouter()
	for _, a := range apis {
		a.Mount(r)
	}
	r.Get("/healthz", httpserver.Healthz)
	r.Get("/readyz", httpserver.Readyz(ready, details))
	r.Method(http.MethodGet, "/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	return r
}

func migrateCmd(ctx context.Context, opts options, sub string, stdout, stderr io.Writer) int {
	if sub != "up" && sub != "status" {
		fmt.Fprintf(stderr, "flowgate: unknown migrate command %q\n%s", sub, usage)
		return 2
	}
	if opts.DatabaseURL == "" {
		fmt.Fprintln(stderr, "flowgate migrate: "+envPrefix+"DATABASE_URL is required")
		return 2
	}
	sqlDB, err := migrate.Open(opts.DatabaseURL)
	if err != nil {
		fmt.Fprintln(stderr, "flowgate migrate:", err)
		return 1
	}
	defer sqlDB.Close()

	if sub == "up" {
		v, err := migrate.Up(ctx, sqlDB, migrations.FS)
		if err != nil {
			fmt.Fprintln(stderr, "flowgate migrate up:", err)
			return 1
		}
		fmt.Fprintf(stdout, "schema version %d\n", v)
		return 0
	}
	st, err := migrate.Status(ctx, sqlDB, migrations.FS)
	if err != nil {
		fmt.Fprintln(stderr, "flowgate migrate status:", err)
		return 1
	}
	for _, s := range st {
		fmt.Fprintf(stdout, "%-8s %05d %s\n", s.State, s.Source.Version, path.Base(s.Source.Path))
	}
	return 0
}
