// Command flowgate is the inference gateway. In Phase 0 it serves health and
// metrics endpoints and runs migrations; the proxy arrives in Phase 1.
//
//	flowgate [serve] [flags]
//	flowgate migrate up|status [flags]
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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/0xuntamed/flowgate/internal/platform/config"
	"github.com/0xuntamed/flowgate/internal/platform/db"
	"github.com/0xuntamed/flowgate/internal/platform/httpserver"
	"github.com/0xuntamed/flowgate/internal/platform/logging"
	"github.com/0xuntamed/flowgate/internal/platform/migrate"
	"github.com/0xuntamed/flowgate/migrations"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

const envPrefix = "FLOWGATE_"

const usage = `usage:
  flowgate [serve] [flags]
  flowgate migrate up|status [flags]
  flowgate healthcheck [flags]
  flowgate version
`

type options struct {
	ListenAddr      string        `env:"LISTEN_ADDR" default:":8080" usage:"address to listen on"`
	DatabaseURL     string        `env:"DATABASE_URL" usage:"Postgres URL; empty runs without a database"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" default:"10s" usage:"how long open requests get to finish on shutdown"`
	Log             logging.Settings
}

func (o options) Validate() error { return o.Log.Validate() }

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

	log, _ := opts.Log.New(stdout)
	log = log.With("component", "flowgate")
	for _, w := range warnings {
		log.Warn(w)
	}
	if err := serve(ctx, opts, log); err != nil {
		log.Error("server stopped", "err", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, opts options, log *slog.Logger) error {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	var dbStatus func() db.Status
	if opts.DatabaseURL != "" {
		pool, err := db.Open(ctx, opts.DatabaseURL)
		if err != nil {
			return err
		}
		defer pool.Close()
		mon := db.NewMonitor(db.PoolChecker{Pool: pool}, log)
		go mon.Run(ctx)
		dbStatus = mon.Status
	}

	ln, err := net.Listen("tcp", opts.ListenAddr)
	if err != nil {
		return err
	}
	// Ready once listening. Phase 4 adds "first config snapshot loaded".
	var ready atomic.Bool
	h := newRouter(ready.Load, dbStatus, reg)
	ready.Store(true)
	log.Info("listening", "addr", ln.Addr().String(), "version", version)
	return httpserver.Serve(ctx, log, ln, h, opts.ShutdownTimeout)
}

// newRouter returns the gateway's routes. dbStatus is nil when no database is
// configured.
//
// /readyz never fails because Postgres is down: the gateway must keep serving
// without it (FR-CFG-04). The body still shows the database state.
func newRouter(ready func() bool, dbStatus func() db.Status, reg *prometheus.Registry) http.Handler {
	r := chi.NewRouter()
	r.Get("/healthz", httpserver.Healthz)
	r.Get("/readyz", httpserver.Readyz(ready, func() map[string]any {
		d := map[string]any{"version": version}
		if dbStatus == nil {
			d["postgres"] = "not configured"
			return d
		}
		st := dbStatus()
		d["postgres"], d["schema_version"] = st.State, st.SchemaVersion
		if st.Error != "" {
			d["postgres_error"] = st.Error
		}
		return d
	}))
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
