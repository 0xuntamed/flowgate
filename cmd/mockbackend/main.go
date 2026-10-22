// Command mockbackend is a mock OpenAI-compatible LLM backend. See
// internal/mockbackend.
//
//	mockbackend [flags]              serve
//	mockbackend healthcheck [flags]  exit 0 if the running server's /health is OK
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/0xuntamed/flowgate/internal/mockbackend"
	"github.com/0xuntamed/flowgate/internal/platform/config"
	"github.com/0xuntamed/flowgate/internal/platform/httpserver"
	"github.com/0xuntamed/flowgate/internal/platform/logging"
)

const envPrefix = "MOCK_"

type options struct {
	ListenAddr      string        `env:"LISTEN_ADDR" default:":9000" usage:"address to listen on"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" default:"5s" usage:"how long open streams get to finish on shutdown"`
	Log             logging.Settings
	Mock            mockbackend.Settings
}

func (o options) Validate() error { return errors.Join(o.Log.Validate(), o.Mock.Validate()) }

func main() { os.Exit(run(os.Args[1:], os.Environ(), os.Stdout, os.Stderr)) }

func run(args, environ []string, stdout, stderr io.Writer) int {
	healthcheck := len(args) > 0 && args[0] == "healthcheck"
	if healthcheck {
		args = args[1:]
	}
	var opts options
	warnings, err := config.Load(envPrefix, args, environ, &opts)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(stderr, "usage: mockbackend [healthcheck] [flags]\n\n%s", config.Usage(envPrefix, &opts))
		return 0
	}
	if err != nil {
		fmt.Fprintf(stderr, "mockbackend: bad configuration:\n%v\n", err)
		return 2
	}

	if healthcheck {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := httpserver.Probe(ctx, opts.ListenAddr, "/health"); err != nil {
			fmt.Fprintln(stderr, "mockbackend: unhealthy:", err)
			return 1
		}
		return 0
	}

	log, _ := opts.Log.New(stdout)
	log = log.With("component", "mockbackend")
	for _, w := range warnings {
		log.Warn(w)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// The engine outlives ctx, so open streams can finish during shutdown.
	engineCtx, stopEngine := context.WithCancel(context.Background())
	defer stopEngine()
	srv := mockbackend.New(engineCtx, opts.Mock, log)

	ln, err := net.Listen("tcp", opts.ListenAddr)
	if err != nil {
		log.Error("cannot listen", "addr", opts.ListenAddr, "err", err)
		return 1
	}
	log.Info("listening", "addr", ln.Addr().String(), "models", opts.Mock.Models, "seed", opts.Mock.Seed)
	if err := httpserver.Serve(ctx, log, ln, srv.Handler(), opts.ShutdownTimeout); err != nil {
		log.Error("server stopped", "err", err)
		return 1
	}
	return 0
}
