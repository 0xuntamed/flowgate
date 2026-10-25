// Package edge is the HTTP edge of the gateway: the OpenAI-compatible API,
// the SSE proxy and the middleware around them (spec 7.1).
//
// A request is authenticated against the tenant directory, its model alias
// resolved and allow-listed, and its tokens reserved. The admission loop
// checks the tenant's quotas and queues it until the scheduler gives it a
// slot; then it is forwarded to the one static backend. When it ends, its
// ledger row is written and its reservation settled to the same tokens.
// Routing comes in Phase 4.
package edge

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/0xuntamed/flowgate/internal/admission"
	"github.com/0xuntamed/flowgate/internal/record"
	"github.com/0xuntamed/flowgate/internal/sched"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

// Config holds the edge's limits and timeouts.
type Config struct {
	MaxBodyBytes     int64         // largest request body (FR-EDG-12)
	MaxResponseBytes int64         // largest non-stream response body
	MaxEventBytes    int           // largest single SSE event
	StallTimeout     time.Duration // a stream that sends nothing this long fails
	UpstreamTimeout  time.Duration // hard cap on one upstream request
	LedgerHighWater  float64       // above this ledger buffer fill, new requests get 503
}

// Upstream is the one static backend. Phase 4 replaces it with pools and
// weighted routes.
type Upstream struct {
	ChatURL string // full URL of the backend's chat completions endpoint
	Name    string // shown in X-Flowgate-Backend and logs: the URL's host
	APIKey  string // sent as a bearer token if set; never logged
}

// NewUpstream parses the backend's base URL; the gateway appends
// /v1/chat/completions.
func NewUpstream(baseURL, apiKey string) (Upstream, error) {
	u, err := url.Parse(baseURL)
	switch {
	case baseURL == "":
		return Upstream{}, errors.New("backend URL is required")
	case err != nil:
		return Upstream{}, fmt.Errorf("backend URL: %w", err)
	case u.Scheme != "http" && u.Scheme != "https", u.Host == "":
		return Upstream{}, fmt.Errorf("backend URL %q: want http:// or https:// with a host", baseURL)
	case u.RawQuery != "" || u.Fragment != "":
		return Upstream{}, fmt.Errorf("backend URL %q: must not have a query or fragment", baseURL)
	}
	return Upstream{ChatURL: u.JoinPath("v1", "chat", "completions").String(), Name: u.Host, APIKey: apiKey}, nil
}

// Ledger takes one row per authenticated request (FR-LED-01).
type Ledger interface {
	Enqueue(record.Row)
	Fill() float64 // how full its buffer is, 0 to 1
}

// Admitter decides whether and when a request runs: the admission loop.
type Admitter interface {
	// Admit waits for the request's action. After a Dispatch, Done is owed.
	Admit(ctx context.Context, r admission.Request) (sched.Action, error)
	// Done settles a dispatched request with the tokens of its ledger row.
	Done(id uint64, actual int64)
}

// Handler serves the /v1 API.
type Handler struct {
	cfg    Config
	up     Upstream
	dir    func() *tenant.Directory // nil until the first load
	adm    Admitter
	ledger Ledger
	log    *slog.Logger
	client *http.Client
	m      *metrics
}

// New returns a Handler. Its metrics are registered on reg.
func New(cfg Config, up Upstream, dir func() *tenant.Directory, adm Admitter, ledger Ledger, log *slog.Logger,
	reg prometheus.Registerer) *Handler {
	return &Handler{cfg: cfg, up: up, dir: dir, adm: adm, ledger: ledger, log: log, client: newClient(), m: newMetrics(reg)}
}

// Mount adds the /v1 routes to r. Every /v1 request, including unknown
// paths, gets a request ID, authentication, an access log line and
// OpenAI-format errors.
func (h *Handler) Mount(r chi.Router) {
	r.Route("/v1", func(r chi.Router) {
		r.Use(h.observe, h.authenticate)
		r.Post("/chat/completions", h.chatCompletions)
		r.Get("/models", h.models)
		r.NotFound(func(w http.ResponseWriter, r *http.Request) {
			writeError(w, recordOf(r), invalid(http.StatusNotFound, "not_found", "no route for "+clip(r.URL.Path)))
		})
		r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
			writeError(w, recordOf(r), invalid(http.StatusMethodNotAllowed, "method_not_allowed",
				r.Method+" is not allowed on "+clip(r.URL.Path)))
		})
	})
}
