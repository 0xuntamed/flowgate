// Package edge is the HTTP edge of the gateway: the OpenAI-compatible API,
// the SSE proxy and the middleware around them (spec 7.1).
//
// Phase 1 forwards every request to one static backend. Auth, quotas, the
// scheduler and routing slot in between parsing and forwarding in later
// phases.
package edge

import (
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
)

// Config holds the edge's limits and timeouts.
type Config struct {
	MaxBodyBytes     int64         // largest request body (FR-EDG-12)
	MaxResponseBytes int64         // largest non-stream response body
	MaxEventBytes    int           // largest single SSE event
	StallTimeout     time.Duration // a stream that sends nothing this long fails
	UpstreamTimeout  time.Duration // hard cap on one upstream request
}

// Backend is where one model alias is served.
type Backend struct {
	ChatURL string // full URL of the backend's chat completions endpoint
	Name    string // shown in X-Flowgate-Backend and logs: the URL's host
	Model   string // the backend's own model name
	APIKey  string // sent as a bearer token if set; never logged
}

// Backends resolves model aliases to backends. Phase 1 uses Static; Phase 4
// replaces it with weighted routing.
type Backends interface {
	Resolve(alias string) (Backend, bool)
	Aliases() []string // sorted
}

// Handler serves the /v1 API.
type Handler struct {
	cfg      Config
	backends Backends
	log      *slog.Logger
	client   *http.Client
}

// New returns a Handler. Its metrics are registered on reg.
func New(cfg Config, backends Backends, log *slog.Logger, reg prometheus.Registerer) *Handler {
	return &Handler{cfg: cfg, backends: backends, log: log}
}

// Mount adds the /v1 routes to r.
func (h *Handler) Mount(r chi.Router) {
	r.Route("/v1", func(r chi.Router) {
		r.Post("/chat/completions", h.chatCompletions)
		r.Get("/models", h.models)
	})
}

func (h *Handler) chatCompletions(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNotImplemented)
}

func (h *Handler) models(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusNotImplemented)
}

var _ = url.Parse
