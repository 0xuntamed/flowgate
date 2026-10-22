// Package mockbackend is a mock LLM backend for development, tests and the
// demo, so nothing needs a GPU (spec section 11). It speaks the OpenAI chat
// API with SSE streaming, reports vLLM-style metrics and injects faults. Its
// timing comes from internal/backendmodel, the same model replay uses.
package mockbackend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/0xuntamed/flowgate/internal/backendmodel"
	"github.com/0xuntamed/flowgate/internal/platform/httpserver"
)

const maxBodyBytes = 4 << 20

// Server is the mock backend.
type Server struct {
	log      *slog.Logger
	now      func() time.Time
	settings atomic.Pointer[Settings]
	update   sync.Mutex // serializes settings changes
	driver   *driver
	metrics  *metrics
	nextID   atomic.Uint64
	active   atomic.Int64
}

// Option changes how New builds a Server.
type Option func(*Server)

// WithClock sets the clock for the created field of responses, so tests can
// compare responses byte for byte.
func WithClock(now func() time.Time) Option { return func(s *Server) { s.now = now } }

// New returns a server whose engine runs until ctx ends. set must be valid.
func New(ctx context.Context, set Settings, log *slog.Logger, opts ...Option) *Server {
	s := &Server{log: log, now: time.Now}
	for _, o := range opts {
		o(s)
	}
	s.settings.Store(&set)
	s.metrics = newMetrics(s)
	s.driver = newDriver(ctx, set.params(), s.metrics.slow.Inc)
	return s
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	r := chi.NewRouter()
	r.Post("/v1/chat/completions", s.chatCompletions)
	r.Get("/v1/models", s.models)
	r.Get("/health", s.health)
	r.Method(http.MethodGet, "/metrics", s.metrics.handler())
	r.Get("/_mock/config", s.getConfig)
	r.Put("/_mock/config", s.putConfig)
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "invalid_request_error", "not_found", "no route for "+r.URL.Path)
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusMethodNotAllowed, "invalid_request_error", "method_not_allowed", r.Method+" is not allowed on "+r.URL.Path)
	})
	return r
}

// ActiveStreams is how many chat requests are open right now.
func (s *Server) ActiveStreams() int64 { return s.active.Load() }

func (s *Server) chatCompletions(w http.ResponseWriter, r *http.Request) {
	s.active.Add(1)
	defer s.active.Add(-1)

	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		if _, tooBig := errors.AsType[*http.MaxBytesError](err); tooBig {
			writeError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "request_too_large", "request body is larger than 4 MB")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_request_error", "", "cannot read the request body")
		return
	}
	var req chatRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "", "request body is not valid JSON: "+err.Error())
		return
	}
	set := s.settings.Load()
	if !slices.Contains(set.Models, req.Model) {
		writeError(w, http.StatusNotFound, "invalid_request_error", "model_not_found", fmt.Sprintf("model %q does not exist", req.Model))
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "", "messages must not be empty")
		return
	}
	texts := make([]string, len(req.Messages))
	for i, m := range req.Messages {
		if texts[i], err = m.text(); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request_error", "", fmt.Sprintf("messages[%d]: %v", i, err))
			return
		}
	}
	maxTokens, err := req.maxTokens()
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "", err.Error())
		return
	}
	if set.Outage {
		s.metrics.faults.WithLabelValues("outage").Inc()
		writeError(w, http.StatusServiceUnavailable, "server_error", "service_unavailable", "the backend is in outage mode")
		return
	}

	plan := backendmodel.NewPlan(set.behavior(), backendmodel.Request{
		Body:               raw,
		PromptTokens:       backendmodel.CountPromptTokens(texts),
		MaxTokens:          maxTokens,
		CompletionOverride: req.completionOverride(),
	})
	if plan.Error {
		s.metrics.faults.WithLabelValues("error").Inc()
		writeError(w, http.StatusInternalServerError, "server_error", "internal_error", "injected fault")
		return
	}
	if plan.SlowStartUS > 0 {
		s.metrics.faults.WithLabelValues("slow_start").Inc()
	}

	id := s.nextID.Add(1)
	sink := make(chan backendmodel.Action, sinkSize)
	if !s.driver.submit(r.Context(), arrival{id: id, plan: plan, sink: sink}) {
		return
	}
	resp := response{s: s, req: req, set: set, plan: plan, created: s.now().Unix()}
	var done bool
	defer func() {
		if !done {
			s.metrics.cancelled.Inc()
			s.driver.drop(id)
		}
	}()
	if req.Stream {
		done = resp.stream(w, r, sink)
	} else {
		done = resp.complete(w, r, sink)
	}
}

// response writes one chat completion as the engine's actions arrive.
type response struct {
	s       *Server
	req     chatRequest
	set     *Settings
	plan    backendmodel.Plan
	created int64
}

func (p response) id() string { return fmt.Sprintf("chatcmpl-%016x", p.plan.Seed) }

func (p response) finishReason() string {
	if p.plan.Truncated {
		return "length"
	}
	return "stop"
}

// crash drops the connection mid-response, like a backend process dying.
func (p response) crash() {
	p.s.metrics.faults.WithLabelValues("crash").Inc()
	panic(http.ErrAbortHandler)
}

// stream writes SSE chunks, one token each, and flushes each one at once. It
// returns false if the client left first.
func (p response) stream(w http.ResponseWriter, r *http.Request, sink <-chan backendmodel.Action) bool {
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	_ = rc.Flush()

	send := func(d delta, finish *string, u *usage) {
		c := chunk{ID: p.id(), Object: "chat.completion.chunk", Created: p.created, Model: p.req.Model,
			Choices: []chunkChoice{{Delta: d, FinishReason: finish}}}
		if u != nil {
			c.Choices, c.Usage = []chunkChoice{}, u
		}
		b, _ := json.Marshal(c)
		fmt.Fprintf(w, "data: %s\n\n", b)
		_ = rc.Flush()
	}
	for {
		select {
		case <-r.Context().Done():
			return false
		case a, ok := <-sink:
			if !ok {
				panic(http.ErrAbortHandler) // dropped as a slow reader
			}
			switch a.Kind {
			case backendmodel.ActToken:
				if a.Index == 0 {
					empty := ""
					send(delta{Role: "assistant", Content: &empty}, nil, nil)
				}
				text := backendmodel.TokenText(p.plan.Seed, a.Index)
				send(delta{Content: &text}, nil, nil)
			case backendmodel.ActFinished:
				reason := p.finishReason()
				send(delta{}, &reason, nil)
				if p.req.includeUsage() && !p.set.OmitUsage {
					send(delta{}, nil, newUsage(p.plan.PromptTokens, a.Index))
				}
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
				_ = rc.Flush()
				return true
			case backendmodel.ActCrashed:
				p.crash()
			}
		}
	}
}

// complete waits for every token and writes one JSON response. It returns
// false if the client left first.
func (p response) complete(w http.ResponseWriter, r *http.Request, sink <-chan backendmodel.Action) bool {
	var text strings.Builder
	for {
		select {
		case <-r.Context().Done():
			return false
		case a, ok := <-sink:
			if !ok {
				panic(http.ErrAbortHandler)
			}
			switch a.Kind {
			case backendmodel.ActToken:
				text.WriteString(backendmodel.TokenText(p.plan.Seed, a.Index))
			case backendmodel.ActFinished:
				c := completion{ID: p.id(), Object: "chat.completion", Created: p.created, Model: p.req.Model,
					Choices: []completionChoice{{
						Message:      message{Role: "assistant", Content: text.String()},
						FinishReason: p.finishReason(),
					}}}
				if !p.set.OmitUsage {
					c.Usage = newUsage(p.plan.PromptTokens, a.Index)
				}
				httpserver.WriteJSON(w, http.StatusOK, c)
				return true
			case backendmodel.ActCrashed:
				p.crash()
			}
		}
	}
}

func (s *Server) models(w http.ResponseWriter, _ *http.Request) {
	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Created int64  `json:"created"`
		OwnedBy string `json:"owned_by"`
	}
	var data []model
	for _, name := range s.settings.Load().Models {
		data = append(data, model{ID: name, Object: "model", OwnedBy: "flowgate-mock"})
	}
	httpserver.WriteJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	if s.settings.Load().Outage {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (s *Server) getConfig(w http.ResponseWriter, _ *http.Request) {
	httpserver.WriteJSON(w, http.StatusOK, s.settings.Load())
}

// putConfig merges the JSON body into the current settings. Timing changes
// apply to the next scheduled step; plan changes (seed, lengths, faults)
// apply to new requests.
func (s *Server) putConfig(w http.ResponseWriter, r *http.Request) {
	s.update.Lock()
	defer s.update.Unlock()

	next := *s.settings.Load()
	next.Models = slices.Clone(next.Models)
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&next); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "", "bad settings: "+err.Error())
		return
	}
	if err := next.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "", "bad settings: "+strings.ReplaceAll(err.Error(), "\n", "; "))
		return
	}
	s.settings.Store(&next)
	s.driver.setParams(next.params())
	s.log.Info("settings changed", "settings", next)
	httpserver.WriteJSON(w, http.StatusOK, next)
}
