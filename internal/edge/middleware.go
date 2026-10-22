package edge

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	headerRequestID = "X-Flowgate-Request-Id"
	headerBackend   = "X-Flowgate-Backend"
	headerQueueMs   = "X-Flowgate-Queue-Ms"
)

// record collects what the access log and metrics report about one request.
// Only the request's own goroutine touches it.
type record struct {
	id, clientID string
	start        time.Time
	status       int
	outcome      string
	errCode      string
	errDetail    string // for the log only; never sent to the client

	// Chat completions only.
	chat                           bool
	alias                          string // as the client sent it, clipped
	label                          string // metrics label: a known alias or "unknown"
	backend, backendModel          string
	stream                         bool
	ttft, upstreamTTFT             time.Duration // 0 until the first token
	promptTokens, completionTokens int64         // -1 if the backend sent no usage
}

type recordKey struct{}

func recordOf(r *http.Request) *record { return r.Context().Value(recordKey{}).(*record) }

// observe gives each request an ID (UUIDv7, D-5), then writes one access log
// line and updates the metrics when it ends.
func (h *Handler) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &record{
			id:       uuid.Must(uuid.NewV7()).String(),
			clientID: clip(r.Header.Get("X-Request-Id")),
			start:    time.Now(),
			status:   http.StatusOK, outcome: outcomeCompleted,
			promptTokens: -1, completionTokens: -1,
		}
		w.Header().Set(headerRequestID, rec.id)
		h.m.inflight.Inc()
		defer func() {
			h.m.inflight.Dec()
			p := recover()
			if p != nil && p != http.ErrAbortHandler {
				rec.status, rec.outcome = http.StatusInternalServerError, outcomeFailed
				rec.errDetail = fmt.Sprint("panic: ", p)
			}
			h.finish(r, rec)
			if p != nil {
				panic(p)
			}
		}()
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), recordKey{}, rec)))
	})
}

func (h *Handler) finish(r *http.Request, rec *record) {
	total := time.Since(rec.start)
	attrs := []slog.Attr{
		slog.String("request_id", rec.id),
		slog.String("method", r.Method),
		slog.String("path", clip(r.URL.Path)),
		slog.Int("status", rec.status),
		slog.String("outcome", rec.outcome),
		slog.Float64("total_ms", ms(total)),
	}
	if rec.clientID != "" {
		attrs = append(attrs, slog.String("client_request_id", rec.clientID))
	}
	if rec.errCode != "" {
		attrs = append(attrs, slog.String("error_code", rec.errCode))
	}
	if rec.errDetail != "" {
		attrs = append(attrs, slog.String("error", rec.errDetail))
	}
	if rec.chat {
		attrs = append(attrs, slog.String("model", rec.alias), slog.Bool("stream", rec.stream))
		if rec.backend != "" {
			attrs = append(attrs, slog.String("backend", rec.backend), slog.String("backend_model", rec.backendModel))
		}
		if rec.ttft > 0 {
			attrs = append(attrs, slog.Float64("ttft_ms", ms(rec.ttft)), slog.Float64("upstream_ttft_ms", ms(rec.upstreamTTFT)),
				slog.Float64("overhead_ms", ms(rec.ttft-rec.upstreamTTFT)))
		}
		if rec.promptTokens >= 0 {
			attrs = append(attrs, slog.Int64("prompt_tokens", rec.promptTokens), slog.Int64("completion_tokens", rec.completionTokens))
		}
	}
	h.log.LogAttrs(context.Background(), slog.LevelInfo, "request", attrs...)

	if !rec.chat {
		return
	}
	label := rec.label
	if label == "" {
		label = "unknown"
	}
	h.m.requests.WithLabelValues(label, rec.outcome).Inc()
	h.m.duration.WithLabelValues(label, rec.outcome).Observe(total.Seconds())
	if rec.ttft > 0 {
		h.m.ttft.WithLabelValues(label).Observe(rec.ttft.Seconds())
		h.m.upstreamTTFT.WithLabelValues(label).Observe(rec.upstreamTTFT.Seconds())
		h.m.overhead.Observe((rec.ttft - rec.upstreamTTFT).Seconds())
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// clip bounds client-supplied strings before they reach logs.
func clip(s string) string {
	const limit = 128
	if len(s) > limit {
		s = s[:limit]
	}
	return strings.ToValidUTF8(s, "")
}
