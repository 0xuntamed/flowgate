package edge

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/0xuntamed/flowgate/internal/record"
	"github.com/0xuntamed/flowgate/internal/tenant"
	"github.com/0xuntamed/flowgate/internal/tokens"
)

const (
	headerRequestID = "X-Flowgate-Request-Id"
	headerBackend   = "X-Flowgate-Backend"
	headerQueueMs   = "X-Flowgate-Queue-Ms"
)

// reqRecord collects what the access log, the metrics and the ledger report
// about one request. Only the request's own goroutine touches it.
type reqRecord struct {
	uuid         uuid.UUID
	id, clientID string
	start        time.Time
	status       int
	outcome      string
	errCode      string
	errDetail    string // for the log only; never sent to the client

	// Set by authentication. A request without a tenant gets no ledger row.
	tenant     *tenant.Tenant
	dir        *tenant.Directory // the snapshot used for the whole request
	authReason string
	keyPrefix  string

	// Chat completions only.
	chat                           bool
	alias                          string        // as the client sent it, clipped
	model                          *tenant.Alias // once resolved
	backend, backendModel          string
	stream                         bool
	forwarded                      bool // the request reached the backend
	gotOutput                      bool // tokens reached the client
	ttft, upstreamTTFT             time.Duration
	promptEstimate                 int64
	reserved                       int64  // tokens reserved at admission (FR-TOK-02)
	admitted                       bool   // dispatched by the scheduler: Done is owed
	admissionID                    uint64 // the scheduler's ID, for Done
	queueWaitMs                    int64
	completionChars                int64
	promptTokens, completionTokens int64 // -1 until known
	usageFromBackend               bool
}

type recordKey struct{}

func recordOf(r *http.Request) *reqRecord { return r.Context().Value(recordKey{}).(*reqRecord) }

// observe gives each request an ID (UUIDv7, D-5), then logs it, updates the
// metrics and writes its ledger row when it ends.
func (h *Handler) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := uuid.Must(uuid.NewV7())
		rec := &reqRecord{
			uuid: id, id: id.String(),
			clientID: clip(r.Header.Get("X-Request-Id")),
			start:    time.Now(),
			status:   http.StatusOK, outcome: outcomeCompleted,
			promptTokens: -1, completionTokens: -1,
		}
		w.Header().Set(headerRequestID, rec.id)
		h.m.httpInflight.Inc()
		defer func() {
			h.m.httpInflight.Dec()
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

// authenticate resolves Authorization: Bearer <key> to a tenant (FR-EDG-04).
// A failure is a 401 with no ledger row: there is no tenant to bill (D-5).
func (h *Handler) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := recordOf(r)
		dir := h.dir()
		if dir == nil {
			rec.authReason = "not_ready"
			h.m.authFailures.WithLabelValues(rec.authReason).Inc()
			w.Header().Set("Retry-After", "1")
			writeError(w, rec, failure(http.StatusServiceUnavailable, "not_ready", "the gateway is starting; retry shortly"))
			return
		}
		key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		prefix, wellFormed := tenant.Prefix(key)
		switch {
		case !ok || key == "":
			rec.authReason = "missing"
		case !wellFormed:
			rec.authReason = "malformed"
		default:
			if t, found := dir.Authenticate(key); found {
				rec.tenant, rec.dir = t, dir
				next.ServeHTTP(w, r)
				return
			}
			rec.authReason, rec.keyPrefix = "invalid", prefix // unknown or revoked
		}
		h.m.authFailures.WithLabelValues(rec.authReason).Inc()
		w.Header().Set("WWW-Authenticate", `Bearer realm="flowgate"`)
		msg := "invalid API key"
		if rec.authReason == "missing" {
			msg = "missing API key: send Authorization: Bearer <key>"
		}
		writeError(w, rec, unauthorized(msg))
	})
}

func (h *Handler) finish(r *http.Request, rec *reqRecord) {
	total := time.Since(rec.start)
	if rec.chat && rec.tenant != nil {
		h.settleTokens(rec)
		if rec.admitted {
			// The ledger row's tokens, so the two always agree (INV-8).
			h.adm.Done(rec.admissionID, max(rec.promptTokens, 0)+max(rec.completionTokens, 0))
		}
	}
	attrs := []slog.Attr{
		slog.String("request_id", rec.id),
		slog.String("method", r.Method),
		slog.String("path", clip(r.URL.Path)),
		slog.Int("status", rec.status),
		slog.String("outcome", rec.outcome),
		slog.Float64("total_ms", ms(total)),
	}
	if rec.tenant != nil {
		attrs = append(attrs, slog.String("tenant", rec.tenant.Name))
	} else if rec.authReason != "" {
		attrs = append(attrs, slog.String("auth_failure", rec.authReason))
		if rec.keyPrefix != "" {
			attrs = append(attrs, slog.String("key_prefix", rec.keyPrefix))
		}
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
		if rec.reserved > 0 {
			attrs = append(attrs, slog.Int64("reserved_tokens", rec.reserved), slog.Int64("queue_ms", rec.queueWaitMs))
		}
		if rec.promptTokens >= 0 {
			attrs = append(attrs, slog.Int64("prompt_tokens", rec.promptTokens), slog.Int64("completion_tokens", rec.completionTokens),
				slog.Bool("usage_estimated", !rec.usageFromBackend))
		}
	}
	h.log.LogAttrs(context.Background(), slog.LevelInfo, "request", attrs...)

	if rec.tenant == nil {
		return
	}
	row := h.row(rec, total)
	if rec.chat {
		h.observeMetrics(rec, row, total)
	}
	h.ledger.Enqueue(row)
}

// settleTokens decides the tokens a request is recorded with:
//   - the backend's usage, when it sent some;
//   - otherwise, if output reached the client, an estimate from the prompt
//     and the streamed text (FR-EDG-09);
//   - otherwise 0 if the request reached the backend (nothing was
//     delivered), and unknown (NULL) if it never did.
func (h *Handler) settleTokens(rec *reqRecord) {
	switch {
	case rec.usageFromBackend:
		if rel, ok := tokens.RelativeError(rec.promptEstimate, rec.promptTokens); ok {
			h.m.estimateError.WithLabelValues(rec.model.Name).Observe(rel)
		}
	case rec.gotOutput:
		est := tokens.Estimator{CharsPerTokenMilli: rec.model.CharsPerTokenMilli}
		rec.promptTokens, rec.completionTokens = rec.promptEstimate, est.Chars(rec.completionChars)
	case rec.forwarded:
		rec.promptTokens, rec.completionTokens = 0, 0
	}
}

// row is the request's ledger row, with its cost at the price in effect when
// it arrived (FR-LED-03).
func (h *Handler) row(rec *reqRecord, total time.Duration) record.Row {
	row := record.Row{
		TenantID: rec.tenant.ID, RequestID: rec.uuid, ClientRequestID: rec.clientID,
		ModelAlias: rec.alias, Backend: rec.backend, BackendModel: rec.backendModel, Stream: rec.stream,
		StatusCode: rec.status, Outcome: rec.outcome, ErrorCode: rec.errCode,
		ArrivedAt: rec.start, QueueWaitMS: int(rec.queueWaitMs), TotalMS: int(total.Milliseconds()),
	}
	if rec.ttft > 0 {
		v := int(rec.ttft.Milliseconds())
		row.TTFTMS = &v
	}
	if rec.promptTokens < 0 {
		return row
	}
	row.PromptTokens, row.CompletionTokens = &rec.promptTokens, &rec.completionTokens
	row.UsageEstimated = !rec.usageFromBackend
	if price, ok := rec.model.PriceAt(rec.start); ok {
		cost, err := record.Cost(price, rec.promptTokens, rec.completionTokens)
		if err != nil {
			h.log.Error("cannot compute cost", "request_id", rec.id, "err", err)
		} else {
			row.CostPicoUSD = &cost
		}
	} else {
		h.m.unpriced.WithLabelValues(rec.model.Name).Inc()
	}
	return row
}

func (h *Handler) observeMetrics(rec *reqRecord, row record.Row, total time.Duration) {
	model := "unknown"
	if rec.model != nil {
		model = rec.model.Name
	}
	h.m.requests.WithLabelValues(rec.tenant.Name, model, rec.outcome).Inc()
	h.m.duration.WithLabelValues(model, rec.outcome).Observe(total.Seconds())
	if rec.ttft > 0 {
		h.m.ttft.WithLabelValues(model).Observe(rec.ttft.Seconds())
		h.m.upstreamTTFT.WithLabelValues(model).Observe(rec.upstreamTTFT.Seconds())
		h.m.overhead.Observe((rec.ttft - rec.upstreamTTFT).Seconds())
	}
	if row.PromptTokens != nil {
		h.m.tokens.WithLabelValues(rec.tenant.Name, model, "prompt").Add(float64(*row.PromptTokens))
		h.m.tokens.WithLabelValues(rec.tenant.Name, model, "completion").Add(float64(*row.CompletionTokens))
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// clip bounds client-supplied strings before they reach logs and the ledger.
func clip(s string) string {
	const limit = 128
	if len(s) > limit {
		s = s[:limit]
	}
	return strings.ToValidUTF8(s, "")
}
