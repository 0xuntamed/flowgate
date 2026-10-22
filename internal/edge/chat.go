package edge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// chatCompletions serves POST /v1/chat/completions (FR-EDG-01).
func (h *Handler) chatCompletions(w http.ResponseWriter, r *http.Request) {
	rec := recordOf(r)
	rec.chat = true

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.cfg.MaxBodyBytes))
	if err != nil {
		switch _, tooBig := errors.AsType[*http.MaxBytesError](err); {
		case tooBig:
			writeError(w, rec, invalid(http.StatusRequestEntityTooLarge, "request_too_large",
				fmt.Sprintf("the request body is larger than %d bytes", h.cfg.MaxBodyBytes)))
		case r.Context().Err() != nil:
			rec.outcome = outcomeCancelled
		default:
			writeError(w, rec, invalid(http.StatusBadRequest, "invalid_body", "cannot read the request body"))
		}
		return
	}

	// Read only what the gateway needs; the backend validates the rest.
	if !gjson.ValidBytes(body) || !gjson.ParseBytes(body).IsObject() {
		writeError(w, rec, invalid(http.StatusBadRequest, "invalid_json", "the request body is not a JSON object"))
		return
	}
	model := gjson.GetBytes(body, "model")
	if model.Type != gjson.String || model.Str == "" {
		writeError(w, rec, invalid(http.StatusBadRequest, "invalid_model", "model must be a non-empty string"))
		return
	}
	rec.alias = clip(model.Str)
	stream := gjson.GetBytes(body, "stream")
	if stream.Exists() && !stream.IsBool() {
		writeError(w, rec, invalid(http.StatusBadRequest, "invalid_stream", "stream must be true or false"))
		return
	}
	be, ok := h.backends.Resolve(model.Str)
	if !ok {
		writeError(w, rec, invalid(http.StatusNotFound, "model_not_found", fmt.Sprintf("the model %q does not exist", rec.alias)))
		return
	}
	rec.label, rec.backend, rec.backendModel, rec.stream = model.Str, be.Name, be.Model, stream.Bool()

	// Change only model and, for streams, stream_options.include_usage. Every
	// other byte reaches the backend as the client sent it (FR-EDG-13).
	out, err := sjson.SetBytes(body, "model", be.Model)
	clientUsage := gjson.GetBytes(body, "stream_options.include_usage").Bool()
	if err == nil && rec.stream {
		out, err = sjson.SetBytes(out, "stream_options.include_usage", true) // FR-EDG-08
	}
	if err != nil {
		writeError(w, rec, invalid(http.StatusBadRequest, "invalid_json", "cannot rewrite the request body"))
		return
	}

	if rec.stream {
		h.proxyStream(w, r, rec, be, out, clientUsage)
	} else {
		h.proxyJSON(w, r, rec, be, out)
	}
}

// proxyJSON forwards a non-stream request. The response is bounded, so it is
// read whole: that gives the usage, and lets errors still change the status.
func (h *Handler) proxyJSON(w http.ResponseWriter, r *http.Request, rec *record, be Backend, body []byte) {
	ctx, cancel := context.WithTimeout(r.Context(), h.cfg.UpstreamTimeout)
	defer cancel()

	resp, err := h.send(ctx, rec, be, body)
	if err != nil {
		h.upstreamFailed(w, r, rec, err, false)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		h.upstreamStatus(w, rec, resp)
		return
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, h.cfg.MaxResponseBytes+1))
	if err != nil {
		h.upstreamFailed(w, r, rec, err, false)
		return
	}
	if int64(len(data)) > h.cfg.MaxResponseBytes {
		rec.errDetail = "response too large"
		writeError(w, rec, failure(http.StatusBadGateway, "upstream_error", "the backend's response is larger than the limit"))
		return
	}
	readUsage(rec, gjson.GetBytes(data, "usage"))

	ct := resp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/json"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set(headerBackend, be.Name)
	w.Header().Set(headerQueueMs, "0") // no queue until the Phase 3 scheduler
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(data); err != nil && r.Context().Err() != nil {
		rec.outcome = outcomeCancelled
	}
}

// proxyStream forwards an SSE stream one event at a time, flushing each one
// at once (FR-EDG-06). The client's headers are sent with the first event, so
// until then a failure is still a plain error status (Failed); after it, the
// stream ends with an error event (Failed_Midstream).
func (h *Handler) proxyStream(w http.ResponseWriter, r *http.Request, rec *record, be Backend, body []byte, clientUsage bool) {
	ctx, cancel := context.WithTimeout(r.Context(), h.cfg.UpstreamTimeout)
	defer cancel()
	ctx, stall := context.WithCancelCause(ctx)
	defer stall(nil)
	timer := time.AfterFunc(h.cfg.StallTimeout, func() { stall(errStalled) })
	defer timer.Stop()
	stalled := func() bool { return errors.Is(context.Cause(ctx), errStalled) }

	sent := time.Now()
	resp, err := h.send(ctx, rec, be, body)
	if err != nil {
		h.upstreamFailed(w, r, rec, err, stalled())
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		h.upstreamStatus(w, rec, resp)
		return
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		rec.errDetail = "backend content type " + resp.Header.Get("Content-Type")
		writeError(w, rec, failure(http.StatusBadGateway, "upstream_error", "the backend did not stream"))
		return
	}
	timer.Reset(h.cfg.StallTimeout)

	rc := http.NewResponseController(w)
	events := newEventReader(resp.Body, h.cfg.MaxEventBytes)
	started := false
	for {
		ev, err := events.next()
		received := time.Now()
		if err != nil {
			switch {
			case r.Context().Err() != nil:
				rec.outcome = outcomeCancelled
			case !started:
				h.upstreamFailed(w, r, rec, err, stalled())
			default:
				h.interrupt(w, rc, rec, err, stalled())
			}
			return
		}
		timer.Reset(h.cfg.StallTimeout)
		if !ev.hasData && !started {
			continue // a keep-alive comment before the first event
		}
		if ev.hasData && !ev.done {
			if u := gjson.GetBytes(ev.data, "usage"); u.IsObject() {
				readUsage(rec, u)
				if !clientUsage && emptyChoices(ev.data) {
					continue // the client did not ask for usage
				}
			}
		}
		if !started {
			started = true
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-Accel-Buffering", "no")
			w.WriteHeader(http.StatusOK)
		}
		first := rec.ttft == 0 && ev.hasData && hasToken(ev.data)
		if first {
			rec.upstreamTTFT = received.Sub(sent)
		}
		_, werr := w.Write(ev.raw)
		if werr == nil {
			werr = rc.Flush()
		}
		if first {
			rec.ttft = time.Since(rec.start)
		}
		h.m.chunkForward.Observe(time.Since(received).Seconds())
		if werr != nil {
			rec.outcome, rec.errDetail = outcomeCancelled, werr.Error()
			return
		}
		if ev.done {
			// Read to the end of the backend's response, so its connection
			// goes back to the pool instead of being closed. The end follows
			// [DONE] at once; if it does not, stop waiting soon.
			timer.Reset(drainTimeout)
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, drainLimit))
			return
		}
	}
}

// After [DONE], the gateway reads at most drainLimit more bytes for at most
// drainTimeout, to reach the end of the backend's response.
const (
	drainTimeout = time.Second
	drainLimit   = 64 << 10
)

// interrupt ends a stream that already started with an error event and no
// [DONE].
func (h *Handler) interrupt(w http.ResponseWriter, rc *http.ResponseController, rec *record, err error, stalled bool) {
	e := failure(http.StatusBadGateway, "stream_interrupted", "the backend stopped in the middle of the stream")
	switch {
	case stalled:
		e = failure(http.StatusBadGateway, "upstream_timeout", fmt.Sprintf("the backend sent nothing for %s", h.cfg.StallTimeout))
	case errors.Is(err, errEventTooLarge):
		e.message = "the backend sent an event larger than the limit"
	}
	rec.outcome, rec.errCode, rec.errDetail = outcomeFailedMidstream, e.code, err.Error()
	_, _ = w.Write(e.event())
	_ = rc.Flush()
}

// hasToken reports whether a chunk carries generated output. The first such
// chunk marks the time to first token.
func hasToken(data []byte) bool {
	d := gjson.GetBytes(data, "choices.0.delta")
	return d.Get("content").Str != "" || d.Get("reasoning_content").Str != "" || d.Get("tool_calls").Exists()
}

func emptyChoices(data []byte) bool {
	c := gjson.GetBytes(data, "choices")
	return !c.Exists() || (c.IsArray() && len(c.Array()) == 0)
}

func readUsage(rec *record, u gjson.Result) {
	if u.IsObject() {
		rec.promptTokens, rec.completionTokens = u.Get("prompt_tokens").Int(), u.Get("completion_tokens").Int()
	}
}
