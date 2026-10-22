package edge

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

var errStalled = errors.New("the backend sent nothing within the stall timeout")

// newClient returns the client for backend calls. There is no client-wide
// timeout: streams are long, and each request's context bounds it.
func newClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:        1024,
			MaxIdleConnsPerHost: 1024, // 0 would mean 2, not unlimited
			IdleConnTimeout:     90 * time.Second,
			TLSHandshakeTimeout: 5 * time.Second,
			DisableCompression:  true, // a gzipped stream could be buffered
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// send makes the backend request. Only the headers below reach the backend:
// never the client's Authorization, which is the tenant's Flowgate key.
func (h *Handler) send(ctx context.Context, rec *reqRecord, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.up.ChatURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if rec.stream {
		req.Header.Set("Accept", "text/event-stream")
	} else {
		req.Header.Set("Accept", "application/json")
	}
	req.Header.Set("User-Agent", "flowgate")
	req.Header.Set("X-Request-Id", rec.id)
	if h.up.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+h.up.APIKey)
	}
	rec.forwarded = true
	return h.client.Do(req)
}

// upstreamFailed handles a failure before anything was sent to the client.
func (h *Handler) upstreamFailed(w http.ResponseWriter, r *http.Request, rec *reqRecord, err error, stalled bool) {
	rec.errDetail = err.Error()
	switch {
	case r.Context().Err() != nil:
		rec.outcome = outcomeCancelled
	case stalled:
		writeError(w, rec, failure(http.StatusBadGateway, "upstream_timeout",
			fmt.Sprintf("the backend sent nothing for %s", h.cfg.StallTimeout)))
	default:
		writeError(w, rec, failure(http.StatusBadGateway, "upstream_error", "the backend failed before sending a response"))
	}
}

// upstreamStatus maps a backend error status (ADR-0004). A backend 429 is
// capacity, so it becomes 503: 429 is only for a tenant's own quota
// (FR-QUO-07).
func (h *Handler) upstreamStatus(w http.ResponseWriter, rec *reqRecord, resp *http.Response) {
	code := resp.StatusCode
	rec.errDetail = fmt.Sprintf("backend status %d", code)
	switch {
	case code == http.StatusTooManyRequests:
		if ra := resp.Header.Get("Retry-After"); ra != "" {
			w.Header().Set("Retry-After", ra)
		}
		writeError(w, rec, failure(http.StatusServiceUnavailable, "backend_overloaded", "the backend is overloaded; retry later"))
	case code == http.StatusUnauthorized || code == http.StatusForbidden:
		writeError(w, rec, failure(http.StatusBadGateway, "upstream_error", "the backend rejected the gateway's credentials"))
	case code >= 400 && code < 500:
		// The backend says the request itself is wrong: pass it through.
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		rec.status, rec.outcome = code, outcomeRejectedInvalid
		if ct := resp.Header.Get("Content-Type"); ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.WriteHeader(code)
		_, _ = w.Write(body)
	default:
		writeError(w, rec, failure(http.StatusBadGateway, "upstream_error", fmt.Sprintf("the backend answered %d", code)))
	}
}
