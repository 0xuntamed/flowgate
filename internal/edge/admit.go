package edge

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/tidwall/gjson"

	"github.com/0xuntamed/flowgate/internal/admission"
	"github.com/0xuntamed/flowgate/internal/limiter"
	"github.com/0xuntamed/flowgate/internal/sched"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

// admit reserves the request's tokens and waits until the scheduler runs it
// (FR-TOK-02, FR-SCH-05). It reports false if the request was refused or the
// client left; a refusal's response is already written.
func (h *Handler) admit(w http.ResponseWriter, r *http.Request, rec *reqRecord, body []byte) bool {
	rec.reserved = reservation(rec.promptEstimate, rec.tenant.Quota, body)
	act, err := h.adm.Admit(r.Context(), admission.Request{Tenant: rec.tenant.ID, Tokens: rec.reserved})
	if err != nil {
		if r.Context().Err() != nil {
			rec.outcome = outcomeCancelled // left while queued: nothing reserved any more
			return false
		}
		w.Header().Set("Retry-After", "1")
		writeError(w, rec, capacity("shutting_down", "the gateway is shutting down; retry shortly"))
		return false
	}
	rec.queueWaitMs = act.QueueWaitMs
	w.Header().Set(headerQueueMs, strconv.FormatInt(act.QueueWaitMs, 10))
	if act.Kind == sched.Dispatch {
		rec.admitted, rec.admissionID, rec.backend = true, act.ID, h.up.Name
		return true
	}
	retry := limiter.RetryAfterSeconds(act.RetryAfterMs)
	if retry > 0 {
		w.Header().Set("Retry-After", strconv.FormatInt(retry, 10))
	}
	writeError(w, rec, refusal(act, rec.reserved, retry))
	return false
}

// maxReservation is above any bucket's capacity, so a huge max_tokens still
// gets request_exceeds_quota_capacity, and it keeps the sums far from
// overflowing.
const maxReservation = limiter.MaxBurstTokens + 1

// reservation is prompt_estimate + effective_max_tokens (FR-TOK-02). The
// effective max is the request's max_completion_tokens or max_tokens, or the
// tenant's default, capped at its max_tokens_limit. The body is not changed
// (FR-EDG-13, P3-Q3): a longer completion settles as debt (FR-TOK-03).
func reservation(promptEstimate int64, q tenant.QuotaPolicy, body []byte) int64 {
	var requested int64
	for _, field := range []string{"max_completion_tokens", "max_tokens"} {
		if v := gjson.GetBytes(body, field); v.Type == gjson.Number {
			requested = int64(min(max(v.Float(), 0), maxReservation)) // the backend rejects bad values
			break
		}
	}
	return min(promptEstimate+min(q.EffectiveMaxTokens(requested), maxReservation), maxReservation)
}

// refusal is the response to a Reject or Shed (plan table 4.7): 429 for the
// tenant's quota, 503 for capacity, never mixed (FR-QUO-07).
func refusal(a sched.Action, reserved, retryAfter int64) apiError {
	switch a.Code {
	case sched.CodeRateLimit:
		return quota(a.Code, fmt.Sprintf("the tenant's token rate limit cannot cover this request's %d tokens yet; retry after %d s",
			reserved, retryAfter))
	case sched.CodeDailyQuota:
		return quota(a.Code, "the tenant's daily token cap is reached; it resets at 00:00 UTC")
	case sched.CodeTooLarge:
		return quota(a.Code, fmt.Sprintf("this request reserves %d tokens (its prompt plus max_tokens), more than the tenant's "+
			"quota allows; lower max_tokens", reserved))
	case sched.CodeQueueTimeout:
		e := capacity(a.Code, fmt.Sprintf("the request waited %d ms in the queue and timed out; retry shortly", a.QueueWaitMs))
		e.outcome = outcomeShed
		return e
	case sched.CodeQueueFull:
		return capacity(a.Code, "the tenant's queue is full; retry shortly")
	default:
		return capacity(a.Code, "no backend can take the request; retry shortly")
	}
}
