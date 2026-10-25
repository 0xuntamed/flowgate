package edge

import (
	"encoding/json"
	"net/http"
)

// Outcomes are the final request states of spec 5.4 that the edge can reach
// so far.
const (
	outcomeCompleted        = "completed"
	outcomeCancelled        = "cancelled"
	outcomeFailed           = "failed"
	outcomeFailedMidstream  = "failed_midstream"
	outcomeRejectedAuth     = "rejected_auth"
	outcomeRejectedInvalid  = "rejected_invalid"
	outcomeRejectedQuota    = "rejected_quota"
	outcomeRejectedCapacity = "rejected_capacity"
	outcomeShed             = "shed"
)

// apiError is an error in the OpenAI format (FR-EDG-10), with the outcome it
// gives the request.
type apiError struct {
	status  int
	typ     string
	code    string
	message string
	outcome string
}

// invalid is the client's mistake: Rejected_Invalid.
func invalid(status int, code, message string) apiError {
	return apiError{status: status, typ: "invalid_request_error", code: code, message: message, outcome: outcomeRejectedInvalid}
}

// unauthorized is a missing or bad key: Rejected_Auth.
func unauthorized(message string) apiError {
	return apiError{status: http.StatusUnauthorized, typ: "invalid_request_error", code: "invalid_api_key", message: message,
		outcome: outcomeRejectedAuth}
}

// quota is the tenant's own quota: 429, Rejected_Quota (FR-QUO-02, 07). With
// this type, the OpenAI clients raise RateLimitError.
func quota(code, message string) apiError {
	return apiError{status: http.StatusTooManyRequests, typ: "rate_limit_error", code: code, message: message,
		outcome: outcomeRejectedQuota}
}

// capacity is system load, never the tenant's own quota: 503,
// Rejected_Capacity (FR-QUO-07).
func capacity(code, message string) apiError {
	return apiError{status: http.StatusServiceUnavailable, typ: "server_error", code: code, message: message,
		outcome: outcomeRejectedCapacity}
}

// failure is the backend's: Failed.
func failure(status int, code, message string) apiError {
	return apiError{status: status, typ: "server_error", code: code, message: message, outcome: outcomeFailed}
}

func (e apiError) body() []byte {
	b, _ := json.Marshal(map[string]any{"error": map[string]any{"message": e.message, "type": e.typ, "code": e.code}})
	return b
}

// event is e as an SSE event, for failures after the stream has started.
// The OpenAI clients raise an error when an event carries an error object.
func (e apiError) event() []byte {
	return append(append([]byte("data: "), e.body()...), "\n\n"...)
}

// writeError writes e as the response and records it.
func writeError(w http.ResponseWriter, rec *reqRecord, e apiError) {
	rec.status, rec.outcome, rec.errCode = e.status, e.outcome, e.code
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.status)
	_, _ = w.Write(e.body())
}
