// Package record is the usage ledger: one row per authenticated request
// (FR-LED-01), its cost, the batched writer and the usage export.
package record

import (
	"time"

	"github.com/google/uuid"
)

// Row is one request_record row. Empty strings and nil pointers are stored as
// NULL.
type Row struct {
	TenantID         uuid.UUID
	RequestID        uuid.UUID
	ClientRequestID  string
	ModelAlias       string
	Backend          string
	BackendModel     string
	Stream           bool
	StatusCode       int
	Outcome          string
	ErrorCode        string
	PromptTokens     *int64
	CompletionTokens *int64
	UsageEstimated   bool
	CostPicoUSD      *int64 // nil: no tokens, or no price for the alias
	ArrivedAt        time.Time
	QueueWaitMS      int
	TTFTMS           *int
	TotalMS          int
}
