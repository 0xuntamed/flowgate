package record

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PG writes and reads the ledger in Postgres.
type PG struct{ Pool *pgxpool.Pool }

const insertSQL = `
INSERT INTO request_record (tenant_id, request_id, client_request_id, model_alias, backend, backend_model, stream,
	status_code, outcome, error_code, prompt_tokens, completion_tokens, usage_estimated, cost_pico_usd,
	arrived_at, queue_wait_ms, ttft_ms, total_ms)
SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::text[], $6::text[], $7::bool[],
	$8::int2[], $9::text[], $10::text[], $11::int8[], $12::int8[], $13::bool[], $14::int8[],
	$15::timestamptz[], $16::int4[], $17::int4[], $18::int4[])
ON CONFLICT (tenant_id, request_id) DO NOTHING`

// Insert writes rows in one statement. A row that is already there is left
// as it is, so retries are safe (FR-LED-02).
func (p PG) Insert(ctx context.Context, rows []Row) error {
	n := len(rows)
	var (
		tenants, requests                   = make([]uuid.UUID, n), make([]uuid.UUID, n)
		clients, backends, models, errCodes = make([]*string, n), make([]*string, n), make([]*string, n), make([]*string, n)
		aliases, outcomes                   = make([]string, n), make([]string, n)
		streams, estimated                  = make([]bool, n), make([]bool, n)
		statuses                            = make([]int16, n)
		prompts, completions, costs         = make([]*int64, n), make([]*int64, n), make([]*int64, n)
		arrived                             = make([]time.Time, n)
		queue, totals                       = make([]int32, n), make([]int32, n)
		ttfts                               = make([]*int32, n)
	)
	for i, r := range rows {
		tenants[i], requests[i] = r.TenantID, r.RequestID
		clients[i], backends[i], models[i], errCodes[i] = null(r.ClientRequestID), null(r.Backend), null(r.BackendModel), null(r.ErrorCode)
		aliases[i], outcomes[i] = r.ModelAlias, r.Outcome
		streams[i], estimated[i] = r.Stream, r.UsageEstimated
		statuses[i] = int16(r.StatusCode)
		prompts[i], completions[i], costs[i] = r.PromptTokens, r.CompletionTokens, r.CostPicoUSD
		arrived[i] = r.ArrivedAt
		queue[i], totals[i] = int32(r.QueueWaitMS), int32(r.TotalMS)
		if r.TTFTMS != nil {
			v := int32(*r.TTFTMS)
			ttfts[i] = &v
		}
	}
	_, err := p.Pool.Exec(ctx, insertSQL, tenants, requests, clients, aliases, backends, models, streams,
		statuses, outcomes, errCodes, prompts, completions, estimated, costs, arrived, queue, ttfts, totals)
	return err
}

func null(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

// UsageQuery selects and groups ledger rows for the usage export (FR-LED-07).
type UsageQuery struct {
	From, To time.Time  // arrived_at in [From, To)
	GroupBy  []string   // any of tenant, model, hour
	TenantID *uuid.UUID // only this tenant, if set
}

// GroupKeys are the valid UsageQuery.GroupBy values, in output order.
var GroupKeys = []string{"tenant", "model", "hour"}

// UsageRow is one group of the usage export. Costs are decimal strings: sums
// are computed in Postgres numeric and can exceed what a JSON number holds
// exactly (MR-5).
type UsageRow struct {
	TenantID          *uuid.UUID `json:"tenant_id,omitempty"`
	Tenant            string     `json:"tenant,omitempty"`
	Model             string     `json:"model,omitempty"`
	Hour              *time.Time `json:"hour,omitempty"`
	Requests          int64      `json:"requests"`
	PromptTokens      int64      `json:"prompt_tokens"`
	CompletionTokens  int64      `json:"completion_tokens"`
	EstimatedRequests int64      `json:"usage_estimated_requests"`
	UnpricedRequests  int64      `json:"unpriced_requests"` // had tokens but no price
	CostPicoUSD       string     `json:"cost_pico_usd"`
	CostUSD           string     `json:"cost_usd"`
}

// Usage sums tokens and cost over q, grouped by q.GroupBy (FR-LED-06).
func (p PG) Usage(ctx context.Context, q UsageQuery) ([]UsageRow, error) {
	want := map[string]bool{}
	for _, g := range q.GroupBy {
		want[g] = true
	}
	var cols []string
	for _, g := range GroupKeys {
		switch {
		case !want[g]:
		case g == "tenant":
			cols = append(cols, "r.tenant_id", "t.name")
		case g == "model":
			cols = append(cols, "r.model_alias")
		case g == "hour":
			cols = append(cols, "date_trunc('hour', r.arrived_at)")
		}
	}
	sel, group := "", ""
	if len(cols) > 0 {
		sel = strings.Join(cols, ", ") + ", "
		group = "GROUP BY " + strings.Join(cols, ", ") + " ORDER BY " + strings.Join(cols, ", ")
	}
	sql := fmt.Sprintf(`
		SELECT %s count(*), COALESCE(sum(r.prompt_tokens), 0)::int8, COALESCE(sum(r.completion_tokens), 0)::int8,
			count(*) FILTER (WHERE r.usage_estimated),
			count(*) FILTER (WHERE r.cost_pico_usd IS NULL AND r.prompt_tokens IS NOT NULL),
			COALESCE(sum(r.cost_pico_usd), 0)::text,
			(COALESCE(sum(r.cost_pico_usd), 0) / 1000000000000)::numeric(38, 12)::text
		FROM request_record r JOIN tenant t ON t.id = r.tenant_id
		WHERE r.arrived_at >= $1 AND r.arrived_at < $2 AND ($3::uuid IS NULL OR r.tenant_id = $3)
		%s`, sel, group)

	rows, err := p.Pool.Query(ctx, sql, q.From, q.To, q.TenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (UsageRow, error) {
		var u UsageRow
		var dest []any
		if want["tenant"] {
			u.TenantID = new(uuid.UUID)
			dest = append(dest, u.TenantID, &u.Tenant)
		}
		if want["model"] {
			dest = append(dest, &u.Model)
		}
		if want["hour"] {
			u.Hour = new(time.Time)
			dest = append(dest, u.Hour)
		}
		dest = append(dest, &u.Requests, &u.PromptTokens, &u.CompletionTokens, &u.EstimatedRequests, &u.UnpricedRequests,
			&u.CostPicoUSD, &u.CostUSD)
		err := r.Scan(dest...)
		return u, err
	})
}

// UsedSince returns each tenant's tokens (prompt plus completion) in rows
// that arrived at or after since. The admission loop seeds the daily cap
// with it at startup (FR-QUO-04).
func (p PG) UsedSince(ctx context.Context, since time.Time) (map[uuid.UUID]int64, error) {
	rows, err := p.Pool.Query(ctx, `
		SELECT tenant_id, (COALESCE(sum(prompt_tokens), 0) + COALESCE(sum(completion_tokens), 0))::int8
		FROM request_record WHERE arrived_at >= $1 GROUP BY tenant_id`, since)
	if err != nil {
		return nil, err
	}
	used := map[uuid.UUID]int64{}
	var id uuid.UUID
	var n int64
	_, err = pgx.ForEachRow(rows, []any{&id, &n}, func() error {
		used[id] = n
		return nil
	})
	return used, err
}
