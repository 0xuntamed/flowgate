package record

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/0xuntamed/flowgate/internal/platform/dbtest"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

func p64(v int64) *int64 { return &v }

// T2-09 and T2-13: idempotent inserts and the usage export, on Postgres.
func TestPG(t *testing.T) {
	pool, _ := dbtest.Pool(t)
	store := tenant.NewStore(pool)
	a, err := store.CreateTenant(t.Context(), tenant.TenantSpec{Name: "team-a"})
	require.NoError(t, err)
	b, err := store.CreateTenant(t.Context(), tenant.TenantSpec{Name: "team-b"})
	require.NoError(t, err)
	pg := PG{Pool: pool}

	h := time.Date(2026, 10, 22, 10, 0, 0, 0, time.UTC)
	ttft := 42
	rows := []Row{
		{TenantID: a.ID, RequestID: uuid.Must(uuid.NewV7()), ModelAlias: "chat-large", Backend: "mock-a:9000", BackendModel: "model-v1",
			Stream: true, StatusCode: 200, Outcome: "completed", PromptTokens: p64(10), CompletionTokens: p64(20),
			CostPicoUSD: p64(1_000_000_000_001), ArrivedAt: h.Add(5 * time.Minute), TTFTMS: &ttft, TotalMS: 900},
		{TenantID: a.ID, RequestID: uuid.Must(uuid.NewV7()), ModelAlias: "chat-small", Stream: false, StatusCode: 200,
			Outcome: "completed", PromptTokens: p64(1), CompletionTokens: p64(2), UsageEstimated: true,
			ArrivedAt: h.Add(70 * time.Minute), TotalMS: 10}, // no price
		{TenantID: a.ID, RequestID: uuid.Must(uuid.NewV7()), ClientRequestID: "c-1", ModelAlias: "chat-huge", StatusCode: 404,
			Outcome: "rejected_invalid", ErrorCode: "model_not_found", ArrivedAt: h.Add(6 * time.Minute), TotalMS: 1},
		{TenantID: b.ID, RequestID: uuid.Must(uuid.NewV7()), ModelAlias: "chat-large", Stream: true, StatusCode: 200,
			Outcome: "completed", PromptTokens: p64(100), CompletionTokens: p64(200), CostPicoUSD: p64(7),
			ArrivedAt: h.Add(10 * time.Minute), TotalMS: 500},
	}
	require.NoError(t, pg.Insert(t.Context(), rows))
	require.NoError(t, pg.Insert(t.Context(), rows), "writing the same batch again changes nothing")
	var n int
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM request_record`).Scan(&n))
	assert.Equal(t, 4, n)

	var client, errCode *string
	var prompt *int
	require.NoError(t, pool.QueryRow(t.Context(),
		`SELECT client_request_id, error_code, prompt_tokens FROM request_record WHERE request_id = $1`, rows[2].RequestID).
		Scan(&client, &errCode, &prompt))
	assert.Equal(t, "c-1", *client)
	assert.Equal(t, "model_not_found", *errCode)
	assert.Nil(t, prompt, "a rejected request has no tokens: NULL, not 0")

	day := UsageQuery{From: h, To: h.Add(24 * time.Hour)}

	total, err := pg.Usage(t.Context(), day)
	require.NoError(t, err)
	require.Len(t, total, 1)
	assert.Equal(t, int64(4), total[0].Requests)
	assert.Equal(t, int64(111), total[0].PromptTokens)
	assert.Equal(t, "1000000000008", total[0].CostPicoUSD, "summed in numeric")
	assert.Equal(t, "1.000000000008", total[0].CostUSD)
	assert.Equal(t, int64(1), total[0].UnpricedRequests, "had tokens but no price")
	assert.Equal(t, int64(1), total[0].EstimatedRequests)

	byTenant, err := pg.Usage(t.Context(), UsageQuery{From: day.From, To: day.To, GroupBy: []string{"tenant"}})
	require.NoError(t, err)
	require.Len(t, byTenant, 2)
	assert.Equal(t, "team-a", byTenant[0].Tenant)
	assert.Equal(t, int64(3), byTenant[0].Requests)
	assert.Equal(t, "team-b", byTenant[1].Tenant)

	q := UsageQuery{From: day.From, To: day.To, GroupBy: []string{"hour", "model"}, TenantID: &a.ID}
	grouped, err := pg.Usage(t.Context(), q)
	require.NoError(t, err)
	require.Len(t, grouped, 3, "team-a only: chat-huge and chat-large at 10:00, chat-small at 11:00")
	assert.Equal(t, "chat-huge", grouped[0].Model)
	assert.True(t, h.Equal(*grouped[0].Hour))
	assert.Equal(t, "chat-small", grouped[2].Model)
	assert.True(t, h.Add(time.Hour).Equal(*grouped[2].Hour))
	assert.Empty(t, grouped[0].Tenant, "not grouped by tenant")

	none, err := pg.Usage(t.Context(), UsageQuery{From: h.Add(-time.Hour), To: h})
	require.NoError(t, err)
	assert.Equal(t, int64(0), none[0].Requests, "To is exclusive and From inclusive")
	assert.Equal(t, "0", none[0].CostPicoUSD)
}

// FR-QUO-04: today's usage per tenant, for the daily cap at startup.
func TestUsedSince(t *testing.T) {
	pool, _ := dbtest.Pool(t)
	store := tenant.NewStore(pool)
	a, err := store.CreateTenant(t.Context(), tenant.TenantSpec{Name: "team-a"})
	require.NoError(t, err)
	b, err := store.CreateTenant(t.Context(), tenant.TenantSpec{Name: "team-b"})
	require.NoError(t, err)
	pg := PG{Pool: pool}

	midnight := time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC)
	row := func(id uuid.UUID, at time.Time, prompt, completion *int64) Row {
		return Row{TenantID: id, RequestID: uuid.Must(uuid.NewV7()), ModelAlias: "chat-large", StatusCode: 200, Outcome: "completed",
			PromptTokens: prompt, CompletionTokens: completion, ArrivedAt: at}
	}
	require.NoError(t, pg.Insert(t.Context(), []Row{
		row(a.ID, midnight.Add(-time.Second), p64(1000), p64(1000)), // yesterday
		row(a.ID, midnight, p64(10), p64(20)),
		row(a.ID, midnight.Add(time.Hour), p64(1), p64(2)),
		row(a.ID, midnight.Add(2*time.Hour), nil, nil), // rejected: no tokens
		row(b.ID, midnight.Add(-time.Hour), p64(5), p64(5)),
	}))
	used, err := pg.UsedSince(t.Context(), midnight)
	require.NoError(t, err)
	assert.Equal(t, map[uuid.UUID]int64{a.ID: 33}, used, "team-b used nothing today")
}
