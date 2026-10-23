package tenant

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Errors the admin API maps to HTTP statuses.
var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("already exists")
)

// InvalidError is a request the store refuses.
type InvalidError struct{ Msg string }

func (e InvalidError) Error() string { return e.Msg }

func invalid(format string, args ...any) error {
	return InvalidError{Msg: fmt.Sprintf(format, args...)}
}

// Store reads and writes tenants, keys, aliases and prices in Postgres.
type Store struct{ pool *pgxpool.Pool }

// NewStore returns a store on pool.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Load reads a whole directory snapshot.
func (s *Store) Load(ctx context.Context) (*Directory, error) {
	tenants, err := s.ListTenants(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id, tenant_id, prefix, name, created_at, key_hash FROM api_key WHERE revoked_at IS NULL`)
	if err != nil {
		return nil, err
	}
	keys, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Key, error) {
		var k Key
		var hash []byte
		err := r.Scan(&k.ID, &k.TenantID, &k.Prefix, &k.Name, &k.CreatedAt, &hash)
		copy(k.Hash[:], hash)
		return k, err
	})
	if err != nil {
		return nil, err
	}
	aliases, err := s.ListAliases(ctx)
	if err != nil {
		return nil, err
	}
	prices, err := s.ListPrices(ctx, "")
	if err != nil {
		return nil, err
	}
	return NewDirectory(tenants, keys, aliases, prices, time.Now()), nil
}

var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,63}$`)

// TenantSpec is what the admin API may set on a tenant. Nil fields keep their
// value on update and take the default on create.
type TenantSpec struct {
	Name          string    `json:"name"`
	Weight        *int      `json:"weight"`
	PriorityClass *string   `json:"priority_class"`
	AllowedModels *[]string `json:"allowed_models"`
}

func (s *Store) validate(ctx context.Context, spec TenantSpec) error {
	if spec.Weight != nil && *spec.Weight < 1 {
		return invalid("weight must be at least 1")
	}
	if p := spec.PriorityClass; p != nil && !slices.Contains([]string{PriorityHigh, PriorityNormal, PriorityLow}, *p) {
		return invalid("priority_class must be high, normal or low")
	}
	if spec.AllowedModels != nil {
		for _, m := range *spec.AllowedModels {
			var exists bool
			if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM model_alias WHERE name = $1)`, m).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return invalid("allowed_models: no model alias %q", m)
			}
		}
	}
	return nil
}

// CreateTenant adds a tenant.
func (s *Store) CreateTenant(ctx context.Context, spec TenantSpec) (Tenant, error) {
	if !namePattern.MatchString(spec.Name) {
		return Tenant{}, invalid("name must be 1 to 64 characters of a-z, 0-9, '.', '_' or '-', starting with a letter or digit")
	}
	if err := s.validate(ctx, spec); err != nil {
		return Tenant{}, err
	}
	id := uuid.Must(uuid.NewV7())
	weight, class, allowed := 1, PriorityNormal, []string{}
	if spec.Weight != nil {
		weight = *spec.Weight
	}
	if spec.PriorityClass != nil {
		class = *spec.PriorityClass
	}
	if spec.AllowedModels != nil {
		allowed = *spec.AllowedModels
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO tenant (id, name, weight, priority_class, allowed_models) VALUES ($1, $2, $3, $4, $5)`,
			id, spec.Name, weight, class, allowed); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO quota_policy (tenant_id) VALUES ($1)`, id) // the defaults
		return err
	})
	if err != nil {
		return Tenant{}, mapErr(err)
	}
	return s.GetTenant(ctx, id)
}

// UpdateTenant changes the fields set in spec. The name cannot change.
func (s *Store) UpdateTenant(ctx context.Context, id uuid.UUID, spec TenantSpec) (Tenant, error) {
	if spec.Name != "" {
		return Tenant{}, invalid("name cannot change")
	}
	if err := s.validate(ctx, spec); err != nil {
		return Tenant{}, err
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE tenant SET
			weight = COALESCE($2, weight),
			priority_class = COALESCE($3, priority_class),
			allowed_models = COALESCE($4, allowed_models)
		WHERE id = $1`,
		id, spec.Weight, spec.PriorityClass, spec.AllowedModels)
	if err != nil {
		return Tenant{}, err
	}
	if tag.RowsAffected() == 0 {
		return Tenant{}, ErrNotFound
	}
	return s.GetTenant(ctx, id)
}

// SetQuota replaces a tenant's quota policy; nil limits are unlimited.
// Requests already admitted keep the policy they were admitted under
// (FR-QUO-05).
func (s *Store) SetQuota(ctx context.Context, id uuid.UUID, q QuotaPolicy) (Tenant, error) {
	if err := q.Validate(); err != nil {
		return Tenant{}, invalid("%s", strings.ReplaceAll(err.Error(), "\n", "; "))
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE quota_policy SET tokens_per_minute = $2, burst_tokens = $3, daily_token_cap = $4, max_concurrent = $5,
			max_queue_depth = $6, queue_timeout_ms = $7, default_max_tokens = $8, max_tokens_limit = $9, updated_at = now()
		WHERE tenant_id = $1`,
		id, q.TokensPerMinute, q.BurstTokens, q.DailyTokenCap, q.MaxConcurrent, q.MaxQueueDepth, q.QueueTimeoutMS,
		q.DefaultMaxTokens, q.MaxTokensLimit)
	if err != nil {
		return Tenant{}, err
	}
	if tag.RowsAffected() == 0 {
		return Tenant{}, ErrNotFound
	}
	return s.GetTenant(ctx, id)
}

const tenantSelect = `
	SELECT t.id, t.name, t.weight, t.priority_class, t.allowed_models, t.created_at,
		q.tokens_per_minute, q.burst_tokens, q.daily_token_cap, q.max_concurrent, q.max_queue_depth,
		q.queue_timeout_ms, q.default_max_tokens, q.max_tokens_limit
	FROM tenant t JOIN quota_policy q ON q.tenant_id = t.id`

func scanTenant(r pgx.CollectableRow) (Tenant, error) {
	var t Tenant
	dest := append([]any{&t.ID, &t.Name, &t.Weight, &t.PriorityClass, &t.AllowedModels, &t.CreatedAt}, t.Quota.scan()...)
	err := r.Scan(dest...)
	return t, err
}

// GetTenant returns one tenant with its quota policy.
func (s *Store) GetTenant(ctx context.Context, id uuid.UUID) (Tenant, error) {
	rows, err := s.pool.Query(ctx, tenantSelect+` WHERE t.id = $1`, id)
	if err != nil {
		return Tenant{}, err
	}
	t, err := pgx.CollectExactlyOneRow(rows, scanTenant)
	return t, mapErr(err)
}

// ListTenants returns every tenant with its quota policy, by name.
func (s *Store) ListTenants(ctx context.Context) ([]Tenant, error) {
	rows, err := s.pool.Query(ctx, tenantSelect+` ORDER BY t.name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanTenant)
}

// CreateKey adds a key for a tenant and returns it. This is the only time the
// key exists outside the client: only its hash is stored (FR-TEN-03).
func (s *Store) CreateKey(ctx context.Context, tenantID uuid.UUID, name string) (Key, string, error) {
	if len(name) > 128 {
		return Key{}, "", invalid("name must be at most 128 characters")
	}
	plain, prefix, hash := NewKey()
	k := Key{ID: uuid.Must(uuid.NewV7()), TenantID: tenantID, Prefix: prefix, Name: name, Hash: hash}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO api_key (id, tenant_id, key_hash, prefix, name) VALUES ($1, $2, $3, $4, $5) RETURNING created_at`,
		k.ID, k.TenantID, hash[:], k.Prefix, k.Name).Scan(&k.CreatedAt)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == "23503" { // foreign_key_violation
		return Key{}, "", ErrNotFound
	}
	if err != nil {
		return Key{}, "", mapErr(err)
	}
	return k, plain, nil
}

// ListKeys returns a tenant's keys, revoked ones included, oldest first.
func (s *Store) ListKeys(ctx context.Context, tenantID uuid.UUID) ([]Key, error) {
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tenant WHERE id = $1)`, tenantID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrNotFound
	}
	rows, err := s.pool.Query(ctx,
		`SELECT id, tenant_id, prefix, name, created_at, revoked_at FROM api_key WHERE tenant_id = $1 ORDER BY created_at, id`, tenantID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanKey)
}

// RevokeKey revokes a key. Revoking twice keeps the first time.
func (s *Store) RevokeKey(ctx context.Context, id uuid.UUID) (Key, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE api_key SET revoked_at = COALESCE(revoked_at, now()) WHERE id = $1
		RETURNING id, tenant_id, prefix, name, created_at, revoked_at`, id)
	if err != nil {
		return Key{}, err
	}
	k, err := pgx.CollectExactlyOneRow(rows, scanKey)
	return k, mapErr(err)
}

func scanKey(r pgx.CollectableRow) (Key, error) {
	var k Key
	err := r.Scan(&k.ID, &k.TenantID, &k.Prefix, &k.Name, &k.CreatedAt, &k.RevokedAt)
	return k, err
}

// AliasSpec is what the admin API may set on a new alias.
type AliasSpec struct {
	Name               string `json:"name"`
	BackendModel       string `json:"backend_model"`
	CharsPerTokenMilli int    `json:"chars_per_token_milli"` // 0: the default, 4000
}

// CreateAlias adds a model alias.
func (s *Store) CreateAlias(ctx context.Context, spec AliasSpec) (Alias, error) {
	if !namePattern.MatchString(spec.Name) {
		return Alias{}, invalid("name must be 1 to 64 characters of a-z, 0-9, '.', '_' or '-', starting with a letter or digit")
	}
	if spec.BackendModel == "" || len(spec.BackendModel) > 256 {
		return Alias{}, invalid("backend_model must be 1 to 256 characters")
	}
	if spec.CharsPerTokenMilli == 0 {
		spec.CharsPerTokenMilli = 4000
	}
	if spec.CharsPerTokenMilli < 100 || spec.CharsPerTokenMilli > 100_000 {
		return Alias{}, invalid("chars_per_token_milli must be 100 to 100000")
	}
	a := Alias{ID: uuid.Must(uuid.NewV7()), Name: spec.Name, BackendModel: spec.BackendModel, CharsPerTokenMilli: spec.CharsPerTokenMilli}
	err := s.pool.QueryRow(ctx,
		`INSERT INTO model_alias (id, name, backend_model, chars_per_token_milli) VALUES ($1, $2, $3, $4) RETURNING created_at`,
		a.ID, a.Name, a.BackendModel, a.CharsPerTokenMilli).Scan(&a.CreatedAt)
	return a, mapErr(err)
}

// ListAliases returns every alias, by name.
func (s *Store) ListAliases(ctx context.Context) ([]Alias, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, name, backend_model, chars_per_token_milli, created_at FROM model_alias ORDER BY name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Alias, error) {
		var a Alias
		err := r.Scan(&a.ID, &a.Name, &a.BackendModel, &a.CharsPerTokenMilli, &a.CreatedAt)
		return a, err
	})
}

// PriceSpec is a new price entry. A zero EffectiveFrom means now.
type PriceSpec struct {
	Alias         string    `json:"model"`
	InputPicoUSD  *int64    `json:"input_pico_usd_per_token"`
	OutputPicoUSD *int64    `json:"output_pico_usd_per_token"`
	EffectiveFrom time.Time `json:"effective_from"`
}

// AddPrice appends a price entry. Entries are never changed (MR-4).
func (s *Store) AddPrice(ctx context.Context, spec PriceSpec) (Price, error) {
	if spec.InputPicoUSD == nil || spec.OutputPicoUSD == nil || *spec.InputPicoUSD < 0 || *spec.OutputPicoUSD < 0 {
		return Price{}, invalid("input_pico_usd_per_token and output_pico_usd_per_token are required and must not be negative")
	}
	p := Price{ID: uuid.Must(uuid.NewV7()), Alias: spec.Alias, InputPicoUSD: *spec.InputPicoUSD, OutputPicoUSD: *spec.OutputPicoUSD,
		EffectiveFrom: spec.EffectiveFrom}
	if p.EffectiveFrom.IsZero() {
		p.EffectiveFrom = time.Now()
	}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO price_entry (id, model_alias_id, input_pico_usd_per_token, output_pico_usd_per_token, effective_from)
		SELECT $1, id, $3, $4, $5 FROM model_alias WHERE name = $2
		RETURNING effective_from, created_at`,
		p.ID, p.Alias, p.InputPicoUSD, p.OutputPicoUSD, p.EffectiveFrom).Scan(&p.EffectiveFrom, &p.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Price{}, invalid("no model alias %q", spec.Alias)
	}
	return p, mapErr(err)
}

// ListPrices returns price entries, for one alias or all if alias is "".
func (s *Store) ListPrices(ctx context.Context, alias string) ([]Price, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT p.id, a.name, p.input_pico_usd_per_token, p.output_pico_usd_per_token, p.effective_from, p.created_at
		FROM price_entry p JOIN model_alias a ON a.id = p.model_alias_id
		WHERE $1 = '' OR a.name = $1
		ORDER BY a.name, p.effective_from`, alias)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Price, error) {
		var p Price
		err := r.Scan(&p.ID, &p.Alias, &p.InputPicoUSD, &p.OutputPicoUSD, &p.EffectiveFrom, &p.CreatedAt)
		return p, err
	})
}

func mapErr(err error) error {
	switch pgErr, ok := errors.AsType[*pgconn.PgError](err); {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrNotFound
	case ok && pgErr.Code == "23505": // unique_violation
		return ErrConflict
	}
	return err
}
