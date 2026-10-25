package tenant

import (
	"bytes"
	"slices"
	"sort"
	"time"

	"github.com/google/uuid"
)

// Priority classes (FR-SCH-03). The scheduler uses them from Phase 3.
const (
	PriorityHigh   = "high"
	PriorityNormal = "normal"
	PriorityLow    = "low"
)

// Tenant is a team or customer: the unit of quota and billing.
type Tenant struct {
	ID            uuid.UUID   `json:"id"`
	Name          string      `json:"name"`
	Weight        int         `json:"weight"`         // fair share, used from Phase 3
	PriorityClass string      `json:"priority_class"` // used from Phase 3
	AllowedModels []string    `json:"allowed_models"` // empty: every alias (FR-TEN-05)
	Quota         QuotaPolicy `json:"quota"`
	CreatedAt     time.Time   `json:"created_at"`
}

// Allows reports whether the tenant may use alias.
func (t *Tenant) Allows(alias string) bool {
	return len(t.AllowedModels) == 0 || slices.Contains(t.AllowedModels, alias)
}

// Alias maps the model name clients use to the backend's model.
type Alias struct {
	ID                 uuid.UUID `json:"id"`
	Name               string    `json:"name"`
	BackendModel       string    `json:"backend_model"`
	CharsPerTokenMilli int       `json:"chars_per_token_milli"` // the token estimator's k, × 1000
	CreatedAt          time.Time `json:"created_at"`
	prices             []Price   // by EffectiveFrom, ascending
}

// Price is a price entry, in integer pico-USD per token (MR-1, MR-2).
type Price struct {
	ID            uuid.UUID `json:"id"`
	Alias         string    `json:"model"`
	InputPicoUSD  int64     `json:"input_pico_usd_per_token"`
	OutputPicoUSD int64     `json:"output_pico_usd_per_token"`
	EffectiveFrom time.Time `json:"effective_from"`
	CreatedAt     time.Time `json:"created_at"`
}

// PriceAt returns the price in effect at t: the latest entry that took effect
// at or before t (MR-4).
func (a *Alias) PriceAt(t time.Time) (Price, bool) {
	i := sort.Search(len(a.prices), func(i int) bool { return a.prices[i].EffectiveFrom.After(t) })
	if i == 0 {
		return Price{}, false
	}
	return a.prices[i-1], true
}

// Key is an API key as stored: never the key itself (FR-TEN-03).
type Key struct {
	ID        uuid.UUID  `json:"id"`
	TenantID  uuid.UUID  `json:"tenant_id"`
	Prefix    string     `json:"prefix"`
	Name      string     `json:"name"`
	CreatedAt time.Time  `json:"created_at"`
	RevokedAt *time.Time `json:"revoked_at"`
	Hash      [32]byte   `json:"-"`
}

// Directory is an immutable snapshot of everything a request needs: keys,
// tenants, aliases and prices. The data plane reads it without locks; the
// loader replaces it as a whole.
type Directory struct {
	keys     map[[32]byte]*Tenant
	tenants  map[uuid.UUID]*Tenant
	aliases  map[string]*Alias
	names    []string // sorted
	LoadedAt time.Time
}

// NewDirectory builds a snapshot. Revoked keys and keys of unknown tenants are
// left out. The inputs are copied.
func NewDirectory(tenants []Tenant, keys []Key, aliases []Alias, prices []Price, loadedAt time.Time) *Directory {
	d := &Directory{
		keys:     make(map[[32]byte]*Tenant, len(keys)),
		tenants:  make(map[uuid.UUID]*Tenant, len(tenants)),
		aliases:  make(map[string]*Alias, len(aliases)),
		LoadedAt: loadedAt,
	}
	for _, t := range tenants {
		t.AllowedModels = slices.Clone(t.AllowedModels)
		d.tenants[t.ID] = &t
	}
	for _, k := range keys {
		if t, ok := d.tenants[k.TenantID]; ok && k.RevokedAt == nil {
			d.keys[k.Hash] = t
		}
	}
	for _, a := range aliases {
		a.prices = nil
		d.aliases[a.Name] = &a
		d.names = append(d.names, a.Name)
	}
	for _, p := range prices {
		if a, ok := d.aliases[p.Alias]; ok {
			a.prices = append(a.prices, p)
		}
	}
	for _, a := range d.aliases {
		slices.SortFunc(a.prices, func(x, y Price) int { return x.EffectiveFrom.Compare(y.EffectiveFrom) })
	}
	slices.Sort(d.names)
	return d
}

// Authenticate returns the tenant that owns key, if the key is active.
func (d *Directory) Authenticate(key string) (*Tenant, bool) {
	t, ok := d.keys[HashKey(key)]
	return t, ok
}

// Alias returns the alias called name.
func (d *Directory) Alias(name string) (*Alias, bool) {
	a, ok := d.aliases[name]
	return a, ok
}

// AllowedAliases returns the aliases t may use, sorted.
func (d *Directory) AllowedAliases(t *Tenant) []string {
	var out []string
	for _, n := range d.names {
		if t.Allows(n) {
			out = append(out, n)
		}
	}
	return out
}

// Tenants returns every tenant, sorted by ID.
func (d *Directory) Tenants() []*Tenant {
	out := make([]*Tenant, 0, len(d.tenants))
	for _, t := range d.tenants {
		out = append(out, t)
	}
	slices.SortFunc(out, func(a, b *Tenant) int { return bytes.Compare(a.ID[:], b.ID[:]) })
	return out
}

// Counts reports the snapshot's size, for logs.
func (d *Directory) Counts() (tenants, keys, aliases int) {
	return len(d.tenants), len(d.keys), len(d.aliases)
}
