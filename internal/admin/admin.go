// Package admin is the admin API: tenants, API keys, model aliases, prices
// and the usage export (FR-LED-07). It is protected by a separate admin key;
// tenant keys never work here (FR-CFG-05).
//
// Writes go straight to Postgres. Phase 4 moves tenants, aliases and prices
// into versioned config snapshots; keys stay outside them.
package admin

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/0xuntamed/flowgate/internal/platform/httpserver"
	"github.com/0xuntamed/flowgate/internal/record"
	"github.com/0xuntamed/flowgate/internal/tenant"
)

// Usage reads the ledger for the usage export.
type Usage interface {
	Usage(ctx context.Context, q record.UsageQuery) ([]record.UsageRow, error)
}

// API serves /admin/v1.
type API struct {
	store   *tenant.Store
	usage   Usage
	reload  func(context.Context) error
	keyHash [32]byte
	log     *slog.Logger
}

// New returns the admin API. reload makes a write visible to this instance's
// data plane at once; other instances see it within their reload interval.
func New(store *tenant.Store, usage Usage, reload func(context.Context) error, keyHash [32]byte, log *slog.Logger) *API {
	return &API{store: store, usage: usage, reload: reload, keyHash: keyHash, log: log}
}

// ParseKeyHash decodes the hex SHA-256 of the admin key
// (FLOWGATE_ADMIN_KEY_SHA256).
func ParseKeyHash(s string) ([32]byte, error) {
	var h [32]byte
	b, err := hex.DecodeString(strings.TrimSpace(s))
	if err != nil || len(b) != len(h) {
		return h, errors.New("admin key hash must be 64 hex characters (the SHA-256 of the admin key)")
	}
	copy(h[:], b)
	return h, nil
}

// KeyHash is the hex SHA-256 of an admin key, as FLOWGATE_ADMIN_KEY_SHA256
// expects.
func KeyHash(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}

// Mount adds the /admin/v1 routes to r.
func (a *API) Mount(r chi.Router) {
	r.Route("/admin/v1", func(r chi.Router) {
		r.Use(a.observe)
		r.Post("/tenants", a.createTenant)
		r.Get("/tenants", a.listTenants)
		r.Patch("/tenants/{id}", a.updateTenant)
		r.Get("/tenants/{id}/quota", a.getQuota)
		r.Put("/tenants/{id}/quota", a.setQuota)
		r.Post("/tenants/{id}/keys", a.createKey)
		r.Get("/tenants/{id}/keys", a.listKeys)
		r.Post("/keys/{id}/revoke", a.revokeKey)
		r.Post("/model-aliases", a.createAlias)
		r.Get("/model-aliases", a.listAliases)
		r.Post("/prices", a.addPrice)
		r.Get("/prices", a.listPrices)
		r.Get("/usage", a.usageExport)
		r.NotFound(func(w http.ResponseWriter, r *http.Request) {
			writeError(w, http.StatusNotFound, "not_found", "no admin route for "+r.URL.Path)
		})
		r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", r.Method+" is not allowed on "+r.URL.Path)
		})
	})
}

// observe checks the admin key in constant time and logs each request.
func (a *API) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		key, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		got := sha256.Sum256([]byte(key))
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		if key == "" || subtle.ConstantTimeCompare(got[:], a.keyHash[:]) != 1 {
			writeError(sw, http.StatusUnauthorized, "invalid_admin_key", "this API needs the admin key")
		} else {
			next.ServeHTTP(sw, r)
		}
		a.log.Info("admin request", "method", r.Method, "path", r.URL.Path, "status", sw.status,
			"total_ms", float64(time.Since(start).Microseconds())/1000)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (a *API) createTenant(w http.ResponseWriter, r *http.Request) {
	var spec tenant.TenantSpec
	if !decode(w, r, &spec) {
		return
	}
	t, err := a.store.CreateTenant(r.Context(), spec)
	a.respond(w, r, http.StatusCreated, t, err, true)
}

func (a *API) listTenants(w http.ResponseWriter, r *http.Request) {
	ts, err := a.store.ListTenants(r.Context())
	a.respond(w, r, http.StatusOK, list(ts), err, false)
}

func (a *API) updateTenant(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	var spec tenant.TenantSpec
	if !ok || !decode(w, r, &spec) {
		return
	}
	t, err := a.store.UpdateTenant(r.Context(), id, spec)
	a.respond(w, r, http.StatusOK, t, err, true)
}

func (a *API) getQuota(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	t, err := a.store.GetTenant(r.Context(), id)
	a.respond(w, r, http.StatusOK, t.Quota, err, false)
}

// setQuota replaces a tenant's quota policy. Fields left out take the
// defaults; null limits are unlimited (FR-QUO-09). It applies to requests
// admitted after the next directory reload (FR-QUO-05).
func (a *API) setQuota(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	q := tenant.DefaultQuota()
	if !ok || !decode(w, r, &q) {
		return
	}
	t, err := a.store.SetQuota(r.Context(), id, q)
	a.respond(w, r, http.StatusOK, t.Quota, err, true)
}

// createKey returns the new key. This response is the only time it is
// shown (FR-TEN-03).
func (a *API) createKey(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	var spec struct {
		Name string `json:"name"`
	}
	if !ok || !decode(w, r, &spec) {
		return
	}
	k, plain, err := a.store.CreateKey(r.Context(), id, spec.Name)
	a.respond(w, r, http.StatusCreated, struct {
		tenant.Key
		Secret string `json:"key"`
	}{k, plain}, err, true)
}

func (a *API) listKeys(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	ks, err := a.store.ListKeys(r.Context(), id)
	a.respond(w, r, http.StatusOK, list(ks), err, false)
}

func (a *API) revokeKey(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	k, err := a.store.RevokeKey(r.Context(), id)
	a.respond(w, r, http.StatusOK, k, err, true)
}

func (a *API) createAlias(w http.ResponseWriter, r *http.Request) {
	var spec tenant.AliasSpec
	if !decode(w, r, &spec) {
		return
	}
	al, err := a.store.CreateAlias(r.Context(), spec)
	a.respond(w, r, http.StatusCreated, al, err, true)
}

func (a *API) listAliases(w http.ResponseWriter, r *http.Request) {
	as, err := a.store.ListAliases(r.Context())
	a.respond(w, r, http.StatusOK, list(as), err, false)
}

func (a *API) addPrice(w http.ResponseWriter, r *http.Request) {
	var spec tenant.PriceSpec
	if !decode(w, r, &spec) {
		return
	}
	p, err := a.store.AddPrice(r.Context(), spec)
	a.respond(w, r, http.StatusCreated, p, err, true)
}

func (a *API) listPrices(w http.ResponseWriter, r *http.Request) {
	ps, err := a.store.ListPrices(r.Context(), r.URL.Query().Get("model"))
	a.respond(w, r, http.StatusOK, list(ps), err, false)
}

// usageExport serves GET /admin/v1/usage?from=&to=&group_by=&tenant=
// (FR-LED-07). from and to are RFC 3339 and default to the last 24 hours;
// group_by is a comma-separated subset of tenant, model and hour; tenant is
// a tenant name or ID.
func (a *API) usageExport(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	to, err := parseTime(q.Get("to"), time.Now())
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "to: "+err.Error())
		return
	}
	from, err := parseTime(q.Get("from"), to.Add(-24*time.Hour))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "from: "+err.Error())
		return
	}
	if !from.Before(to) {
		writeError(w, http.StatusBadRequest, "invalid_request", "from must be before to")
		return
	}
	uq := record.UsageQuery{From: from, To: to, GroupBy: []string{}}
	for g := range strings.SplitSeq(q.Get("group_by"), ",") {
		if g = strings.TrimSpace(g); g == "" {
			continue
		}
		if !slices.Contains(record.GroupKeys, g) {
			writeError(w, http.StatusBadRequest, "invalid_request", fmt.Sprintf("group_by: %q is not one of tenant, model, hour", g))
			return
		}
		uq.GroupBy = append(uq.GroupBy, g)
	}
	if name := q.Get("tenant"); name != "" {
		id, err := a.tenantID(r.Context(), name)
		if err != nil {
			a.respond(w, r, 0, nil, err, false)
			return
		}
		uq.TenantID = &id
	}
	rows, err := a.usage.Usage(r.Context(), uq)
	a.respond(w, r, http.StatusOK, map[string]any{"from": from, "to": to, "group_by": uq.GroupBy, "data": nonNil(rows)}, err, false)
}

func (a *API) tenantID(ctx context.Context, s string) (uuid.UUID, error) {
	if id, err := uuid.Parse(s); err == nil {
		return id, nil
	}
	ts, err := a.store.ListTenants(ctx)
	if err != nil {
		return uuid.Nil, err
	}
	for _, t := range ts {
		if t.Name == s {
			return t.ID, nil
		}
	}
	return uuid.Nil, tenant.ErrNotFound
}

// respond writes v, or the error. A successful write reloads the directory,
// so the change works on this instance at once.
func (a *API) respond(w http.ResponseWriter, r *http.Request, status int, v any, err error, wrote bool) {
	var inv tenant.InvalidError
	switch {
	case err == nil:
		if wrote {
			if rerr := a.reload(r.Context()); rerr != nil {
				a.log.Warn("admin change saved; the directory reload failed and will retry", "err", rerr)
			}
		}
		httpserver.WriteJSON(w, status, v)
	case errors.Is(err, tenant.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", "no such "+resource(r))
	case errors.Is(err, tenant.ErrConflict):
		writeError(w, http.StatusConflict, "conflict", "that "+resource(r)+" already exists")
	case errors.As(err, &inv):
		writeError(w, http.StatusBadRequest, "invalid_request", inv.Msg)
	default:
		a.log.Error("admin request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "the request failed; see the gateway log")
	}
}

// resource names what a path is about, for error messages.
func resource(r *http.Request) string {
	switch p := r.URL.Path; {
	case strings.Contains(p, "/keys"):
		return "key or tenant"
	case strings.Contains(p, "/model-aliases"):
		return "model alias"
	case strings.Contains(p, "/prices"):
		return "price entry"
	}
	return "tenant"
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "bad JSON body: "+err.Error())
		return false
	}
	return true
}

func pathID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "the id in the path is not a UUID")
		return uuid.Nil, false
	}
	return id, true
}

func parseTime(s string, def time.Time) (time.Time, error) {
	if s == "" {
		return def, nil
	}
	return time.Parse(time.RFC3339, s)
}

func list[T any](items []T) map[string]any { return map[string]any{"data": nonNil(items)} }

func nonNil[T any](items []T) []T {
	if items == nil {
		return []T{}
	}
	return items
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	typ := "invalid_request_error"
	if status >= 500 {
		typ = "server_error"
	}
	httpserver.WriteJSON(w, status, map[string]any{"error": map[string]any{"message": msg, "type": typ, "code": code}})
}
