// Package limiter holds the per-tenant token buckets: reserve, settle and
// retry-after, driven by an injected clock. It is built in Phase 3.
//
// It must stay pure (spec 14.2 and 16.2). internal/archtest enforces this.
package limiter
