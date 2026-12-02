// Package workorigin names WHICH driver is doing the work a context belongs to
// (#1260), so a log record can say it without every call site saying it.
//
// WHY A LEAF PACKAGE. The markers that already identify a driver live in
// package cache (the background origins, the prewarm-path marker) and in the
// restactions api package (the customer marker). The log decorator that must
// read them lives in package tracing, which cache's own tests import, so
// tracing cannot import cache. This package imports nothing of snowplow's; the
// marker setters call With, and the decorator calls From.
//
// ONE STAMP PER ROOT, NEVER PER CALL SITE. Each driver's root already stamps
// its marker (cache.WithBackgroundResolveOrigin, cache.WithPrewarmPath,
// api.WithCustomerResolve, ...); those setters also call With here, so the
// origin is derived from the markers rather than from a second marker a root
// could forget. A consistency arm in package dispatchers pins that the two
// never disagree.
//
// PRECEDENCE. A driver may run inside another's context (a refresher
// re-resolve under a customer-triggered refresh, the cohort seed that is also a
// prewarm walk). Stamp keeps the HIGHER-ranked origin whatever the stamping
// order, so the answer does not depend on call order. The order is the one
// restactions' snowplow.restaction.source already had: a named background
// driver outranks the prewarm-path marker, which outranks a bare background
// marker, which outranks the customer marker. D2's stale replace outranks all,
// because it is the driver that owns the refill it wraps.
//
// CLOSED SET, NO IDENTITY. The values are the compile-time constants below.
// From returns Unknown for a ctx with no stamp: an unmarked path is visible,
// never guessed.
package workorigin

import "context"

// The origins, lowest rank first.
const (
	Unknown           = "unknown"
	Customer          = "customer"
	Background        = "background" // a background marker with no named driver
	PrewarmPath       = "prewarm-path"
	Refresher         = "refresher"
	CohortSeed        = "cohort-seed"
	PrewarmEngineBoot = "prewarm-engine-boot"
	PrewarmReseed     = "prewarm-reseed" // the prewarm engine's reseed pass (#1708)
	D2StaleReplace    = "d2-stale-replace"
)

// All is the closed set From can return, lowest rank first. The log field
// enumerates exactly these.
var All = [...]string{
	Unknown,
	Customer,
	Background,
	PrewarmPath,
	Refresher,
	CohortSeed,
	PrewarmEngineBoot,
	PrewarmReseed,
	D2StaleReplace,
}

// Count is the size of the closed set. It is len(All), so a table sized by it
// (the log decorator's per-origin handler cache) grows with the set and cannot
// go out of range when an origin is added.
const Count = len(All)

// rank orders the origins; the three named background drivers share one rank
// because none of them runs inside another.
func rank(o string) int {
	switch o {
	case Customer:
		return 1
	case Background:
		return 2
	case PrewarmPath:
		return 3
	case Refresher, CohortSeed, PrewarmEngineBoot, PrewarmReseed:
		return 4
	case D2StaleReplace:
		return 5
	}
	return 0
}

type key struct{}

// Stamp stamps origin on ctx unless ctx already carries a higher-ranked one.
// An origin outside the closed set is ignored.
func Stamp(ctx context.Context, origin string) context.Context {
	if ctx == nil || rank(origin) == 0 {
		return ctx
	}
	if cur, _ := ctx.Value(key{}).(string); rank(cur) > rank(origin) {
		return ctx
	}
	return context.WithValue(ctx, key{}, origin)
}

// From returns the ctx's work origin, Unknown when none is stamped.
func From(ctx context.Context) string {
	if ctx == nil {
		return Unknown
	}
	if o, _ := ctx.Value(key{}).(string); rank(o) > 0 {
		return o
	}
	return Unknown
}

// Index is From's position in All, for a caller that caches per origin.
func Index(ctx context.Context) int {
	o := From(ctx)
	for i, a := range All {
		if a == o {
			return i
		}
	}
	return 0
}
