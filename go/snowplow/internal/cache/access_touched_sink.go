// access_touched_sink.go — #1730: the OBSERVED-access Put-gate seam.
//
// An access stage (apis/templates/v1 API.Access) writes the CALLER's RBAC
// verdict into the resolve's dict. That verdict is a function of the caller's
// binding set, exactly what an identity-BOUND cell's key folds (RBACSubGen
// rotation on an RBAC change is the invalidation, so no key input is added and
// no time cap applies). An identity-FREE cell (widgetContent) folds no identity
// at all: a body carrying one caller's verdict, stored there, would be served
// to every caller. So a resolve that ran an access stage must not reach an
// identity-free Put.
//
// This is a SEPARATE sink from UAFTouchedSink on purpose. The UAF sink also
// drives the UAF short-TTL stamp (HasUAF -> UAF_RESOLVED_TTL_SECONDS); an access
// verdict must not be capped by time (that would be a TTL backstop for a window
// the key rotation already closes). Sharing the bit would have conflated the
// two.
//
// Two bump sites, as for UAF: apiref.Resolve's declaration bump (the apiRef'd
// RESTAction declares an access stage: the chokepoint every widget->RESTAction
// read funnels through) and the stage's own execution bump (restactions/api
// runAccessStage: transitive, covers a nested in-process RESTAction). A child
// sink forwards every bump to its parent.

package cache

import (
	"context"
	"sync/atomic"
)

type ctxKeyAccessTouchedSinkType struct{}

var ctxKeyAccessTouchedSink = ctxKeyAccessTouchedSinkType{}

// AccessTouchedSink counts access-stage executions (or declarations) under a
// resolve. Atomic: bumped from resolver goroutines.
type AccessTouchedSink struct {
	count  atomic.Int64
	parent *AccessTouchedSink
}

// Bump records one access touch here and in every ancestor. nil-receiver-safe.
func (s *AccessTouchedSink) Bump() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.count.Add(1)
	}
}

// Count returns the touches recorded (0 for a nil receiver).
func (s *AccessTouchedSink) Count() int64 {
	if s == nil {
		return 0
	}
	return s.count.Load()
}

// WithAccessTouchedSink returns a child context carrying a fresh sink that
// forwards to any sink already on ctx.
func WithAccessTouchedSink(ctx context.Context) (context.Context, *AccessTouchedSink) {
	sink := &AccessTouchedSink{parent: AccessTouchedSinkFromContext(ctx)}
	if ctx == nil {
		return ctx, sink
	}
	return context.WithValue(ctx, ctxKeyAccessTouchedSink, sink), sink
}

// AccessTouchedSinkFromContext returns the sink on ctx, or nil.
func AccessTouchedSinkFromContext(ctx context.Context) *AccessTouchedSink {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.Value(ctxKeyAccessTouchedSink).(*AccessTouchedSink)
	return v
}

// BumpAccessTouched records that the resolve under ctx holds a caller-specific
// access verdict. No-op when no sink is installed.
func BumpAccessTouched(ctx context.Context) {
	AccessTouchedSinkFromContext(ctx).Bump()
}

// accessSkippedPut counts identity-free Puts declined for an access verdict.
var accessSkippedPut atomic.Uint64

// DeclineAccessPut reports whether the resolve under ctx holds a caller-specific
// access verdict, counting the declined Put when it does. Call exactly once per
// candidate IDENTITY-FREE Put, at the decision point. Identity-bound classes do
// not call it: their key already separates callers by binding set.
func DeclineAccessPut(ctx context.Context) bool {
	if AccessTouchedSinkFromContext(ctx).Count() == 0 {
		return false
	}
	if !Inert(ctx) {
		accessSkippedPut.Add(1)
	}
	return true
}

// AccessSkippedPutForTest reads the declined-Put counter.
func AccessSkippedPutForTest() uint64 { return accessSkippedPut.Load() }
