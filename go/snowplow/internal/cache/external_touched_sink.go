// external_touched_sink.go — the external-fetch-aware Put-gate seam.
//
// THE DEFECT: a RESTAction whose resolve touches a genuine EXTERNAL endpoint
// (an endpointRef to a non-apiserver URL — the live httpFetchAllowingNonJSON
// path, ADR 0006) has NO informer/dep edge to invalidate it. RecordList /
// Record fire only for apiserver GVRs, so an external-RA L1 entry serves
// up-to-TTL-stale data and is NEVER dirty-marked when the source changes.
// Skipping the L1 Put for any resolve that touched the external fetch makes
// every /call re-resolve and re-fetch the external API LIVE (fresh).
//
// WHY A CONTEXT SINK (mirrors StageErrorSink, the load-bearing finding for
// 0.30.120): the "did this resolve touch an external endpoint" SIGNAL is at
// the dispatch SITE — the moment control reaches httpFetchAllowingNonJSON
// (resolve.go) — not derivable from the Endpoint shape downstream (a
// ${...}-templated path that resolves to an apiserver path is internal; only
// control reaching the external fetch is authoritative). By construction the
// external fetch is the FALL-THROUGH branch: the loopback / informer-pivot /
// internal-rest-config paths all return before it, so a bump at the dispatch
// site cannot mis-classify an internal branch as external (proposal §"Detection").
//
// WithExternalTouchedSink threads an *atomic.Int64-backed sink down the
// resolve context; the external-fetch site bumps it; each L1 Put site reads
// Count()>0 and DECLINES the Put (body still served — identical to the #313
// partial-result posture). Declining the Put also declines the self-dep
// Record, so an external RA never enters the DepTracker (no dirty-marks, no
// refresher churn). On the request path a sink IS installed (this is the
// first request-path consumer, unlike StageErrorSink which is refresher-only);
// the bump site is a nil-receiver-safe no-op when no sink is present.
//
// Mirrors WithL1KeyContext / StageErrorSink (deps.go / stage_error_sink.go):
// a distinct unexported empty-struct key so external packages cannot collide
// via a raw string key.

package cache

import (
	"context"
	"sync/atomic"
)

// ctxKeyExternalTouchedSinkType is the typed empty-struct context key used by
// WithExternalTouchedSink / ExternalTouchedSinkFromContext. Distinct
// unexported type — no cross-package raw-string-key collision.
type ctxKeyExternalTouchedSinkType struct{}

var ctxKeyExternalTouchedSink = ctxKeyExternalTouchedSinkType{}

// ExternalTouchedSink counts how many times a resolve under this context
// reached the live external fetch (httpFetchAllowingNonJSON). Count()>0 means
// "this resolve touched a genuine external endpoint" → the result MUST NOT be
// Put into L1 (no dep edge can invalidate it). The sink is bumped from the
// errgroup workers of a multi-stage resolve, so all access is atomic.
type ExternalTouchedSink struct {
	count atomic.Int64
	// thirdParty counts the touches among count that carried nothing of the
	// requester (BumpThirdParty). The external-TTL opt-in needs every touch to be
	// one (#1221). It only ever narrows that opt-in: every Put rule that declines
	// on an external touch reads count.
	thirdParty atomic.Int64
	// declaredWrite (#903 F1, #915, #912 re-review): a RESTAction resolved under
	// this sink DECLARES a write stage. It is NOT an external touch (count is
	// untouched): it is its own input of the Put-gate verdict (PutGateVerdict,
	// reason declared_write), which declines it on every Put path. It rides this
	// sink only because this sink already travels with every resolve that may
	// Put, child sinks included.
	declaredWrite atomic.Bool
	// requesterIdentity (#1795): the body holds the requester's own username or
	// groups (a nested widget that declares spec.identityContext), and the key of
	// the cell it would be stored under does not fold them. Like declaredWrite it
	// is no external touch (count is untouched): its own input of the Put-gate
	// verdict (reason requester_identity), carried here because this sink already
	// travels with every resolve that may Put.
	requesterIdentity atomic.Bool
	// callerMissing (#1870): a stage of this resolve needed a caller's token and
	// the work has no caller, so the stage was not sent. It is counted in count as
	// well (that stage's answer is never storable), so the Put-gate verdict needs
	// no rule of its own; the mark tells a background writer that an error of this
	// resolve is not a failure to try again.
	callerMissing atomic.Bool
	// notAsked: the refresher left out a call of a third party (counted in count and in
	// thirdParty as if it had been sent, so the verdict is the one that its answer would
	// get). A failure of this resolve can come from that alone.
	notAsked atomic.Bool
	// startedIncomplete (#1233): the resolve under this sink began while the RBAC
	// snapshot was incomplete. Set when the sink is installed (the resolve's
	// start) and by a memo hit replaying a producer that began so. The store
	// admits no write of such a resolve, whatever the snapshot is by its Put: what
	// it read was filtered by the incomplete snapshot.
	startedIncomplete atomic.Bool
	// parent is the enclosing resolve's sink when this is a CHILD sink
	// (WithChildPutGateSinks, #684); every bump is forwarded to it.
	parent *ExternalTouchedSink
}

// newExternalTouchedSink is a sink for a resolve that starts now, under parent.
func newExternalTouchedSink(parent *ExternalTouchedSink) *ExternalTouchedSink {
	s := &ExternalTouchedSink{parent: parent}
	if !rbacSnapshotComplete() {
		s.startedIncomplete.Store(true)
	}
	return s
}

// markStartedIncomplete records that this resolve, and so every resolve that
// encloses it, began on an incomplete snapshot (a memo hit replays it).
func (s *ExternalTouchedSink) markStartedIncomplete() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.startedIncomplete.Store(true)
	}
}

// StartedIncomplete reports whether this resolve, or a resolve enclosing it,
// began while the RBAC snapshot was incomplete. nil-receiver-safe (false).
func (s *ExternalTouchedSink) StartedIncomplete() bool {
	for cur := s; cur != nil; cur = cur.parent {
		if cur.startedIncomplete.Load() {
			return true
		}
	}
	return false
}

// Bump records one external-fetch touch. nil-receiver-safe so the bump site
// can call it unconditionally even when no sink is installed on ctx.
func (s *ExternalTouchedSink) Bump() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.count.Add(1)
	}
}

// BumpThirdParty records one external-fetch touch that carried nothing of the
// requester: the dial presented a named endpoint's own credential and no requester
// bearer, so the answer cannot depend on who asked (#1221). Every other touch is a
// plain Bump, so a site that cannot prove this never qualifies for the opt-in.
// count is written first, so a concurrent reader can only see fewer third-party
// touches than touches, never more. nil-receiver-safe.
func (s *ExternalTouchedSink) BumpThirdParty() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.count.Add(1)
		cur.thirdParty.Add(1)
	}
}

// OnlyThirdParty reports whether the resolve touched an external endpoint and every
// touch carried nothing of the requester. One requester-dialled touch among any
// number of third-party ones is false: the body then holds that requester's answer.
// nil-receiver-safe (false).
func (s *ExternalTouchedSink) OnlyThirdParty() bool {
	if s == nil {
		return false
	}
	n := s.count.Load()
	return n > 0 && s.thirdParty.Load() == n
}

// MarkDeclaredWrite (#903 F1) records that a RESTAction resolved under this
// sink declares a write stage, here and in every parent sink (like Bump). It is
// not counted as an external touch. nil-receiver-safe.
func (s *ExternalTouchedSink) MarkDeclaredWrite() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.declaredWrite.Store(true)
	}
}

// DeclaredWrite reports whether a RESTAction resolved under this sink declares
// a write stage (MarkDeclaredWrite). nil-receiver-safe (false).
func (s *ExternalTouchedSink) DeclaredWrite() bool {
	return s != nil && s.declaredWrite.Load()
}

// MarkRequesterIdentity (#1795) records, here and in every parent sink, that the
// body holds the requester's own identity and no key of an enclosing cell folds
// it. It is not counted as an external touch. nil-receiver-safe.
func (s *ExternalTouchedSink) MarkRequesterIdentity() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.requesterIdentity.Store(true)
	}
}

// RequesterIdentity reports MarkRequesterIdentity. nil-receiver-safe (false).
func (s *ExternalTouchedSink) RequesterIdentity() bool {
	return s != nil && s.requesterIdentity.Load()
}

// MarkCallerMissing (#1870) records, here and in every parent sink, that a stage
// was not sent because it needs a caller's token and there is no caller. It counts
// as a touch that is not a third party's: with the stage error recorded beside it
// the verdict is a permanent decline, and the external-TTL opt-in can't store it.
// nil-receiver-safe.
func (s *ExternalTouchedSink) MarkCallerMissing() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.count.Add(1)
		cur.callerMissing.Store(true)
	}
}

// CallerMissing reports MarkCallerMissing. nil-receiver-safe (false).
func (s *ExternalTouchedSink) CallerMissing() bool {
	return s != nil && s.callerMissing.Load()
}

// MarkNotAsked records, here and in every parent sink, that the refresher left out a call
// of a third party. nil-receiver-safe.
func (s *ExternalTouchedSink) MarkNotAsked() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.count.Add(1)
		cur.thirdParty.Add(1)
		cur.notAsked.Store(true)
	}
}

// NotAsked reports MarkNotAsked. nil-receiver-safe (false).
func (s *ExternalTouchedSink) NotAsked() bool {
	return s != nil && s.notAsked.Load()
}

// Count returns the number of external-fetch touches recorded.
// nil-receiver-safe (returns 0) so a Put site that finds no sink reads as
// "no external touch — Put as normal".
func (s *ExternalTouchedSink) Count() int64 {
	if s == nil {
		return 0
	}
	return s.count.Load()
}

// WithExternalTouchedSink returns a child context carrying a fresh
// *ExternalTouchedSink, plus the sink itself. The resolver bumps the sink at
// the external-fetch dispatch site (resolve.go httpFetchAllowingNonJSON); the
// L1 Put sites read Count()>0 before their Put and decline to cache a result
// produced by touching an external endpoint (and decline the self-dep Record).
//
// Installed by EVERY request/refresh/walker resolve entry that may Put an L1
// entry (the 5 Put surfaces' callers): restactions.go, widgets.go,
// phase1_walk.go (the F2 walker resolveCtx), resolve_populate.go, and the
// apiref chokepoint inherits it via the widget→apiref ctx. A resolve with no
// sink installed bumps a nil receiver (no-op) and Puts as before.
func WithExternalTouchedSink(ctx context.Context) (context.Context, *ExternalTouchedSink) {
	sink := newExternalTouchedSink(nil)
	if ctx == nil {
		return ctx, sink
	}
	return context.WithValue(ctx, ctxKeyExternalTouchedSink, sink), sink
}

// ExternalTouchedSinkFromContext returns the *ExternalTouchedSink attached to
// ctx by WithExternalTouchedSink, or nil when none is attached. A nil return
// MUST be treated by callers as "no sink — Put as normal"; it is not an error.
// The sink's methods are nil-receiver-safe.
func ExternalTouchedSinkFromContext(ctx context.Context) *ExternalTouchedSink {
	if ctx == nil {
		return nil
	}
	v, _ := ctx.Value(ctxKeyExternalTouchedSink).(*ExternalTouchedSink)
	return v
}

// ExternalSkippedPut returns the process-wide count of L1 Puts the
// external-touched gate declined because the resolve touched a genuine
// external endpoint. Production falsifier for "did the gate fire?".
func ExternalSkippedPut() uint64 {
	r := refresherPeek() // #203: a read never constructs the refresher
	if r == nil {
		return 0
	}
	return r.externalSkippedPut.Load()
}

// BumpExternalSkippedPut increments the external-touched-gate declined-Put
// counter. Called by each L1 Put site when the gate fires.
func BumpExternalSkippedPut() {
	refresherSingleton().externalSkippedPut.Add(1)
}
