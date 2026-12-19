// per_identity_forbidden.go — #681: cache a resolved RESTAction / widget whose
// ONLY stage errors are per-identity forbidden (owner ruling, 2026-10-14).
//
// THE DEFECT. Every Put site declined a resolve that recorded ANY stage error
// (the 0.30.120 / #313 stage-error gate). A step correctly denied to the
// requester — Kubernetes says 403, or snowplow's per-identity re-gate denies —
// is a stage error under continueOnError, so for a user without access to one
// step (the 7 portal RAs reading blueprints-catalog-index on krateo-057) the
// whole RESTAction was NEVER cached: every visit was a cold navigation, for a
// result that is correct (smaller) and deterministic for that identity.
//
// WHAT COUNTS (typed only — never message text). A stage error is a
// per-identity forbidden iff it is one of:
//
//	F1  branch C's re-gate deny (api regateDeniedError): snowplow's in-process
//	    `get` evaluation for the ctx identity said no (refresher, seed).
//	F2  the apiserver's 403 Forbidden on the requester's OWN dial (/call): the
//	    response Status Code==403 && Reason==Forbidden, for a stage with no
//	    endpointRef (the requester's own clientconfig), not an SA dial, on a
//	    parseable apiserver resource path. An endpointRef host's 403 (a rate
//	    limit, say) never counts.
//
// #1080 — A NAMED OBJECT'S NOTFOUND IS ALSO A DEFINITE ANSWER. The same sink
// counts it, so the same predicate (DenialOnly) admits it; it is not a
// parallel mechanism. A stage error is a definite NotFound iff it is one of:
//
//	N1  the apiserver's typed 404 NotFound on the requester's OWN dial (the F2
//	    conditions: no endpointRef, not an SA dial, a GET, a parseable
//	    apiserver path) of a NAMED object;
//	N2  branch C's NotFound on the SA dial of a named object, AFTER #677's
//	    per-identity pre-dial authorization allowed this identity's `get`;
//
// and, for both, the stage declares continueOnError (the RESTAction says a
// failure of this stage is an expected outcome) and WatchedAbsent holds: the
// process watcher is authoritative for the GVR and does not hold the object,
// so its creation reaches the dep worker as an ADD and dirty-marks the cell
// through the exact-object edge (gvr, namespace, name) the resolver records
// for every named GET. A 404 on a LIST, a 404 for a GVR nobody watches (an
// unserved type included) and a 404 in a stage without continueOnError keep
// declining.
//
// 404 vs 403 (identity). The apiserver authorizes `get` on (resource,
// namespace, name) BEFORE it looks the object up, and snowplow's branch C
// pre-dial step does the same, so a 404 is only ever the answer to an identity
// that may read the object; one that may not gets the 403 (F1/F2) whether or
// not the object exists. Every member of the cell's binding-set class has the
// same `get` verdict, so the same answer; the recorded body is one canonical,
// identity-free NotFound Status built from the coordinates.
//
// Everything else (timeouts, 5xx, any other 404, decode / jq, iterator, the
// branch-E SA refusal, a genuine external touch) keeps declining exactly as
// before.
//
// HOW IT IS COUNTED. The resolver bumps this sink at the SAME site, for the SAME
// item, as the StageErrorSink bump (stage). An F2 dial also bumped the
// ExternalTouchedSink before the fetch — it reached the external fall-through,
// where the per-user apiserver dial lives — so it is counted again here
// (external), and GenuineExternal subtracts it: an own-credential apiserver 403
// is not an external touch.
//
// WHERE IT IS READ. DenialOnly is the ONE Put predicate for the /call RA and
// widget gates, the refresher, the cohort seed and (#684) the apiref raFullList
// full-list cell (over its own child sinks, WithChildPutGateSinks); GenuineExternal is the ONE
// external count for those gates AND for every declined-external (DES) mark site
// (#656 seed / engine, #680 walk).
//
// NO NEW KEY DIMENSION. A denial-only cell (a definite NotFound included) is keyed exactly like every other
// per-identity cell (BindingUID + SubjectBindingSet + RBACSubGen): requesters
// that share the binding SET get identical verdicts for every step, so they get
// an identical denial-only body (with the identity-free canonical error text the
// resolver writes for F1 and F2); any other set derives another key. This relies
// on the invariant every L1 cell already makes — RBAC is the authorizer that
// decides per-identity reads — and a denial-only body only ever carries LESS
// data than the fuller one, so it introduces no new disclosure.

package cache

import (
	"context"
	"expvar"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

type ctxKeyPerIdentityForbiddenSinkType struct{}

var ctxKeyPerIdentityForbiddenSink = ctxKeyPerIdentityForbiddenSinkType{}

// PerIdentityForbiddenSink counts a resolve's per-identity definite stage
// errors — forbidden (F1, F2) and, since #1080, a named object's NotFound (N1,
// N2) — (stage) and, of those, the ones whose dial also bumped the
// ExternalTouchedSink (external — F2, N1). nil-receiver-safe throughout.
type PerIdentityForbiddenSink struct {
	stage    atomic.Int64
	external atomic.Int64
	// #1787 — the PROVISIONAL reads (provisional.go): a read the informer pivot
	// declined to serve only because the type's informer is registered and NOT
	// SERVABLE YET (AwaitsServable). provExternal counts those the requester's
	// own dial made (each bumped the ExternalTouchedSink once); provStage counts
	// those that ended as a stage error (a named object's NotFound that holds
	// every N1 / N2 condition but the watcher's authority); a read that is
	// neither (the service-account dial answering an object or a list) is in
	// provGVRs alone. Counted apart from the definite ones, so DenialOnly and
	// GenuineExternal read exactly what they read before; only the Put gate's
	// provisional rules (PutGateVerdict, provisionalOnly) read these.
	provMu       sync.Mutex
	provStage    int64
	provExternal int64
	provGVRs     map[schema.GroupVersionResource]struct{}
	// parent is the enclosing resolve's sink when this is a CHILD sink
	// (WithChildPutGateSinks, #684); every bump is forwarded to it.
	parent *PerIdentityForbiddenSink
}

// BumpStage records one per-identity definite stage error (F1, F2, N1, N2).
func (s *PerIdentityForbiddenSink) BumpStage() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.stage.Add(1)
	}
}

// BumpExternal records that a per-identity definite answer's own dial (F2, N1)
// was the one that bumped the ExternalTouchedSink.
func (s *PerIdentityForbiddenSink) BumpExternal() {
	for cur := s; cur != nil; cur = cur.parent {
		cur.external.Add(1)
	}
}

// BumpProvisional records one provisional read of gvr (#1787): a read the
// informer pivot declined only because gvr's informer is registered and not
// servable yet. stageError: the read ended as a stage error that is provisional
// (the named object's NotFound). external: the read was the requester's own
// dial, which bumped the ExternalTouchedSink once. Neither: a dial that left
// nothing else on the sinks (the service account's, answering an object or a
// list). Called at most once per dial.
func (s *PerIdentityForbiddenSink) BumpProvisional(gvr schema.GroupVersionResource, stageError, external bool) {
	for cur := s; cur != nil; cur = cur.parent {
		cur.provMu.Lock()
		if stageError {
			cur.provStage++
		}
		if external {
			cur.provExternal++
		}
		if cur.provGVRs == nil {
			cur.provGVRs = map[schema.GroupVersionResource]struct{}{}
		}
		cur.provGVRs[gvr] = struct{}{}
		cur.provMu.Unlock()
	}
}

// provisionalCounts returns the provisional stage-error count, the count of
// provisional own dials, and the GVRs awaited (empty: no provisional read).
func (s *PerIdentityForbiddenSink) provisionalCounts() (stage, external int64, gvrs []schema.GroupVersionResource) {
	if s == nil {
		return 0, 0, nil
	}
	s.provMu.Lock()
	defer s.provMu.Unlock()
	if len(s.provGVRs) == 0 {
		return 0, 0, nil
	}
	gvrs = make([]schema.GroupVersionResource, 0, len(s.provGVRs))
	for g := range s.provGVRs {
		gvrs = append(gvrs, g)
	}
	return s.provStage, s.provExternal, gvrs
}

// readProvisionally reports whether the resolve made at least one provisional
// read.
func (s *PerIdentityForbiddenSink) readProvisionally() bool {
	_, _, gvrs := s.provisionalCounts()
	return len(gvrs) > 0
}

// Provisional returns the provisional stage-error count and the provisional
// own-dial count (#1787).
func (s *PerIdentityForbiddenSink) Provisional() (stage, external int64) {
	stage, external, _ = s.provisionalCounts()
	return stage, external
}

// Stage returns the per-identity forbidden stage-error count.
func (s *PerIdentityForbiddenSink) Stage() int64 {
	if s == nil {
		return 0
	}
	return s.stage.Load()
}

// External returns the count of external-touch bumps that were F2 dials.
func (s *PerIdentityForbiddenSink) External() int64 {
	if s == nil {
		return 0
	}
	return s.external.Load()
}

// WithPerIdentityForbiddenSink installs a fresh sink on ctx. Installed wherever
// a StageErrorSink is (the /call RA and widget handlers, the refresher, the
// cohort seed); nested resolves share it through the ctx.
func WithPerIdentityForbiddenSink(ctx context.Context) (context.Context, *PerIdentityForbiddenSink) {
	s := &PerIdentityForbiddenSink{}
	if ctx == nil {
		return ctx, s
	}
	return context.WithValue(ctx, ctxKeyPerIdentityForbiddenSink, s), s
}

// PerIdentityForbiddenSinkFromContext returns the sink on ctx, or nil.
func PerIdentityForbiddenSinkFromContext(ctx context.Context) *PerIdentityForbiddenSink {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(ctxKeyPerIdentityForbiddenSink).(*PerIdentityForbiddenSink)
	return s
}

// PutGateSinks is a NESTED resolve's own view of the three #681 Put-gate
// signals: stage errors, per-identity forbiddens and external touches.
type PutGateSinks struct {
	Stage     *StageErrorSink
	Forbidden *PerIdentityForbiddenSink
	External  *ExternalTouchedSink
}

// WithChildPutGateSinks installs a CHILD stage-error, per-identity forbidden
// and external-touched sink on ctx (#684). A nested resolve that Puts its own
// cell (the apiref raFullList full list) gates that Put on what IT resolved,
// not on whatever the enclosing /call had already recorded: an unrelated
// failing widget stage must not decline the full-list cell, and the full list
// must not be admitted on the strength of the enclosing counts either.
//
// Each child FORWARDS every bump to the sink already on ctx (if any), so the
// enclosing Put site still observes everything resolved beneath it — exactly
// the chaining SensitiveTouchedSink has (#398).
func WithChildPutGateSinks(ctx context.Context) (context.Context, PutGateSinks) {
	g := PutGateSinks{
		Stage:     &StageErrorSink{parent: StageErrorSinkFromContext(ctx)},
		Forbidden: &PerIdentityForbiddenSink{parent: PerIdentityForbiddenSinkFromContext(ctx)},
		External:  newExternalTouchedSink(ExternalTouchedSinkFromContext(ctx)),
	}
	if ctx == nil {
		return ctx, g
	}
	ctx = context.WithValue(ctx, ctxKeyStageErrorSink, g.Stage)
	ctx = context.WithValue(ctx, ctxKeyPerIdentityForbiddenSink, g.Forbidden)
	ctx = context.WithValue(ctx, ctxKeyExternalTouchedSink, g.External)
	return ctx, g
}

// GenuineExternal is the external-touch count with the own-credential apiserver
// 403s (F2) removed — the ONE definition every Put gate and every
// declined-external mark site uses (#681 C2). Never negative.
func GenuineExternal(ext *ExternalTouchedSink, f *PerIdentityForbiddenSink) int64 {
	n := ext.Count() - f.External()
	if n < 0 {
		return 0
	}
	return n
}

// DenialOnly reports whether a resolve whose stage-error sink is non-empty may
// still be Put: every stage error was a per-identity definite answer (a
// forbidden, or #1080 a named object's NotFound), no genuine
// external endpoint was touched, and the cell's class is identity-bound (a
// shared identity-free shell must never hold one requester's denial).
func DenialOnly(stage *StageErrorSink, f *PerIdentityForbiddenSink, ext *ExternalTouchedSink, class string) bool {
	n := stage.Count()
	return n > 0 && !stage.Degraded() && n == f.Stage() && GenuineExternal(ext, f) == 0 && !IsIdentityFreeClass(class)
}

// WatchedAbsent reports whether the process watcher is authoritative for gvr
// right now (registered AND synced AND watch not broken AND type confirmed) and
// its indexer does not hold (namespace, name): the dep worker's own objAbsent
// state (probeObjectState). It is the #1080 condition under which a named
// object's NotFound may be cached: the object's creation arrives as a
// post-sync ADD and dirty-marks the cell's exact-object edge. A nil watcher,
// passthrough mode or an unservable GVR answer false. No side effect: it never
// registers a GVR.
func WatchedAbsent(gvr schema.GroupVersionResource, namespace, name string) bool {
	if name == "" {
		return false
	}
	return Global().probeObjectState(gvr, namespace, name) == objAbsent
}

// WatchedResource reports, from the process watcher alone (no apiserver call,
// no side effect, never registers a GVR), whether resource is a plural of
// group that snowplow holds a servable informer for (known), and, when
// namespace and name are both non-empty, whether that informer's indexer holds
// the object (exists). It is the rum ingest's closed-set check for the widget
// attributes of a browser span (krateo.widget.resource/.namespace/.name): the
// set is whatever the live informers say, never a hand-written list. A nil
// watcher, passthrough mode (CACHE_ENABLED=false) and a GVR that is not
// servable (not yet synced, watch broken, type unconfirmed) answer false, false:
// unknown is not known.
func WatchedResource(group, resource, namespace, name string) (known, exists bool) {
	return Global().probeResource(group, resource, namespace, name)
}

// probeResource is WatchedResource on rw (nil-safe).
func (rw *ResourceWatcher) probeResource(group, resource, namespace, name string) (known, exists bool) {
	if rw == nil || rw.mode == modePassthrough {
		return false, false
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	for gvr := range rw.informers {
		if gvr.Group != group || gvr.Resource != resource {
			continue
		}
		gi, ok := rw.servableLocked(gvr)
		if !ok {
			continue
		}
		known = true
		if namespace == "" || name == "" {
			return known, false
		}
		if _, ok, err := gi.Informer().GetIndexer().GetByKey(namespace + "/" + name); err == nil && ok {
			return true, true
		}
	}
	return known, false
}

// --- snowplow_resolved_cache_denial_only_put_total{site} --------------------

// The Put sites (a CLOSED set, every cell pre-populated).
const (
	DenialOnlyPutSiteCallRA     = "call_ra"
	DenialOnlyPutSiteCallWidget = "call_widget"
	DenialOnlyPutSiteRefresher  = "refresher"
	DenialOnlyPutSiteSeed       = "seed"
	// #684 — the apiref paginated full-list (raFullList) cell.
	DenialOnlyPutSiteRAFullList = "ra_full_list"
)

// DenialOnlyPutSites is the closed site set, in emit order.
var DenialOnlyPutSites = []string{
	DenialOnlyPutSiteCallRA, DenialOnlyPutSiteCallWidget, DenialOnlyPutSiteRefresher, DenialOnlyPutSiteSeed,
	DenialOnlyPutSiteRAFullList,
}

var (
	denialOnlyPutMu sync.Mutex
	denialOnlyPut   = newDenialOnlyPut()
)

func newDenialOnlyPut() map[string]uint64 {
	m := make(map[string]uint64, len(DenialOnlyPutSites))
	for _, s := range DenialOnlyPutSites {
		m[s] = 0
	}
	return m
}

// RecordDenialOnlyPut counts one denial-only result admitted to a Put at site.
// A site outside the closed set is dropped.
func RecordDenialOnlyPut(site string) {
	denialOnlyPutMu.Lock()
	if _, ok := denialOnlyPut[site]; ok {
		denialOnlyPut[site]++
	}
	denialOnlyPutMu.Unlock()
}

// DenialOnlyPutCount is one {site} cell.
type DenialOnlyPutCount struct {
	Site  string
	Count uint64
}

// DenialOnlyPutSnapshot returns every site cell, zeros included.
func DenialOnlyPutSnapshot() []DenialOnlyPutCount {
	denialOnlyPutMu.Lock()
	defer denialOnlyPutMu.Unlock()
	out := make([]DenialOnlyPutCount, 0, len(DenialOnlyPutSites))
	for _, s := range DenialOnlyPutSites {
		out = append(out, DenialOnlyPutCount{Site: s, Count: denialOnlyPut[s]})
	}
	return out
}

// ResetDenialOnlyPutForTest zeroes the breakdown. Tests only.
func ResetDenialOnlyPutForTest() {
	denialOnlyPutMu.Lock()
	denialOnlyPut = newDenialOnlyPut()
	denialOnlyPutMu.Unlock()
}

// CFG-1: published only with the cache on.
func init() {
	if Disabled() {
		return
	}
	expvar.Publish("snowplow_resolved_cache_denial_only_put_total", expvar.Func(func() any {
		m := map[string]uint64{}
		for _, c := range DenialOnlyPutSnapshot() {
			m[c.Site] = c.Count
		}
		return m
	}))
}
