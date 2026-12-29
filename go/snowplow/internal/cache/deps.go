// deps.go — Tag 0.30.8: dependency-tracking layer for the L1 resolved-output cache.
//
// Per implementation plan §"Tag 0.30.8 — What's implemented" and binding
// memory rule feedback_l1_invalidation_delete_only.md:
//
//   - Records which L1 keys depend on which (gvr, namespace, name) tuples
//     (exact-object) and which (gvr, namespace, "*") tuples (list-scope).
//   - Four-bucket lookup on watcher events:
//       1. exact:        (gvr, ns,   name)
//       2. ns-list:      (gvr, ns,   "*")
//       3. cluster-name: (gvr, "",   name)
//       4. cluster-list: (gvr, "",   "*")
//     Union of dependent L1 keys is the action target.
//   - DELETE events evict each dependent L1 key from the resolved-output
//     cache (definite invalidation; the underlying object is gone).
//     DELETE is the ONLY authorised eviction trigger per the binding rule.
//   - UPDATE/PATCH events enqueue each dependent L1 key into the refresher
//     queue (stale-while-revalidate). NEVER evicts.
//   - ADD events are deliberately a no-op for the dep tracker. Pre-flight
//     falsifier on 0.30.7 (probe.log 2026-05-13) showed first nav after
//     namespace ADD already converges to 16/16 calls within 3 s — no
//     ADD-handler scope at this tag.
//
// Bounded: a single int cap (DEPS_MAX_RECORDS, default 1 000 000 forward
// records). Reaching the cap causes new Record calls to be silently
// dropped (cache stays correct via the time-to-live outer net) and the
// summary log emits a one-shot WARN. The cap is intentionally
// conservative — at ~100k L1 entries × ~10 inner-call edges each, the
// expected steady state sits at ~1M records.
//
// Concurrency: forward + reverse indexes are both sync.Map. Per-bucket
// L1-key sets are also sync.Map[l1Key]struct{}. No global mutex — every
// hot path is lock-free. Cleanup (RemoveL1Key) holds no global lock; it
// walks the reverse index for the dropped key and deletes from each
// referenced forward bucket independently.
//
// Why sync.Map (not map+mutex):
//   - hot path is "many readers (OnDelete/OnUpdate) + many writers
//     (Record on every resolve)" with disjoint keys. sync.Map's
//     space-time tradeoff fits this exactly.
//   - cleanup is rare (LRU evict / DELETE) and serial within an L1 key,
//     so the cost of sync.Map.Range is paid only at cleanup time.

package cache

import (
	"context"
	"github.com/krateo-platformops/snowplow/internal/workorigin"
	"log/slog"
	"math"
	"os"
	"strconv"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ctxKeyL1RecordType is the typed empty-struct context key used by
// WithL1KeyContext / L1KeyFromContext. Distinct unexported type so
// external packages cannot collide via raw string keys.
type ctxKeyL1RecordType struct{}

var ctxKeyL1Record = ctxKeyL1RecordType{}

// WithL1KeyContext returns a child context that carries l1Key as the
// resolved-output cache entry currently being populated. The resolver
// reads this via L1KeyFromContext during inner-call dispatch and records
// dep edges so DELETE events on the touched (gvr, ns, name) tuples evict
// the entry from L1.
//
// Empty l1Key is treated as "do not record" — the parent context is
// returned unchanged (saves an allocation and keeps the no-record
// invariant explicit at the call site).
//
// O15 (0.30.110): an empty l1Key is also a loud-fail signal. A caller
// reaching WithL1KeyContext with "" usually means the L1 key was never
// threaded through — a silent dep-recording regression. In production
// this WARNs and bumps recordDroppedNoKey; in test mode it panics so the
// regression cannot ship. The parent context is still returned unchanged
// either way so the no-record invariant downstream is preserved.
//
// Per plan §0.30.94 / Revision 19 "Resolver-side dep recording threaded
// via context.Context". Threading via context.Value avoids adding a
// *RecordingDeps parameter to every signature in the resolver call
// chain (api.Resolve → restactions.Resolve → httpcall.Do).
func WithL1KeyContext(ctx context.Context, l1Key string) context.Context {
	if l1Key == "" {
		loudFailEmptyL1Key(ctx, "WithL1KeyContext")
		return ctx
	}
	if ctx == nil {
		return ctx
	}
	// #375 (option c) — a resolve that sets an L1 key is a resolve-terminal-Put ENTRY.
	// Install the per-resolve dep-gen sink HERE (WithDepGenSink captures startSeq at entry,
	// before any dep read) so EVERY such resolve is guarded STRUCTURALLY — no per-entry
	// drift to enumerate. Each distinct resolve (distinct l1Key) gets its own sink; nested
	// inner-call dispatch PRESERVES the parent ctx (one sink per resolve). A gen-guarded Put
	// whose ctx has no sink (a resolve that Put without setting an L1 key — e.g. a content-
	// populate path keyed directly) is caught by remarkIfDepsMoved's nil-sink detector.
	ctx = WithDepGenSink(context.WithValue(ctx, ctxKeyL1Record, l1Key))
	depGenSinkFromContext(ctx).key = l1Key // #890: this resolve's own key
	return withNarrowScope(ctx, l1Key)     // #603: the key's list-interest scope
}

// DepGenEpochNow returns the current dep-event sequence (#375). A customer handler
// captures it at ENTRY, BEFORE its first read of the dispatched CR (fetchObjectFn), and
// hands it to WithL1KeyContextFromEpoch: the CR is read before the L1 key is known, so
// WithL1KeyContext's own capture would come too late to see an edit of that CR.
func DepGenEpochNow() uint64 { return depEventSeq.Load() }

// DepGenStartSeqFromContext returns the startSeq of ctx's dep-gen sink and true, or 0
// and false when ctx carries no sink (#375 C2). A NESTED resolve whose input was read
// under the ENCLOSING resolve (apiref's RAFullList cell: the RESTAction is fetched under
// the widget ctx before fullCtx exists) hands it to WithL1KeyContextFromEpoch, so its own
// sink starts no later than that read.
func DepGenStartSeqFromContext(ctx context.Context) (uint64, bool) {
	s := depGenSinkFromContext(ctx)
	if s == nil {
		return 0, false
	}
	return s.startSeq, true
}

// WithL1KeyContextFromEpoch is WithL1KeyContext for a resolve whose entry reads came
// BEFORE the key was known (#375, CR self-dep, TL ruling): the sink's startSeq is the
// handler-entry epoch, and pre lists the coordinates already read under it — the
// dispatched CR's self coordinate — which the handler otherwise Records only AFTER the
// accepted Put. An edit of the CR anywhere in [fetch, Put] then remarks the Put.
func WithL1KeyContextFromEpoch(ctx context.Context, l1Key string, epoch uint64, pre ...DepKey) context.Context {
	if l1Key == "" {
		loudFailEmptyL1Key(ctx, "WithL1KeyContextFromEpoch")
		return ctx
	}
	if ctx == nil {
		return ctx
	}
	if now := depEventSeq.Load(); epoch > now {
		epoch = now
	}
	return withNarrowScope(context.WithValue(context.WithValue(ctx, ctxKeyL1Record, l1Key), ctxKeyDepGenSink, &depGenSink{
		startSeq: epoch,
		deps:     append([]DepKey(nil), pre...),
		parent:   depGenSinkFromContext(ctx),
		key:      l1Key, // #890
	}), l1Key) // #603: the key's list-interest scope
}

// loudFailEmptyL1Key implements the O15 empty-l1Key contract: panic in
// test mode (so a missing-key regression cannot ship), WARN + counter in
// production. #1724: there is NO TTL outer net behind this for a tracked entry,
// and the entry cannot be marked incomplete because the key it would belong to
// is exactly what was not threaded; the counter (dropped_no_key) is the detector,
// and a non-zero reading is a wiring defect to fix, not a state to live with.
// The counter
// lives on the Deps() singleton; Deps() is always non-nil.
func loudFailEmptyL1Key(ctx context.Context, callsite string) {
	Deps().recordDroppedNoKey.Add(1)
	if depsTestMode.Load() {
		panic("cache.deps: " + callsite + " called with empty l1Key — " +
			"the L1 key was not threaded through (O15 loud-fail, test mode)")
	}
	slog.WarnContext(ctx, "deps.empty_l1_key",
		slog.String("subsystem", "cache"),
		slog.String("callsite", callsite),
		slog.String("hint", "dep edge dropped — L1 key was not threaded through; "+
			"the resolve's own dependency set is incomplete for this entry (#1724: no TTL backstop for a tracked entry; fix the wiring)"),
	)
}

// SetDepsTestMode flips the O15 test-mode toggle. Exported for the
// cross-package _test.go shim; production code MUST NOT call it. When
// true, an empty-l1Key Record/RecordList/WithL1KeyContext panics instead
// of WARNing. The toggle is a Go variable, never an env var, so a
// customer deployment can never enable process-killing behaviour.
func SetDepsTestMode(on bool) {
	depsTestMode.Store(on)
}

// L1KeyFromContext returns the L1 key attached to ctx by
// WithL1KeyContext. Returns "" when no key was attached (the resolver
// must treat empty as "do not record").
func L1KeyFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(ctxKeyL1Record).(string)
	return v
}

// NOTE — the Ship 0.30.118 WithRefreshBypass / RefreshBypassFromContext
// machinery was REMOVED in Ship F1 (0.30.119). It existed only because
// the Ship E api-stage entry was per-STAGE and the refresher's
// whole-RESTAction re-resolve self-hit it through its own stage loop.
// F1's api-stage entry is per-K8s-CALL content: the refresher
// re-dispatches the one K8s call directly (resolve_populate.go) — it
// never self-Gets a content entry — so the self-hit is structurally
// eliminated and the marker is dead code. Removed in F1, not left inert
// (team decision — no dead code).

// ctxKeyApistageContentResolveType is the typed context key for the
// Ship F1 (0.30.119) apistage-content-resolve marker. Distinct
// unexported type — same collision-safety as the other ctx keys.
type ctxKeyApistageContentResolveType struct{}

var ctxKeyApistageContentResolve = ctxKeyApistageContentResolveType{}

// WithApistageContentResolve returns a child context marked as an
// api-stage CONTENT resolve (Ship F1 — content-keyed cache + serve-time
// RBAC gate). The api-stage resolver sets it on the per-stage resolve
// context when apistage L1 is active; dispatchViaInformer consults it
// via ApistageContentResolveFromContext.
//
// THE INVARIANT it establishes: the api-stage L1 entry is IDENTITY-FREE
// content (Ship F1 ComputeKey drops Username/Groups from the apistage
// key) — it must therefore store UN-GATED content, never one user's
// RBAC-narrowed view. When this marker is set dispatchViaInformer SKIPS
// its inline filterListByRBAC / filterGetByRBAC so the dispatch returns
// the raw, un-narrowed indexer items / object. The per-user RBAC gate
// then runs at a SINGLE site in the stage loop — on BOTH the Get-hit and
// the fresh-dispatch-miss path — before the content lands in dict[id].
// That closes the hit-path leak (pre-F1 the inline gate fired only on a
// miss; a Get-hit served the previous resolver's narrowed view).
//
// Request-path resolves without apistage L1 never carry this marker, so
// dispatchViaInformer gates inline exactly as before — byte-identical.
//
// Mirrors WithRefreshBypass: a context.Value flag, no parameter threaded
// through the resolver call chain. A nil ctx is returned unchanged.
func WithApistageContentResolve(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyApistageContentResolve, true)
}

// ApistageContentResolveFromContext reports whether ctx was marked by
// WithApistageContentResolve — i.e. whether this dispatch feeds an
// identity-free api-stage content entry and must therefore return
// UN-GATED content (the per-user gate runs later, at the stage loop's
// single gate site).
func ApistageContentResolveFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ctxKeyApistageContentResolve).(bool)
	return v
}

// ctxKeyApistagePrewarmType is the typed context key for the Ship F1
// prewarm skip-hook marker. F1 only defines it; Ship F2's SA prewarm
// walk sets it.
type ctxKeyApistagePrewarmType struct{}

var ctxKeyApistagePrewarm = ctxKeyApistagePrewarmType{}

// WithApistagePrewarm returns a child context marked as an api-stage
// PREWARM resolve — Ship F1 defines the marker; Ship F2's SA prewarm
// walk sets it.
//
// A prewarm resolve has NO requester: it resolves navigation as the
// snowplow ServiceAccount purely to POPULATE the identity-free content
// layer. The api-stage content pipeline (apistageContentServe) consults
// this via ApistagePrewarmFromContext: when set it does the content Get
// / un-gated dispatch / Put but SKIPS the per-user RBAC gate and the
// dict[id] assembly — there is no identity to gate against and the
// prewarm discards the resolved dict. Mirrors Ship E's
// (nil,nil)-on-refresh contract: the side effect (a warmed content
// entry) is the whole point; the resolved output is thrown away.
//
// In F1 itself nothing sets this — every resolve is a real request and
// the gate always runs. The marker + the skip-point exist now so F2 is
// a thin, low-risk addition.
func WithApistagePrewarm(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyApistagePrewarm, true)
}

// ctxKeyPrewarmIterSerialType is the typed context key for the Ship F2
// (0.30.125) serial-inner-call marker.
type ctxKeyPrewarmIterSerialType struct{}

var ctxKeyPrewarmIterSerial = ctxKeyPrewarmIterSerialType{}

// WithPrewarmIterSerial returns a child context marked so the RESTAction
// resolver runs inner-call fan-out SERIALLY — iterParallelism returns 1
// for a resolve under this context.
//
// Ship F2 (0.30.125): the SA content-population pass does the full
// per-namespace `dependsOn.iterator` fan-out — the #159 OOM territory.
// (Ship 0.30.127 deleted phase1IteratorCap, so every resolve expands the
// iterator fully; the content pass is no exception.) The content pass is
// behind the 503 readiness gate with no latency budget, so it trades
// wall-clock for peak RSS by forcing the fan-out serial. This is
// CONTEXT-SCOPED — a process-wide RESOLVER_ITER_PARALLELISM=1 would slow
// every real /call; the marker only narrows the prewarm pass.
func WithPrewarmIterSerial(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyPrewarmIterSerial, true)
}

// PrewarmIterSerialFromContext reports whether ctx was marked by
// WithPrewarmIterSerial — i.e. whether the resolver must run inner-call
// fan-out serially (iterParallelism == 1).
func PrewarmIterSerialFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ctxKeyPrewarmIterSerial).(bool)
	return v
}

// ApistagePrewarmFromContext reports whether ctx was marked by
// WithApistagePrewarm — i.e. whether this is an SA prewarm resolve that
// populates the content layer without a per-user gate.
func ApistagePrewarmFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ctxKeyApistagePrewarm).(bool)
	return v
}

// ctxKeyBackgroundResolveType is the typed context key marking a resolve as
// BACKGROUND (non-customer): the refresher re-resolve + the prewarm/seed
// content-population passes. A customer /call carries NO such marker.
type ctxKeyBackgroundResolveType struct{}

var ctxKeyBackgroundResolve = ctxKeyBackgroundResolveType{}

// WithBackgroundResolve marks ctx as a background (non-customer) resolve. The
// aggregate cold-fan-out admission gate (nested_resolve_bound.go) reads it
// through RefDenialOrigin (#720): a BACKGROUND tree is the only kind that waits
// under the memory ceiling, bounded by its own ctx; a CUSTOMER tree never waits
// (owner ruling "No one waits in queue"). Both kinds weigh against the
// aggregate identically once in flight, so customer trees squeeze background.
// This is a code-internal signal, not an operator knob.
func WithBackgroundResolve(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	return workorigin.Stamp(context.WithValue(ctx, ctxKeyBackgroundResolve, true), workorigin.Background) // #1260: the log decorator reads it
}

// BackgroundResolveFromContext reports whether ctx was marked by
// WithBackgroundResolve — i.e. whether this resolve is background (refresher /
// prewarm), which the aggregate admission gate de-prioritises behind customer
// /calls.
func BackgroundResolveFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ctxKeyBackgroundResolve).(bool)
	return v
}

// ctxKeyInformerOnlyReadsType is the typed context key marking a ctx whose
// objects.Get reads MUST be informer-only — the apiserver fallthrough is
// unreachable-by-design and must not be attempted (#101).
type ctxKeyInformerOnlyReadsType struct{}

var ctxKeyInformerOnlyReads = ctxKeyInformerOnlyReadsType{}

// WithInformerOnlyReads marks ctx so objects.Get serves ONLY from the
// in-process informer cache: on any routed-branch fallthrough (GET-miss,
// not-servable, RBAC-denied, parse failure) it returns a NotFound-shaped Err
// INSTEAD of calling getFromAPIServer.
//
// THE DEFECT IT KILLS (#101, docs/refreshes-arming-endpoint-storm-trace-2026-07-04.md).
// The GET /refreshes arming path is authed by middleware.RefreshAuth, which
// attaches UserInfo but DELIBERATELY NO UserConfig (the route "needs no
// <user>-clientconfig Secret lookup", main.go). subscriptionKeyExtras calls
// objects.Get per widget/widgetContent coord to reconstruct the inline-extras
// union; on an informer GET-miss coord the routed branch falls through to
// getFromAPIServer, which dies INSTANTLY at the endpoint read (xcontext.UserConfig
// → "unable to get user endpoint" ERROR + 401-shaped Err) — no I/O, just noise.
// The coord is then fail-closed-skipped anyway. This marker makes the doomed
// fallthrough a quiet NotFound so the skip stays silent; the SERVE SET IS
// UNCHANGED (the fallthrough never succeeded on this endpoint-less route).
//
// It is a GENERIC capability like WithInternalRESTConfig — a ctx-scoped read
// mode, NOT a per-route/resource/user special-case in objects.Get
// (feedback_no_special_cases). Any endpoint-less internal driver that must not
// touch the apiserver can set it.
func WithInformerOnlyReads(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyInformerOnlyReads, true)
}

// InformerOnlyReadsFromContext reports whether ctx was marked by
// WithInformerOnlyReads — i.e. whether objects.Get must skip the apiserver
// fallthrough and return a NotFound-shaped Err instead.
func InformerOnlyReadsFromContext(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(ctxKeyInformerOnlyReads).(bool)
	return v
}

// ctxKeyRefreshTriggerGVRType is the typed context key for the R1 Layer 1
// refresh-trigger-GVR marker.
type ctxKeyRefreshTriggerGVRType struct{}

var ctxKeyRefreshTriggerGVR = ctxKeyRefreshTriggerGVRType{}

// WithRefreshTriggerGVR returns a child context carrying the GVR whose
// dirty-mark TRIGGERED this refresher re-resolve (R1 Layer 1). It is set
// ONLY by the refresher's re-resolve entry point (resolve_populate.go),
// NEVER on a request-path /call — so a marked ctx is structurally proof
// that this resolve is a refresher re-resolve driven by a specific GVR
// event.
//
// THE INVARIANT it establishes: during a refresher re-resolve triggered by
// GVR X, apistageContentServe must NOT serve a stale content HIT for a
// content entry whose OWN dep GVR == X — it must re-dispatch that unit
// fresh, so the whole-RA re-resolve consumes the FRESH input rather than a
// sibling stage's stale content snapshot (the content-shield defect, R1
// §3). The comparison is dep-edge equality (entry's GVR == trigger GVR),
// UNIFORM across every GVR — no per-resource/path special-case
// (feedback_no_special_cases). The request path never carries the marker,
// so apistageContentServe's HIT branch is byte-identical for real /call.
//
// A nil ctx is returned unchanged.
func WithRefreshTriggerGVR(ctx context.Context, gvr schema.GroupVersionResource) context.Context {
	if ctx == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyRefreshTriggerGVR, gvr)
}

// refreshTriggerSet is the multi-GVR form of the R1 Layer 1 marker (#375 B): the
// refresher accumulates EVERY GVR that dirty-marked / remarked a key before its dequeue
// (pre-#375 a second mark overwrote the first, so only the last GVR force-missed).
type refreshTriggerSet []schema.GroupVersionResource

// WithRefreshTriggerGVRs is WithRefreshTriggerGVR for a SET of trigger GVRs (#375 B):
// apistageContentServe force-misses a content cell whose own GVR is ANY member. Zero
// GVRs are dropped; an empty set returns ctx unchanged (no forced miss).
func WithRefreshTriggerGVRs(ctx context.Context, gvrs []schema.GroupVersionResource) context.Context {
	if ctx == nil {
		return ctx
	}
	set := make(refreshTriggerSet, 0, len(gvrs))
	for _, g := range gvrs {
		if !g.Empty() && !containsGVR(set, g) {
			set = append(set, g)
		}
	}
	switch len(set) {
	case 0:
		return ctx
	case 1:
		return context.WithValue(ctx, ctxKeyRefreshTriggerGVR, set[0])
	}
	return context.WithValue(ctx, ctxKeyRefreshTriggerGVR, set)
}

// RefreshTriggerGVRFromContext returns the trigger GVR set by
// WithRefreshTriggerGVR and true, or a zero GVR and false when the ctx is
// not a refresher re-resolve (every request-path /call). For a multi-GVR
// trigger set (WithRefreshTriggerGVRs) it returns the first member; use
// RefreshTriggerHas for the membership test.
func RefreshTriggerGVRFromContext(ctx context.Context) (schema.GroupVersionResource, bool) {
	if ctx == nil {
		return schema.GroupVersionResource{}, false
	}
	switch v := ctx.Value(ctxKeyRefreshTriggerGVR).(type) {
	case schema.GroupVersionResource:
		return v, true
	case refreshTriggerSet:
		if len(v) > 0 {
			return v[0], true
		}
	}
	return schema.GroupVersionResource{}, false
}

// RefreshTriggerHas reports whether gvr is a refresh trigger of this re-resolve
// (single marker or any member of a trigger set). A zero gvr never matches.
// apistageContentServe consults it to decide a forced-miss on dep-edge equality.
func RefreshTriggerHas(ctx context.Context, gvr schema.GroupVersionResource) bool {
	if ctx == nil || gvr.Empty() {
		return false
	}
	switch v := ctx.Value(ctxKeyRefreshTriggerGVR).(type) {
	case schema.GroupVersionResource:
		return v == gvr
	case refreshTriggerSet:
		return containsGVR(v, gvr)
	}
	return false
}

// Dependency env knobs.
const (
	envDepsMaxRecords = "DEPS_MAX_RECORDS"

	defaultDepsMaxRecords int64 = 1_000_000

	// listWildcard is the sentinel Name value indicating list-scope.
	// Picked as "*" to mirror the plan's prose ("name=*"). Real K8s
	// object names cannot contain "*" (validated by apiserver), so
	// there is no namespace collision.
	listWildcard = "*"
)

// depsTestMode, when true, makes the empty-l1Key loud-fail (O15) panic
// instead of WARN+counter. It is a package-private Go variable flipped
// ONLY by the *_test.go shim SetDepsTestMode — never read from an env
// var, so a customer can never accidentally turn process-killing
// behaviour on in production. Default false (production semantics).
var depsTestMode atomic.Bool

// DepKey identifies a (gvr, namespace, name) tuple in the dependency map.
// Name == "*" indicates the bucket is a list-scope dependency rather
// than an exact-object dependency.
type DepKey struct {
	GVR       schema.GroupVersionResource
	Namespace string
	Name      string
}

// keySet is the L1-key set stored under a forward DepKey bucket: a sync.Map plus
// an atomic count of its PLACES, so an empty bucket is found without a scan or a
// lock (enterBucket, leaveBucket).
//
// THE LIFE OF A BUCKET (#1916). A key takes a place before it goes into keys and
// gives it back after it left, so a key in keys means a bucket that is alive and
// in the index. Whoever brings the count to 0 turns it into bucketDead in one
// step; dead is for good. A record that meets a dead bucket starts again with a
// fresh one, so no key can enter a bucket that no event looks at any more.
type keySet struct {
	keys  sync.Map // map[string]any  (l1Key -> its *depSet; struct{}{} until that is known)
	count atomic.Int64
	// floored (#1916) — the bucket's creator has given it the GVR's last-bump floor.
	// Until then lastBumpSeq may lack an event the coordinate saw before the bucket
	// existed (or in the bucket before this one), and the floor judges the coordinate
	// (depMovedSince), as it did without a bucket.
	floored atomic.Bool
	// #375 (option c) — the generation of the LAST dep-event that touched this
	// coordinate's bucket, stamped from the monotonic depEventSeq by the handler-only
	// bumpCoordinateGen (R1: only on a real post-indexer OnObjectEvent, never on the
	// read-only collectMatchesWithDep callers). A resolve captures startSeq at ENTRY;
	// at its accepted Put, lastBumpSeq > startSeq for any recorded dep ⇒ the dep moved
	// DURING the resolve ⇒ PUT-THEN-REMARK. Atomic; read lock-free by the Put-check.
	lastBumpSeq atomic.Uint64
}

// bucketDead is the count of a bucket that was empty once. Far enough below zero
// that no number of records arriving at a dead bucket brings it back to life.
const bucketDead = math.MinInt64 / 2

// reserve takes a place in the bucket, or reports that the bucket is dead.
func (ks *keySet) reserve() bool { return ks.count.Add(1) > 0 }

// depEventSeq is the process-global monotonic dep-event sequence (#375 option c).
// bumpCoordinateGen advances it once per real OnObjectEvent and stamps the value onto
// the changed coordinate's forward buckets' lastBumpSeq. A resolve snapshots it at ENTRY
// (startSeq, via WithDepGenSink); the accepted-Put check compares recorded deps'
// lastBumpSeq against startSeq (strictly >, since the seq is monotone).
var depEventSeq atomic.Uint64

// depGenSink is the per-resolve dep-generation sink (#375 option c). Installed at a
// resolve-terminal-Put ENTRY via WithDepGenSink, which captures startSeq BEFORE any dep
// read. recordInternal appends each recorded DepKey (gated on the sink being present, like
// the activeCaptures tap). remarkIfDepsMoved reads it on the accepted Put.
type depGenSink struct {
	startSeq uint64
	mu       sync.Mutex
	deps     []DepKey
	// parent is the enclosing resolve's sink when this is a CHILD sink installed by
	// WithContentDepGenSink (#375 A): a content cell Put nested inside an outer resolve.
	// recordInternal appends to the child AND every ancestor, so the outer resolve's
	// Put-check still sees every dep its nested content reads recorded.
	parent *depGenSink
	// edgeDropped (#1724) — an edge of THIS resolve's key was dropped at
	// DEPS_MAX_RECORDS (recordInternal's cap branch), or can never be marked: the
	// type is a version its CRD dropped, and nobody watches it (#1921,
	// refuseUnservedVersion). The Put this resolve makes
	// copies it onto the entry (putPreamble), so the entry is untracked for its
	// whole life whatever became of the tracker-side marker. Owned by the resolve:
	// it dies with the sink.
	edgeDropped atomic.Bool
	// seen dedups deps (a resolve re-Records the same coordinate many times, and every
	// Record is appended to each ancestor sink). Lazily initialised under mu.
	seen map[DepKey]bool // value: recorded under the sink's own key (#890)
	// unread (#1883, unread_lists.go): the lists this resolve names and does not
	// depend on. Metadata for a gauge; never an edge.
	unread map[DepKey]struct{}
	// #375 C3 — the post-Put window. Set by remarkIfDepsMoved on an ACCEPTED gen-guarded
	// Put checked against this sink: putKey is the key that was Put, checkedSeq the
	// dep-event seq at the check, putRemarked whether that check (or a later re-check)
	// already remarked putKey. A dep Recorded for putKey AFTER the Put (the content /
	// customer handlers Record only on accept, #189) has no edge during
	// [check, Record): an event there dirty-marks nothing on a cold cell. recordInternal
	// therefore re-checks such a Record against checkedSeq and remarks putKey once.
	putKey      string
	checkedSeq  uint64
	putRemarked bool
	// #411 C1 — per-dep AS-OF floor for deps whose body this resolve did NOT read
	// itself but reused (a SeedResolveMemo hit): the memo entry's Stamp, i.e. the
	// producer's entry epoch. remarkIfDepsMoved checks such a dep against
	// min(startSeq, asOf[dk]) instead of startSeq, closing the torn
	// [depEventSeq.Add → bucket stamp] window: a hitter whose startSeq already
	// includes event s, but whose memo Load ran before s's bucket stamp, took a
	// valid hit on the pre-s body; against startSeq (= s) the bucket (= s) reads
	// "not moved", against the memo's Stamp (< s) it reads moved → remark. Only
	// the replayed deps carry a floor; every other dep keeps startSeq (no
	// spurious remarks). Lazily initialised under mu.
	asOf map[DepKey]uint64
	// putBoot (#408) records that putKey's Put came through the boot carrier
	// (PutThenRemark), so a C3 re-check remark is attributed to it too.
	putBoot bool
	// layered — #406: the (raKey, contentVersion) cell sources this resolve Go-sliced (apiref
	// fast path, NoteRAFullListSlice), captured by the SeedResolveMemo for its hit
	// siblings (LayeredSourcesMark / LayeredSourcesSince).
	layered []layeredSource
	// served — #643: the L1 cells this resolve SERVED a body from (ServeCell),
	// each with its Put identity and the deps it covers. A declined-external
	// mark folds them in: the mark retires when a served cell is re-Put or gone.
	served []ServedCell
	// key / ownN — #890: the L1 key this resolve populates (set by WithL1KeyContext*;
	// "" for a content child sink), and how many of the deps this resolve recorded
	// UNDER that key — the edges an accepted write of key re-asserts if a
	// concurrent strip took them (reassertOwnEdges). Which deps are own is the
	// value of seen (true = recorded under key): no second map, no second slice.
	key  string
	ownN int
	// ownDS / ownStripped — #890: the key's edge set (the reverse-index *depSet)
	// this resolve's first own record found, and whether a later own record found
	// a different one. RemoveL1Key — the only writer that deletes a key's edge set
	// — removes that *depSet, and the next record creates a new one; so "the key's
	// edge set is still ownDS and never changed" means no strip touched the key
	// since this resolve recorded under it, and the accepted write has nothing to
	// re-assert. Lock-free (one CAS per own record at most).
	ownDS       atomic.Pointer[depSet]
	ownStripped atomic.Bool
}

// noteOwnDepSet records the key's edge-set identity seen by an own record.
func (s *depGenSink) noteOwnDepSet(ds *depSet) {
	if cur := s.ownDS.Load(); cur == nil {
		if s.ownDS.CompareAndSwap(nil, ds) {
			return
		}
		cur = s.ownDS.Load()
		if cur != ds {
			s.ownStripped.Store(true)
		}
	} else if cur != ds {
		s.ownStripped.Store(true)
	}
}

// addOwnLocked marks dk (already added by addDepLocked) as recorded under the
// sink's own key. Caller holds s.mu.
func (s *depGenSink) addOwnLocked(dk DepKey) {
	if own := s.seen[dk]; !own {
		s.seen[dk] = true
		s.ownN++
	}
}

// ownDepsLocked returns the deps recorded under the sink's own key. Caller holds s.mu.
func (s *depGenSink) ownDepsLocked() []DepKey {
	// No capacity hint: this runs only on the full check (after a strip), never
	// on the skip path, so growing by append costs nothing that matters.
	var out []DepKey
	for _, dk := range s.deps {
		if s.seen[dk] {
			out = append(out, dk)
		}
	}
	return out
}

// addDepLocked appends dk unless already present. Caller holds s.mu.
func (s *depGenSink) addDepLocked(dk DepKey) {
	if s.seen == nil {
		s.seen = make(map[DepKey]bool, len(s.deps)+4)
		for _, d := range s.deps {
			s.seen[d] = false
		}
	}
	if _, dup := s.seen[dk]; dup {
		return
	}
	s.seen[dk] = false
	s.deps = append(s.deps, dk)
}

type ctxKeyDepGenSinkType struct{}

var ctxKeyDepGenSink = ctxKeyDepGenSinkType{}

// WithDepGenSink installs a per-resolve dep-gen sink on ctx and snapshots startSeq at
// resolve ENTRY (before any data read) — the (c) capture point. Call ONCE at each
// resolve-terminal-Put entry (resolve.go, apiref, resolve_populate, boot seed, reseed
// core). A gen-guarded Put whose ctx has NO sink is a drifted entry (see remarkIfDepsMoved).
func WithDepGenSink(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	// Chain to an enclosing resolve's sink (a nested WithL1KeyContext — resolve:true
	// nested dispatch, apiref's RAFullList fullCtx): the nested resolve's Records also
	// reach the outer resolve's Put-check, because the outer body embeds the nested output.
	return context.WithValue(ctx, ctxKeyDepGenSink, &depGenSink{
		startSeq: depEventSeq.Load(),
		parent:   depGenSinkFromContext(ctx),
	})
}

// WithContentDepGenSink installs a CHILD dep-gen sink for an identity-free CONTENT cell
// (apistage content) whose fetch + gen-guarded Put run NESTED
// inside an outer resolve (#375 A, TL ruling). Call it at the content cell's own resolve
// entry — BEFORE its data read. It:
//   - captures the cell's OWN startSeq (the (c) capture point for the cell);
//   - PRE-DECLARES the cell's own coordinate (gvr, namespace, name; name "" = LIST
//     wildcard) — the cell Records its dep only AFTER its accepted Put (#189: no edge for
//     a refused Put), so without the pre-declaration the Put-check could never see it;
//   - chains to the outer sink (parent), so Records made under the child still reach the
//     outer resolve's Put-check.
//
// The content PutIfGen then checks exactly the cell's own coordinate against the cell's
// own entry seq — no false positives from the outer resolve's unrelated deps.
func WithContentDepGenSink(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) context.Context {
	if ctx == nil {
		return ctx
	}
	if name == "" {
		name = listWildcard
	}
	return context.WithValue(ctx, ctxKeyDepGenSink, &depGenSink{
		startSeq: depEventSeq.Load(),
		deps:     []DepKey{{GVR: gvr, Namespace: namespace, Name: name}},
		parent:   depGenSinkFromContext(ctx),
	})
}

func depGenSinkFromContext(ctx context.Context) *depGenSink {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(ctxKeyDepGenSink).(*depGenSink)
	return s
}

// unguardedPutHook is a test-build seam: when non-nil it fires on a nil-sink accepted
// gen-guarded Put (a drifted resolve-entry). Production leaves it nil (the drift is
// handled by the detector counter + a one-shot remark); the test build sets it to fail
// loudly so a missed resolve-entry sink-install goes RED in CI (#375 (B)).
//
// Atomic so a test can install/clear it while Puts run on other goroutines (-race).
var unguardedPutHook atomic.Pointer[func(l1Key string)]

// depGenRemarkObserver is a test-build seam (nil in production): when non-nil it is told
// every PUT-THEN-REMARK remarkIfDepsMoved fires, with the reason ("moved" | "nil_sink").
// The remark itself (EnqueueRefresh) is unchanged; this only lets arms COUNT remarks on a
// channel distinct from the dirty-mark fan-out (which goes through enqueueFn).
var depGenRemarkObserver atomic.Pointer[func(l1Key, reason string)]

func observeDepGenRemark(l1Key, reason string) {
	if fn := depGenRemarkObserver.Load(); fn != nil {
		(*fn)(l1Key, reason)
	}
}

// depSet is the DepKey set stored under a reverse l1Key index entry.
// Same shape as keySet — sync.Map + count.
type depSet struct {
	deps  sync.Map // DepKey -> struct{}, *edgeInterest or *edgeNarrow (deps_list_interest.go)
	count atomic.Int64
	// class is the key's CacheEntryClass (#479 1b / #603 PR-0), learned from
	// the store: by a try-lock peek when this depSet is created and by the
	// store's class note on every accepted store of the key. A key's class is
	// folded into the key hash (ComputeKey), so it can never change for a key —
	// a stale depSet pointer on a forward edge still names the right class.
	// Holds a dmEntryClassIndex; 0 (the zero value) = not learned (yet), and
	// the mark is then attributed "unknown".
	classIdx atomic.Uint32
	// incomplete (#1724) — at least one edge of this key was DROPPED at
	// DEPS_MAX_RECORDS (recordInternal's cap branch). The key's dependency set
	// is then not the whole of what its body read, so nothing can promise that
	// every input change reaches it: the entry is UNTRACKED and keeps the TTL
	// and max-entry-age bounds (EntryTracked). A drop is always remembered, even
	// for a key with no edge yet (the cap branch creates the set), so a key whose
	// first edge was dropped cannot become tracked by a later edge. Dies with
	// the set (RemoveL1Key).
	incomplete atomic.Bool
	// gone (#1916) — the set is out of the reverse index and its edges are being
	// taken out of their buckets (RemoveL1Key). Set before that walk starts, so an
	// edge added to a set that is not gone yet is seen by the walk (addEdge).
	gone atomic.Bool
}

// entryClassIdx returns the learned class index, or the unknown index when not
// learned. Nil-safe.
func (ds *depSet) entryClassIdx() uint32 {
	if ds == nil {
		return dmEntryClassUnknownIdx
	}
	return ds.classIdx.Load()
}

// setEntryClass records a raw CacheEntryClass ("" is ignored: never unlearn).
func (ds *depSet) setEntryClass(class string) {
	if ds == nil || class == "" {
		return
	}
	if idx := dmEntryClassIndex(class); ds.classIdx.Load() != idx {
		ds.classIdx.Store(idx)
	}
}

// captureSlot holds the STACK of OPEN capture buffers for one l1Key (issue
// #277 / edge-3 — DECISION 1, [C2-B]). Each *[]DepKey is a distinct capture's
// buffer; recordInternal's tapCapture appends every DepKey recorded under the
// key to EVERY buffer in the stack, so an outer (nested) capture observes an
// inner capture's edges, and two concurrent non-nested captures each observe
// the key's edges (benign over-capture — same key ⇒ same edge set ⇒ idempotent
// replay). slot.mu serialises append/tap/prune; the buffer POINTER is the
// capture handle so EndCapture is unambiguous even with duplicate edge sets.
type captureSlot struct {
	mu   sync.Mutex
	bufs []*[]DepKey
}

// DepTracker is the package-private dependency map. The exported entry
// point is the package-level singleton accessed via Deps(); production
// code MUST NOT instantiate DepTracker directly so the eviction +
// refresher hooks share a single state.
type DepTracker struct {
	// forward: DepKey -> *keySet
	forward sync.Map
	// reverse: l1Key -> *depSet
	reverse sync.Map

	// #603 PR-0 — create-time class peeks (tryPeekEntryClass) attempted, and
	// those that learned a class. Test-visible only (no expvar/OTLP): they pin
	// that the peek, which takes the customer-facing c.mu, runs once per NEW
	// depSet and not once per refresh (#564).
	classPeekAttempts atomic.Uint64
	classPeekLearned  atomic.Uint64

	// captures is the edge-3 serve-seam dep-capture registry (issue #277 + the
	// C2 carrier): l1Key -> *captureSlot. recordInternal taps every OPEN buffer
	// for the key at the TOP (before the dedup early-return, [C2-A]), so a
	// capture observes every edge recorded under the key while it is open —
	// INCLUDING edges written by ReplayEdges, which routes through
	// Record/RecordList→recordInternal ([C1-A]). This is how a memo-MISS body
	// produced by the 4a fast path (whose edge-3 is REPLAYED, not resolved)
	// still yields a NON-EMPTY captured dep set for the seed-resolve memo.
	captures sync.Map
	// activeCaptures is the lock-free fast-path gate: recordInternal Loads it
	// once and skips the whole tap path (and its map lookup) whenever no
	// capture is open anywhere, so the hot record path pays a single atomic
	// load in the overwhelmingly common no-capture case.
	activeCaptures atomic.Int64

	// #375 (B) — DETECTOR: accepted gen-guarded Puts whose resolve ctx carried NO
	// dep-gen sink (a resolve-entry that drifted = didn't install one). Expected 0;
	// non-zero ⇒ an unguarded resolve path. Hand-wired to OTLP + expvar.
	unguardedPutTotal atomic.Uint64

	// #408 — moved remarks: PUT-THEN-REMARKs fired because a dep the resolve recorded
	// moved during it (reasons "moved" and "moved_after_put"; the nil-sink drift is
	// unguardedPutTotal), one atomic PER CARRIER: movedRemarkBootTotal for the pre-readyz
	// boot carrier (PutThenRemark), movedRemarkGuardedTotal for the IfGen methods. Each
	// remark bumps exactly one of them, so each OTLP series (an ObservableCounter) is
	// monotonic on its own; the total is DERIVED as guarded + boot, never the reverse (a
	// total-first derivation of guarded could over-read between two increments and then
	// decrease, which a backend reads as a counter reset). Each remark is one refresher
	// enqueue. A DIAGNOSTIC (zero is health), on expvar snowplow_deps + OTLP
	// snowplow_deps_moved_remark_total{carrier}.
	movedRemarkGuardedTotal atomic.Uint64
	movedRemarkBootTotal    atomic.Uint64

	// #375 (option c, fix ii — TL ruling) — per-GVR floor: the depEventSeq of the LAST
	// OnObjectEvent on ANY coordinate of the GVR (gvr -> *atomic.Uint64). bumpCoordinateGen
	// stamps only EXISTING forward buckets, and an empty bucket is pruned, so a COLD
	// coordinate (no dependent at event time) would otherwise be created later by
	// recordInternal with lastBumpSeq=0 and a [entry,Record] churn on it would go unseen.
	// A newly created bucket inherits this floor instead. Bounded by the number of GVRs
	// that ever produced a dep event (not a per-coordinate map).
	gvrLastBump sync.Map

	// gvrLastTypeBump — #765: the depEventSeq of the LAST type-level event on the GVR
	// (bumpResourceTypeGen: watched / removed),
	// gvr -> *atomic.Uint64. ContentStampCovers checks it beside the bucket, so a type
	// event since a content cell's read always re-fills it. Bounded by the GVRs that ever
	// produced a type event.
	gvrLastTypeBump sync.Map

	// goneTypes — the types that were taken away and that no CRD serves since
	// (gone_type.go), gvr -> struct{}. Bounded like gvrLastTypeBump.
	goneTypes sync.Map

	// totalRecords is the global record count — bounded by maxRecords.
	totalRecords atomic.Int64
	maxRecords   int64

	// coordinates is the number of live buckets in the forward index, i.e.
	// DISTINCT dependency coordinates (GVR, namespace, name). #239.
	//
	// WHY IT IS COUNTED RATHER THAN DERIVED. The #239 scaling conclusion —
	// that dirty-mark fan-out grows LINEARLY with cohort count, because
	// coordinates are a property of the CLUSTER while L1 entries are a
	// property of COHORTS x WIDGETS — rests on a coordinate count of ~364
	// that was DERIVED as edges divided by measured fan-out, never measured.
	// That single number decides whether the finding is a scaling wall or
	// arithmetic, and the issue names instrumenting it as the thing that would
	// falsify the conclusion: if a real count showed coordinates growing with
	// cohorts, the scaling conclusion collapses.
	//
	// READ IT AGAINST `records`, ALWAYS. Alone it says nothing, and its zero
	// is not a health reading: zero coordinates with zero records is an empty
	// tracker (cache off, or boot). The PAIR is the instrument —
	// records/coordinates is the fan-out multiplier, and it is that ratio's
	// behaviour as cohorts grow that answers #239.
	//
	// O(1), maintained at the two bucket-lifecycle sites rather than by
	// ranging the forward map: a sync.Map walk over 90K+ edges on every OTLP
	// collection is not a cost a gauge should carry.
	//
	// EXACT ACROSS THE CAP ROLLBACK (#242). A Record that hits the record cap
	// takes its key out of the bucket and gives its place back; the last place
	// given back removes the bucket and undoes the coordinates.Add(1)
	// (leaveBucket). So an empty keySet is never left behind and `coordinates`
	// counts only live buckets, whatever dropped_cap is.
	coordinates atomic.Int64

	// Falsifier counters (atomic; safe to read without holding anything).
	recordTotal        atomic.Uint64
	recordDroppedCap   atomic.Uint64
	recordDroppedNoKey atomic.Uint64 // O15: Record*/WithL1KeyContext with empty l1Key
	evictDeleteTotal   atomic.Uint64 // L1 self-representation evictions (OnDelete ONLY — the H1 live discriminator)
	evictSelfGoneTotal atomic.Uint64 // 1.12.5 #187: evictions from a confirmed self-object 404 (EvictSelfGone)
	// 1.12.7 observability — onObjectEventDegradedNoEvict counts DEGRADED
	// verdicts that reached at least one dependent entry and therefore evicted
	// NOTHING. The degrade itself is already logged at WARN and counted
	// (probe_unknown_degraded_total); what was invisible is its CONSEQUENCE —
	// that an eviction decision was deferred to the refresher for entries that
	// actually exist. Counted per EVENT, and only when the match set is
	// non-empty: a degraded verdict naming a coordinate nothing depends on
	// cost nothing, and counting it would bury the cases that did.
	onObjectEventDegradedNoEvict atomic.Uint64
	// (#547 retired evictDropPointTotal with the drop-point eviction itself: a
	// non-404 deterministic failure now leaves the cell KNOWN-STALE.)
	dirtyMarkTotal     atomic.Uint64 // dirty-marks (OnAdd/OnUpdate + OnDelete non-self)
	enqueueUpdateTotal atomic.Uint64 // refresh enqueues triggered by OnUpdate
	removeL1Total      atomic.Uint64 // RemoveL1Key calls (LRU + DELETE cleanup)
	// reassertedEdgesTotal — #890: edges an accepted write re-recorded because a
	// concurrent strip of its then non-resident key had taken them (test seam).
	reassertedEdgesTotal atomic.Uint64
	// reassertCheckedTotal — #890: accepted writes that had to check their own
	// edges because a strip touched the key since the resolve recorded (test seam).
	reassertCheckedTotal atomic.Uint64

	// #603 PR-2 / #765 option B — the list-interest SHADOW (deps_list_interest.go):
	// per-edge interest, the handler-side masks' registry, the would-avoid
	// decisions and the would-change audit. Observes only; never changes a mark.
	narrow *listNarrow

	// #239 dirty-mark attribution: the {path,cause,class} distribution, per-
	// submit-source counts, fan-out denominator and /debug/vars-only GVR
	// drill-down. recordDirtyMarks is the SINGLE writer of dirtyMarkTotal AND
	// the buckets, so Σ buckets == dirtyMarkTotal by construction.
	dmAttr *dmAttribution

	// One-shot WARN flag for cap reached. We only want to log once
	// (process lifetime) so the log file doesn't fill with the same
	// line every record under steady-state pressure.
	capWarned atomic.Bool

	// store is the L1 resolved-output cache instance OnDelete evicts
	// from. Wired by SetDepTrackerStore; nil-safe (lookups still
	// record, but OnDelete becomes a no-op until the store is wired,
	// which is fine for unit tests that exercise the dep tracker
	// alone).
	storeMu sync.RWMutex
	store   *ResolvedCacheStore

	// enqueueFn is the refresher hook OnUpdate calls. Wired by
	// SetRefreshHook; nil-safe (OnUpdate becomes a no-op). R1 Layer 1: the
	// hook now also receives the GVR whose event triggered the dirty-mark,
	// so the refresher can carry it to the re-resolve (WithRefreshTriggerGVR)
	// for the dep-edge-equality forced-miss.
	enqueueMu sync.RWMutex
	enqueueFn func(l1Key string, triggerGVR schema.GroupVersionResource)
	// mergeTriggersFn (#375 B) merges one more trigger GVR into l1Key's pending
	// trigger set WITHOUT enqueueing — so a remark carrying several moved GVRs is still
	// ONE enqueue. Wired by the refresher via SetRefreshTriggerMergeHook; nil-safe.
	mergeTriggersFn func(l1Key string, triggerGVR schema.GroupVersionResource)
	// enqueueMultiFn (#383) is the refresher's multi-trigger dirty-mark hook: ONE call
	// carries every trigger GVR of a remark, so the refresher decides residency ONCE for
	// the whole remark (merge + enqueue, or drop). Preferred by enqueueRemark over the
	// merge-then-hook sequence, which made a separate residency decision per trigger.
	// Wired by the refresher via SetRefreshMultiTriggerHook; nil-safe.
	enqueueMultiFn func(l1Key string, last schema.GroupVersionResource, earlier []schema.GroupVersionResource)
}

// SetRefreshMultiTriggerHook installs the refresher's multi-trigger dirty-mark hook
// (#383). fn receives the key, its last trigger GVR and any earlier ones.
func (d *DepTracker) SetRefreshMultiTriggerHook(fn func(l1Key string, last schema.GroupVersionResource, earlier []schema.GroupVersionResource)) {
	d.enqueueMu.Lock()
	d.enqueueMultiFn = fn
	d.enqueueMu.Unlock()
}

// SetRefreshTriggerMergeHook installs the refresher's trigger-set merge (#375 B).
// Used together with SetRefreshHook by StartRefresher.
func (d *DepTracker) SetRefreshTriggerMergeHook(fn func(l1Key string, triggerGVR schema.GroupVersionResource)) {
	d.enqueueMu.Lock()
	d.mergeTriggersFn = fn
	d.enqueueMu.Unlock()
}

// depsInstance is the singleton — lazily initialised on first call to
// Deps(). The ResolvedCache singleton wiring (resolved.go) installs the
// cache store as soon as it constructs the cache; the refresher startup
// installs the enqueue hook.
var (
	depsInstance *DepTracker
	depsOnce     sync.Once
)

// Deps returns the process-wide dependency tracker, lazily initialising
// it on first use. Always non-nil — the tracker is cheap to allocate
// even when L1 is disabled (it just never sees Record calls).
func Deps() *DepTracker {
	depsOnce.Do(func() {
		depsInstance = newDepTracker(
			int64BytesFromEnv(envDepsMaxRecords, defaultDepsMaxRecords),
		)
	})
	return depsInstance
}

func newDepTracker(maxRecords int64) *DepTracker {
	if maxRecords <= 0 {
		maxRecords = defaultDepsMaxRecords
	}
	return &DepTracker{
		maxRecords: maxRecords,
		dmAttr:     newDMAttribution(),
		narrow:     newListNarrow(),
	}
}

// SetStore wires the L1 resolved-output cache the tracker evicts from
// on DELETE events. Safe to call multiple times; later calls replace
// the earlier wiring (used by tests).
//
// Production wiring lives in ResolvedCache(): once the singleton is
// built, it calls Deps().SetStore(self). The cache then knows to call
// Deps().RemoveL1Key when LRU eviction drops an entry, so dep records
// don't outlive their L1 entry.
func (d *DepTracker) SetStore(s *ResolvedCacheStore) {
	d.storeMu.Lock()
	d.store = s
	d.storeMu.Unlock()
	// 1.12.7 F6a — the store strips dep edges inside its delete primitive and
	// must strip them from THIS tracker, not from the process singleton. A
	// hook, not a back-pointer: the store needs the operation, not the owner.
	//
	// A nil store installs nothing — there is no store to wire, and the store
	// this tracker was previously pointed at is not reachable from here to
	// unwire. That is harmless: an unhooked store still strips, through the
	// singleton fallback in stripDepEdges. No production caller passes nil; the
	// single production call site is resolved.go's, with a real store.
	if s != nil {
		s.setDepStripHook(d.RemoveL1Key)
		s.setEntryClassHook(d.noteEntryClass)
	}
}

// noteEntryClass is the store's class note (#479 1b / #603 PR-0): record the
// class of a just-stored key on its depSet, when the key has edges. Lock-free
// (one sync.Map Load); called under the store mutex, so it must never call
// back into the store.
func (d *DepTracker) noteEntryClass(l1Key, class string) {
	if dsI, ok := d.reverse.Load(l1Key); ok {
		dsI.(*depSet).setEntryClass(class)
	}
}

// SetRefreshHook wires the refresher enqueue function. Safe to call
// multiple times; later calls replace the earlier wiring.
//
// The hook is called with an L1 key string + the GVR whose event matched
// this dependent entry (R1 Layer 1 — the trigger GVR), for each dependent
// entry matched by OnUpdate/OnAdd/OnDelete. The refresher is responsible
// for dedup, ordering, and the actual re-resolve, and carries the trigger
// GVR to the re-resolve so apistageContentServe can force-miss a content
// entry keyed on that same GVR.
//
// It also CLEARS the multi-trigger hook (#383): a multi-trigger hook belongs to the
// single hook it was installed with, and a later SetRefreshHook (a test recorder, a
// re-wiring) must receive the remarks too, not have them diverted to a stale multi
// hook. The refresher installs its multi hook right after its SetRefreshHook.
func (d *DepTracker) SetRefreshHook(fn func(l1Key string, triggerGVR schema.GroupVersionResource)) {
	d.enqueueMu.Lock()
	d.enqueueFn = fn
	d.enqueueMultiFn = nil
	d.enqueueMu.Unlock()
}

// Record stores an exact-object dependency edge: l1Key depends on
// (gvr, namespace, name). Idempotent: repeated calls with the same
// arguments are no-ops after the first. Sub-microsecond hot-path cost: a few
// sync.Map operations and atomics, no lock of our own on the bucket.
//
// When the global record cap is reached, the call is silently dropped
// (counter `record_dropped_cap_total` increments). The first cap-hit
// also emits a one-shot WARN log line.
func (d *DepTracker) Record(ctx context.Context, l1Key string, gvr schema.GroupVersionResource, namespace, name string) {
	if d == nil {
		return
	}
	// #443 (a) — an inert (dry-run) resolve persists nothing.
	if Inert(ctx) {
		return
	}
	if l1Key == "" {
		// O15: a Record call with no L1 key is an unambiguous bug — a
		// DepKey with nowhere to attach it. Loud-fail.
		loudFailEmptyL1Key(ctx, "Record")
		return
	}
	if name == "" {
		// Empty name + non-empty namespace is meaningless — guard
		// against accidental "ns-only" records. Callers wanting
		// list-scope must use RecordList explicitly.
		return
	}
	d.recordInternal(ctx, l1Key, DepKey{GVR: gvr, Namespace: namespace, Name: name})
}

// RecordList stores a list-scope dependency edge: l1Key depends on
// every object of (gvr) in namespace (or cluster-wide when namespace is
// ""). Internally encodes the bucket as (gvr, namespace, "*").
func (d *DepTracker) RecordList(ctx context.Context, l1Key string, gvr schema.GroupVersionResource, namespace string) {
	if d == nil {
		return
	}
	// #443 (a) — an inert (dry-run) resolve persists nothing.
	if Inert(ctx) {
		return
	}
	if l1Key == "" {
		// O15: same loud-fail as Record — a list-scope edge with no L1
		// key cannot be attached anywhere.
		loudFailEmptyL1Key(ctx, "RecordList")
		return
	}
	d.recordInternal(ctx, l1Key, DepKey{GVR: gvr, Namespace: namespace, Name: listWildcard})
}

// recordInternal is the shared body of Record + RecordList. Idempotent;
// honours the global cap.
func (d *DepTracker) recordInternal(ctx context.Context, l1Key string, dk DepKey) {
	d.recordInternalMode(ctx, l1Key, dk, recordPlain)
}

// recordInternalMode is recordInternal with the #603 PR-2 interest mode. The
// mode decides ONLY the reverse-index value of a list edge (deps_list_interest.go):
// the forward index, the dedup, the cap and every counter are the same for both.
func (d *DepTracker) recordInternalMode(ctx context.Context, l1Key string, dk DepKey, mode recordMode) {
	// #375 (option c) — append the recorded dep to the per-resolve sink (installed at
	// resolve ENTRY via WithDepGenSink), gated like the capture tap below. The accepted-
	// Put check (remarkIfDepsMoved) compares each recorded dep's bucket lastBumpSeq to
	// startSeq. Appended BEFORE the dedup early-return so the resolve's dep set is complete.
	var recheck, ownSink *depGenSink
	for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
		s.mu.Lock()
		s.addDepLocked(dk)
		if s.key != "" && s.key == l1Key {
			s.addOwnLocked(dk) // #890
			if ownSink == nil {
				ownSink = s
			}
		}
		if recheck == nil && s.putKey != "" && s.putKey == l1Key && !s.putRemarked {
			recheck = s // #375 C3: a Record for a key this sink's resolve already Put
		}
		s.mu.Unlock()
	}
	if recheck != nil {
		// After the edge is in place (deferred past the forward insert below), so an
		// event is then either seen by this re-check or dirty-marks through the edge.
		defer d.recheckAfterPutRecord(ctx, recheck, l1Key, dk)
	}
	// [C2-A] edge-3 capture tap — at the VERY TOP, BEFORE the forward
	// LoadOrStore and the idempotent dedup early-return below. An idempotent
	// re-Record (an edge the key already holds) still BELONGS in an open
	// capture: the memo's stored dep set must be COMPLETE, and a replayed edge
	// the widget key happened to already carry would otherwise be dropped. The
	// tap is gated on the lock-free activeCaptures counter so the common
	// no-capture record pays only one atomic load.
	if d.activeCaptures.Load() > 0 {
		d.tapCapture(l1Key, dk)
	}
	// Forward: DepKey -> *keySet[l1Key]
	ks, edge, held := d.enterBucket(dk, l1Key)
	if held {
		// #603 PR-2 — a plain re-record widens a narrowable list edge for good.
		// The reverse value may not be in place yet (the committing Record is
		// between its forward and reverse inserts): place it ourselves, so a
		// plain record is never lost to that window.
		if dk.Name == listWildcard && mode != recordNarrowable {
			d.addEdge(ks, l1Key, dk, mode, ownSink)
		}
		// #890 FU-1 — the edge already existed (a refresher re-resolve of a resident
		// key, a seed re-Put, two fills at once): this resolve's records are all
		// dedups, so note the key's CURRENT edge set here too, or the accepted
		// write would find no identity to compare and take the full check.
		if ownSink != nil {
			if dsI, ok := d.reverse.Load(l1Key); ok {
				ds := dsI.(*depSet)
				ownSink.noteOwnDepSet(ds)
				if edge != any(ds) {
					// #1916 — the edge belongs to another edge set than the key's current
					// one: a strip has taken the old set and has not reached this edge yet,
					// or another record of it is not finished. It may go, and the set we
					// noted would not show it.
					ownSink.ownStripped.Store(true)
				}
			} else {
				// No edge set to name (another record is between its forward and
				// reverse inserts, or a strip just removed it): this resolve cannot
				// tell later that nothing stripped its dedup'd edge, so its write
				// takes the full check.
				ownSink.ownStripped.Store(true)
			}
		}
		return // already recorded — idempotent no-op
	}
	fireDepRecordHook("entered", l1Key)
	// At this point we are committing a NEW edge. Bound-check first.
	if d.totalRecords.Load() >= d.maxRecords {
		// Cap reached — take the key out of the bucket again and give its place
		// back; that removes the bucket if nobody else is in it (#242).
		// In the rare race where the cap moves between the load and the
		// add, we accept the off-by-one (worst case 1 extra record).
		fireDepRecordHook("capped", l1Key)
		if ks.keys.CompareAndDelete(l1Key, struct{}{}) {
			d.leaveBucket(dk, ks)
		} else {
			// A strip of l1Key took the key out first. It gave the place back and
			// counted a record out that was never counted in. (A key found here now
			// belongs to another record, finished since, and stays.)
			d.totalRecords.Add(1)
		}
		d.recordDroppedCap.Add(1)
		// #1724 — a drop is ALWAYS remembered for the key, whether or not it has
		// an edge yet: a key whose FIRST edge was dropped and that records a later
		// one (once a slot frees) must not read as tracked with a lost edge. The
		// set is created here if needed and dies with the key (RemoveL1Key); for a
		// key that is never stored the reaper walk sweeps it (sweepDroppedMarkers),
		// and the resolve's own sink has already carried the mark to the entry.
		dsI, _ := d.reverse.LoadOrStore(l1Key, &depSet{})
		dsI.(*depSet).incomplete.Store(true)
		for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
			if s.key == l1Key {
				s.edgeDropped.Store(true) // the entry this resolve Puts carries the mark itself
			}
		}
		if d.capWarned.CompareAndSwap(false, true) {
			slog.WarnContext(ctx, "deps.record.cap_reached",
				slog.String("subsystem", "cache"),
				slog.Int64("max_records", d.maxRecords),
				slog.String("hint", "subsequent records will be dropped; an entry that loses an edge is UNTRACKED and keeps the TTL and max entry age (#1724), counted on untracked_incomplete_resident"),
			)
		}
		return
	}
	d.totalRecords.Add(1)
	d.recordTotal.Add(1)

	// Reverse: l1Key -> *depSet[DepKey]
	ds, created := d.addEdge(ks, l1Key, dk, mode, ownSink)
	// #479 1b / #603 PR-0 — carry the key's depSet on the forward edge, so the
	// mark loop reads the entry class off the edge it already ranges. A CAS from
	// the placeholder only: if RemoveL1Key dropped the edge in between, nothing
	// is resurrected. A depSet created HERE learns the class from a resident
	// entry (content cells record AFTER their Put, so no class note reached
	// them); a busy store lock just defers that to the next store's note.
	if !ks.keys.CompareAndSwap(l1Key, struct{}{}, ds) && ownSink != nil {
		ownSink.ownStripped.Store(true) // #1916: ds may be younger than that strip and not show it
	}
	if created {
		d.storeMu.RLock()
		store := d.store
		d.storeMu.RUnlock()
		d.classPeekAttempts.Add(1)
		if class := store.tryPeekEntryClass(l1Key); class != "" {
			d.classPeekLearned.Add(1)
			ds.setEntryClass(class)
		}
	}
}

// enterBucket puts l1Key into dk's bucket. held reports that the key was in it
// already, with the value its edge carries (the key's *depSet, or the placeholder);
// otherwise this call added it, and it holds one place there.
//
// It ends (#1916): a retry follows only a dead bucket (dead when this call loaded
// it, or since), and it takes that bucket out of the index itself, so the next turn
// meets another one. A bucket dies only when its last place is given back, so for every
// retry other goroutines took and gave back a place on this very coordinate in the
// meantime. Nobody waits for anybody.
func (d *DepTracker) enterBucket(dk DepKey, l1Key string) (ks *keySet, edge any, held bool) {
	for {
		ksI, ok := d.forward.Load(dk)
		if !ok {
			ksI, ok = d.forward.LoadOrStore(dk, new(keySet))
		}
		ks = ksI.(*keySet)
		if !ok {
			// A coordinate nothing depended on until now (#239).
			d.coordinates.Add(1)
			fireDepRecordHook("published", l1Key)
			// #375 fix (ii) — a COLD bucket inherits the GVR's last-bump floor, read AFTER the
			// bucket is published: bumpCoordinateGen raises the floor BEFORE it Loads buckets,
			// so either its Load sees this bucket or this read sees its floor (seq-cst atomics).
			// The same holds for an event that stamped the bucket before this one.
			storeMaxSeq(&ks.lastBumpSeq, d.gvrLastBumpSeq(dk.GVR))
			ks.floored.Store(true)
		}
		if edge, held = ks.keys.Load(l1Key); held {
			return ks, edge, true // the common case, a refresh that reads what it read before
		}
		fireDepRecordHook("loaded", l1Key)
		if !ks.reserve() {
			d.dropDeadBucket(dk, ks)
			continue
		}
		if edge, held = ks.keys.LoadOrStore(l1Key, struct{}{}); held {
			d.leaveBucket(dk, ks) // another record of the same edge was faster
		}
		return ks, edge, held
	}
}

// addEdge puts dk into l1Key's edge set and returns the set; created reports that
// this call made it. ks is dk's bucket, with the key in it.
//
// A strip may take the set away meanwhile and be past dk already. The key would then
// stay in the bucket with no set that names the edge, and nothing would ever take it
// out (#1916). So the edge goes into the key's next set as well, unless the strip saw
// it and the key is out of the bucket. Every repeat needs another strip of this key.
// own learns every set, so the write knows that a strip came by and checks its edges:
// the strip may still take this one.
func (d *DepTracker) addEdge(ks *keySet, l1Key string, dk DepKey, mode recordMode, own *depGenSink) (ds *depSet, created bool) {
	for {
		dsI, loaded := d.reverse.LoadOrStore(l1Key, &depSet{})
		ds, created = dsI.(*depSet), !loaded
		fireDepRecordHook("set", l1Key)
		if v, had := ds.deps.LoadOrStore(dk, initialEdgeValue(dk, mode)); had {
			noteReRecord(ds, v, dk, mode)
		} else {
			ds.count.Add(1)
		}
		if own != nil {
			own.noteOwnDepSet(ds) // #890: the key's edge-set identity this resolve recorded into
		}
		if !ds.gone.Load() {
			return ds, created
		}
		if _, in := ks.keys.Load(l1Key); !in {
			return ds, created
		}
	}
}

// leaveBucket gives one place in dk's bucket back. The last one out marks the
// bucket dead and removes it, which keeps the forward index from growing under
// churn. A record that arrives between the two steps of the count revives the
// bucket: then it is not empty, and it stays.
func (d *DepTracker) leaveBucket(dk DepKey, ks *keySet) {
	if ks.count.Add(-1) == 0 && ks.count.CompareAndSwap(0, bucketDead) {
		d.dropDeadBucket(dk, ks)
	}
}

// dropDeadBucket takes a dead bucket out of the index: the goroutine that marked
// it, or a record that met it first. Only the one that removed it counts the
// coordinate out (#239).
func (d *DepTracker) dropDeadBucket(dk DepKey, ks *keySet) {
	if d.forward.CompareAndDelete(dk, ks) {
		d.coordinates.Add(-1)
		notifyResolveMemosBucketGone(dk) // #883 F4 — the GVR floor judges dk now
	}
}

// depRecordHook is a test seam (nil in production), fired where another goroutine
// can come between two steps of a record: "published" (a new bucket is in the index,
// without its floor), "loaded" (a bucket is loaded, the key not in it), "entered"
// (the key is in, the record not finished) and "capped" (the cap refused the record),
// none of them for an edge the key holds already; "set" (the key's edge set is picked
// up, the edge not in it); and in a strip: "removed" (the key's edge set is out of the
// index) and "stripped" (it is marked gone as well, its edges are still in the buckets).
var depRecordHook atomic.Pointer[func(stage, l1Key string)]

func fireDepRecordHook(stage, l1Key string) {
	if fn := depRecordHook.Load(); fn != nil {
		(*fn)(stage, l1Key)
	}
}

// bumpCoordinateGen is the #375 (option c) handler-only gen bump (R1). It advances the
// global depEventSeq ONCE and stamps the new value onto every EXISTING forward bucket the
// changed coordinate matches — exact + ns-wildcard + list-wildcard — mirroring
// collectMatchesWithDep's addAll bucket set, so a resolve that recorded ANY of those
// (incl. a LIST edge whose individual member it never read) sees the move. MUST be called
// ONLY from the post-indexer mutation handler (OnObjectEvent), BEFORE the dirty-mark
// fan-out (R2: Store-before-mark), and NEVER from the read-only collectMatchesWithDep
// callers (:943 membership, :1326 iterate) — a read-path bump would be a spurious gen move.
func (d *DepTracker) bumpCoordinateGen(gvr schema.GroupVersionResource, namespace, name string) {
	if d == nil {
		return
	}
	s := depEventSeq.Add(1)
	fireDepBumpHook("after_add") // test seam (nil in prod): the torn [Add→Store] window
	// #375 fix (ii) — raise the per-GVR floor FIRST (even when no bucket exists yet), so a
	// bucket created after this point by a racing recordInternal inherits s (see there).
	fI, _ := d.gvrLastBump.LoadOrStore(gvr, new(atomic.Uint64))
	storeMaxSeq(fI.(*atomic.Uint64), s)
	buckets, n := coordinateBuckets(gvr, namespace, name)
	for _, dk := range buckets[:n] {
		if ksI, ok := d.forward.Load(dk); ok {
			storeMaxSeq(&ksI.(*keySet).lastBumpSeq, s)
		}
	}
	fireDepBumpHook("after_store") // test seam (nil in prod): the R2 [Store→mark] window
	// #883 F4 — the resolve memos drop every entry this move made unservable,
	// judged by the same depMovedSince Load uses, now that the stamps are in.
	notifyResolveMemosCoordinateMoved(gvr, namespace, name)
}

// coordinateBuckets is the bucket set one object event on (gvr, namespace, name)
// stamps — exact + ns-wildcard + list-wildcard, mirroring collectMatchesWithDep's
// addAll set. Shared by bumpCoordinateGen and the #883 memo drop so the two can
// never disagree about which deps an event moved.
func coordinateBuckets(gvr schema.GroupVersionResource, namespace, name string) ([4]DepKey, int) {
	var out [4]DepKey
	n := 0
	out[n] = DepKey{GVR: gvr, Namespace: namespace, Name: name}
	n++
	if namespace != "" {
		out[n] = DepKey{GVR: gvr, Namespace: "", Name: name}
		n++
	}
	out[n] = DepKey{GVR: gvr, Namespace: namespace, Name: listWildcard}
	n++
	if namespace != "" {
		out[n] = DepKey{GVR: gvr, Namespace: "", Name: listWildcard}
		n++
	}
	return out, n
}

// reassertOwnEdges — #890: re-record, under key, every dep ctx's resolve recorded
// under key that the tracker no longer holds (a concurrent strip of the then
// non-resident key took it). Called by the store's accepted writes while they hold
// the store lock, so the published cell and its edges appear together. Only
// MISSING edges are recorded, and in plain mode: a plain record of a list edge is
// "unknown interest: every event marks" — conservative, never a missed
// invalidation — and an edge that is present keeps its own mode and narrowing
// state untouched. No sink, no key match, or nothing missing: no work beyond one
// lookup per own dep.
func (d *DepTracker) reassertOwnEdges(ctx context.Context, key string) {
	if d == nil || key == "" {
		return
	}
	for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
		if s.key != key {
			continue
		}
		ownDS := s.ownDS.Load()
		if ownDS != nil && !s.ownStripped.Load() && !reassertAlwaysCheckForBench.Load() {
			// The common case: no strip touched key since this resolve recorded
			// under it iff its edge set is still the one the resolve recorded into.
			if cur, ok := d.reverse.Load(key); ok && cur.(*depSet) == ownDS {
				return
			}
		}
		s.mu.Lock()
		if s.ownN == 0 {
			s.mu.Unlock()
			return
		}
		own := s.ownDepsLocked()
		s.mu.Unlock()
		d.reassertCheckedTotal.Add(1)
		for _, dk := range own {
			if !d.hasExactEdge(key, dk) {
				// No ctx: the resolve's sink already holds dk, and the remark /
				// capture bookkeeping a ctx would drive belongs to the original record.
				// log-ctx-waiver: detached: the resolve's sink already holds dk, so this reassert stays off the context
				d.recordInternalMode(context.Background(), key, dk, recordPlain)
				d.reassertedEdgesTotal.Add(1)
			}
		}
		return
	}
}

// ReleaseUnstored — #890 / #893: called when a resolve of l1Key ends (deferred at
// every production site that installs an L1 resolve scope, WithL1KeyContext*). If
// the resolve's write did not leave l1Key resident — refused, declined by a Put
// gate, or never reached because the resolve failed — the edges it recorded belong
// to no cell, and they are stripped through the store's eviction path
// (stripDepEdges → RemoveL1Key, which also tells the resolve memos). A resident key
// is untouched. One lock-free lookup when the key holds no edges.
//
// Two things keep a non-resident key's edges, and both are checked here:
//   - an inert (#443 dry-run) resolve leaves no trace, so its end changes nothing;
//   - a registered edge holder holds the key (RegisterEdgeHolder) — today the
//     #643 declined-external mark, which judges its facts by the buckets these
//     edges anchor. The holder releases the key when it lets go.
func (d *DepTracker) ReleaseUnstored(ctx context.Context, l1Key string) {
	if d == nil || l1Key == "" || Inert(ctx) || !d.hasEdges(l1Key) {
		return
	}
	if edgeHeld(l1Key) {
		return
	}
	d.storeMu.RLock()
	store := d.store
	d.storeMu.RUnlock()
	store.releaseUnstored(l1Key)
}

// EDGE HOLDERS — #890/#893. A non-resident key's edges are normally orphans and
// are stripped (ReleaseUnstored, the store's refusal strip). Something that
// judges its own facts by a key's edges HOLDS the key: while it does, the edges
// stay. A holder registers a predicate once; every strip of a non-resident key
// asks all of them. When a holder lets go of a key it releases the key itself
// (ReleaseUnstored), or the cell is re-resolved and that resolve's end does.
var edgeHolders atomic.Pointer[[]func(l1Key string) bool]

// RegisterEdgeHolder adds a holder predicate: held(key) true keeps key's edges
// while key is not resident. It must be cheap and lock-free (it runs under the
// store lock) and must not call into the store or the tracker.
func RegisterEdgeHolder(held func(l1Key string) bool) {
	if held == nil {
		return
	}
	for {
		cur := edgeHolders.Load()
		var next []func(string) bool
		if cur != nil {
			next = append(next, (*cur)...)
		}
		next = append(next, held)
		if edgeHolders.CompareAndSwap(cur, &next) {
			return
		}
	}
}

// edgeHeld reports whether any registered holder holds l1Key.
func edgeHeld(l1Key string) bool {
	hs := edgeHolders.Load()
	if hs == nil {
		return false
	}
	for _, h := range *hs {
		if h(l1Key) {
			return true
		}
	}
	return false
}

// hasExactEdge — #890: whether the exact edge (l1Key, dk) is in BOTH indexes:
// the key's edge set (reverse) and the coordinate's bucket (forward). Two map
// lookups, independent of how many other keys share the bucket. Unlike hasEdge
// (collectMatchesWithDep: the fan-out view, which walks whole buckets and counts
// a recorded LIST edge as matching an exact coordinate), it answers "was THIS
// edge recorded", which is what a re-assert must ask — a LIST edge must not mask
// a missing exact one.
func (d *DepTracker) hasExactEdge(l1Key string, dk DepKey) bool {
	if d == nil {
		return false
	}
	dsI, ok := d.reverse.Load(l1Key)
	if !ok {
		return false
	}
	if _, ok := dsI.(*depSet).deps.Load(dk); !ok {
		return false
	}
	ksI, ok := d.forward.Load(dk)
	if !ok {
		return false
	}
	_, ok = ksI.(*keySet).keys.Load(l1Key)
	return ok
}

// reassertAlwaysCheckForBench — #890 benchmark seam (false in production): makes
// reassertOwnEdges check every own edge even when no strip touched the key, so
// the exact-lookup cost can be measured on its own.
var reassertAlwaysCheckForBench atomic.Bool

// hasEdges reports whether the tracker still holds edges recorded under l1Key —
// true from the key's first Record until RemoveL1Key, which the resolved cache
// calls when it evicts or deletes the key (#883: the memo's liveness test for
// the L1 keys an entry serves).
func (d *DepTracker) hasEdges(l1Key string) bool {
	_, ok := d.reverse.Load(l1Key)
	return ok
}

// hasBucket reports whether dk has a forward bucket — i.e. whether
// depMovedSince judges it by its own lastBumpSeq rather than the GVR floor.
func (d *DepTracker) hasBucket(dk DepKey) bool {
	_, ok := d.forward.Load(dk)
	return ok
}

// depBumpHook is a test-build seam (nil in production) fired inside bumpCoordinateGen at
// the two #375 (D) windows: "after_add" (depEventSeq advanced, buckets not yet stamped —
// the torn [Add→Store] window) and "after_store" (buckets stamped, dirty-mark fan-out not
// yet run — the R2 window). The R2 / torn-window arms land a Put there.
var depBumpHook atomic.Pointer[func(stage string)]

func fireDepBumpHook(stage string) {
	if fn := depBumpHook.Load(); fn != nil {
		(*fn)(stage)
	}
}

// bumpResourceTypeGen is bumpCoordinateGen's TYPE-LEVEL twin (#375, TL ruling): the two
// GVR-lifecycle dirty-mark sources (OnResourceTypeWatched / Removed; #870 deleted the
// schema-relist and store-repair ones) mark every dependent of a whole GVR without an OnObjectEvent, so they
// must advance the generation too, or a resolve in flight across one
// could have its type-level mark consumed while it is
// non-resident and its Put-check see no move. It advances depEventSeq ONCE, raises the
// GVR floor (cold buckets), and stamps every bucket of the GVR. Called by
// those handlers BEFORE collectTypeMatches + the fan-out (R2). R1: each caller fires
// after the new data is readable — see the enumeration in the #375 PR body.
func (d *DepTracker) bumpResourceTypeGen(gvr schema.GroupVersionResource) {
	if d == nil {
		return
	}
	s := depEventSeq.Add(1)
	fireDepBumpHook("after_add")
	fI, _ := d.gvrLastBump.LoadOrStore(gvr, new(atomic.Uint64))
	storeMaxSeq(fI.(*atomic.Uint64), s)
	tI, _ := d.gvrLastTypeBump.LoadOrStore(gvr, new(atomic.Uint64)) // #765
	storeMaxSeq(tI.(*atomic.Uint64), s)
	d.forward.Range(func(k, v any) bool {
		if k.(DepKey).GVR == gvr {
			storeMaxSeq(&v.(*keySet).lastBumpSeq, s)
		}
		return true
	})
	fireDepBumpHook("after_store")
	notifyResolveMemosTypeMoved(gvr) // #883 F4 — see bumpCoordinateGen
}

// gvrLastBumpSeq returns the per-GVR floor (#375 fix ii): the seq of the last dep event
// on any coordinate of gvr, 0 when the GVR never produced one.
func (d *DepTracker) gvrLastBumpSeq(gvr schema.GroupVersionResource) uint64 {
	if fI, ok := d.gvrLastBump.Load(gvr); ok {
		return fI.(*atomic.Uint64).Load()
	}
	return 0
}

// storeMaxSeq raises a to v if v is larger (monotone CAS-max). Two handlers can stamp
// out of seq order; a plain Store could LOWER a floor/bucket below a seq a cold-bucket
// inheritor or a Put-check needs to see.
func storeMaxSeq(a *atomic.Uint64, v uint64) {
	for {
		cur := a.Load()
		if v <= cur || a.CompareAndSwap(cur, v) {
			return
		}
	}
}

// remarkIfDepsMoved is the #375 (option c) PUT-THEN-REMARK check, called on an ACCEPTED
// gen-guarded Put (PutIfGen/ReplaceIfGen; PutRAFullListIfGen via PutIfGen), AFTER putCoreLocked + the
// store lock is released (the enqueue must not run under c.mu). Semantics:
//   - NIL sink (drifted resolve-entry: ctx never installed one) → remark THIS key ONCE
//     (fail-fresh) + unguardedPutTotal++ (detector) + fire unguardedPutHook (test-build
//     RED). NOT startSeq=0 (that would remark EVERY Put = amplification).
//   - EMPTY sink (legit no-deps resolve) → no remark.
//   - any recorded dep that moved since startSeq → remark THIS key ONCE, keeping the
//     just-Put body warm. "Moved" = its bucket's lastBumpSeq > startSeq, or — when the
//     bucket is gone (pruned between Record and Put) — its GVR floor > startSeq
//     (conservative, fix ii).
//
// The remark goes through the SAME refresher hook the dirty-mark fan-out uses
// (enqueueRemark) — one enqueue per Put, carrying EVERY moved dep's GVR as refresh
// triggers (#375 B): the re-resolve force-misses the content cells of those GVRs
// (apistageContentServe forceContentMiss) instead of re-reading a content cell that may
// itself be stale.
func (d *DepTracker) remarkIfDepsMoved(ctx context.Context, l1Key string) {
	d.remarkIfDepsMovedFrom(ctx, l1Key, false)
}

// noteMovedRemark counts one moved remark (#408), attributed to the boot carrier
// when boot is set.
func (d *DepTracker) noteMovedRemark(boot bool) {
	if boot {
		d.movedRemarkBootTotal.Add(1)
		return
	}
	d.movedRemarkGuardedTotal.Add(1)
}

// remarkIfDepsMovedFrom is remarkIfDepsMoved with the carrier recorded: boot is true for
// the pre-readyz boot plain Put (PutThenRemark, #408), false for the IfGen methods.
func (d *DepTracker) remarkIfDepsMovedFrom(ctx context.Context, l1Key string, boot bool) {
	if d == nil || l1Key == "" {
		return
	}
	// #603 — the key's terminal ACCEPTED Put: the one point where every list edge
	// recorded or replayed under it is decided together (narrow_scope.go).
	NarrowScopeFromContext(ctx, l1Key).commit(d)
	s := depGenSinkFromContext(ctx)
	if s == nil {
		d.unguardedPutTotal.Add(1)
		if fn := unguardedPutHook.Load(); fn != nil {
			(*fn)(l1Key)
		}
		observeDepGenRemark(l1Key, "nil_sink")
		noteRefreshRemark(ctx, l1Key) // #354 P3: a fail-fresh remark keeps the window open
		d.enqueueRemark(l1Key, nil)   // fail-fresh: the one drifted key
		return
	}
	s.mu.Lock()
	deps := append([]DepKey(nil), s.deps...)
	var asOf map[DepKey]uint64 // #411 C1: copied under the same lock as deps
	if len(s.asOf) > 0 {
		asOf = make(map[DepKey]uint64, len(s.asOf))
		for k, v := range s.asOf {
			asOf[k] = v
		}
	}
	// #375 C3 — remember this accepted Put so a Record for l1Key landing after the check
	// can be re-checked (recheckAfterPutRecord). checkedSeq is taken BEFORE the dep scan:
	// an event racing the scan is seen by the scan or by the re-check, never by neither.
	s.putKey = l1Key
	s.checkedSeq = depEventSeq.Load()
	s.putRemarked = false
	s.putBoot = boot
	s.mu.Unlock()
	var moved []schema.GroupVersionResource
	for _, dk := range deps {
		seq := s.startSeq
		if f, ok := asOf[dk]; ok && f < seq {
			seq = f // #411 C1: a reused (memo-hit) dep is checked from the body's as-of
		}
		if d.depMovedSince(dk, seq) && !containsGVR(moved, dk.GVR) {
			moved = append(moved, dk.GVR)
		}
	}
	if len(moved) > 0 {
		s.mu.Lock()
		s.putRemarked = true
		s.mu.Unlock()
		observeDepGenRemark(l1Key, "moved")
		d.noteMovedRemark(boot)
		// #354 P3 — a refresher Put built from a moved dep is not fresh: the
		// window stays open from the original mark (noteRefreshRemark is a no-op
		// off the refresher's dequeue ctx). Before the enqueue, so the dequeue's
		// outcome is set when the remark's mark lands.
		noteRefreshRemark(ctx, l1Key)
		d.enqueueRemark(l1Key, moved) // once per Put, not per dep
	}
}

// recheckAfterPutRecord is #375 C3: dk was just Recorded for l1Key, which s's resolve
// already Put and checked (the content / customer handlers Record only after an accepted
// Put, #189). An event on dk in [Put-check, Record) found no edge (a cold cell has none
// until this Record), so its dirty-mark was lost. The new bucket inherits the GVR floor
// (fix ii), so dk reads as moved since checkedSeq exactly when such an event happened.
// Then remark l1Key ONCE (putRemarked), carrying dk's GVR. Idempotent with a dirty-mark
// that does find the edge (an event after the Record): both enqueue the same key.
func (d *DepTracker) recheckAfterPutRecord(ctx context.Context, s *depGenSink, l1Key string, dk DepKey) {
	s.mu.Lock()
	checked := s.checkedSeq
	done := s.putRemarked || s.putKey != l1Key
	s.mu.Unlock()
	if done || !d.depMovedSince(dk, checked) {
		return
	}
	s.mu.Lock()
	if s.putRemarked {
		s.mu.Unlock()
		return
	}
	s.putRemarked = true
	boot := s.putBoot
	s.mu.Unlock()
	observeDepGenRemark(l1Key, "moved_after_put")
	d.noteMovedRemark(boot)
	noteRefreshRemark(ctx, l1Key) // #354 P3: the refresher's Put is not fresh
	d.enqueueRemark(l1Key, []schema.GroupVersionResource{dk.GVR})
}

func containsGVR(gs []schema.GroupVersionResource, g schema.GroupVersionResource) bool {
	for _, x := range gs {
		if x == g {
			return true
		}
	}
	return false
}

// depMovedSince reports whether dk saw a dep event after seq: its bucket's lastBumpSeq,
// or the GVR floor when no bucket exists (fix ii, conservative) or its creator has
// not given it that floor yet (#1916).
// ContentCoordinateMovedSince reports whether a content cell's own coordinate
// (gvr, namespace, name; name "" = the LIST) had a dep event after seq — the
// same "moved" test the #375 Put-check applies, a cold coordinate checked
// against its GVR floor. #710 PR-1: a reader may join an in-flight content fill
// that started at seq only when this is false.
func ContentCoordinateMovedSince(gvr schema.GroupVersionResource, namespace, name string, seq uint64) bool {
	if name == "" {
		name = listWildcard
	}
	return Deps().depMovedSince(DepKey{GVR: gvr, Namespace: namespace, Name: name}, seq)
}

func (d *DepTracker) depMovedSince(dk DepKey, seq uint64) bool {
	if ksI, ok := d.forward.Load(dk); ok {
		if ks := ksI.(*keySet); ks.floored.Load() {
			return ks.lastBumpSeq.Load() > seq
		}
	}
	return d.gvrLastBumpSeq(dk.GVR) > seq
}

// enqueueRemark schedules the PUT-THEN-REMARK refresh of l1Key ONCE through the
// refresher's dirty-mark hook (trigger GVRs merged into the key's trigger set + tier
// routing), falling back to EnqueueRefresh when no hook is installed (refresher not
// started). No triggers (nil-sink) → one hook call with the zero GVR (never force-misses).
func (d *DepTracker) enqueueRemark(l1Key string, triggers []schema.GroupVersionResource) {
	d.enqueueMu.RLock()
	fn := d.enqueueFn
	mfn := d.mergeTriggersFn
	multi := d.enqueueMultiFn
	d.enqueueMu.RUnlock()
	if multi != nil {
		// #383 — one hook call for the whole remark: the refresher decides residency
		// once, so a key cannot be resident for the merges and dropped at the enqueue
		// (which would orphan the merged triggers).
		var last schema.GroupVersionResource
		var earlier []schema.GroupVersionResource
		if n := len(triggers); n > 0 {
			last, earlier = triggers[n-1], triggers[:n-1]
		}
		multi(l1Key, last, earlier)
		return
	}
	if fn == nil {
		EnqueueRefresh(l1Key)
		return
	}
	if len(triggers) == 0 {
		fn(l1Key, schema.GroupVersionResource{})
		return
	}
	// Merge all but the last trigger into the key's pending trigger set WITHOUT
	// enqueueing, then one hook call (merge-last + enqueue) — one remark per Put.
	if mfn != nil {
		for _, g := range triggers[:len(triggers)-1] {
			mfn(l1Key, g)
		}
	}
	fn(l1Key, triggers[len(triggers)-1])
}

// ─────────────────────────────────────────────────────────────────────────
// edge-3 serve-seam dep capture / replay (issue #277 + the C2 carrier)
// ─────────────────────────────────────────────────────────────────────────

// tapCapture appends dk to every OPEN capture buffer registered under l1Key.
// Called from recordInternal's top only when activeCaptures>0. Lock-free map
// Load + a brief per-slot lock; a no-slot key is a single map miss.
func (d *DepTracker) tapCapture(l1Key string, dk DepKey) {
	slotI, ok := d.captures.Load(l1Key)
	if !ok {
		return
	}
	slot := slotI.(*captureSlot)
	slot.mu.Lock()
	for _, buf := range slot.bufs {
		*buf = append(*buf, dk)
	}
	slot.mu.Unlock()
}

// BeginCapture opens a fresh capture for l1Key and returns its buffer POINTER
// as the handle. Every edge recorded under l1Key (via Record/RecordList→
// recordInternal, including ReplayEdges) until the matching EndCapture is
// appended to this buffer. Pairs 1:1 with EndCapture; nil-safe on an empty key
// (a no-op handle the caller's EndCapture also no-ops).
//
// DECISION 1 [C2-B]: a per-key STACK, re-entrancy + concurrency safe. The
// LoadOrStore/Lock/re-validate loop closes the prune race with a concurrent
// EndCapture that deletes an emptied slot (see EndCapture): if the slot we
// loaded was pruned before we appended, we retry with a fresh one.
func (d *DepTracker) BeginCapture(l1Key string) *[]DepKey {
	buf := &[]DepKey{}
	if d == nil || l1Key == "" {
		return buf
	}
	for {
		slotI, _ := d.captures.LoadOrStore(l1Key, &captureSlot{})
		slot := slotI.(*captureSlot)
		slot.mu.Lock()
		// Re-validate the slot is still the one installed under l1Key. An
		// EndCapture may have pruned it (CompareAndDelete under slot.mu)
		// between our LoadOrStore and our Lock; appending to a detached slot
		// would make it invisible to tapCapture (which Loads by key).
		if cur, ok := d.captures.Load(l1Key); !ok || cur != slotI {
			slot.mu.Unlock()
			continue
		}
		slot.bufs = append(slot.bufs, buf)
		// N4: bump the gate UNDER slot.mu, before unlock. Once the buffer is
		// publicly consumable (a concurrent tapCapture that acquires slot.mu
		// after this unlock), activeCaptures is already ≥1 — closing the benign
		// window where a record on the same key read the gate at 0 while the
		// buffer was already registered.
		d.activeCaptures.Add(1)
		slot.mu.Unlock()
		return buf
	}
}

// EndCapture closes the capture identified by handle h under l1Key and returns
// the edges it observed (*h). Removes h from the key's stack by pointer
// identity and prunes the slot when it empties. nil-safe: a nil/foreign handle
// returns nil without touching activeCaptures, so an unbalanced call cannot
// drive the gate negative.
func (d *DepTracker) EndCapture(l1Key string, h *[]DepKey) []DepKey {
	if d == nil || h == nil {
		return nil
	}
	removed := false
	if slotI, ok := d.captures.Load(l1Key); ok {
		slot := slotI.(*captureSlot)
		slot.mu.Lock()
		for i := len(slot.bufs) - 1; i >= 0; i-- {
			if slot.bufs[i] == h {
				slot.bufs = append(slot.bufs[:i], slot.bufs[i+1:]...)
				removed = true
				break
			}
		}
		// Prune the emptied slot UNDER slot.mu (CompareAndDelete only when it
		// is still the installed slot), so BeginCapture's re-validate is the
		// sole synchronisation point for the detach.
		if len(slot.bufs) == 0 {
			d.captures.CompareAndDelete(l1Key, slotI)
		}
		slot.mu.Unlock()
	}
	if removed {
		d.activeCaptures.Add(-1)
	}
	return *h
}

// ReplayEdges records each edge in `edges` under dst, routing EXCLUSIVELY
// through Record/RecordList→recordInternal ([C1-A] HARD INVARIANT — never a
// direct forward/reverse map write), so an active capture on dst observes the
// replay (proved by F-INV). Idempotent (recordInternal dedups). For each edge
// it first ensures the backing GVR's informer exists so a later event on the
// replayed coordinate actually fires. nil-safe on dst=="" (never routes an
// empty key through the loudFail).
func (d *DepTracker) ReplayEdges(ctx context.Context, dst string, edges []DepKey) {
	d.ReplayEdgesWithStates(ctx, dst, edges, nil, "")
}

// ReplayEdgesWithStates is ReplayEdges carrying the PRODUCER's per-edge
// interest states (#765 B, EdgeNarrowStates; deps_list_interest.go): a LIST
// edge whose producer state is narrowed is recorded narrowable and committed to
// that read set; anything else replays plain, as ReplayEdges always did. states
// must be index-aligned with edges, else every edge replays plain. site is the
// replay site for the replay counter (ReplaySiteMemo / ReplaySiteFullList).
func (d *DepTracker) ReplayEdgesWithStates(ctx context.Context, dst string, edges []DepKey, states []EdgeNarrowState, site string) {
	if d == nil || dst == "" {
		return
	}
	if len(states) != len(edges) {
		states = nil
	}
	// #443 — an inert (dry-run) resolve replays no edge and registers no
	// informer (Record/RecordList refuse too; this also skips ensureInformer).
	if Inert(ctx) {
		return
	}
	for i, e := range edges {
		d.ensureInformer(ctx, e.GVR)
		if e.Name == listWildcard {
			var st *EdgeNarrowState
			if states != nil {
				st = &states[i]
			}
			d.replayListEdge(ctx, dst, e, st, site)
		} else {
			d.Record(ctx, dst, e.GVR, e.Namespace, e.Name)
		}
	}
}

// ReplayEdgesAsOf is ReplayEdges for edges whose BODY the caller reuses rather
// than reads (#411 C1: a SeedResolveMemo hit). Besides recording each edge under
// dst, it sets the as-of floor of each edge, in ctx's dep-gen sink AND every
// ancestor sink (an enclosing resolve embeds the same body), to min(existing,
// asOf), where asOf is the seq the reused body is fresh as of (the memo entry's
// Stamp). The accepted-Put check then treats an event on such an edge after asOf
// as a move, even when it is not after the resolve's own startSeq. The floors are
// set BEFORE the Records, so any check that observes the Record also observes
// the floor. No sink on ctx ⇒ plain ReplayEdges.
func (d *DepTracker) ReplayEdgesAsOf(ctx context.Context, dst string, edges []DepKey, asOf uint64) {
	d.ReplayEdgesAsOfWithStates(ctx, dst, edges, nil, asOf, "")
}

// ReplayEdgesAsOfWithStates is ReplayEdgesAsOf carrying the producer's interest
// states (see ReplayEdgesWithStates).
func (d *DepTracker) ReplayEdgesAsOfWithStates(ctx context.Context, dst string, edges []DepKey, states []EdgeNarrowState, asOf uint64, site string) {
	if d == nil || dst == "" {
		return
	}
	for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
		s.mu.Lock()
		if s.asOf == nil {
			s.asOf = make(map[DepKey]uint64, len(edges))
		}
		for _, e := range edges {
			if cur, ok := s.asOf[e]; !ok || asOf < cur {
				s.asOf[e] = asOf
			}
		}
		s.mu.Unlock()
	}
	d.ReplayEdgesWithStates(ctx, dst, edges, states, site)
}

// ensureInformer registers (idempotently, singleflighted) the informer for gvr
// so a future event on a replayed coordinate reaches the dep tracker. Mirrors
// the dispatcher's ensureWatcherInformerForGVR (deps_extract.go): nil-safe when
// the global watcher is absent (cache-off / unit tests without a watcher).
func (d *DepTracker) ensureInformer(ctx context.Context, gvr schema.GroupVersionResource) {
	rw := Global()
	if rw == nil {
		return
	}
	rw.EnsureResourceTypeFor(ctx, gvr)
}

// RangeEdges calls fn for each l1Key in the reverse index with a snapshot of
// its edges, until fn returns false. Lock-free (sync.Map.Range over the reverse
// index + each key's depSet). Read-only — the /debug/deps diagnostic's scan
// primitive. The CALLER bounds how many keys it inspects (the diagnostic caps
// the sample); this never holds a store/serve mutex.
func (d *DepTracker) RangeEdges(fn func(l1Key string, edges []DepKey) bool) {
	if d == nil {
		return
	}
	d.reverse.Range(func(k, v any) bool {
		ds := v.(*depSet)
		var edges []DepKey
		ds.deps.Range(func(dk, _ any) bool {
			edges = append(edges, dk.(DepKey))
			return true
		})
		return fn(k.(string), edges)
	})
}

// RangeKeys calls fn for each l1Key in the reverse index, until fn returns
// false. Lock-free; unlike RangeEdges it does NOT materialize each key's edge
// slice, so a scan that needs only the key (e.g. the /debug/deps stale-risk
// filter) pays no per-key allocation. Read-only. The CALLER bounds how many
// keys it inspects.
func (d *DepTracker) RangeKeys(fn func(l1Key string) bool) {
	if d == nil {
		return
	}
	d.reverse.Range(func(k, _ any) bool {
		return fn(k.(string))
	})
}

// EdgesUnder returns a snapshot of the dependency edges recorded under l1Key
// (the reverse index), or nil. Read-only. Used by the 4a serve seam to replay
// the raKey cell's backing edges onto the widget key (C2) and by the
// /debug/deps diagnostic.
func (d *DepTracker) EdgesUnder(l1Key string) []DepKey {
	if d == nil || l1Key == "" {
		return nil
	}
	dsI, ok := d.reverse.Load(l1Key)
	if !ok {
		return nil
	}
	ds := dsI.(*depSet)
	var out []DepKey
	ds.deps.Range(func(k, _ any) bool {
		out = append(out, k.(DepKey))
		return true
	})
	return out
}

// sweepDroppedMarkers removes the drop marks of keys that have no resident
// entry and no edge: a drop for a key that is never stored must not leave a
// permanent record (#1724). A key whose entry is resident keeps its mark until
// RemoveL1Key; a resolve that drops an edge BEFORE its Put is covered by the sink
// flag the entry copies (putPreamble), so sweeping its marker cannot untrack it.
//
// release is the store's releaseUnstored: it strips a key with no cell, under the store
// lock. The lock is what makes this safe (#1916): a resolve may have picked the set up
// for a new edge just now, and its write, which checks that its edges are all there,
// must come after the whole strip or before it, never in the middle.
func (d *DepTracker) sweepDroppedMarkers(release func(l1Key string)) {
	if d == nil {
		return
	}
	d.reverse.Range(func(k, v any) bool {
		if ds := v.(*depSet); ds.count.Load() == 0 && ds.incomplete.Load() {
			release(k.(string))
		}
		return true
	})
}

// keyDepsComplete reports whether l1Key has a recorded dependency set with at
// least one edge and no edge dropped at the record cap (#1724). It is the
// dependency half of EntryTracked. Lock-free (one sync.Map load).
func (d *DepTracker) keyDepsComplete(l1Key string) bool {
	if d == nil || l1Key == "" {
		return false
	}
	dsI, ok := d.reverse.Load(l1Key)
	if !ok {
		return false
	}
	ds := dsI.(*depSet)
	return ds.count.Load() > 0 && !ds.incomplete.Load()
}

// keyDepsIncomplete reports whether an edge of l1Key was dropped at the record
// cap (#1724). Lock-free.
func (d *DepTracker) keyDepsIncomplete(l1Key string) bool {
	if d == nil || l1Key == "" {
		return false
	}
	dsI, ok := d.reverse.Load(l1Key)
	return ok && dsI.(*depSet).incomplete.Load()
}

// keyDepsMovedSince reports whether any JUDGEABLE dependency of l1Key moved on
// the dep-event sequence after seq (#1724 P3). Every informer event stamps its
// buckets whether or not a dirty-mark followed (bumpCoordinateGen), so this is
// the state-derived witness of a change a mark may have missed. A narrowable
// list edge (*edgeInterest) is not judged by object events: their marks are
// filtered on purpose (#603), so a bump there proves nothing about a missed mark.
// A type event (#1787: snowplow now watches the type, or it was removed) marks
// every edge and is never filtered, so there it does. Lock-free.
func (d *DepTracker) keyDepsMovedSince(l1Key string, seq uint64) bool {
	if d == nil || l1Key == "" {
		return false
	}
	dsI, ok := d.reverse.Load(l1Key)
	if !ok {
		return false
	}
	moved := false
	dsI.(*depSet).deps.Range(func(k, v any) bool {
		if _, narrowable := v.(*edgeInterest); narrowable {
			moved = d.gvrLastTypeBumpSeq(k.(DepKey).GVR) > seq
			return !moved
		}
		if d.depMovedSince(k.(DepKey), seq) {
			moved = true
			return false
		}
		return true
	})
	return moved
}

// hasEdge reports whether an ABSENT verdict for dk can reach l1Key at all:
// whether l1Key is among the keys the worker's own match
// (collectMatchesWithDep — the four bucket forms, exact and wildcard,
// namespaced and namespace-stripped) returns for that coordinate. It is
// deliberately the SAME lookup OnObjectEvent uses, not a one-bucket probe,
// so a change to how Record derives its coordinate cannot silently turn
// evictable entries into no-edge ones (arch N10 minor). An entry with no
// edge (its Record was dropped at DEPS_MAX_RECORDS — dropped_cap) is
// dirty-markable by nothing and evictable by nothing but its TTL; the
// reconcile audit (1.12.6 C3) counts such entries apart from divergence
// because submitting their coordinate would evict nothing. Lock-free
// (sync.Map loads and ranges).
func (d *DepTracker) hasEdge(l1Key string, dk DepKey) bool {
	if d == nil {
		return false
	}
	_, ok := d.collectMatchesWithDep(dk.GVR, dk.Namespace, dk.Name)[l1Key]
	return ok
}

// objectState is what the dep-event worker derived about an object at the
// moment it processed the coordinate (1.12.6 C1, design §3.3). It is the
// ONLY input OnObjectEvent uses to choose between evict and dirty-mark.
type objectState uint8

const (
	// objUnknown — the informer indexer is not authoritative for the GVR
	// (torn down, not synced, watch broken, type unconfirmed, passthrough).
	// The worker requeues on the shared budget; OnObjectEvent never sees it.
	objUnknown objectState = iota
	// objExists — the informer is servable and its indexer holds the object.
	objExists
	// objAbsent — the informer is servable and its indexer does NOT hold the
	// object: deleted. The only state that evicts a self-representation.
	objAbsent
	// objUnknownDegraded — objUnknown for the whole requeue budget; the
	// worker degrades to a dirty-mark so the refresher's re-fetch decides
	// against the apiserver (a definite 404 evicts at the drop point).
	objUnknownDegraded
)

func (s objectState) String() string {
	switch s {
	case objExists:
		return "EXISTS"
	case objAbsent:
		return "ABSENT"
	case objUnknownDegraded:
		return "UNKNOWN_DEGRADED"
	default:
		return "UNKNOWN"
	}
}

// OnObjectEvent is the single decision site of the event-driven L1
// invalidation (1.12.6 C1). The dep-event worker calls it with the
// coordinate an informer event announced and the object's CURRENT state,
// probed from the informer at processing time — never with the event type.
//
// Every matched L1 entry falls into exactly one bucket (R2/R7 contract,
// unchanged since 0.30.110):
//
//  1. self-representation — the entry's OWN dispatched object is this
//     object. EVICT iff state == objAbsent (the object is gone). When the
//     object exists — a same-name recreate, a late duplicate DELETE, an
//     UPDATE — the entry is DIRTY-MARKED (stale-while-revalidate), never
//     evicted: this is what makes duplicates idempotent and a late DELETE
//     harmless to a correct fresh entry.
//  2. LIST-dep — matched via the (gvr, ns, "*") wildcard bucket. The
//     entry's own object is a DIFFERENT object; one member of a list it
//     depends on arrived, changed or left → DIRTY-MARK, whatever the state.
//  3. dependent-GET-dep — matched via an exact bucket but its own object is
//     a different object (a widget GET-depending on a RESTAction) →
//     DIRTY-MARK, whatever the state.
//
// Evictions are applied BEFORE dirty-marks, so a panic raised by the
// refresh hook (the one seam this function calls out through) cannot lose
// an eviction that was already due.
//
// Eviction stays DELETE-only in MEANING (feedback_l1_invalidation_delete_only):
// objAbsent IS the informer's DELETE fact, derived from state instead of
// carried by the message. Returns (evicted, dirtyMarked).
//
// 1.12.7 F6b — this is also where the GONE verdict leaves the cache. The
// objAbsent branch fires notifyObjectGone (gone_forget_hook.go) so the
// Phase-1 harvesters drop the in-memory copy they would otherwise replay
// into L1 forever. See the fire site for why it precedes the no-matches
// return.
func (d *DepTracker) OnObjectEvent(gvr schema.GroupVersionResource, namespace, name string, state objectState) (int, int) {
	return d.onObjectEventMasked(gvr, namespace, name, state, nil, unknownInstallChange(gvr))
}

// onObjectEventMasked is OnObjectEvent with the transition mask the informer
// handler computed for this coordinate (#603 PR-2 SHADOW, deps_list_interest.go).
// The mask is read ONLY by the shadow classification of list_dep marks: the
// evict/mark partition, every enqueue and every counter are those of
// OnObjectEvent whatever the mask says. A nil mask (a caller with no
// transition) classifies every narrowed mark as kept{no_mask}.
//
// installMoved (#1882, #1896): the answers the event changed, for a CRD or an APIService.
// The keys that depend on one of those alone are marked too (installAnswerNS,
// groupAnswerNS). A caller that does not know names them all (unknownInstallChange).
func (d *DepTracker) onObjectEventMasked(gvr schema.GroupVersionResource, namespace, name string, state objectState, mask *eventMask, installMoved installChange) (int, int) {
	if d == nil {
		return 0, 0
	}
	// #854 (MC1) — record the coordinate in every incremental list cell of the
	// GVR BEFORE bumpCoordinateGen takes this event's seq: a cell generation
	// stamped at seq s then provably contains every event <= s (list_cell.go).
	noteListCellsPending(gvr, namespace, name)
	// 1.12.7 F6b — carry the GONE verdict to whoever holds a harvested
	// in-memory copy of this object, BEFORE the no-matches return below.
	// The placement is load-bearing: the population this exists for is
	// precisely the one with no L1 dependency edge left (a harvested widget
	// whose cell was already evicted has nothing in `matched`), so firing
	// after that return would miss every entry that matters. Fires ONLY on
	// objAbsent — a servable informer whose indexer does not hold the object.
	// objUnknown / objUnknownDegraded must never empty a warm set.
	if state == objAbsent {
		notifyObjectGone(gvr, namespace, name)
	}
	// #375 (option c) R1/R2 — advance the per-coordinate gen BEFORE the dirty-mark
	// fan-out below (R2: Store-before-mark), ONLY here in the post-indexer mutation
	// handler (R1). A resolve that recorded any of this coordinate's buckets and has
	// not yet done its accepted Put will see lastBumpSeq > startSeq and self-remark.
	//
	// #1882 — a CRD's and an APIService's answer has buckets of its own namespace, and
	// an event under a namespace matches those without one too: one bump and one mark
	// per key, for the object and for its answer.
	bucketNS := namespace
	if installMoved&typeAnswerMoved != 0 {
		bucketNS = installAnswerNS
	}
	d.bumpCoordinateGen(gvr, bucketNS, name)
	matched := d.collectMatchesForMark(gvr, bucketNS, name)
	// #1896 — the discovery documents of its group have a coordinate of their own. Still
	// one mark per key.
	if installMoved&groupAnswerMoved != 0 {
		group := installGroupOf(name)
		d.bumpCoordinateGen(gvr, groupAnswerNS, group)
		for l1Key, m := range d.collectMatchesForMark(gvr, groupAnswerNS, group) {
			if _, have := matched[l1Key]; !have {
				matched[l1Key] = m
			}
		}
	}
	if len(matched) == 0 {
		return 0, 0
	}
	d.storeMu.RLock()
	store := d.store
	d.storeMu.RUnlock()
	d.enqueueMu.RLock()
	enqueue := d.enqueueFn
	d.enqueueMu.RUnlock()

	self := DepKey{GVR: gvr, Namespace: namespace, Name: name}

	var toEvict, toMark []string
	// #603 PR-2 SHADOW — the would-avoid list_dep marks (their enqueue carries
	// the audit token). Classification only: toMark is built exactly as before.
	shadow := listNarrowShadowOn()
	type avoidInfo struct {
		edgeBits uint8
		class    uint32
	}
	var wouldAvoid map[string]avoidInfo
	classCounts := map[string]int{} // #239: self / list_dep / exact_dep of the marked keys
	// #479 1b / #603 PR-0: entry class of the marked keys, read off the edge.
	var entryClasses dmEntryClassCounts
	for l1Key, m := range matched {
		// #564 — isSelfRepresentation is a store.GetNoTouch, i.e. an acquisition of the
		// customer-facing c.mu, and this loop runs for every resident matched key
		// on every dep event (~222.9:1 fan-out; 2,222 marks/s measured on 057).
		// isSelf has exactly TWO consumers, so compute it only when one of them
		// will actually read it:
		//
		//  1. the eviction branch below  — reads it only when state == objAbsent
		//  2. dirtyMarkClass             — returns dmClassListDep BEFORE reading
		//                                  isSelf, so it reads it only when
		//                                  dk.Name != listWildcard
		//
		// On 057 the object_event/add_update/list_dep bucket is 99.1% of all
		// dirty marks, and that is exactly the population both consumers skip —
		// so ~2,200 mutex acquisitions per second computed a value nothing read.
		//
		// The disjunction is load-bearing and must NOT be narrowed to
		// `state == objAbsent &&`: that form makes dmClassSelf structurally
		// unreachable for the dominant (present) population, turning a working
		// #239 detector into a counter whose zero reads as health. Guarded by
		// TestDirtyMarkProbe_SelfClassStaysReachable, which goes RED under it,
		// as do TestIssue239_A_ObjectPathAttribution and _B_Discrimination.
		//
		// This is behaviour-identical in the loop's OUTPUT: the toEvict/toMark
		// partition and every classCounts bucket. All eight reachable cells are
		// pinned by TestDirtyMarkProbe_BehaviourIdentity, including the one cell
		// where the probe's VALUE differs (a present self-representation entry
		// reached through a LIST dep: isSelf would be true, and nothing reads
		// it). The one thing this does change
		// is a side effect of the skipped read: GetNoTouch also performs the lazy
		// TTL/maxAge evict, so a skipped cell past its bound is no longer evicted
		// HERE. That evict is DEFERRED, not lost — every skipped key is enqueued
		// a few lines below, and the refresher's dequeue read is itself a
		// GetNoTouch (refresher.go), which performs the same evict with the same
		// INTERNAL (non-customer) attribution. See #378 for why that attribution
		// is the part that matters.
		needSelf := state == objAbsent || !m.listOnly
		isSelf := needSelf && d.isSelfRepresentation(store, l1Key, self)
		if state == objAbsent && isSelf {
			toEvict = append(toEvict, l1Key) // bucket 1, and ONLY when absent
			continue
		}
		toMark = append(toMark, l1Key) // buckets 2 + 3, and self-when-present
		classCounts[dirtyMarkClassFor(m.listOnly, isSelf)]++
		entryClasses[m.ds.entryClassIdx()]++
		if shadow && m.listOnly {
			r, edgeBits, allWhy := narrowDecideEdges(m.ds, gvr, namespace, state, mask)
			d.narrow.decisions[r].Add(1)
			if r == nrKeptInterestAll {
				d.narrow.interestAll[allWhy].Add(1) // #1719
			}
			if r.avoided() {
				if wouldAvoid == nil {
					wouldAvoid = map[string]avoidInfo{}
				}
				wouldAvoid[l1Key] = avoidInfo{edgeBits: edgeBits, class: m.ds.entryClassIdx()}
			}
		}
	}

	// 1.12.7 observability — an UNKNOWN_DEGRADED verdict structurally cannot
	// evict (the eviction arm above is guarded on objAbsent), so every entry
	// it matched is dirty-marked and left resident for the refresher to decide
	// against the apiserver. Count that consequence here, where it is a fact
	// about this call rather than an inference from two counters.
	if state == objUnknownDegraded {
		d.onObjectEventDegradedNoEvict.Add(1)
	}
	if len(toEvict) > 0 {
		d.runEvictionBatch(toEvict)
	}
	for _, l1Key := range toMark {
		if enqueue != nil {
			if av, avoid := wouldAvoid[l1Key]; avoid {
				// #603 PR-2 — the would-avoid mark's enqueue consumes a one-shot
				// audit token; it is still enqueued exactly like any other. The
				// token carries the mark's detail (class, avoided edges, trigger
				// GVR + changed paths) to the dequeue and the terminal Put.
				note := narrowAuditNote{class: dmEntryClassLabels[av.class], gvr: gvr}
				if av.edgeBits&1 != 0 {
					note.edges[note.nedge] = auditEdge{gvr: gvr, ns: namespace}
					note.nedge++
				}
				if av.edgeBits&2 != 0 {
					note.edges[note.nedge] = auditEdge{gvr: gvr, ns: ""}
					note.nedge++
				}
				if mask != nil {
					note.paths = mask.paths
				}
				narrowAuditTokenBegin(l1Key, &note)
				enqueue(l1Key, gvr)
				narrowAuditTokenEnd(l1Key)
				continue
			}
			enqueue(l1Key, gvr)
		}
	}
	if n := len(toMark); n > 0 {
		// #239 — single writer of dirtyMarkTotal + the {path,cause,class} buckets.
		d.recordDirtyMarks(dmPathObject, dirtyMarkCauseForState(state), classCounts, &entryClasses, gvr)
		if state != objAbsent {
			// enqueueUpdateTotal is retained as the pre-0.30.110 falsifier
			// name for ADD/UPDATE-driven refresh enqueues.
			d.enqueueUpdateTotal.Add(uint64(n))
		}
	}

	action := "refresh"
	if len(toEvict) > 0 {
		action = "evict+refresh"
	}
	slog.Info("cache_event.consumed",
		slog.String("subsystem", "cache"),
		slog.String("type", state.String()),
		slog.String("gvr", gvr.String()),
		slog.String("ns", namespace),
		slog.String("name", name),
		slog.String("action", action),
		slog.Int("l1_keys", len(matched)),
		slog.Int("evicted", len(toEvict)),
		slog.Int("dirty_marked", len(toMark)),
	)
	return len(toEvict), len(toMark)
}

// OnAdd is a shim over OnObjectEvent for callers that still speak in event
// types (the 0.30.110 test surface). Production handlers no longer call it:
// they enqueue the coordinate and the worker derives the state. An ADD
// means the object exists → dirty-mark every dependent, never evict.
// Returns the number of L1 keys dirty-marked.
func (d *DepTracker) OnAdd(gvr schema.GroupVersionResource, namespace, name string) int {
	_, marked := d.OnObjectEvent(gvr, namespace, name, objExists)
	return marked
}

// OnUpdate is a shim over OnObjectEvent (see OnAdd). An UPDATE means the
// object exists → dirty-mark every dependent (stale-while-revalidate),
// never evict. Returns the number of L1 keys dirty-marked.
func (d *DepTracker) OnUpdate(gvr schema.GroupVersionResource, namespace, name string) int {
	_, marked := d.OnObjectEvent(gvr, namespace, name, objExists)
	return marked
}

// OnDelete is a shim over OnObjectEvent (see OnAdd). A DELETE means the
// object is absent → evict its self-representation, dirty-mark buckets
// 2/3. Returns the number of L1 keys EVICTED.
func (d *DepTracker) OnDelete(gvr schema.GroupVersionResource, namespace, name string) int {
	evicted, _ := d.OnObjectEvent(gvr, namespace, name, objAbsent)
	return evicted
}

// isSelfRepresentation reports whether the L1 entry under l1Key is the
// resolved output of the `deleted` object itself (bucket 1). It reads
// the entry's Inputs from the store and compares (Group/Version/
// Resource, Namespace, Name).
//
// When the store is nil or the entry / its Inputs are unavailable, it
// returns false — the conservative direction: a non-self classification
// dirty-marks (stale-while-revalidate) rather than evicts. Missing an
// eviction merely leaves a stale entry until TTL; an over-eviction is
// the regression F2 catches.
func (d *DepTracker) isSelfRepresentation(store *ResolvedCacheStore, l1Key string, deleted DepKey) bool {
	if store == nil {
		return false
	}
	// #376 — GetNoTouch: this is the dirty-mark fan-out self-representation PROBE
	// (reads only entry.Inputs to compare GVR), fired for every resident matched key
	// on every dep event — NOT a customer read. It must not stamp lastRead/hitTotal/
	// MoveToFront (the dominant source of faked #315/#316 warmth, ~222.9:1 fan-out).
	entry, ok := store.GetNoTouch(l1Key)
	if !ok || entry == nil || entry.Inputs == nil {
		return false
	}
	in := entry.Inputs
	return in.Group == deleted.GVR.Group &&
		in.Version == deleted.GVR.Version &&
		in.Resource == deleted.GVR.Resource &&
		in.Namespace == deleted.Namespace &&
		in.Name == deleted.Name
}

// OnResourceTypeWatched marks every cell that depends on gvr, once snowplow
// watches it (#1787, type_watched.go: the first time gvr is servable since its
// registration).
//
// Whatever such a cell holds of gvr may have been read from the apiserver before
// the informer's first LIST, whose objects raise no event: a list that was empty
// when the type was new (D1, Ship D, 0.30.114), an object that changed in
// between, or a named object's absence. So EVERY bucket counts, exact ones too. It
// also heals a CRD restored together with its objects, which reach the new
// informer only in its initial list.
//
// Dirty-mark only — NEVER evicts. The incremental list cells (#854) stay anchored:
// one is built only from a servable informer, so none is older than this event.
//
// Returns the number of dependent L1 keys dirty-marked. With none, the type's
// sequence still moves, for the resolves that read gvr and are not stored yet.
func (d *DepTracker) OnResourceTypeWatched(gvr schema.GroupVersionResource) int {
	if d == nil {
		return 0
	}
	d.bumpResourceTypeGen(gvr) // #375 R1/R2: handler-only, BEFORE the fan-out
	matched := d.collectTypeMatches(gvr)
	return d.dirtyMarkResourceType("TYPE_WATCHED", gvr, matched)
}

// OnResourceTypeRemoved is invoked by the CRD-DELETE event bridge
// (triggerCRDDelete, crd_discovery_side_effect.go) when a CRD is removed, and
// by retireUnservedVersion when a CRD stops serving one version (#1921),
// at runtime — the original CRD-watch was deleted at v6 (0.30.223); the
// bridge replaced it at Ship L (0.30.246). D2 (Ship D, 0.30.114).
//
// Unlike OnDelete (a single object's DELETE), a CRD removal is a
// TYPE-removal — every L1 entry that LIST-depends on the GVR, OR
// GET-depends on any named object of the GVR, is now stale. This scans
// every forward bucket whose DepKey.GVR == gvr (LIST wildcard AND exact
// GET buckets, all namespaces) and dirty-marks the dependent L1 keys.
//
// Dirty-mark only — NEVER evicts, even a self-representation entry:
// feedback_l1_invalidation_delete_only.md authorises eviction ONLY for a
// single object's DELETE. A CRD removal mirrors OnDelete's non-self
// dependent-bucket handling (stale-while-revalidate). A content copy of the type is
// marked like the rest, and the refresher then drops it instead of refreshing it
// (gone_type.go).
//
// Returns the number of dependent L1 keys dirty-marked. AC-D4: a no-op
// (and idempotent) when no dep matches gvr.
func (d *DepTracker) OnResourceTypeRemoved(gvr schema.GroupVersionResource) int {
	if d == nil {
		return 0
	}
	// #854 — a removed type is not a per-object delta: the incremental list cells of
	// the GVR drop back to a full fill.
	unanchorListCellsForGVR(gvr, "type_event")
	// Before the bump and the marks: gone_type.go.
	d.goneTypes.Store(gvr, struct{}{})
	d.bumpResourceTypeGen(gvr) // #375 R1/R2: handler-only, BEFORE the fan-out
	matched := d.collectTypeMatches(gvr)
	return d.dirtyMarkResourceType("CRD_DELETE", gvr, matched)
}

// #870 — OnResourceTypeSchemaRelisted and OnResourceTypeStoreRepaired are
// deleted. A schema widen and a store repair no longer tear the informer down:
// the replacement is built beside the live copy and swapped in, and only the
// keys whose bytes changed (M) reach the consumers, as ordinary per-object
// events (store_swap.go). A whole-type mark of either kind is the mutation X2
// that K2 turns RED.

// dirtyMarkResourceType dirty-marks every L1 key in matched via the
// refreshHook — the shared body of OnResourceTypeWatched +
// OnResourceTypeRemoved. NEVER evicts. Returns the number marked.
func (d *DepTracker) dirtyMarkResourceType(eventType string, gvr schema.GroupVersionResource, matched map[string]DepKey) int {
	if len(matched) == 0 {
		return 0
	}
	d.enqueueMu.RLock()
	enqueue := d.enqueueFn
	d.enqueueMu.RUnlock()

	marked := 0
	classCounts := map[string]int{} // #239: list_dep vs exact_dep (type deps have no self class)
	// #479 1b / #603 PR-0 — entry class from the key's depSet (reverse index,
	// lock-free). The type path is rare (CRD lifecycle), so a Load per key here
	// costs nothing that matters and needs no forward-edge plumbing.
	var entryClasses dmEntryClassCounts
	for l1Key, dk := range matched {
		if enqueue != nil {
			enqueue(l1Key, gvr)
		}
		classCounts[dirtyMarkClass(dk, false)]++
		var ds *depSet
		if dsI, ok := d.reverse.Load(l1Key); ok {
			ds = dsI.(*depSet)
		}
		entryClasses[ds.entryClassIdx()]++
		marked++
	}
	if marked > 0 {
		// #239 — single writer of dirtyMarkTotal + the {path,cause,class} buckets.
		d.recordDirtyMarks(dmPathType, dirtyMarkCauseForEventType(eventType), classCounts, &entryClasses, gvr)
	}
	slog.Info("cache_event.consumed",
		slog.String("subsystem", "cache"),
		slog.String("type", eventType),
		slog.String("gvr", gvr.String()),
		slog.String("action", "refresh"),
		slog.Int("l1_keys", marked),
	)
	return marked
}

// collectTypeMatches scans the forward index for every bucket whose
// GVR == gvr and returns the union of dependent L1 keys: LIST wildcard AND
// exact GET buckets, in every namespace, unlike
// collectMatches which point-looks-up a specific (gvr, ns, name) tuple.
//
// A forward-index Range is O(distinct DepKeys); a type is watched or removed
// rarely, so the scan cost is paid only then, never on a
// resolver hot path.
func (d *DepTracker) collectTypeMatches(gvr schema.GroupVersionResource) map[string]DepKey {
	out := map[string]DepKey{}
	d.forward.Range(func(k, v any) bool {
		dk := k.(DepKey)
		if dk.GVR != gvr {
			return true
		}
		v.(*keySet).keys.Range(func(kk, _ any) bool {
			l1 := kk.(string)
			// #239 — keep the most specific bucket per key (exact beats list) so
			// the type-path dirty-mark is classified list_dep vs exact_dep.
			if prev, seen := out[l1]; !seen || (prev.Name == listWildcard && dk.Name != listWildcard) {
				out[l1] = dk
			}
			return true
		})
		return true
	})
	return out
}

// collectMatches returns the union of dependent L1 keys across the four
// bucket forms. Retained as the bare-set form for onChange (ADD/UPDATE),
// which dirty-marks every match uniformly and has no need for the
// matching DepKey.
func (d *DepTracker) collectMatches(gvr schema.GroupVersionResource, namespace, name string) map[string]struct{} {
	out := map[string]struct{}{}
	for k := range d.collectMatchesWithDep(gvr, namespace, name) {
		out[k] = struct{}{}
	}
	return out
}

// collectMatchesWithDep returns the union of dependent L1 keys across
// the four bucket forms, each paired with the DepKey it matched
// through. When an L1 key matches more than one bucket, an EXACT-object
// bucket takes precedence over a LIST wildcard bucket — so OnDelete's
// classification sees the most specific dependency form.
func (d *DepTracker) collectMatchesWithDep(gvr schema.GroupVersionResource, namespace, name string) map[string]DepKey {
	out := map[string]DepKey{}
	d.rangeMatchBuckets(gvr, namespace, name, func(dk DepKey, l1 string, _ any) {
		prev, seen := out[l1]
		// Exact (Name != listWildcard) beats wildcard; once an
		// exact match is recorded it is never downgraded.
		if !seen || (prev.Name == listWildcard && dk.Name != listWildcard) {
			out[l1] = dk
		}
	})
	return out
}

// depMatch is one dirty-mark candidate as the OnObjectEvent mark loop needs
// it: whether it matched ONLY through list-wildcard buckets (the one property
// of the matched DepKey the loop reads — collectMatchesWithDep's exact-beats-
// wildcard precedence reduces to an AND here), plus the key's reverse depSet
// as carried on the forward edge, which holds the key's entry class (#479 1b /
// #603 PR-0). ds may be nil (an edge whose depSet was not yet swapped in); the
// class then reads "unknown".
type depMatch struct {
	listOnly bool
	ds       *depSet
}

// collectMatchesForMark is collectMatchesWithDep for the OnObjectEvent mark
// loop: same buckets, same precedence, and it also carries each key's depSet
// off the forward edge it already ranges, so the entry class costs no store
// read and no extra index lookup on the 99.66%-of-marks path. The value is
// 16 bytes instead of an 80-byte DepKey: the map this allocates per event is
// population-sized (#603), so its footprint is the cost that matters.
func (d *DepTracker) collectMatchesForMark(gvr schema.GroupVersionResource, namespace, name string) map[string]depMatch {
	out := map[string]depMatch{}
	d.rangeMatchBuckets(gvr, namespace, name, func(dk DepKey, l1 string, v any) {
		isList := dk.Name == listWildcard
		prev, seen := out[l1]
		if !seen {
			ds, _ := v.(*depSet)
			out[l1] = depMatch{listOnly: isList, ds: ds}
			return
		}
		changed := false
		if prev.listOnly && !isList {
			// Exact beats wildcard; never downgraded once exact.
			prev.listOnly, changed = false, true
		}
		if prev.ds == nil {
			if ds, ok := v.(*depSet); ok {
				prev.ds, changed = ds, true
			}
		}
		if changed {
			out[l1] = prev
		}
	})
	return out
}

// rangeMatchBuckets calls fn for every (bucket, l1Key, edge value) across the
// four bucket forms a coordinate matches, EXACT buckets first so a caller's
// exact-beats-wildcard precedence check sees them before the wildcards.
func (d *DepTracker) rangeMatchBuckets(gvr schema.GroupVersionResource, namespace, name string, fn func(dk DepKey, l1 string, v any)) {
	visit := func(dk DepKey) {
		ksI, ok := d.forward.Load(dk)
		if !ok {
			return
		}
		ksI.(*keySet).keys.Range(func(k, v any) bool {
			fn(dk, k.(string), v)
			return true
		})
	}
	visit(DepKey{GVR: gvr, Namespace: namespace, Name: name})
	if namespace != "" {
		visit(DepKey{GVR: gvr, Namespace: "", Name: name})
	}
	visit(DepKey{GVR: gvr, Namespace: namespace, Name: listWildcard})
	if namespace != "" {
		visit(DepKey{GVR: gvr, Namespace: "", Name: listWildcard})
	}
}

// runEvictionBatch drops each self-representation L1 key from the store
// and clears its dep records (1.12.7 F6a: inside the delete primitive, under
// the same store-mutex hold). Counts evictDeleteTotal — self-evictions
// only, per the R2/R7 counter contract.
func (d *DepTracker) runEvictionBatch(keys []string) {
	d.storeMu.RLock()
	store := d.store
	d.storeMu.RUnlock()

	var gone []string
	for _, l1Key := range keys {
		if store != nil {
			// 1.12.7 F6a — deleteForDep strips the dep edges under the same
			// store-mutex hold as the index delete. There is deliberately NO
			// trailing RemoveL1Key here: the old unconditional strip ran
			// outside the lock and, on a key a concurrent resolve had already
			// re-Put, removed the NEW entry's freshly recorded edges, leaving
			// a resident entry no repair path could reach.
			if store.deleteForDep(l1Key) {
				gone = append(gone, l1Key)
			}
		}
	}
	if len(gone) > 0 {
		d.evictDeleteTotal.Add(uint64(len(gone)))
	}
	// 1.12.6 item 7 (C10): tell the armed frontend the body is gone. Runs
	// AFTER every lock this path takes is released (d.storeMu above,
	// c.mu inside deleteForDep) — the hub takes its own h.mu and the
	// per-subscriber pmu, so the eviction path never nests a hub lock
	// under a store lock (S10). Only keys that actually left the store
	// publish; a key with no armed subscriber costs one map read.
	for _, l1Key := range gone {
		publishEvictionFn(l1Key)
	}
}

// publishEvictionFn is the publish hook of every eviction an open page is told
// about: the two DELETE-semantics sites (runEvictionBatch, EvictSelfGone), an
// unstorable cell (evict_unstorable.go), and a watched cell that the store removes
// itself (unlockAndTell, tellTooOld; watched_cells.go). A var seam ONLY so a test can
// install a probe that asserts the store lock is free at the call (repo idiom:
// refreshCoalesceWindowFn); production never reassigns it.
var publishEvictionFn = PublishEviction

// EvictSelfGone evicts ONE L1 key whose own object has been observed
// gone by a path other than an informer DELETE event — today the sole
// caller is the refresher, whose re-fetch of the entry's OWN object came
// back with a definite apiserver 404 (1.12.5 / #187 (i)).
//
// WHY IT ROUTES THROUGH THE TRACKER. resolved.go states the invariant
// that DELETE-driven eviction flows through the DepTracker so
// RemoveL1Key runs alongside the store delete and the entry's dep
// records do not outlive it. A direct store.deleteForDep here would
// leave orphaned forward/reverse edges behind. This is runEvictionBatch
// for a single key.
//
// IT COUNTS ON ITS OWN COUNTER, NOT evictDeleteTotal (architect
// Finding 2). The first implementation folded it in, reasoning that an
// operator wants one number for "entries that left because their object
// went away". That breaks the H1 live discriminator: the documented
// procedure is to delete a throwaway CR with a live L1 entry and watch
// evict_delete_total — frozen means the DELETE bridge is dead. On a
// cluster that deletes CRs the self-404 path fires constantly (that is
// the point of the fix), so a folded counter moves for two unrelated
// reasons and the procedure stops working. One counter, one meaning:
// evict_delete_total stays informer-DELETE-driven, evictSelfGoneTotal
// carries this path.
//
// SCOPE. This is the SELF object only. A NotFound on an INNER call is
// the bucket-2/3 dirty-mark class (a child vanishing must never evict
// the parent) and never reaches here: the caller gates on the re-fetch
// of the entry's own CR, which happens before the resolve runs.
//
// Returns true iff an entry was actually removed from the store, so the
// caller can log exactly once per genuine eviction.
//
// 404 ONLY. A deterministic NON-404 failure that exhausts the same budget is
// not a deletion: since #547 it leaves the cell resident and KNOWN-STALE
// (1.12.6 C4's EvictDropPoint is retired), so evict_self_gone_total keeps
// meaning "the object is confirmed gone".
func (d *DepTracker) EvictSelfGone(l1Key string, gone *ResolvedKeyInputs) bool {
	// #216 — fire the object-level gone-forget from the coordinate the CALLER holds.
	// EvictSelfGone has exactly one production caller (refresher.go, the drop-point
	// self-404 arm), which still has the 404'd entry's Inputs in scope — that IS the
	// confirmed-gone self-object coordinate. The forget target is the OBJECT (this is
	// the confirmed-404 arm), not the L1 cell, so fire UNCONDITIONALLY: before
	// evictSelfEntry and REGARDLESS of its result. A concurrent LRU/TTL evict may
	// already have removed the cell, but the object is still confirmed gone and its
	// harvested copies must be dropped (notifyObjectGone / gone_forget_hook.go), or
	// the next seed pass re-Puts the deleted object's content for the pod's life. This
	// is idempotent (the double-forget arm proves it) and confirmed-404-only (ONLY
	// here — a 403 / 500 / timeout is not a deletion), so it can
	// never wrongly forget a live object. Sourcing the coordinate from the caller (not
	// a store peek) means the forget no longer depends on the entry still being
	// resident, so the LRU/TTL pre-eviction race is ELIMINATED. nil / empty → skip.
	if gone != nil {
		gvr := schema.GroupVersionResource{Group: gone.Group, Version: gone.Version, Resource: gone.Resource}
		if !(gvr.Empty() && gone.Namespace == "" && gone.Name == "") {
			notifyObjectGone(gvr, gone.Namespace, gone.Name)
		}
	}

	if !d.evictSelfEntry(l1Key, &d.evictSelfGoneTotal) {
		return false
	}

	// 1.12.6 item 7 (C10): the object is CONFIRMED gone (404) — tell the
	// armed frontend. Gated on evictSelfEntry==true (the publish is about the
	// CELL / subscriber, unlike the object-level forget above). Same hook and lock
	// discipline as runEvictionBatch (c.mu released inside deleteForDep, d.storeMu
	// released inside evictSelfEntry). Deliberately in THIS arm: only a confirmed
	// 404 is a deletion worth telling every armed tab about.
	publishEvictionFn(l1Key)
	return true
}

// evictSelfEntry is the body of EvictSelfGone. It
// deletes the entry through store.deleteForDep (which also bumps the STORE's
// evict_delete_total under snowplow_resolved_cache, clears the C4 suppression
// marker and — 1.12.7 F6a — strips the key's dep records under the same hold),
// bumping counter only when an entry was actually removed. It never touches the
// tracker's evictDeleteTotal.
func (d *DepTracker) evictSelfEntry(l1Key string, counter *atomic.Uint64) bool {
	if d == nil || l1Key == "" {
		return false
	}
	d.storeMu.RLock()
	store := d.store
	d.storeMu.RUnlock()

	evicted := false
	if store != nil {
		// 1.12.7 F6a — the edge strip is inside deleteForDep, under the same
		// hold as the index delete. No trailing strip here either; see
		// runEvictionBatch.
		evicted = store.deleteForDep(l1Key)
	}
	if evicted {
		counter.Add(1)
	}
	return evicted
}

// RemoveL1Key drops every dep record associated with l1Key. Invoked by
// the L1 store's LRU eviction (and TTL eviction, and DELETE-driven
// eviction inside OnDelete) so dep records don't outlive their L1
// entry.
//
// Cheap: O(deps-of-this-key) sync.Map.Delete operations. No global
// lock.
func (d *DepTracker) RemoveL1Key(l1Key string) {
	if d == nil || l1Key == "" {
		return
	}
	narrowAuditForget(l1Key) // #603 PR-2 — the key's audit pair leaves with it
	dsI, ok := d.reverse.LoadAndDelete(l1Key)
	if !ok {
		return
	}
	// #883 — the resolved cache evicted or deleted l1Key (this is its only strip
	// funnel): the resolve memo entries that served only this key go with it.
	notifyResolveMemosL1Gone(l1Key)
	ds := dsI.(*depSet)
	fireDepRecordHook("removed", l1Key)
	ds.gone.Store(true) // before the walk: see addEdge
	fireDepRecordHook("stripped", l1Key)
	ds.deps.Range(func(k, _ any) bool {
		dk := k.(DepKey)
		if ksI, ok := d.forward.Load(dk); ok {
			ks := ksI.(*keySet)
			if _, hit := ks.keys.LoadAndDelete(l1Key); hit {
				d.leaveBucket(dk, ks)
				d.totalRecords.Add(-1)
			}
		}
		return true
	})
	d.removeL1Total.Add(1)
}

// DepStats is a snapshot of the falsifier counters. All numbers are
// atomic and may drift by a single call between fields.
type DepStats struct {
	TotalRecords int64
	MaxRecords   int64
	// Coordinates is the distinct-dependency-coordinate count (#239). Read it
	// against TotalRecords — the RATIO is the fan-out multiplier and neither
	// number means anything alone.
	Coordinates        int64
	RecordTotal        uint64
	RecordDroppedCap   uint64
	RecordDroppedNoKey uint64 // O15: empty-l1Key Record*/WithL1KeyContext
	EvictDeleteTotal   uint64 // self-representation evictions from an informer DELETE only
	EvictSelfGoneTotal uint64 // 1.12.5 #187: evictions from a confirmed self-object 404
	DirtyMarkTotal     uint64 // dirty-marks (ADD/UPDATE + DELETE non-self)
	EnqueueUpdateTotal uint64
	RemoveL1Total      uint64
	// 1.12.7: degraded verdicts that reached dependents and evicted nothing.
	OnObjectEventDegradedNoEvict uint64
	// #375 (B): accepted gen-guarded Puts whose resolve ctx carried NO dep-gen sink
	// (a drifted resolve-entry). DETECTOR — expected 0.
	UnguardedPutTotal uint64
	// #408: moved PUT-THEN-REMARKs (all carriers) and the boot-carrier subset.
	MovedRemarkTotal     uint64
	MovedRemarkBootTotal uint64
}

func (d *DepTracker) Stats() DepStats {
	if d == nil {
		return DepStats{}
	}
	s := DepStats{
		TotalRecords:                 d.totalRecords.Load(),
		MaxRecords:                   d.maxRecords,
		Coordinates:                  d.coordinates.Load(),
		RecordTotal:                  d.recordTotal.Load(),
		RecordDroppedCap:             d.recordDroppedCap.Load(),
		RecordDroppedNoKey:           d.recordDroppedNoKey.Load(),
		EvictDeleteTotal:             d.evictDeleteTotal.Load(),
		EvictSelfGoneTotal:           d.evictSelfGoneTotal.Load(),
		DirtyMarkTotal:               d.dirtyMarkTotal.Load(),
		EnqueueUpdateTotal:           d.enqueueUpdateTotal.Load(),
		OnObjectEventDegradedNoEvict: d.onObjectEventDegradedNoEvict.Load(),
		RemoveL1Total:                d.removeL1Total.Load(),
		UnguardedPutTotal:            d.unguardedPutTotal.Load(),
	}
	guarded, boot := d.movedRemarkGuardedTotal.Load(), d.movedRemarkBootTotal.Load()
	s.MovedRemarkTotal, s.MovedRemarkBootTotal = guarded+boot, boot
	return s
}

// UnguardedPutTotal is the #375 (B) DETECTOR accessor: the number of ACCEPTED
// gen-guarded Puts (PutIfGen / ReplaceIfGen / PutRAFullListIfGen) whose resolve ctx
// carried NO dep-gen sink — i.e. a resolve entry that never went through
// WithL1KeyContext / WithDepGenSink. Each such Put was remarked once (fail-fresh), but a
// non-zero value means a resolve path is outside the dep-generation guard. Expected 0.
// Published on expvar (snowplow_deps.unguarded_put_total) and OTLP
// (snowplow_deps_unguarded_put_total).
func UnguardedPutTotal() uint64 {
	return Deps().unguardedPutTotal.Load()
}

// MovedRemarkByCarrier returns the #408 moved-remark counters per carrier: guarded (the
// IfGen methods) and boot (the pre-readyz boot plain Put, PutThenRemark). Each is its own
// monotonic atomic, so the OTLP series snowplow_deps_moved_remark_total{carrier} it feeds
// never decrease between scrapes. expvar publishes moved_remark_total (= guarded + boot)
// and moved_remark_boot_total.
func MovedRemarkByCarrier() (guarded, boot uint64) {
	d := Deps()
	return d.movedRemarkGuardedTotal.Load(), d.movedRemarkBootTotal.Load()
}

// MovedRemarkTotals returns all moved remarks (guarded + boot) and the boot subset.
func MovedRemarkTotals() (total, boot uint64) {
	guarded, boot := MovedRemarkByCarrier()
	return guarded + boot, boot
}

// resetDepsForTest tears the singleton down so each test sees a clean
// tracker. Exported only via the *_test.go shim — production code MUST
// NOT call this. Also clears the O15 test-mode toggle so a test that
// forgot to reset it cannot leak panic-on-empty-key into the next test.
func resetDepsForTest() {
	// A tracked resolve memo's entries are judged against this tracker's
	// buckets: they cannot outlive it (dropTrackedResolveMemoEntriesForTest).
	dropTrackedResolveMemoEntriesForTest()
	depsInstance = nil
	depsOnce = sync.Once{}
	depsTestMode.Store(false)
}

// ResetDepsForTest is the exported variant that lives outside _test.go
// so external packages (e.g., internal/handlers/dispatchers tests) can
// reset the singleton between cases. Production code MUST NOT call
// this; build tags would be cleaner but Go's module layout makes
// cross-package test helpers via _test.go awkward.
//
// Also tears down the informer→DepTracker bridge (0.30.110) so a
// cross-package test cannot leak the DELETE-eviction worker goroutine
// or stale bridge counters into the next case.
func ResetDepsForTest() {
	quiesceStaleServeForTest() // #710 PR-2b — D2 debts read Deps()
	// Order is load-bearing (1.12.6 item 7 gate + #206, -race at -count=3):
	//  1. stop + JOIN the resolved_cache.summary goroutine FIRST. It is a
	//     PURE READER that starts no workers, and each tick reads THREE
	//     subsystems — Deps().Stats(), the refresher, AND DepWatch
	//     (DepWatchStatsSnapshot). Quiescing it before any teardown
	//     eliminates the reader-vs-teardown window for ALL THREE by
	//     construction — in particular vs resetDepWatchForTest (step 3),
	//     which replaces depWatchOnce while a tick could still be inside
	//     DepWatchStatsSnapshot. (The 300s default hid this; #248's
	//     1s-cadence wiring test removes that improbability.)
	//  2. stop + JOIN the watcher bound to the bridge — its informer
	//     handlers captured the bridge singleton at registration, and an
	//     ADD they deliver after the singleton is replaced would start a
	//     worker nobody can stop any more (an orphan that keeps reading
	//     Deps() under the next test's reset);
	//  3. stop + join the dep-event worker: it reads Deps() on its own
	//     goroutine (1.12.6 C1 — every event, not only DELETEs);
	//  4. only then write the tracker fields.
	stopResolvedCacheSummaryForTest()
	stopBoundDepWatcherForTest()
	resetDepWatchForTest()
	resetDepsForTest()
}

// stopBoundDepWatcherForTest stops the ResourceWatcher currently bound to
// the dep-watch bridge (the one whose informer handlers feed it) and
// blocks until every goroutine that watcher spawned has exited
// (ResourceWatcher.Stop joins the factory and the watcher-owned goroutines),
// so no handler can reach the bridge after the reset that follows.
// Idempotent (Stop is). A bare watcher built by struct literal in a test
// (no NewResourceWatcher: nil stopCh, no factory, no goroutines) has
// nothing to join and is skipped — Stop would close a nil channel.
// Test-only — production never resets the bridge.
func stopBoundDepWatcherForTest() {
	w := depWatchInstance
	if w == nil {
		return
	}
	rw := w.watcher.Load()
	if rw == nil {
		return
	}
	rw.mu.RLock()
	bare := rw.stopCh == nil
	rw.mu.RUnlock()
	if bare {
		return
	}
	rw.Stop()
}

// CollectMatchesForTest exposes the package-private collectMatches for
// cross-package tests. Returns the union of dependent L1 keys across
// the four bucket forms. Production code MUST NOT call this.
func (d *DepTracker) CollectMatchesForTest(gvr schema.GroupVersionResource, namespace, name string) map[string]struct{} {
	if d == nil {
		return nil
	}
	return d.collectMatches(gvr, namespace, name)
}

// envInt64 is a typed helper that re-uses int64FromEnv from resolved.go.
// Kept here as a thin wrapper purely for readability of the constants
// block above.
var _ = strconv.ParseInt // touched by int64FromEnv via resolved.go
var _ = os.Getenv        // same — int parsing lives in resolved.go
