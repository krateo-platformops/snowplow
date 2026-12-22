// phase1_pip_seed.go — Ship PIP (0.30.173): the per-identity prewarm
// seed of restactions + widgets top-level L1.
//
// FOLDED 2026-07-03 (docs/prewarm-engine-implicit-on-cache-2026-07-03.md §4):
// the LEGACY orchestration in this file — runPIPSeed (the GOMAXPROCS errgroup
// cohort fan-out), seedCohort, seedCohortFn, enumerateAggregatePrewarmTargets
// (+Fn) — is DELETED. The prewarm engine is now implicit-on-cache and its
// engine seed (prewarm_engine_boot.go seedScopeYielding) is the ONLY seed path;
// the errgroup back-out lever (PREWARM_ENGINE_ENABLED=false) that kept the
// legacy path alive is retired. This file is now the SHARED SEED-PRIMITIVE
// LIBRARY: seedOneRestaction / seedOneWidget / seedRAFullListForWidget /
// withCohortSeedContext + the navWidgetHarvester type — all
// called by the engine boot seed. The seedTarget type + PrewarmPIPEnabled gate
// also live here.
//
// THE NORTH-STAR DEFECT THIS SHIPS AGAINST (unchanged rationale). After
// phase1Done=true at 0.30.172, admin's first compositions-list /call was
// l1_hit:"miss" (~13.8 s) — the per-USER resolved-output L1 (top-level
// restactions / widgets cache classes) was cold for every cohort. The seed
// primitives here fill that gap: BEFORE phase1Done flips, the engine seed warms
// the top-level L1 once per (per-binding target, restaction) AND once per
// (target, widget) reached by the Phase-1 walker, so the first /call returns
// l1_hit:"hit" with zero resolve.
//
// PER-BINDING TARGETS. The seed target set is derived from the BindingsByGVR
// reverse index via cache.EnumeratePrewarmTargetsForGVR (per navigated GVR),
// built by the engine boot re-walk — see prewarm_engine_boot.go.
//
// MEMORY BOUND (fold 2026-07-03). Each seed unit funnels through the ADAPTIVE
// seed-unit gate (enterSeedUnit, seed_bound.go) — serialize against live
// GOMEMLIMIT headroom, per-unit calibration, AssertSeedUnitFootprint diagnostic.
// This is the ONLY thing bounding seedRAFullListForWidget's unpaginated
// full-list (the #23 dominant allocation); the adaptive nested-resolve bound
// does NOT cover it (§3.1).
//
// CONCURRENCY (architect's design §3). The cohort loop runs under a
// bounded errgroup with limit = runtime.GOMAXPROCS(0) — matches the F2
// content-warm's bounded fan-out shape. Each cohort's seed is
// SEQUENTIAL inside the goroutine: it iterates the harvested
// (restaction, widget) sets one at a time. The bound on transient RSS
// per cohort is N_restactions×envelope_bytes + N_widgets×envelope_bytes
// — same OOM profile as the F2 content pass per cohort.
//
// PER-COHORT TIMEOUT (restored 0.30.191 SCOPE CORRECTION). Set via
// context.WithTimeout inside the per-cohort closure. A stuck cohort
// thus cannot wedge Phase 1 past Step 7.6's global budget; the timeout
// firing returns ctx.Err() up the errgroup which propagates as the
// cohort's seed-failure path. The 0.30.190 proportional-timeout model
// (computeCohortTimeout) was REVERTED at 0.30.191: it was an INFERENCE
// from a file header comment ("1.5s/widget × 132 widgets = 198s"), not
// a measurement. Per feedback_data_driven_workflow +
// feedback_empirical_root_cause_trace_before_fix we are NOT raising the
// ceiling until 0.30.191 instrumentation tells us which abort cause
// actually fires for the 0.30.189 sentinel cohort. The 120s fixed
// ceiling is the 0.30.179 value.
//
// FEEDBACK_CHECK_K8S_CLIENTGO_PRIOR_ART: client-go has no equivalent
// for per-RBAC-cohort prewarm. RBAC subject enum is a custom snowplow
// concern (no upstream evaluator exists in client-go; rbac/v1
// authorizer evaluates one request at a time). PIP's cohort
// enumeration is therefore a custom mechanism.
//
// FEEDBACK_NO_SPECIAL_CASES: no hardcoded admin / hardcoded user / no
// resource-name literals. The cohort list is derived purely from the
// published RBAC snapshot; the restaction set is the same harvester
// the F2 content pass drains; the widget set is the new
// navWidgetHarvester populated by the existing walk. Every identifier
// flows from the cluster state, not from Go literals.
//
// FEEDBACK_RESTACTION_NO_WIDGET_LOGIC + FEEDBACK_L1_PER_USER_KEYED_
// NEVER_COHORT: PIP keys every L1 entry per-user via the dispatcher's
// canonical dispatchCacheLookupKey (helpers.go) under a ctx whose
// xcontext.UserInfo carries the cohort's Username + Groups. No cohort
// cross-leak path exists — the cache layer SEES per-user keys; PIP just
// pre-populates one entry per cohort.

package dispatchers

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/apis"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	// Ship 2 / 0.30.196 — the PER-COHORT CAP IS DELETED. pipCohortCapDefault
	// (50), envPrewarmPIPCohortCap ("PREWARM_PIP_COHORT_CAP"), and
	// pipCohortCap() are GONE. The cap was the not-Ready-forever landmine:
	// at cohort #51 runPIPSeed returned a fatal `cohort_cap_exceeded` error
	// and phase1WarmupWith fail-closed (/readyz 503 FOREVER). With readiness
	// now decoupled from the per-cohort seed (the seed runs as a background
	// best-effort warm AFTER MarkPhase1Done — see phase1_walk.go Step 7.6),
	// there is NO storage rationale to fail closed on cohort count, and an
	// O(users)-cohort topology (per-user User-kind bindings) must not wedge
	// the pod. The cap is the forbidden unbounded-cohort landmine and is
	// removed entirely.

	// pipCohortTimeout is the per-cohort hard ceiling. A stuck cohort
	// cannot wedge Phase 1 past Step 7.6's global budget.
	//
	// Ship A.3 / 0.30.179 — raised 20s -> 120s. Binding-set enumeration
	// produces more classes than the prior canonical-cohort dedupe, and
	// each class's restactions seed walks per-namespace LIST calls (a
	// compositions-list RESTAction emits one K8s call per namespace via
	// the namespace iterator). A 50-namespace cluster needs ~30s per
	// cohort to seed cleanly; 120s adds ~4x headroom.
	//
	// Ship 0.30.191 SCOPE CORRECTION restored this fixed value from the
	// 0.30.190 proportional-timeout model (computeCohortTimeout). The
	// 0.30.190 raise was an INFERENCE from a file header comment, not a
	// measurement of the actual 0.30.189 sentinel-cohort abort cause —
	// 0.30.191 ships the instrumentation that will tell us empirically
	// which abort cause fires before any further timeout change.
	pipCohortTimeout = 120 * time.Second

	// pipGlobalTimeout is the absolute Step 7.6 budget. Designed to fit
	// the architect's pod-start→phase1Done projection (baseline + seed
	// ceiling). Ship A.3 / 0.30.179 — raised 40s -> 8 minutes per the
	// PM gate's "baseline + 8 min seed ceiling" target. The per-cohort
	// timeout × cohort cap caps the total at 50 × 120 s = 6000 s but the
	// parallelism + harvest dedup keep the empirical wall-clock well
	// inside 8 min.
	pipGlobalTimeout = 8 * time.Minute
)

// PrewarmPIPEnabled reports whether the Ship PIP per-identity prewarm seed
// runs. FOLDED 2026-07-03 (docs/prewarm-engine-implicit-on-cache-2026-07-03.md):
// the standalone PREWARM_PIP_ENABLED env read is RETIRED (registered in
// cache.retiredFlags). It is now IMPLICIT-ON-CACHE — the PIP seed runs whenever
// prewarm runs, mirroring #57. (PIP still shares the content-prewarm harvester;
// both gates now derive from cache.PrewarmEnabled().)
func PrewarmPIPEnabled() bool {
	return cache.PrewarmEnabled() // implicit-on-cache (#57); was env "PREWARM_PIP_ENABLED"=="true"
}

// navWidgetEntry is one navigation widget COORDINATE captured during the
// Phase-1 walk together with the pagination it was reached under. It holds
// no copy of the widget CR (#859): every seed path reads the widget from the
// live informer at the moment it resolves (liveWidget), so a seed can never
// resolve a spec older than the informer's. The seed loop resolves the SAME
// widget per cohort under per-cohort identity and Puts the per-user widgets
// L1 entry.
type navWidgetEntry struct {
	GVR       schema.GroupVersionResource
	Namespace string
	Name      string

	// owner is the harvester this entry was read from (stamped by snapshot()).
	// A live NotFound is forgotten through THIS harvester's forgetCoordinate,
	// the one removal path the harvester has, rather than through a parallel
	// one. nil on an entry built by hand: nothing to forget.
	owner *navWidgetHarvester

	// Pagination is THE pagination of this widget's seed cell (#966): the
	// seed resolves the widget with it AND keys the cell with it. It is the
	// walk's pg (prewarmPaginationFor of the /call Path the walk reached the
	// widget through), so the cell matches the dispatcher's serve-time
	// paginationInfo for that URL and holds the body that request resolves.
	//
	// Before #966 the entry carried two tuples — a resolve tuple bounded at
	// perPage=5 (0.30.127) and a key tuple of (-1,-1) for the same no-slice
	// widget (0.30.187 D2) — so the cell held a perPage=5 body under the
	// unpaginated key.
	Pagination prewarmPagination

	// Extras (#1792) are the request extras the walk reached the widget with:
	// its ref's own extras, when it declares them. The seed resolves AND keys
	// the cell with them (effectiveKeyExtras), as the dispatcher does for the
	// /call?extras= the reader makes. nil for a widget reached with none.
	Extras map[string]any

	// Owners (#1792) are the walks (walkOwner: the harvest key of the walked entry,
	// and the page walked) of the widgets whose descent listed this
	// extras-bearing entry. A complete walk of an owner that no longer lists it
	// drops that owner; an entry no longer reachable from a root through owner
	// edges is removed (sweepUnreachableLocked). nil for an entry that carries no
	// extras, which no walk ever prunes.
	Owners map[walkOwner]struct{}

	// #42 FIX-E — FIRST-NAV WALK ORDER. A monotonic sequence number
	// assigned at harvest time. The Phase-1 walk visits nav roots in
	// config.json order (default-route/dashboard subtree first —
	// phase1_roots.go) and descends each depth-first, so harvest order IS
	// the frontend's first-nav priority order. The seed uses this as the
	// WITHIN-RANK widget order (replacing the A2 count-sort: count≠cost —
	// A2 seeded a cheap-but-late widget before the dashboard's own
	// widgets). 100% walk-derived — zero static name lists, no depth/route
	// literal (the ORDERING is the signal, not any hardcoded name).
	NavOrder int

	// RootIndex is the zero-based index of the config-root subtree this widget
	// was FIRST harvested under (BeginRoot increments it as the walk moves to
	// the next root). Roots iterate in config.json order (phase1_roots.go).
	//
	// #130 F3b-r2 (2026-07-12): RootIndex is now a DEAD-STAMP — no seed-ordering
	// or readyz-latch branch keys on `RootIndex==0` any longer. The old FIX-F
	// latch (fire when the RootIndex==0 dashboard segment seeded) and the F3
	// Lever-1 rank tier (RootIndex==0 cohorts sort first) were BOTH deleted:
	// keying on `==0` as a partition hardcoded "the first config root is the
	// dashboard / is first-nav," a frontend-page concept Diego rejected. The
	// seed order is now a NavOrder total order and the latch keys on the
	// widget-vs-RA CLASS boundary (design §5). The field is RETAINED because
	// (a) the redrive-walk stamp-correctness regression test
	// (TestNavWidgetHarvester_RedriveWalk_StampsRootIndexZeroForRootZero, #99b
	// Fix 2) still asserts BeginWalk/BeginRoot stamp it right per pass, and
	// (b) it is emitted as a diagnostic-only `root_index` field in the
	// widget_targets telemetry. Walk-derived, no literal.
	RootIndex int

	// Children (#1646) are the widgets this one DECLARES as children: every
	// resourcesRefs child the walk saw below it, whether or not the walk was the
	// first to reach that child (a widget shared by two pages has an edge from
	// each: the declared tree is a DAG). Filled by snapshot() from the
	// harvester's edge record (noteEdge): the ones reached without extras.
	Children []navChildKey

	// ExtrasChildren (#1792) are the entries this one declares with extras: their
	// harvest keys, from the owner edges. key is this entry's own. Both carry
	// extras values, so neither is ever logged. Filled by snapshot().
	ExtrasChildren []string
	key            string

	// NavKnown (#1646) says whether the walk ever RESOLVED this widget: until it
	// has, whether the widget declares nav items is UNKNOWN, which is not "no".
	NavKnown bool

	// DeclaresNav (#1646) is the walk's finding, from the widget's RESOLVED
	// output, that it declares nav items: status.widgetData.items[] with a
	// `path`. A nav widget stores `items: []` and fills them at resolve time
	// (widgetDataTemplate), so the stored spec cannot say it; what the browser
	// reads is the resolved shape. Filled in by snapshot() from the harvester's
	// per-coordinate record (noteNavDeclared).
	DeclaresNav bool
}

// navWidgetHarvester accumulates the deduplicated navigation widget
// set the Phase-1 walker reaches under SA identity (Step 7.6a). The
// phase1Walker writes into it as it resolves each widget; the Step
// 7.6 seed pass drains it once per cohort. Dedupe key is the per-
// (gvr, ns, name, perPage, page) tuple — admin and cyberjoker hitting
// the same widget under the same pagination land on the same harvested
// entry, and the seed produces one per-user Put per cohort.
//
// Concurrency: the walk is single-threaded per root and roots resolve
// sequentially (phase1WarmupWith), but the mutex makes the harvester
// safe regardless of how the walk is scheduled — same shape as
// contentPrewarmHarvester.
type navWidgetHarvester struct {
	mu sync.Mutex
	// owned is set once any extras-bearing entry has an owner (#1792): until
	// then pruneExtrasChildren has nothing to do and does not take mu.
	owned atomic.Bool

	// children (#1792) is the reverse index of the owner edges: the harvest key of
	// a walked entry -> the keys of the extras entries that have it as an owner
	// (on any page). Maintained with every change of an Owners set, under mu, so a
	// prune visits its own children and a sweep walks the edges without scanning.
	children map[string]map[string]struct{}
	// pruneScans counts the prune passes that took mu (read by a test).
	pruneScans atomic.Uint64

	// sweeps counts the reachability sweeps (read by a test): a steady pass has none.
	sweeps  atomic.Uint64
	entries map[string]navWidgetEntry
	// #42 FIX-E — monotonic harvest-order counter. Incremented under mu on
	// each FIRST harvest of a distinct widget so NavOrder captures the walk's
	// first-nav priority sequence (roots in config.json order, depth-first).
	navSeq int
	// #42 FIX-F seam — zero-based current config-root index. BeginRoot()
	// increments it as the walk advances to the next root (roots resolve
	// sequentially — phase1WarmupWith). curRoot starts at -1 so the first
	// BeginRoot() sets it to 0 (the default-route/dashboard subtree). Stamped
	// into RootIndex on first harvest; no consumer here (FIX-F builds the latch).
	curRoot int
	// edges (#1646) — per widget coordinate (per entry for one reached with
	// extras, #1792: navWidgetEdgeKey), the children it declares without extras
	// (noteEdge), recorded for EVERY such recursed child, including one the walk
	// had already visited. rootRefs are the nav roots the walk entered, in order
	// (config.json: INIT first).
	edges    map[string]map[navChildKey]struct{}
	rootRefs []navRootRef
	// navDeclared (#1646) — per widget coordinate: whether its last RESOLVE
	// declared nav items (noteNavDeclared). Folded into every entry of the
	// coordinate by snapshot().
	navDeclared map[string]bool

	// ── 1.12.7 / #220 — PER-PASS COVERAGE OBSERVATION. Four sets, written
	// under the mu above (no new lock), read ONLY by recordWalkCoverage
	// (phase1_walk_coverage.go). NOTHING that decides what is seeded,
	// resolved or evicted reads them, and nothing here participates in the
	// dedupe or the removal policy — `entries` is the harvested set and stays
	// the only thing the seed drains.
	//
	// WHY THEY EXIST. `entries` is a monotonic cumulative UNION by deliberate
	// design (see forgetCoordinate: remove on positive evidence only, never on
	// absence, because the walk is lossy). A coverage collapse is therefore
	// UNREACHABLE against it — measuring the union answers "what has this pod
	// ever reached", when the question #220 asks is "what did the LAST PASS
	// reach". These sets carry that second measure and nothing else.
	//
	// KEYED BY COORDINATE (gvr|ns|name) — deliberately NOT by the entry key,
	// which carries the pagination tuple. The same widget reached under two
	// tuples is ONE reached widget; the coordinate is also the unit
	// forgetCoordinate removes by, so the set difference subtracts like for
	// like.
	//
	//   passReached    — coordinates THIS pass reached. CLEARED at the top of
	//                    every walking pass (BeginWalk).
	//   prevReached    — the baseline: what the last COMPLETED pass reached.
	//   forgottenPass  — coordinates dropped by an authoritative GONE verdict
	//                    in the current generation.
	//   forgottenPrev  — the same for the preceding generation.
	//
	// ── TWO CLOCKS IS THE BUG THIS SHAPE EXISTS TO AVOID. The baseline and the
	// forget generations roll at the COMPLETED EVALUATION, never at the pass
	// boundary — coveragePassSnapshotAndPromote, called once from
	// recordWalkCoverage after `lost` has been computed, promotes BOTH in the
	// SAME mu hold that read them. Rolling either one at BeginWalk instead puts
	// it on a different clock from the evaluation, and both halves of that are
	// live defects:
	//
	//   - roll prevReached at the boundary and a benign PARTIAL pass becomes the
	//     baseline. Partial passes are routine (the F.4 resume path exists
	//     because deadline cuts happen) and a collapse whose root stopped
	//     resolving FIRST MANIFESTS as a partial, so the arrival order
	//     completed(177) → partial(5) → completed(5) is the likely one, not an
	//     exotic one. The real collapse then compares equal and is SILENT.
	//   - roll only the reach and leave the forgets on the pass clock (or vice
	//     versa) and a forget falls out of the discount window while its widget
	//     is still in prevReached, turning an ordinary delete into a FALSE
	//     ALARM — strictly worse than the missed detection above. Move both or
	//     neither.
	//
	// ── forgottenPrev IS NOT A TOLERANCE. It is two generations because `prev`
	// is captured DURING a pass: a widget deleted mid-pass, AFTER that pass had
	// already reached it, has its forget consumed at that pass's evaluation
	// without being needed (the widget was still in `reached`). The loss
	// surfaces at the NEXT evaluation — after the promote drops it from
	// `reached` but while it is still in `prevReached` — and with a ~255 s walk
	// that ordering is the COMMON one, not the corner. A forget must therefore
	// survive exactly one evaluation to be available when `prev` is compared.
	// Collapse these two into one set and every ordinary delete of a widget
	// removed mid-pass raises a false alarm.
	//
	// ── THE REJECTED ALTERNATIVE, AND THE TRAP IN IT. A single accumulating
	// forget set can be made to work, but ONLY with BOTH of its rules: drain it
	// by INTERSECTING it with the new baseline (never an unconditional clear),
	// AND remove a coordinate from it when the coordinate is re-harvested.
	// Three reviewers independently reached for the wrong form — one set,
	// unconditional clear — which is precisely the shape that reintroduces the
	// mid-pass-delete false alarm described above. Two generations rolled at the
	// evaluation is the form that does not depend on getting both of those rules
	// right. If you are about to simplify this to one set, that is the step you
	// are missing.
	passReached   map[string]struct{}
	prevReached   map[string]struct{}
	forgottenPass map[string]struct{}
	forgottenPrev map[string]struct{}
}

// newNavWidgetHarvester returns an empty harvester.
func newNavWidgetHarvester() *navWidgetHarvester {
	// curRoot starts at -1 so the first BeginRoot() sets RootIndex 0.
	return &navWidgetHarvester{
		entries:       map[string]navWidgetEntry{},
		curRoot:       -1,
		passReached:   map[string]struct{}{},
		prevReached:   map[string]struct{}{},
		forgottenPass: map[string]struct{}{},
		forgottenPrev: map[string]struct{}{},
	}
}

// navWidgetCoordKey is the DISTINCT-WIDGET key: the harvested coordinate
// without the pagination tuple. One widget, one key, however many tuples it
// was reached under. It is the unit forgetCoordinate removes by and the unit
// the #220 coverage measure counts; navWidgetHarvestKey (which appends the
// tuple) is the ENTRY key and is a different thing on purpose.
func navWidgetCoordKey(gvr schema.GroupVersionResource, ns, name string) string {
	return gvr.String() + "|" + ns + "|" + name
}

// BeginWalk resets the current config-root index to -1 (#99b Fix 2) at the top
// of EACH walk pass so the following per-root BeginRoot() calls stamp RootIndex
// 0..N-1 in config.json order every pass — the initial boot walk AND every
// engine/config-vars re-walk. Without the reset, a re-walk that calls BeginRoot
// per root would resume from the boot walk's final curRoot (N-1) and stamp
// re-walk-first-harvested widgets N..2N-1 (the naive-BeginRoot-only defect the
// doc §4 Fix 2 warns against). First-write-wins dedupe (harvestNavWidget)
// preserves the boot-walk stamp for any widget already harvested, so a widget
// FIRST harvested during a re-walk gets the correct root index for its pass.
// Nil-safe. Inert on this deployment's single-root config (curRoot pinned at 0
// after the first BeginRoot); required the day a second config root
// (ROUTES_LOADER) is declared and the effective harvest arrives via a re-walk.
// 1.12.7 / #220 — BeginWalk ALSO opens a coverage pass: it CLEARS passReached
// so what this pass reaches is recorded from empty. That is ALL it does to the
// coverage sets. The baseline (prevReached) and the forget generations roll at
// the COMPLETED EVALUATION instead — coveragePassSnapshotAndPromote — because
// rolling them here would put them on a different clock from the evaluation and
// let a benign PARTIAL pass become the baseline the next real collapse is
// compared against (see the field block above for both failure modes). Called
// from the top of each REAL walk on both drivers, via beginWalkCoveragePass, so
// a RESUME pass — which walks nothing — does not even clear.
func (h *navWidgetHarvester) BeginWalk() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.curRoot = -1
	h.passReached = map[string]struct{}{}
	h.mu.Unlock()
}

// coveragePassSnapshotAndPromote is the completed-pass evaluation step: it
// returns COPIES of the three sets the measure needs — what THIS pass reached,
// the baseline the last completed pass left, and the union of the two forget
// generations — and in the SAME mu hold promotes both generations for the next
// evaluation.
//
// ONE ACQUISITION, DELIBERATELY. Reading under one hold and promoting under a
// second leaves a gap, and a forgetCoordinate landing in that gap is dropped on
// the floor: it is neither counted in the union just read nor carried into
// forgottenPrev, so at the FOLLOWING evaluation its widget is missing from
// `reached`, still present in `prevReached`, and unexplained — an ordinary
// delete raising a false alarm, which is the same defect the two generations
// exist to prevent, reached by another route.
//
// Observation-only, and the ONLY caller is recordWalkCoverage.
func (h *navWidgetHarvester) coveragePassSnapshotAndPromote() (reached, prev, forgotten map[string]struct{}) {
	reached, prev, forgotten = map[string]struct{}{}, map[string]struct{}{}, map[string]struct{}{}
	if h == nil {
		return reached, prev, forgotten
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for k := range h.passReached {
		reached[k] = struct{}{}
	}
	for k := range h.prevReached {
		prev[k] = struct{}{}
	}
	for k := range h.forgottenPrev {
		forgotten[k] = struct{}{}
	}
	for k := range h.forgottenPass {
		forgotten[k] = struct{}{}
	}
	// PROMOTE — both generations, or neither, in this same hold. A SECOND copy
	// of passReached becomes the baseline: handing the caller the map the
	// harvester keeps would let a caller's write land in the next evaluation's
	// baseline, and passReached itself stays live until the next BeginWalk.
	next := make(map[string]struct{}, len(reached))
	for k := range reached {
		next[k] = struct{}{}
	}
	h.prevReached = next
	h.forgottenPrev = h.forgottenPass
	if h.forgottenPrev == nil {
		h.forgottenPrev = map[string]struct{}{}
	}
	h.forgottenPass = map[string]struct{}{}
	return reached, prev, forgotten
}

// BeginRoot advances the current config-root index (#42 FIX-F seam, STAMP-ONLY).
// The phase-1 walk calls this before descending each root; roots resolve
// sequentially so the increment is deterministic — RootIndex 0 is the first
// (default-route/dashboard) subtree. Nil-safe (flag-off Phase 1 passes no
// harvester). No consumer here; FIX-F's readyz latch reads RootIndex.
func (h *navWidgetHarvester) BeginRoot() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.curRoot++
	h.mu.Unlock()
}

// navRootRef is a nav root's coordinate, as the walk entered it.
type navRootRef struct {
	GVR       schema.GroupVersionResource
	Namespace string
	Name      string
}

// noteRoot records a nav root the walk enters (walkRoot), once. Nil-safe.
func (h *navWidgetHarvester) noteRoot(gvr schema.GroupVersionResource, ns, name string) {
	if h == nil {
		return
	}
	r := navRootRef{GVR: gvr, Namespace: ns, Name: name}
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, have := range h.rootRefs {
		if have == r {
			return
		}
	}
	h.rootRefs = append(h.rootRefs, r)
}

// roots returns the nav roots the walk entered, in order. Nil-safe.
func (h *navWidgetHarvester) roots() []navRootRef {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]navRootRef(nil), h.rootRefs...)
}

// noteNavDeclared records, from a widget's RESOLVED output, whether it declares
// nav items (resolvedDeclaresNavItems). Called by the walk after each resolve;
// the latest resolve wins. Nil-safe.
func (h *navWidgetHarvester) noteNavDeclared(gvr schema.GroupVersionResource, ns, name string, resolved map[string]any) {
	if h == nil {
		return
	}
	declares := resolvedDeclaresNavItems(resolved)
	k := navWidgetCoordKey(gvr, ns, name)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.navDeclared == nil {
		h.navDeclared = map[string]bool{}
	}
	h.navDeclared[k] = declares
}

// navChildKey names a declared child as the walk reaches it: the resource and
// the coordinate its /call path carries.
type navChildKey struct {
	Resource  string
	Namespace string
	Name      string
}

// navWidgetEdgeKey is what a widget's declared edges are recorded under: its
// coordinate, or its harvest key when it is reached with extras (#1792): two
// values of one widget may declare different children.
func navWidgetEdgeKey(gvr schema.GroupVersionResource, ns, name string, pg prewarmPagination, extras map[string]any) string {
	if len(extras) == 0 {
		return navWidgetCoordKey(gvr, ns, name)
	}
	return navWidgetHarvestKey(gvr, ns, name, pg.PerPage, pg.Page, extras)
}

// noteEdge records that the widget at (gvr, ns, name), walked with pg and extras,
// declares child as a child. Called for every recursed child reached without
// extras (walk and deep-page drain), visited or not. Nil-safe. The edges of a
// widget reached with extras live and go with its entry.
func (h *navWidgetHarvester) noteEdge(gvr schema.GroupVersionResource, ns, name string, pg prewarmPagination, extras map[string]any, child navChildKey) {
	if h == nil {
		return
	}
	k := navWidgetEdgeKey(gvr, ns, name, pg, extras)
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, live := h.entries[k]; !live && len(extras) > 0 {
		return
	}
	if h.edges == nil {
		h.edges = map[string]map[navChildKey]struct{}{}
	}
	if h.edges[k] == nil {
		h.edges[k] = map[navChildKey]struct{}{}
	}
	h.edges[k][child] = struct{}{}
}

// harvestNavWidget records a navigation widget CR plus the GVR + the
// pagination it was reached under. Nil-safe: a nil harvester / nil widget
// is a no-op (flag-off Phase 1 passes no harvester).
//
// pg is the walk's one pagination for this widget (#966): the per-cohort
// seed resolves the widget with it and keys the cell with it.
//
// Dedupe is over (gvr, ns, name, pg) — the cell the seed populates. Two
// different roots reaching the same widget via the same pagination yield
// one Put (idempotent — the resolver output is per-cohort identical for
// a given pagination).
//
// owner (#1792) is the entry key of the walked widget whose descent reached an
// extras-bearing entry; every owner that reaches it is recorded, the first
// harvest or not. An entry without extras has no owner.
func (h *navWidgetHarvester) harvestNavWidget(w *unstructured.Unstructured, gvr schema.GroupVersionResource, pg prewarmPagination, extras map[string]any, owner walkOwner) {
	if h == nil || w == nil {
		return
	}
	key := navWidgetHarvestKey(gvr, w.GetNamespace(), w.GetName(), pg.PerPage, pg.Page, extras)
	h.mu.Lock()
	defer h.mu.Unlock()
	// ── 1.12.7 / #220 — RECORD THE REACH, ABOVE THE DEDUPE RETURN BELOW.
	// This is the last point EVERY reaching call passes through. Below the
	// first-write-wins return the only calls left are first-ever sightings of a
	// (widget, pagination tuple) — near zero in steady state — so a set
	// populated there would read "177 reached, then 0" on the second healthy
	// pass and the alarm would report a total collapse on a healthy cluster.
	// Observation-only: the dedupe, `entries` and the removal policy below are
	// untouched, and nothing that decides seeding reads this set.
	if h.passReached == nil {
		h.passReached = map[string]struct{}{}
	}
	h.passReached[navWidgetCoordKey(gvr, w.GetNamespace(), w.GetName())] = struct{}{}
	owned := !owner.none() && len(extras) > 0
	if len(extras) > 0 && (owner.none() || !h.ownerLiveLocked(owner)) {
		// No live owner lists this child: it has no place in the seed set. The
		// roots of the seed set are the entries without extras.
		return
	}
	if e, seen := h.entries[key]; seen {
		if owned {
			h.addOwnerLocked(key, e, owner)
		}
		// First-write-wins for the entry's STAMPS (NavOrder, RootIndex, the
		// pagination tuple): the walk's visited-set already prevents
		// re-traversal within a pass, and a second sighting across roots is the
		// same coordinate. There is nothing else to refresh: the entry holds no
		// copy of the CR (#859), so an edit of the widget needs no sighting.
		return
	}
	// #42 FIX-E — stamp the first-nav sequence number at first harvest. The
	// walk reaches widgets in nav order (roots in config.json order,
	// depth-first descent), so navSeq IS the frontend first-nav priority.
	seq := h.navSeq
	h.navSeq++
	// #42 FIX-F seam — stamp the config-root index (STAMP-ONLY, no consumer
	// here). curRoot is -1 only if a harvest somehow precedes the first
	// BeginRoot(); clamp to 0 (the first-nav segment) defensively.
	rootIdx := h.curRoot
	if rootIdx < 0 {
		rootIdx = 0
	}
	e := navWidgetEntry{
		GVR:        gvr,
		Namespace:  w.GetNamespace(),
		Name:       w.GetName(),
		Pagination: pg,
		Extras:     extras,
		NavOrder:   seq,
		RootIndex:  rootIdx,
	}
	if owned {
		h.addOwnerLocked(key, e, owner)
		return
	}
	h.entries[key] = e
}

// walkOwner is the identity of one walk of a seed entry: the entry's harvest key
// and the page of it that was walked. Compared field by field, never encoded in
// a string: an extras value may hold any characters. The zero value is "no
// owner" (a root, or a walk with no extras).
type walkOwner struct {
	base string
	page int
}

// none reports whether o is the absence of an owner.
func (o walkOwner) none() bool { return o.base == "" }

// ownerLiveLocked reports whether the entry an owner names is live. Called with
// h.mu held.
//
// The invariants of the owner sets: every owner on every entry names a live seed
// entry, and an extras entry reached through an owner exists only while it has
// one. A child reachable only from a dead owner (a drain job collected before a
// later walk pruned its parent variant, or a parent forgotten mid-walk) is not
// created and not kept.
func (h *navWidgetHarvester) ownerLiveLocked(owner walkOwner) bool {
	_, live := h.entries[owner.base]
	return live
}

// addOwnerLocked records owner on the entry e stored under key. Called with h.mu
// held, and only for a live owner.
func (h *navWidgetHarvester) addOwnerLocked(key string, e navWidgetEntry, owner walkOwner) {
	if e.Owners == nil {
		e.Owners = map[walkOwner]struct{}{}
	}
	e.Owners[owner] = struct{}{}
	if h.children == nil {
		h.children = map[string]map[string]struct{}{}
	}
	kids := h.children[owner.base]
	if kids == nil {
		kids = map[string]struct{}{}
		h.children[owner.base] = kids
	}
	kids[key] = struct{}{}
	h.owned.Store(true)
	h.entries[key] = e
}

// dropEntryLocked removes the entry under key and keeps the index and the owner
// sets whole: the entry leaves the child sets of its owners' bases, and the
// owners it was the base of leave the entries they owned. Called with h.mu held.
func (h *navWidgetHarvester) dropEntryLocked(key string) {
	e, ok := h.entries[key]
	if !ok {
		return
	}
	for o := range e.Owners {
		if kids := h.children[o.base]; kids != nil {
			delete(kids, key)
			if len(kids) == 0 {
				delete(h.children, o.base)
			}
		}
	}
	for c := range h.children[key] {
		ce, live := h.entries[c]
		if !live {
			continue
		}
		for o := range ce.Owners {
			if o.base == key {
				delete(ce.Owners, o)
			}
		}
	}
	delete(h.children, key)
	if len(e.Extras) > 0 {
		delete(h.edges, key)
	}
	delete(h.entries, key)
}

// sweepUnreachableLocked is the removal of every extras entry no root reaches.
// The owner edges are a graph (h.children): an owner's base entry points at each
// entry that lists it as an owner. The roots are the entries without extras. The
// sweep marks from the roots along the edges and removes every unmarked entry, so
// a removal (a prune, or forgetCoordinate) takes the whole subtree below it, on
// every page, and a cycle (A lists B and B lists A, or A lists itself) that no
// root reaches goes with it, which a count of owners cannot collect. It runs only
// after a removal: dropping an owner edge or an entry is the only thing that can
// leave an entry unreachable. Called with h.mu held.
func (h *navWidgetHarvester) sweepUnreachableLocked() {
	h.sweeps.Add(1)
	marked := make(map[string]struct{}, len(h.entries))
	queue := make([]string, 0, len(h.entries))
	for k, e := range h.entries {
		if len(e.Extras) == 0 {
			marked[k] = struct{}{}
			queue = append(queue, k)
		}
	}
	for len(queue) > 0 {
		k := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		for c := range h.children[k] {
			if _, ok := marked[c]; !ok {
				marked[c] = struct{}{}
				queue = append(queue, c)
			}
		}
	}
	var dead []string
	for k := range h.entries {
		if _, ok := marked[k]; !ok {
			dead = append(dead, k)
		}
	}
	for _, k := range dead {
		h.dropEntryLocked(k)
	}
}

// addOwner records owner as an owner of the extras-bearing entry stored under
// key, when there is one: a walk that reaches a child another walk already
// claimed still lists it.
func (h *navWidgetHarvester) addOwner(key string, owner walkOwner) {
	if h == nil || owner.none() {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if e, ok := h.entries[key]; ok && len(e.Extras) > 0 && h.ownerLiveLocked(owner) {
		h.addOwnerLocked(key, e, owner)
	}
}

// pruneExtrasChildren is the removal path of an extras-bearing seed entry
// (#1792). `owner` is the entry key of a walked widget whose descent just
// completed without degradation, and `listed` the harvest keys of every
// extras-bearing child that descent reached. An entry that has `owner` among its
// owners and is not in `listed` is no longer listed by it: the owner is dropped,
// and the sweep removes what no root reaches any more (sweepUnreachableLocked).
// A child listed by two owners stays while either lists it.
//
// A pass that has recorded no extras-bearing entry returns before taking the
// lock: a walk with no extras does no pruning work.
func (h *navWidgetHarvester) pruneExtrasChildren(owner walkOwner, listed map[string]struct{}) {
	if h == nil || owner.none() || !h.owned.Load() {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.pruneScans.Add(1)
	kids := h.children[owner.base]
	dropped := false
	for k := range kids {
		e := h.entries[k]
		if _, ok := e.Owners[owner]; !ok {
			continue
		}
		if _, ok := listed[k]; ok {
			continue
		}
		delete(e.Owners, owner)
		dropped = true
		still := false // another page of the same entry may still own it
		for o := range e.Owners {
			if o.base == owner.base {
				still = true
				break
			}
		}
		if !still {
			delete(kids, k)
		}
	}
	if len(kids) == 0 {
		delete(h.children, owner.base)
	}
	if dropped {
		h.sweepUnreachableLocked()
	}
}

// navWidgetHarvestKey is the canonical dedup key for harvested
// navigation widgets. The tuple matches the dispatcher's serve-time
// key shape for widgets (dispatchCacheLookupKey at helpers.go:174 takes
// the same fields).
//
// #1792: a widget reached with its ref's extras is one entry per distinct
// extras (each is a cell the seed warms); one reached with none keeps the key
// it always had.
func navWidgetHarvestKey(gvr schema.GroupVersionResource, ns, name string, perPage, page int, extras map[string]any) string {
	k := gvr.String() + "|" + ns + "|" + name + "|" + fmt.Sprintf("%d|%d", perPage, page)
	if fp := extrasFingerprint(extras); fp != "" {
		k += "|" + fp
	}
	return k
}

// forgetCoordinate drops every harvested entry for (gvr, ns, name), whatever
// pagination tuple it was harvested under. 1.12.7 F6b — the only removal path for a coordinate (pruneExtrasChildren, #1792, removes an extras-bearing entry the parent no longer lists)
// on this harvester, and it runs exclusively on an authoritative GONE verdict
// derived by the dep tracker from a servable informer's indexer
// (cache.RegisterGoneForgetHook). Returns the number of entries dropped, so
// the caller can log and count actual effect rather than hook invocations.
//
// WHY A SCAN AND NOT A KEYED DELETE. The dedup key carries the (perPage, page)
// tuple, so one widget can hold several entries and the verdict names none of
// them. The match is therefore on the entry's own coordinate — GVR plus the
// harvested CR's namespace/name — which is also immune to any future change in
// navWidgetHarvestKey's format. The map is bounded by the navigation widget
// set (tens), the scan runs once per gone verdict, and it holds the same mutex
// harvestNavWidget already takes per widget.
//
// REMOVE ON POSITIVE EVIDENCE, NEVER ON ABSENCE: nothing else in this type may
// delete, and a walk that fails to reach a widget must never drop it (the walk
// is lossy — that is why build-and-swap was rejected).
func (h *navWidgetHarvester) forgetCoordinate(gvr schema.GroupVersionResource, ns, name string) int {
	if h == nil || name == "" {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	dropped := 0
	// #1646 — the coordinate's declared edges and nav fact go with it: a widget
	// re-harvested after a forget must not inherit what the gone one declared.
	ck := navWidgetCoordKey(gvr, ns, name)
	delete(h.edges, ck)
	delete(h.navDeclared, ck)
	for k, e := range h.entries {
		if e.GVR != gvr || e.Namespace != ns || e.Name != name {
			continue
		}
		h.dropEntryLocked(k)
		dropped++
	}
	// #1792 — what the dropped entries owned goes with them, as after a prune.
	if dropped > 0 && h.owned.Load() {
		h.sweepUnreachableLocked()
	}
	// 1.12.7 observability — count the EFFECT, at the removal. One widget can
	// hold several entries (one per pagination tuple), so this may move by more
	// than one per gone coordinate; that is the number of replays stopped.
	if dropped > 0 {
		harvestForgottenNavTotal.Add(uint64(dropped))
		// 1.12.7 / #220 — and record the coordinate as an EXPLAINED
		// disappearance for the coverage alarm. A widget that legitimately
		// stopped existing must not read as a reachability collapse: the next
		// pass will not reach it, and this is the evidence that says why.
		// Recorded only when something was actually dropped — a verdict for a
		// coordinate this harvester never held explains nothing.
		if h.forgottenPass == nil {
			h.forgottenPass = map[string]struct{}{}
		}
		h.forgottenPass[navWidgetCoordKey(gvr, ns, name)] = struct{}{}
	}
	return dropped
}

// snapshot returns a stable list of harvested widget entries.
func (h *navWidgetHarvester) snapshot() []navWidgetEntry {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]navWidgetEntry, 0, len(h.entries))
	for key, e := range h.entries {
		e.owner = h
		e.Owners = nil // internal bookkeeping, not part of a snapshot
		e.key = key
		for c := range h.children[key] {
			e.ExtrasChildren = append(e.ExtrasChildren, c)
		}
		// #1646 — nav facts are keyed by coordinate only; the harvested copy is gone (#859).
		k := navWidgetCoordKey(e.GVR, e.Namespace, e.Name)
		e.DeclaresNav, e.NavKnown = h.navDeclared[k]
		for c := range h.edges[navWidgetEdgeKey(e.GVR, e.Namespace, e.Name, e.Pagination, e.Extras)] {
			e.Children = append(e.Children, c)
		}
		sort.Slice(e.Children, func(i, j int) bool {
			a, b := e.Children[i], e.Children[j]
			if a.Resource != b.Resource {
				return a.Resource < b.Resource
			}
			if a.Namespace != b.Namespace {
				return a.Namespace < b.Namespace
			}
			return a.Name < b.Name
		})
		out = append(out, e)
	}
	return out
}

// seedTarget is the dispatcher-package equivalent of cache.PrewarmTarget,
// shaped for the seed loop's per-target dispatch. Carries a representative
// SubjectIdentity (Username + Groups, k8s-shape) so the cohort ctx setup
// flow (withCohortSeedContext) can lift it into xcontext.WithUserInfo
// byte-equivalently to the pre-ship cache.Cohort path.
//
// Ship 0.30.242 H.c-layered Phase 2b replacement for the deleted
// cache.Cohort type. Identical surface (Username + Groups); production
// callers in this file consume only those two fields. The BindingUID
// dimension is carried but not used by the seed loop directly — it
// flows through the cell key at populate time via dispatchCacheLookupKey
// (helpers.go) per Path B.
type seedTarget struct {
	BindingUID string
	Username   string
	Groups     []string
	// CollapsedBindings — #42 FIX-D: the dedup's collapsed-binding count for
	// this representative identity (≥1), carried from cache.PrewarmTarget. Used
	// ONLY to rank identities for the identity-rank-major seed order; NOT part
	// of the seed dispatch or the cell key.
	CollapsedBindings int
	// Learned — #262: a LEARNED identity class (carried from
	// cache.PrewarmTarget.Learned). Seeded in its own capacity-bounded phase,
	// and its identity reaches logs only as cache.LearnedClassLabel.
	Learned bool
	// Population — #841: known requesters deriving this target's key (carried
	// from cache.PrewarmTarget.Population). The seed order's primary key.
	Population int
}

// withCohortSeedContext builds the per-cohort seed context. Mirrors
// withContentPrewarmSAContext (phase1_content_prewarm.go) for the SA
// transport seam (WithUserConfig / WithInternalEndpoint /
// WithInternalRESTConfig) but installs the COHORT's identity via
// xcontext.WithUserInfo instead of the SA's canonical username. Same
// inner-call iterator-serial marker (WithPrewarmIterSerial) so the
// seed pass shares the F2 content-warm's OOM profile.
//
// NOT marked WithApistagePrewarm — the apistage content L1 was already
// populated in Step 7.5; here we are populating the TOP-LEVEL
// per-user L1 (restactions + widgets dispatcher classes).
func withCohortSeedContext(ctx context.Context, cohort seedTarget,
	saEP endpoints.Endpoint, saRC *rest.Config) context.Context {

	// #262 privacy — a learned class is a real username + its full group set.
	// Its seed resolves under that identity, and the resolve path logs its
	// requester through the ctx logger, so the ctx logger redacts the class's
	// tokens. Base cohorts keep slog.Default() (unchanged).
	learned := isLearnedSeedTarget(cohort)
	seedLogger := slog.Default()
	if learned {
		seedLogger = learnedRedactingLogger(seedLogger, cohort.Username, cohort.Groups)
	}
	opts := []xcontext.WithContextFunc{
		xcontext.WithUserConfig(saEP),
		xcontext.WithLogger(seedLogger),
		// #1644 — the cohort's identity is the credential's OWN identity, exactly
		// what a request's UserInfo carries (seedUserInfo): it is what the widget
		// folds into its key and renders into its template. system:authenticated
		// is NOT in it; the apiserver adds it only when RBAC is evaluated, and so
		// does the evaluator (rbac.EvaluationGroups), for a group representative
		// below (#424).
	}
	rctx := xcontext.BuildContext(ctx, opts...)
	// #1644 / #424 — the cohort's identity is the credential's own (what the
	// widget folds and renders); a group representative's RBAC evaluation gets
	// system:authenticated at the evaluator. rbac.WithBackgroundIdentity is the one
	// constructor the refresher and the repick use too.
	rctx = rbac.WithBackgroundIdentity(rctx, cohort.Username, cohort.Groups)
	// #841 — the seed class the primitives stamp on the cells they insert
	// (cache.ResolvedEntry.SeedOrigin; counts only, never identity).
	// cohort.Learned, not the privacy predicate: a base representative whose
	// username was once learned is still a base target.
	if learned {
		rctx = withLearnedSeedMark(rctx)
	}
	origin := cache.SeedOriginBase
	if cohort.Learned {
		origin = cache.SeedOriginLearned
	}
	rctx = cache.WithSeedOrigin(rctx, origin)
	rctx = cache.WithInternalEndpoint(rctx, &saEP)
	rctx = cache.WithInternalRESTConfig(rctx, saRC)
	// #130 F3b Fix 2 — attach the shared watcher so the cohort seed's inner LIST
	// calls (dispatchViaInternalRESTConfig, resolve.go) serve a servable GVR's
	// LIST from the synced informer indexer instead of a live ~20s/60K paged
	// apiserver LIST. BYTE-IDENTICAL to the discovery walk's withPhase1SAContext
	// (phase1_walk.go:1029) and the F2 content-prewarm attach: without it the
	// internal-dispatch informer-serve branch (internal_dispatch.go, `ServeWatcher
	// FromContext(ctx); haveRW`) is never entered, so every whale-widget cohort
	// seed pays the live LIST — the ~20s/target cost that blew the seed budget on
	// 1.7.7. This is what makes the whale LISTs cheap so the NavOrder pass fits
	// budget. PREWARM-SCOPED (only this SA cohort context carries it; per-user
	// /call never does). nil-safe (cache.Global() may be nil under
	// CACHE_ENABLED=false → WithServeWatcher returns ctx unchanged → live LIST as
	// today).
	rctx = cache.WithServeWatcher(rctx, cache.Global())
	// #425 — the cohort identity is a REAL narrowing subject, so this ctx is NOT
	// rbac.ServesUnnarrowed (the ServeWatcher above exempts only snowplow's own SA
	// identity). Stamp BackgroundResolve so rbac.MustRegateSADial also re-gates the
	// seed's SA-credentialed dials at objects.getFromAPIServer and branch E, not
	// only branch C. Behaviour-neutral in production: the only caller
	// (rePrewarmBootScoped → seedScopeYielding) already passes a ctx carrying it.
	//
	// #563 — the origin form NAMES this driver: a resourceRef denial on the
	// seed's walk is counted as the SEED's instead of being merged with the
	// refresher's. Two layerings make that work and both are deliberate: it wins
	// over the WithPrewarmPath this seed ALSO stamps (:1606) by RefDenialOrigin's
	// ordering, and it wins over the prewarm-engine-boot origin on the inherited
	// caller ctx because the INNERMOST driver is the one doing the work.
	// WithBackgroundResolve is still what is set underneath, so the #425 re-gate
	// argument above is untouched.
	rctx = cache.WithBackgroundResolveOrigin(rctx, cache.BackgroundOriginCohortSeed)
	rctx = cache.WithPrewarmIterSerial(rctx)
	// #42 Option-2 — OVERRIDE the inherited discovery-walk scope with the SEED
	// scope. rePrewarmBootScoped passes seedScopeYielding the SAME walk-scoped
	// rctx (withPhase1SAContext stamped ScopeBootPrewarmWalk), and BuildContext
	// above layers values without stripping it — so without this the seed cohort
	// ctx would carry ScopeBootPrewarmWalk and apiref.shouldServeRAFullList would
	// WRONGLY exclude the seed's seedRAFullListForWidget 4a serve (the resolve
	// that EXISTS to pin the per-cohort full-list cell — the whole point of the
	// seed). WithFallthroughScope is a plain WithValue, so this last stamp on the
	// chain wins over the inherited walk scope. The seed scope is NOT
	// ScopeBootPrewarmWalk, so the gate lets its paginated 4a serve through; the
	// discovery walk (which never enters withCohortSeedContext) keeps the walk
	// scope and stays excluded. Inert under cache-off (WithFallthroughScope
	// returns ctx unchanged when Disabled(); the seed never runs cache-off).
	rctx = cache.WithFallthroughScope(rctx, cache.ScopeBootPrewarmSeed)
	return rctx
}

// seedOneRestaction resolves ONE RESTAction under the cohort ctx and
// Puts the resolved JSON into the per-user restactions L1 under the
// dispatcher's canonical key. STRUCTURALLY MATCHES the per-request
// dispatch at restactions.go:117-230 (architect's
// feedback_claim_vs_code_identity_at_diff_review):
//
//   - dispatchCacheLookupKey("restactions", group, version, resource,
//     ns, name, -1, -1, nil) — identical args (PerPage:-1, Page:-1,
//     extras:nil match the dispatcher's first /call by a cohort that
//     supplies no per-call pagination/extras; HG-PIP.3 byte-identity
//     gate verifies SHA-256 between seed Put and serve hit).
//   - cache.WithL1KeyContext(ctx, key) before Resolve so the inner-call
//     dep tracker records edges against the L1 key.
//   - restactions.Resolve same entrypoint at restactions.go:183-189.
//   - encodeResolvedJSON + cacheHandle.Put + ensureWatcherInformerForGVR
//   - cache.Deps().Record — same Put shape as restactions.go:212-230.
//
// seedSkipDecision is the SHARED per-mode seed-skip predicate for both seed
// primitives (single derivation site — F4-C2a / keepwarm c2 §4.2). It consumes
// the EXACT `key` the Put will use (passed by the caller, itself the single
// dispatchCacheLookupKey derivation) so skip-key correctness cannot drift from
// Put-key correctness. Returns true iff the target should be skipped (resolve +
// Put elided, target counted processed); the caller returns nil in that case.
//
// The mode selects BOTH the skip predicate and the counter:
//
//   - seedModeBoot: bare liveness (F.4 boot fresh-skip). A live cell under the
//     production key is already warm → skip; bumps pipSeedFreshSkipTotal. This
//     makes a deadline-cut boot chunk's continuation re-pay only the cold
//     remainder.
//   - seedModeKeepwarm: age-skip (c2 §4.2). A live cell YOUNGER than
//     keepwarmAgeSkipThreshold() (= TTL−sweepInterval = TTL/4) is skipped
//     (bumps keepwarmAgeSkipTotal); a live-but-OLD cell (age ≥ threshold) is NOT
//     skipped → the caller re-resolves + re-Puts it with a fresh CreatedAt. A
//     bare-liveness predicate here would make the sweep a no-op (it would skip
//     the very cells it exists to refresh — the F4-C3 keepwarm boundary); the
//     age term is what makes the sweep re-Put quiet-but-still-live cells before
//     they lazy-expire while dedup'ing churny/fresh cells (recovering F.4's
//     cost-proportional chunk resume for keepwarm with zero cycle-tracking
//     state).
//   - seedModeGVRDiscovered: NEVER skip. gvr-discovered must RE-RESOLVE
//     already-warm cells so the dep edge against the newly-registered GVR is
//     recorded (the S4 fix; F4-C3 boundary).
//   - seedModeRBACShift (#258): bare liveness on the NEW-sub-gen key — a live
//     cell there was minted after the rotation, so a re-armed run skips it.
//
// The store's Get is itself the freshness/liveness oracle — it returns
// (entry, true) iff the entry exists AND is non-expired per the exact
// effectiveTTL logic the serve path uses (resolved.go Get, strict `>` expiry).
// For the age-skip, the entry's CreatedAt (Put-time-stamped, resolved.go Put)
// is read directly off the returned live entry — no cache-side accessor needed.
func seedSkipDecision(ctx context.Context, mode seedScopeMode, handle cacheHandle, key, class, target string) bool {
	// #132 F4b Lever A / #643 PR-B — BEFORE the per-mode switch, for EVERY mode:
	// a key whose earlier resolve touched an external endpoint is never Put
	// (#102 decline, I-2), so re-resolving it in any seed pass warms nothing and
	// only re-dials the endpoint. The set is engine-wide (installed by
	// processScope on every scope kind), keyed by the full dispatchCacheLookupKey
	// (cohort identity, C-F4B-2), and absent on /call and the refresher (I-6). A
	// mark whose facts changed is retired inside the consult and the cell is
	// resolved (declined_external_mark.go). Not consulted on the I-3/I-4 paths in
	// any way that skips a cacheable cell: only marked (uncacheable) keys skip.
	if declinedExternalSkipFn(ctx, key, class, target) {
		if mode == seedModeBoot {
			pipSeedFreshSkipTotal.Add(1) // back-compat: boot counted this skip here before #643
		}
		bumpPrewarmSkipDeclinedExternal(ctx)
		// #105 seeded-set: a declined-external key is intentionally cold (no Put)
		// — not seeded progress and not a failing target, so it is in neither set.
		slog.Default().Debug("phase1.seed.skip.declined_external",
			slog.String("subsystem", "cache"),
			slog.String("mode", mode.String()),
			slog.String("class", class),
			slog.String("target", target),
			slog.String("effect", "this (unit,cohort) key was resolved-and-declined for an external touch "+
				"by an earlier seed pass; re-resolving it makes no Put and only re-dials the endpoint"),
		)
		return true
	}
	switch mode {
	case seedModeBoot:
		// #376 — GetNoTouch: this seedModeBoot liveness read (after the Lever-A
		// declined-external short-circuit) is a boot-scope internal read, not a
		// customer serve, so it must NOT stamp lastRead/hitTotal (else the boot
		// sweep fakes #315/#316 warmth and inflates the hit ratio). Sibling of the
		// keepwarm :813 read. The evict is kept (GetNoTouch does): a past-TTL/maxAge
		// seed cell still evicts → live=false → re-resolve+re-Put fresh.
		entry, live := handle.GetNoTouch(key)
		if !live || entry == nil {
			return false
		}
		pipSeedFreshSkipTotal.Add(1)
		// #105 seeded-set: a fresh-skip means "this (target,cohort) cell IS warm this
		// boot" (a live cell under the production key). It belongs in the seeded SET
		// even though it did no Put this pass — the union "Put ∪ fresh-skip" = "warm
		// targets reached this boot" is the set whose GROWTH is the forward-progress
		// signal (design §5.0/§As-built). Marking here is what makes a stable
		// re-walk (every healthy cohort fresh-skipped) read as "no growth" without
		// false-negativing on the TTL re-Put oscillation a count would suffer.
		cache.BootSeededSetFromContext(ctx).Mark(key)
		slog.Default().Debug("phase1.seed.fresh_skip",
			slog.String("subsystem", "cache"),
			slog.String("class", class),
			slog.String("target", target),
			slog.String("effect", "boot-scope fresh-skip: live L1 cell under the production key; "+
				"resolve+Put skipped, target counted as processed (F.4 cost-proportional resume)"),
		)
		return true
	case seedModeKeepwarm:
		// #376 — GetNoTouch: the keepwarm sweep's age-skip read must NOT stamp
		// lastRead/hitTotal (it is not a customer serve), else every sweep fakes
		// #315/#316 warmth and inflates the hit ratio. It MUST keep the TTL/maxAge
		// evict (GetNoTouch does): a >maxAge cell read here evicts → live=false →
		// the sweep re-resolves+re-Puts with a FRESH BornAt (pop-A self-heal, the
		// only 24h bound on a warm cell the reaper never cold-evicts). GetNoTouch
		// returns the entry (for the CreatedAt age-skip) without the stamp.
		entry, live := handle.GetNoTouch(key)
		if !live || entry == nil {
			return false
		}
		// Age-skip: skip iff the live cell is YOUNGER than the threshold. A cell
		// at or beyond the threshold is re-resolved (return false). Strict `<`
		// mirrors the store's strict `>` expiry so a cell AT the threshold is
		// re-resolved, never left to race the expiry edge.
		// #930 — the age on the STORE clock, the one that stamped CreatedAt.
		age := handle.Now().Sub(entry.CreatedAt)
		// #1724 — a TRACKED cell (cache.EntryTracked) has no TTL to outlive, and
		// change tracking keeps its body fresh, so a live one is skipped at any
		// age: the sweep re-resolves only an ABSENT cell (evicted, never seeded)
		// and an UNTRACKED cell, which still must be re-Put before its TTL. The
		// skip is counted with the age skips (the cohort accounting reads one
		// counter).
		if age < keepwarmAgeSkipThreshold() || cache.EntryTracked(key, entry) {
			keepwarmAgeSkipTotal.Add(1)
			slog.Default().Debug("phase1.seed.keepwarm_age_skip",
				slog.String("subsystem", "cache"),
				slog.String("class", class),
				slog.String("target", target),
				slog.Int64("age_ms", age.Milliseconds()),
				slog.Int64("threshold_ms", keepwarmAgeSkipThreshold().Milliseconds()),
				slog.String("effect", "keepwarm age-skip: live cell younger than TTL/4; resolve+Put "+
					"skipped (cell survives to next sweep at age<TTL; refresher/customer-Put dedup)"),
			)
			return true
		}
		return false
	case seedModeRBACShift:
		// #258 — bare LIVENESS skip on the NEW-sub-gen key (never an age-skip). The
		// key embeds the rotated subject's bumped sub-gen counter, a value no cell
		// existed under before the flush, so a LIVE cell under it was necessarily
		// resolved after the rotation's publish (a customer fill, or an earlier run
		// of this scope) and is already the warm cell #258 exists to mint. Skipping
		// it is the dedup that keeps the reseed's work 1:1 with distinct rotated
		// keys: a re-armed run (ctx cut at the per-scope budget, or a coalesced
		// follow-up after a second flush) pays one GetNoTouch for every target an
		// earlier run already minted, instead of re-resolving it — so a cut run
		// makes monotone progress instead of restarting its prefix every budget.
		// #376 — GetNoTouch: an internal read, no warmth stamp, no hit/miss count.
		entry, live := handle.GetNoTouch(key)
		if !live || entry == nil {
			return false
		}
		slog.Default().Debug("phase1.seed.rbac_shift_live_skip",
			slog.String("subsystem", "cache"),
			slog.String("class", class),
			slog.String("target", target),
			slog.String("effect", "#258 the rotated subject's new-sub-gen key is already live (minted after "+
				"the rotation); resolve+Put skipped"),
		)
		return true
	default: // seedModeGVRDiscovered
		// F4-C3: every cacheable cell is re-resolved after the newest discovered
		// GVR is registered. #643 PR-C — the ONLY skip here is the resume: a unit
		// an earlier attempt of this scope re-Put in THIS discovery epoch, whose
		// cell is still exactly that Put and whose inputs have not moved since
		// (prewarm_pass_resume.go). Its edges to every GVR up to now are already
		// recorded, so the skip cannot drop one.
		if passDoneSkip(ctx, handle, key) {
			bumpPrewarmSkipResumeDone(ctx)
			slog.Default().Debug("phase1.seed.resume_skip",
				slog.String("subsystem", "cache"),
				slog.String("class", class),
				slog.String("target", target),
				slog.String("effect", "#643 resume: re-Put by an earlier attempt of this gvr-discovered scope in "+
					"the current discovery epoch; the cell is unchanged and clean — not redone"),
			)
			return true
		}
		return false
	}
}

// hasTemplatedEndpointRef is #113's predicate as the RESTAction seed asks it:
// the one #1477 predicate (restactionNeedsRequestExtras) with NO carried extras,
// because the seed resolves the RESTAction with none. It reports whether an
// api-step carries a TEMPLATED endpointRef.name (${...}-shaped,
// jqutil.MaybeQuery) that reads a request extra (a dict key the resolver does
// not write itself: a stage's output, an errorKey, the pagination block), or
// whose reads cannot be determined. The resolver evaluates such a template
// against REQUEST extras to select the dispatch endpoint (#113 hub-spoke). Such
// a RESTAction cannot be seeded (the boot seed has no request extras → the
// endpoint resolve misses → a truncated body would be Put under the no-extras
// key without either GTTL-1 sink bumping, the §4 poisoning nuance). Each
// api-step and its *Reference EndpointRef is nil-guarded (API is a *API,
// EndpointRef a *templates.Reference; either may be nil).
func hasTemplatedEndpointRef(cr *templatesv1.RESTAction) bool {
	return restactionNeedsRequestExtras(cr, nil)
}

// hasTemplatedEndpointRefFn is the #113 seed-skip PREDICATE seam. Production
// wires it to the real hasTemplatedEndpointRef; the ONLY reassigner is the
// _test.go falsifier, which transiently NEUTERS it to always-false to prove the
// RED (an impl that fails to skip a templated-endpointRef RA reaches the Put and
// poisons the no-extras cell with a truncated body — the #113 §4 defect). A
// package var (not a parameter) so seedOneRestaction's signature is untouched;
// production never reassigns it. Idiom-match: resolveOnceFn.
var hasTemplatedEndpointRefFn = hasTemplatedEndpointRef

// seedObjectsGetFn is the RESTAction-fetch seam for seedOneRestaction.
// Production wires it to the real objects.Get; the ONLY reassigner is the
// _test.go falsifier, which injects a fetched RESTAction unstructured (a
// templated- vs static-endpointRef shape) to drive the #113 seed-skip
// hermetically — without a cluster. A package var (not a parameter) so
// seedOneRestaction's signature is untouched; production never reassigns it.
// Idiom-match: resolveOnceFn / paginationFetchPageFn.
var seedObjectsGetFn = objects.Get

// seedRestactionResolveAndPutFn is the RESOLVE+encode+GTTL-gate+Put TAIL of
// seedOneRestaction — everything AFTER the #113 templated-endpointRef skip.
// Extracting it as a seam lets a test observe whether the seed reached the Put
// (static RA) or short-circuited before it (templated RA → NO Put) without a
// live resolver/encoder. Production wires it to the real tail
// (seedRestactionResolveAndPutProd); only the _test.go falsifier reassigns it.
var seedRestactionResolveAndPutFn = seedRestactionResolveAndPutProd

func seedOneRestaction(ctx context.Context, ref templatesv1.ObjectReference, authnNS string, mode seedScopeMode) error {
	// #1233 — the key is minted and the resolve runs only on a complete RBAC
	// snapshot: the store admits no write of a resolve that began before it, so a
	// unit run earlier would be refused and leave its cell cold.
	if err := cache.WaitRBACSnapshotComplete(ctx); err != nil {
		return fmt.Errorf("seed RESTAction %s/%s: waiting for a complete RBAC snapshot: %w", ref.Namespace, ref.Name, err)
	}
	// #643 PR-C — the discovery epoch at this unit's RESOLVE START (before any
	// read), carried to its terminal Put (no resume set on ctx → no-op).
	ctx = withResolveStartEpoch(ctx)
	// #375 C1 — CR self-dep epoch, taken BEFORE the RESTAction read (same as the
	// customer handler, restactions.go). The CR is read here on the outer ctx, before
	// the L1 key is known, and its self-dep is Recorded only AFTER the terminal Put,
	// so WithL1KeyContext's own startSeq would come too late: an edit of the RA in
	// [read, PutIfGen] would be invisible for keepwarm / gvr-discovered. resCtx below
	// is built from this epoch with the RA's own coordinate pre-declared.
	selfEpoch := cache.DepGenEpochNow()
	// #1483 — THE UNIT'S `get` IS DECIDED BEFORE THE FETCH, as the widget leg
	// decides it: the key's first-match `get` evaluation (dispatchCacheLookupKey)
	// reads only the identity and the RESTAction's coordinates, which the ref
	// carries (the fetch is a GET by name in that namespace). An identity that
	// may not `get` the RESTAction derives an empty BindingUID and is skipped
	// here, with no apiserver read; before #1483 the CR was fetched as the
	// ServiceAccount and then re-gated and discarded, on every keepwarm and
	// gvr-discovered pass (~1,960 GETs and WARNs a day on krateo-057). A ref
	// whose apiVersion does not parse keeps the old order: the fetch refuses it.
	refGV, refGVErr := schema.ParseGroupVersion(ref.APIVersion)
	if refGVErr != nil {
		got := seedObjectsGetFn(ctx, ref)
		if got.Err != nil {
			return fmt.Errorf("fetch RESTAction %s/%s: %w", ref.Namespace, ref.Name, statusErrFromResult(got))
		}
		return fmt.Errorf("fetch RESTAction %s/%s: apiVersion %q: %w", ref.Namespace, ref.Name, ref.APIVersion, refGVErr)
	}
	// Compute the per-user dispatcher key — IDENTICAL shape to
	// restactions.go:117. ctx already carries the cohort's UserInfo, so
	// dispatchCacheLookupKey reads it and hashes Username + Groups into
	// the key.
	key, handle, inputs := dispatchCacheLookupKey(ctx, "restactions",
		refGV.Group, refGV.Version, ref.Resource,
		ref.Namespace, ref.Name,
		-1, -1, nil)
	// Ship 0.30.188 — diagnostic slog: emit the seed-side cache key +
	// its components so it can be diff'd against the dispatcher_get and
	// per_user_fallback_put log lines at widgets.go / restactions.go.
	emitDispatchCacheKeyDiag(seedDiagLogger(ctx), "seed", ctx,
		key, inputs, "restactions",
		refGV.Group, refGV.Version, ref.Resource,
		ref.Namespace, ref.Name,
		-1, -1, nil)
	if handle == nil || key == "" {
		// L1 disabled OR no identity on ctx — defensive skip. PIP's
		// cohort ctx ALWAYS installs WithUserInfo, so an empty key here
		// is a configuration bug (PREWARM_PIP_ENABLED on while
		// CACHE_ENABLED off); log + skip.
		return nil
	}
	// #42 FIX-C (A4 security finding, populate side): the cohort's identity
	// re-derived a first-match BindingUID of "" — EvaluateRBAC denied or
	// errored at lookup and fail-closed (helpers.go). Every "" identity folds
	// the SAME shared empty-identity cell, resolved under a cohort (e.g.
	// system:kube-controller-manager) whose serve-time narrowing can be broad;
	// any real request that also derives "" would HIT it. Do NOT Put that cell
	// from the seed — skip with one log line (non-empty identities still
	// seeded). The serve-side treatment of a re-derived "" as a MISS is the
	// separate task #95 gate.
	if inputs != nil && inputs.BindingUID == "" {
		slog.Default().Info("phase1.seed.skip.empty_binding",
			slog.String("subsystem", "cache"),
			slog.String("class", "restactions"),
			slog.String("restaction", ref.Namespace+"/"+ref.Name),
			slog.String("effect", "cohort re-derived first-match BindingUID=\"\" (RBAC deny/err fail-closed); "+
				"skipping the shared empty-identity cell Put (A4 populate-side guard)"),
		)
		return nil
	}
	got := seedObjectsGetFn(ctx, ref)
	if got.Err != nil {
		// #158 (design §1.3): preserve the typed status error so the call
		// site's classifySeedErr sees 403 (RBAC deny) vs 5xx (operational)
		// instead of an opaque string. statusErrFromResponse lifts the
		// plumbing *response.Status back into an *apierrors.StatusError
		// carrying Code+Reason. Wrapped with %w so the RESTAction identity
		// is visible in logs while errors.As/Is still thread through to the
		// embedded StatusError.
		return fmt.Errorf("fetch RESTAction %s/%s: %w", ref.Namespace, ref.Name, statusErrFromResult(got))
	}
	if got.Unstructured == nil {
		return fmt.Errorf("fetch RESTAction %s/%s: nil object", ref.Namespace, ref.Name)
	}

	// Per-mode seed skip (F.4 boot fresh-skip + keepwarm c2 age-skip, single
	// derivation site). seedSkipDecision consults `key` — the SAME key derived
	// above that the Put below uses — via the store's OWN TTL-expiry Get, so
	// skip-key correctness cannot drift from Put-key correctness (F4-C2a,
	// feedback_consultation_mutation_is_not_key_correctness). Placed BEFORE
	// enterSeedUnit so a skipped target never consumes the #46 memory admission.
	// The mode selects the predicate: boot = bare liveness (F.4), keepwarm =
	// age-skip (c2 §4.2), gvr-discovered = never skip (F4-C3 boundary).
	if seedSkipDecision(ctx, mode, handle, key, "restactions", ref.Namespace+"/"+ref.Name) {
		return nil
	}
	// #394 — capture the terminal-Put guard at seed ENTRY: after the skip
	// decision (its Get may lazily evict an expired cell, which must not count
	// as a removal DURING this seed) and before the admission + resolve. Post-
	// readyz modes get CaptureGen → PutIfGen; boot stays a plain Put (#323).
	// Carried to the tail on resCtx below (seam signature unchanged). #258: the
	// same guard also carries the reseed mode's write (rbacShift → PutIfGen
	// INSERT); it governs ONLY this unit's final restactions-cell Put, never the
	// nested apistage/RA Puts of the resolve.
	terminalGuard := seedTerminalGuardFor(mode, handle, key)

	// #46 / fold 2026-07-03: bound this seed unit's footprint via the ADAPTIVE
	// seed-unit gate (enterSeedUnit — serialize against live GOMEMLIMIT
	// headroom + per-unit calibration + AssertSeedUnitFootprint), AFTER the
	// identity short-circuit so the customer /call path is untouched.
	// seedOneRestaction is the engine seed's shared primitive. Transparent when
	// GOMEMLIMIT is unset (unlimited headroom).
	// #1646 — a build of this exact key already in flight is waited for BEFORE
	// the admission (a seed never holds the memory gate while it waits); if it
	// left a live cell there is nothing to resolve.
	if seedAwaitInFlightBuild(ctx, mode, handle, key, "restactions", ref.Namespace+"/"+ref.Name) {
		return nil
	}
	seedRelease, seedErr := enterSeedUnit(ctx, "restaction/"+ref.Namespace+"/"+ref.Name)
	if seedErr != nil {
		return seedErr // ctx cancelled while blocked on the bound
	}
	defer seedRelease()
	// #1718 — the skip decision is asked again past the gate: a unit can park
	// here behind other units, and the world moves meanwhile (a customer /call
	// took the key over and built it, or another class stored the shared cell).
	// The mode's own rule, asked once more; a unit that did not park is
	// unaffected.
	if seedSkipDecision(ctx, mode, handle, key, "restactions", ref.Namespace+"/"+ref.Name) {
		return nil
	}
	// #1646 — registered only now, past the admission: an in-flight build is
	// one that is resolving, never one parked on the gate.
	endBuild, skipBuild := beginSeedBuild(key)
	if skipBuild {
		return nil // #1718: a customer /call took this key over while the seed was parked
	}
	defer endBuild()

	scheme := k8sruntime.NewScheme()
	if err := apis.AddToScheme(scheme); err != nil {
		return fmt.Errorf("add apis to scheme: %w", err)
	}
	var cr templatesv1.RESTAction
	if err := k8sruntime.DefaultUnstructuredConverter.FromUnstructured(
		got.Unstructured.Object, &cr); err != nil {
		return fmt.Errorf("unstructured -> RESTAction %s/%s: %w", ref.Namespace, ref.Name, err)
	}

	// #113 seed-skip — a RESTAction with a TEMPLATED api-step endpointRef.name
	// (a jq template that selects the dispatch endpoint from REQUEST extras, e.g.
	// hub-spoke) cannot be meaningfully seeded: the boot seed carries NO request
	// extras, so evalJQ(ref.Name, dict) yields an empty/error name → the endpoint
	// resolve MISSES → the stage TRUNCATES. Crucially that miss bumps NEITHER the
	// stageErrSink NOR the extTouchedSink (the external bump is downstream of a
	// SUCCESSFUL endpoint resolve), so declineSeedPutOnError would NOT decline —
	// the seed would Put a TRUNCATED/degraded body under the no-extras key, which
	// then serves cold on the first real /call until TTL (the §4 poisoning
	// nuance). Skip is provably NON-LOSSY: a templated-endpointRef RA dials a
	// spoke apiserver (external) → the spoke read-back is external-touch-declined
	// (§3.2) → never cached anyway, so the seed was never going to warm a servable
	// cell for it. Greppable skip line mirrors the Class-5 refHasUnresolvedTemplateToken
	// idiom. Every api-step EndpointRef is nil-guarded (*Reference, may be nil).
	if hasTemplatedEndpointRefFn(&cr) {
		bumpBackgroundResolveSkip(bgSkipSiteRestactionSeed, bgSkipReasonNeedsRequestExtras) // #1477
		slog.Default().Info("phase1.seed.skip.templated_endpointref",
			slog.String("subsystem", "cache"),
			slog.String("restaction", ref.Namespace+"/"+ref.Name),
			slog.String("effect", "RESTAction has a templated api-step endpointRef.name (request-extras-driven "+
				"endpoint selection, e.g. hub-spoke); the boot seed has no request extras to resolve it → skipping "+
				"to avoid Putting a truncated body under the no-extras key (#113 §4). Spoke reads are external → "+
				"never cached; skip is non-lossy."),
		)
		return nil
	}

	// #561 — the restactions SEED leg. Until #561 this was a SKIP-BEFORE-RESOLVE:
	// a UAF-declaring RA's cell was declined for every identity, so resolving it
	// per cohort at boot bought nothing. That is no longer true. The restactions
	// class is identity-BOUND, the key folds the requester's full binding set
	// (#423), and two cohort members served different narrowings necessarily hold
	// different binding sets — so each gets their own cell and the seed's warm cell
	// is correct for exactly the members who share it (uaf_shortttl.go has the
	// argument; TestKey423_SeedRepresentativeParity pins that the representative's
	// binding set is a real group-only member's).
	//
	// So the seed now RESOLVES AND WARMS these cells. That is the point of #561:
	// they are precisely the composition-data cells measured cold at p95 1,814ms
	// against 166ms warm, and skipping them at boot is what made every data grid a
	// cold navigation.
	//
	// WHAT SURVIVES is the stamp. HasUAF records that this cell holds per-requester
	// narrowed rows (it drives the cached-UAF acceptance counter and the
	// identity-free decline; since #1651 it selects no TTL). The cell lives the
	// standard store lifetime: an RBAC change rotates the key, a listed-object
	// change dirties the cell.
	if inputs != nil {
		inputs.HasUAF = restactionHasUAFStage(&cr)
	}

	// Ship 0.30.192 — pure-additive per-stage timing sink for cost
	// attribution. The 0.30.179 cluster-list-deny / per-NS iterator
	// fallback at iter_serial=1 is the architect's TRACED hypothesis
	// for the 46s/restaction wall-clock on the four 0.30.189-sentinel
	// cohorts — but the "5K namespaces × ~10ms" projection was
	// invalidated by the cluster reality (62 ns actual). This sink lets
	// the resolver record per-stage ElapsedMs + ClusterListUsed +
	// ClusterListDenyGate + IteratorCalls + IteratorElapsedMs so the
	// failing cohort's 46s can be attributed to a real code path.
	//
	// SINK ISOLATION (feedback_shared_vs_copy_is_a_concurrency_change):
	// one sink per seedOneRestaction invocation; never shared across
	// cohorts. The sink's sync.Mutex is defensive — the resolver writes
	// only from the parent goroutine (between stages) — but a future
	// path that records from an errgroup worker stays race-safe.
	stageTimingSink := cache.NewPIPStageTimingSink()
	restactionStart := time.Now()
	defer func() {
		snapshot := stageTimingSink.Snapshot()
		slog.Default().Info("phase1.seed.restaction.timing",
			slog.String("subsystem", "cache"),
			slog.String("restaction", ref.Namespace+"/"+ref.Name),
			slog.Int64("elapsed_ms_total", time.Since(restactionStart).Milliseconds()),
			slog.Int("stages_total", len(snapshot)),
			slog.Any("stages", snapshot),
		)
	}()

	// Install the L1 key on ctx BEFORE Resolve so the inner-call dep
	// tracker records edges against this entry — matches
	// restactions.go:180-182. #375 C1: the dep-gen sink starts at selfEpoch
	// (before the RA read) and pre-declares the RA's own coordinate, exactly as
	// the customer handler's WithL1KeyContextFromEpoch does.
	resCtx := cache.WithL1KeyContextFromEpoch(ctx, key, selfEpoch, cache.DepKey{
		GVR: got.GVR, Namespace: got.Unstructured.GetNamespace(), Name: got.Unstructured.GetName()})
	defer cache.Deps().ReleaseUnstored(resCtx, key) // #890/#893 — a seed whose cell is not stored leaves no edges
	resCtx = cache.WithPIPStageTimingSink(resCtx, stageTimingSink)
	// #394 — the terminal-Put guard captured at seed entry, read back by the
	// resolve+Put tail (seedTerminalGuardFromContext).
	resCtx = withSeedTerminalGuard(resCtx, terminalGuard)
	// #102 GTTL-1 (arch Option A, uniform): install the error-aware Put-gate
	// sinks so the seed honors the SAME backstop the refresher does
	// (resolve_populate.go:207-285). A swallowed/continueOnError'd STAGE error
	// (resolve returns nil-overall with degraded bytes) or a genuine EXTERNAL
	// endpoint touch (no dep edge to invalidate it) must NOT be Put — on the
	// keepwarm sweep that would blind-overwrite a good warm entry with degraded
	// bytes (the GTTL-1 defect); on boot it would serve under-populated content
	// on first paint. The gate keys on error PRESENCE, never on result
	// emptiness (a legitimately-empty result produces no stage error → sink==0
	// → still Put). Uniform across boot + sweep (feedback_no_special_cases).
	resCtx, stageErrSink := cache.WithStageErrorSink(resCtx)
	resCtx, extTouchedSink := cache.WithExternalTouchedSink(resCtx)
	resCtx, _ = cache.WithPerIdentityForbiddenSink(resCtx) // #681 — read by the seam tail from resCtx
	// #398 — sensitive-resource sink: a resolve that dispatched a core
	// v1/secrets read must not be persisted by any resolved-output Put.
	resCtx, _ = cache.WithSensitiveTouchedSink(resCtx)
	// 1.12.3 A-1 / R-1 — install the UAF-touched sink, third sibling of the two
	// above, so the tail's Put-gate sees a refilter that ran ANYWHERE under this
	// resolve. The pre-resolve declaration skip above already caught an RA that
	// declares a UAF stage itself; this catches the one it cannot see — a seeded
	// RA that NESTS a UAF RA. Threaded into the tail through resCtx (the seam
	// signature is unchanged; the tail reads it back off the context).
	resCtx, _ = cache.WithUAFTouchedSink(resCtx)

	// Step 2E (#275) — install the DARK shadow context on the seed resolve ctx so
	// the boot walk measures COHORT parity: resCtx already carries the cohort
	// identity (withCohortSeedContext → WithUserInfo{cohort.Username, cohort.Groups}),
	// the very identity that KEYS the L1 cell (the v7-key leak vector). The wrapper
	// self-gates on ShadowParityEnabled()&&!cache.Disabled() and is recover-isolated
	// — a no-op when off. classifyShadowSeedResolve fires at THIS function's return,
	// AFTER seedRestactionResolveAndPutFn (and its Resolve) fully returns — INVARIANT
	// a (errgroup joined). No-op when nothing was installed (INVARIANT b).
	resCtx = installShadowParitySeedRESTAction(resCtx, &cr)
	defer classifyShadowSeedResolve(resCtx)
	// #643 PR-B — name the unit so a declined-external mark records the
	// RESTAction it retires on (uid/RV re-check, GONE).
	resCtx = withDeclineUnit(resCtx, declineUnit{ra: raObjectRef(ref.Namespace, ref.Name)})

	// Resolve + encode + GTTL-gate + Put TAIL (via the seedRestactionResolveAndPutFn
	// seam — prod default is seedRestactionResolveAndPutProd). The #113 templated-
	// endpointRef skip above short-circuits BEFORE this tail, so a templated RA
	// never reaches the Put.
	return seedRestactionResolveAndPutFn(ctx, resCtx, &cr, ref, authnNS, key, handle, inputs, got, stageErrSink, extTouchedSink)
}

// seedRestactionResolveAndPutProd is the production resolve+encode+GTTL-gate+Put
// tail of seedOneRestaction, extracted verbatim behind the
// seedRestactionResolveAndPutFn seam. Behaviour is byte-identical to the inlined
// tail; the only change is that it is now reachable/observable through a seam.
func seedRestactionResolveAndPutProd(
	ctx, resCtx context.Context,
	cr *templatesv1.RESTAction,
	ref templatesv1.ObjectReference,
	authnNS, key string,
	handle cacheHandle,
	inputs *cache.ResolvedKeyInputs,
	got objects.Result,
	stageErrSink *cache.StageErrorSink,
	extTouchedSink *cache.ExternalTouchedSink,
) error {
	// #904 — the seed's stage outcomes, kept on the entry so an L1 hit of the
	// seeded cell answers with the header a cold resolve would have.
	resCtx, stageOutcomes := restactionsapi.WithStageOutcomes(resCtx)
	res, err := restactions.Resolve(resCtx, restactions.ResolveOptions{
		In: cr,
		// Ship 0.30.230 fix-at-root: SArc is the SA *rest.Config carried
		// on ctx by withCohortSeedContext upstream. Threading it here
		// ensures the inner endpointReferenceMapper has a non-nil rc for
		// the `<user>-clientconfig` Secret fetch.
		SArc:    rcFromCtx(resCtx),
		AuthnNS: authnNS,
		PerPage: -1,
		Page:    -1,
	})
	if err != nil {
		return fmt.Errorf("resolve RESTAction %s/%s: %w", ref.Namespace, ref.Name, err)
	}

	encoded, err := encodeResolvedJSON(res)
	if err != nil {
		return fmt.Errorf("encode RESTAction %s/%s: %w", ref.Namespace, ref.Name, err)
	}

	// #102 GTTL-1: decline the Put (return nil, best-effort — NOT an error, so
	// the engine seed loop's PROCESSED-not-SUCCEEDED latch decrement is
	// unaffected and readyz never hangs) when the resolve observed a stage
	// error or touched an external endpoint. A transient decline keeps the
	// prior good entry (if any); a permanent one evicts an older entry, which no
	// writer can ever replace (#1255).
	// #643 PR-B — resCtx, not ctx: the decline's mark reads the resolve's
	// captured deps + entry stamp and the decline unit off it. resCtx inherits
	// everything the decline otherwise reads off ctx (identity, the set).
	verdict := cache.PutGateVerdict(cache.PutGateSinks{Stage: stageErrSink,
		Forbidden: cache.PerIdentityForbiddenSinkFromContext(resCtx), External: extTouchedSink}, "restactions")
	if declineSeedPutOnError(resCtx, "restactions", ref.Namespace+"/"+ref.Name, key, verdict, stageErrSink, extTouchedSink) {
		evictOnPermanentDecline(resCtx, inClassEvicter(resCtx, handle, inputs), verdict, key)
		return nil
	}

	// HasUAF — the declaration limb, stamped from the typed CR (`cr`, converted
	// above), because `inputs` came from dispatchCacheLookupKey which never sets
	// it. It no longer selects a TTL (#1651: a permission-filtered cell lives the
	// standard store lifetime); it still drives the cached-UAF acceptance counter
	// and the identity-free decline.
	if inputs != nil {
		inputs.HasUAF = restactionHasUAFStage(cr)
	}
	// #561 — the OBSERVED limb: an RA that declares no userAccessFilter of its
	// own but NESTS one produces a narrowed body the declaration stamp above
	// cannot see; only the sink installed by seedOneRestaction knows.
	if inputs != nil && cache.UAFTouchedSinkFromContext(resCtx).Count() > 0 {
		inputs.HasUAF = true
	}
	// Put under the per-user key — exactly the shape restactions.go
	// :212-216 puts under at serve time.
	terminalGuard := seedTerminalGuardFromContext(resCtx)
	// scope-waiver:TTLOverride: a permission-filtered cell lives the standard store lifetime (#1651): an RBAC change rotates its key and a listed-object change dirties it, so no per-entry bound is needed.
	entry := &cache.ResolvedEntry{
		RawJSON: encoded,
		Inputs:  inputs,
		// #130 F3 seed-attribution / #507 — PROVENANCE, carried, never manufactured.
		// This flag also satisfies warmLocked, so the `true` that used to sit here
		// made every post-readyz seed mode (above all the keepwarm sweep, which
		// re-Puts any resident cell whose body is older than TTL/4) confer warmth on
		// a cell no customer had ever read — defeating #496's re-mint gate
		// indefinitely for the keepwarm-scoped set. The guard decided it once at
		// seed entry: true for a boot seed, otherwise whatever the resident cell
		// already holds. See seedProvenanceForMode.
		SeededAtBoot: terminalGuard.seededAtBoot,
		// #841 — the seed class, kept only if this Put INSERTS the cell (the store
		// keeps a resident cell's own origin on a replace).
		SeedOrigin: cache.SeedOriginFromContext(resCtx),
		// #904 — "" when every stage succeeded.
		StageOutcomes: storableStageOutcomes(stageOutcomes),
	}
	// #394 — the terminal write goes through seedTerminalPut with the guard
	// seedOneRestaction captured at seed entry: PutIfGen for the post-readyz
	// modes (a removal during the resolve refuses the write instead of
	// resurrecting the cell), plain Put for boot (pre-readyz exemption, #323). A refusal wrote nothing, so the
	// resolves counter, the seeded-set Mark and the dep Record below are all
	// skipped; the engine closure re-seeds once.
	if !seedTerminalPut(resCtx, handle, verdict, key, entry, terminalGuard) {
		logSeedTerminalPutRefused("restactions", ref.Namespace+"/"+ref.Name)
		return fmt.Errorf("restaction %s/%s: %w", ref.Namespace, ref.Name, errSeedTerminalPutRefused)
	}
	// counters-hygiene 2026-07-04: this success Put is a seed UNIT resolved +
	// written to per-user L1 — the real meaning of
	// snowplow_phase1_bindingset_seed_resolves_total. Its only historical
	// incrementer (runPIPSeed) was deleted in the prewarm-family fold, leaving
	// the counter dead-at-0 (which made a 287-real-seed boot look like "seed
	// didn't run"). Wired here + at seedOneWidget's success Put so the counter
	// again means "seed units resolved+Put".
	pipBindingSetSeedResolvesTotal.Add(1)
	// #643 PR-C — an accepted terminal Put: a gvr-discovered resume may skip
	// this unit while the cell stays exactly this Put (no-op off that scope).
	markPassDone(resCtx, key, entry)
	// #105 seeded-set: a genuine Put is the primary "warm target reached this
	// boot" event — record it (same site as the resolves counter, §As-built).
	// Keyed on the full per-cohort `key`, so a genuinely-new cohort reaching this
	// target GROWS the seeded SET (forward progress); a TTL re-Put of an
	// already-member key is a no-op Mark (no growth) so it correctly reads as "no
	// net progress." nil-set-safe off the boot path.
	cache.BootSeededSetFromContext(ctx).Mark(key)

	// Record the self-dep + ensure the informer for the RESTAction GVR
	// is wired (AC-PIP.5 — without this the refresher never wakes for
	// the seeded entry; falsifier #5 triggers). Matches
	// restactions.go:229-230.
	ensureWatcherInformerForGVR(resCtx, got.GVR)
	// #375 C3 — Recorded under resCtx (the sink the terminal PutIfGen was checked
	// against), so an RA edit in [Put-check, this Record) — no edge yet on a cold
	// cell — is re-checked and remarks the key once.
	cache.Deps().Record(resCtx, key, got.GVR, got.Unstructured.GetNamespace(), got.Unstructured.GetName())
	return nil
}

// seedWidgetKey is the L1 key of one widget unit under the identity on ctx: the
// ONE derivation the seed's own build (seedOneWidget) and the first-login lane's
// up-front claim (#1718) share, so a claimed key is the key the unit's Put (and
// the customer's /call) uses. It folds the unit's walk pagination (#966), the
// widget CR's own inline extras and the extras the unit's ref carries (e.Extras,
// #1792; none for any other unit), exactly as the dispatcher's serve-time key does
// for that URL. pg is passed in so the caller resolves with the SAME value it keys
// with (#966). w is the widget as the live informer holds it now (#859: an entry
// is a coordinate, never a held copy); the caller reads it once and keys and
// resolves from that one object.
//
// #1792: a unit whose widget no longer declares each of its extras has no cell
// per value: it gets no key, so its build skips it and the lane claims nothing.
func seedWidgetKey(ctx context.Context, e navWidgetEntry, w *unstructured.Unstructured, pg prewarmPagination) (key string, handle cacheHandle, inputs *cache.ResolvedKeyInputs, extras map[string]any) {
	if !declaresEachExtra(w.Object, e.Extras) {
		return "", nil, nil, nil
	}
	extras = effectiveKeyExtras(ctx, w.Object, e.Extras)
	key, handle, inputs = dispatchCacheLookupKey(ctx, "widgets",
		e.GVR.Group, e.GVR.Version, e.GVR.Resource,
		w.GetNamespace(), w.GetName(),
		pg.PerPage, pg.Page, extras)
	if inputs != nil {
		// #1793: what a refresh of the cell resolves with, as the dispatcher sets
		// it. For a unit with no extras it is empty.
		inputs.RequestExtras = widgets.FilterDeclaredKeyExtras(w.Object, e.Extras)
	}
	return key, handle, inputs, extras
}

// seedOneWidget resolves ONE navigation widget under the cohort ctx
// and Puts the resolved JSON into the per-user widgets L1 under the
// dispatcher's canonical key. STRUCTURALLY MATCHES widgets.go:148-231:
//
//   - dispatchCacheLookupKey("widgets", group, version, resource, ns,
//     name, pg.PerPage, pg.Page, extras) and widgets.Resolve with the SAME
//     pg = e.Pagination (#966), so the cell holds what a /call of the URL
//     the walk reached the widget through resolves, and that /call hits it.
//   - cache.WithL1KeyContext(ctx, key) before Resolve so the inner-call
//     dep tracker records edges.
//   - encodeResolvedJSON + cacheHandle.Put + recordWidgetDeps —
//     matches widgets.go:215-231 (recordWidgetDeps calls
//     ensureWatcherInformerForGVR for the widget GVR + apiRef GVR +
//     each resourcesRefs GVR, satisfying AC-PIP.5 for widgets).
func seedOneWidget(ctx context.Context, e navWidgetEntry, authnNS string, mode seedScopeMode) error {
	// #859 — the widget is read from the live informer NOW, never from a copy
	// held since the walk: every non-walking path (boot resume, reseed engine,
	// learned/cohort seed, #258 rbac-shift, #262 class-seed) comes through here,
	// so each resolves the spec the informer holds at this moment.
	w, ok := liveWidget(e)
	if !ok {
		return nil
	}
	// #1644 — a group representative has no username, so it cannot produce the
	// cell of a widget whose key folds one: that cell is under a key no member
	// reads. Skip it, counted, instead of storing an unreadable cell.
	if ui, uerr := xcontext.UserInfo(ctx); uerr == nil && ui.Username == "" && widgetFoldsUsername(w.Object) {
		logSeedNeedsUsernameSkip(w.GetNamespace() + "/" + w.GetName())
		return nil
	}
	// #1233 — as seedOneRestaction: mint and resolve on a complete RBAC snapshot.
	if err := cache.WaitRBACSnapshotComplete(ctx); err != nil {
		return fmt.Errorf("seed widget: waiting for a complete RBAC snapshot: %w", err)
	}
	// #643 PR-C — the discovery epoch at this unit's RESOLVE START (before any
	// read), carried to its terminal Put (no resume set on ctx → no-op).
	ctx = withResolveStartEpoch(ctx)

	// inline-extras design P §5 / MUST-FIX #1 — PIP-seed key parity at the
	// per-cohort widget cell. The dispatcher keys this cell on the UNION of
	// both inline maps + request (§1); the seed has NO request extras, so the
	// union degenerates to unionForKey(apiRefInline, rrtInline, nil) read off
	// the live widget CR. Without this fold the seed would key on extras=nil
	// while the dispatcher keys on the non-empty union → every widget
	// declaring inline extras MISSES its prewarmed cell and resolves cold on
	// first paint (the #317 seed/serve key-mismatch class). The seed BODY
	// parity is AUTOMATIC: widgets.Resolve reads the inline maps off in.Object
	// (the seeded CR) itself (resolveApiRef §4.1 + the §4.2 fold), so no
	// ResolveOptions.Extras field is needed — only this KEY arg is computed
	// outside Resolve and must be hand-threaded. Absent both blocks ⇒ {} + {}
	// ⇒ a fresh empty union ⇒ byte-identical to the pre-inline-extras nil arg
	// (HG-PIP.3 backward-compat). Falsifier #6 asserts the resulting HIT.
	// A1: route through the shared effectiveKeyExtras (definitive-architecture
	// §2.2) — identical to the pre-A1 unionForKey(apiRefInline, rrtInline, nil)
	// today (injection slot inert), so the seed key stays byte-identical to the
	// dispatcher key it must match. A2 wires declaredIdentityForKey; the seed ctx
	// carries the cohort identity (WithUserInfo) so a declared widget's seed key
	// will fold the same identity a live request folds.
	// The key derivation is seedWidgetKey (the first-login lane claims the same
	// key up front, #1718, so there is ONE derivation).
	pg := e.Pagination
	key, handle, inputs, seedKeyExtras := seedWidgetKey(ctx, e, w, pg)
	// Ship 0.30.188 — diagnostic slog: emit the widget seed Put cache
	// key + components so it can be diff'd against the dispatcher_get
	// and per_user_fallback_put log lines at widgets.go.
	emitDispatchCacheKeyDiag(seedDiagLogger(ctx), "seed", ctx,
		key, inputs, "widgets",
		e.GVR.Group, e.GVR.Version, e.GVR.Resource,
		w.GetNamespace(), w.GetName(),
		pg.PerPage, pg.Page, seedKeyExtras)
	if handle == nil || key == "" {
		// L1 disabled, no identity, or (#1792) a widget that no longer
		// declares the entry's extras — same defensive skip as
		// seedOneRestaction.
		return nil
	}
	// #42 FIX-C (A4 security finding, populate side) — mirror of
	// seedOneRestaction: skip the shared empty-identity cell Put when the
	// cohort re-derived a first-match BindingUID of "" (EvaluateRBAC deny/err
	// fail-closed). See seedOneRestaction for the full rationale; serve-side
	// treatment is task #95.
	if inputs != nil && inputs.BindingUID == "" {
		// The cohort identity is on ctx (WithUserInfo) and is emitted by the
		// emitDispatchCacheKeyDiag "seed" line just above; this skip line keys
		// on the widget + class (the diag line pairs the identity to it).
		slog.Default().Info("phase1.seed.skip.empty_binding",
			slog.String("subsystem", "cache"),
			slog.String("class", "widgets"),
			slog.String("widget", w.GetNamespace()+"/"+w.GetName()),
			slog.String("effect", "cohort re-derived first-match BindingUID=\"\" (RBAC deny/err fail-closed); "+
				"skipping the shared empty-identity cell Put (A4 populate-side guard)"),
		)
		return nil
	}

	// Per-mode seed skip (F.4 boot fresh-skip + keepwarm c2 age-skip) — mirror of
	// seedOneRestaction, via the SHARED seedSkipDecision (single derivation site).
	// boot = bare liveness (F.4); keepwarm = age-skip (c2 §4.2); gvr-discovered =
	// never skip (F4-C3). Freshness/age both read the store's OWN TTL-expiry Get
	// consuming the SAME `key` derived above. BEFORE enterSeedUnit so a skip never
	// consumes the #46 admission. The unpaginated seedRAFullListForWidget
	// accelerator is skipped along with the widget resolve — correct, because a
	// live widget cell implies its first paginated /call already found (or will
	// lazily rebuild) the pinned full-list.
	if seedSkipDecision(ctx, mode, handle, key, "widgets", w.GetNamespace()+"/"+w.GetName()) {
		return nil
	}
	// #1477 — the #113 rule, inherited from the widget's apiRef RESTAction: a
	// templated endpointRef that reads a request extra this resolve does not
	// carry (the widget's inline apiRef extras and declared identity ARE
	// carried) renders a Secret no customer's request selects, so no customer
	// key can match the cell. Skipped before the admission, like the per-mode
	// skip above, so it never consumes the #46 bound.
	if widgetNeedsRequestExtras(ctx, w, e.Extras) {
		logBackgroundResolveSkip(bgSkipSiteWidgetSeed, "widget", w.GetNamespace()+"/"+w.GetName())
		return nil
	}
	// #394 — capture the terminal-Put guard at seed ENTRY (mirror of
	// seedOneRestaction): after the skip decision, before the admission and the
	// resolve. Post-readyz modes → PutIfGen at the terminal Put; boot → plain. Governs ONLY the widget-cell Put below —
	// never the nested apiref/apistage Puts inside widgetsResolveFn (#258 TL cond 1).
	terminalGuard := seedTerminalGuardFor(mode, handle, key)

	// #561 — THE #403 PRE-RESOLVE UAF SKIP IS GONE, and its removal is the point.
	//
	// #403 skipped a widget seed unit whose spec.apiRef RA declares a
	// userAccessFilter, because the widgets-cell Put that followed was certain to
	// be declined for every identity: paying for the resolve bought nothing (908
	// units per 057 boot). The decline is what made it certain, and #561 removes
	// the decline for identity-BOUND classes. widgets is one.
	//
	// Leaving the skip would be worse than useless: the widgets it skips are
	// EXACTLY the composition-data grids, the population measured cold at p95
	// 1,814ms against 166ms warm. Skipping their boot seed is what makes every one
	// of them a cold navigation on first paint, against the zero-cold-navigations
	// requirement. So the seed resolves them and warms their cells, like any other
	// widget.
	//
	// Nothing replaces it here. The cell this resolve produces is now Put, and the
	// UAF fact it needs — "these rows are narrowed per requester, cap their warm
	// life" — is observed on the sink AFTER the resolve (below) and stamped there.
	// That stamp is strictly more complete than the declaration this pre-check
	// read: it also catches a widget whose apiRef RA only NESTS a UAF RA, which no
	// pre-resolve inspection of the named RA can see.

	// #46: bound this seed unit's footprint (semaphore admission + per-unit
	// HeapInuse assert), AFTER the identity short-circuit so the customer
	// /call path is untouched. fold 2026-07-03: enterSeedUnit is now the
	// ADAPTIVE gate (serialize against live GOMEMLIMIT headroom). seedOneWidget
	// is the engine seed's shared primitive; this bracket covers both
	// widgets.Resolve AND seedRAFullListForWidget (the unpaginated full-list —
	// the seed's dominant allocation). Transparent when GOMEMLIMIT is unset.
	// #1646 — as seedOneRestaction: wait for an in-flight build of this key
	// before the admission, and lead it only past the admission.
	if seedAwaitInFlightBuild(ctx, mode, handle, key, "widgets", e.Namespace+"/"+e.Name) {
		return nil
	}
	seedRelease, seedErr := enterSeedUnit(ctx, "widget/"+w.GetNamespace()+"/"+w.GetName())
	if seedErr != nil {
		return seedErr // ctx cancelled while blocked on the bound
	}
	defer seedRelease()
	// #1718 — the skip decision is asked again past the gate (see
	// seedOneRestaction).
	if seedSkipDecision(ctx, mode, handle, key, "widgets", e.Namespace+"/"+e.Name) {
		return nil
	}
	endBuild, skipBuild := beginSeedBuild(key)
	if skipBuild {
		return nil // #1718: a customer /call took this key over while the seed was parked
	}
	defer endBuild()

	// DeepCopy the widget CR — widgets.Resolve mutates its In object
	// (sets status.widgetData etc.). The harvester already DeepCopied
	// once, but the SAME copy is fed to N cohort goroutines; we MUST
	// give each cohort its own *unstructured to avoid the
	// shared-vs-copy-is-a-concurrency-change defect
	// (feedback_shared_vs_copy_is_a_concurrency_change.md).
	in := w // liveWidget returned a private copy

	// Ship 0.30.193 Checkpoint 1 — install per-widget PIP timing sink.
	// Mirrors the restaction shape at lines 802-813: sink lives for the
	// duration of THIS widget's resolve; the deferred log emits a
	// phase1.seed.widget.timing line with widget identity + total
	// wall-clock + stages (the widget's apiref phase re-enters
	// restactions.Resolve which itself appends per-stage entries to the
	// SAME sink, so per-restaction stage breakdowns flow through here).
	//
	// SINK ISOLATION (feedback_shared_vs_copy_is_a_concurrency_change):
	// one sink per seedOneWidget invocation; never shared across
	// widgets or cohorts.
	stageTimingSink := cache.NewPIPStageTimingSink()
	widgetStart := time.Now()
	defer func() {
		snapshot := stageTimingSink.Snapshot()
		slog.Default().Info("phase1.seed.widget.timing",
			slog.String("subsystem", "cache"),
			slog.String("widget", w.GetNamespace()+"/"+w.GetName()),
			slog.String("gvr", e.GVR.String()),
			slog.Int64("elapsed_ms_total", time.Since(widgetStart).Milliseconds()),
			slog.Int("stages_total", len(snapshot)),
			slog.Any("stages", snapshot),
		)
	}()

	// #375 C1 (widget) — the widget resolves from the live informer read made at
	// the top of this function (#859), and its self-dep is Recorded only after the
	// terminal Put. Pre-declare the widget's own coordinate so an edit of the
	// widget CR during [resolve entry, PutIfGen] remarks the cell (the body was
	// resolved from the pre-edit spec). An edit between the live read and this
	// entry is the same window, microseconds wide: no epoch is carried from the
	// read, and an edit whose dirty-mark was already consumed there is corrected
	// by the refresher's re-fetch on the next dirty-mark. The days-wide window
	// #857/#859 closed (a copy held since the last walk) no longer exists.
	resCtx := cache.WithL1KeyContextFromEpoch(ctx, key, cache.DepGenEpochNow(), cache.DepKey{
		GVR: e.GVR, Namespace: w.GetNamespace(), Name: w.GetName()})
	defer cache.Deps().ReleaseUnstored(resCtx, key) // #890/#893 — a seed whose cell is not stored leaves no edges
	resCtx = cache.WithPIPStageTimingSink(resCtx, stageTimingSink)
	// #102 GTTL-1 (arch Option A, uniform) — see seedOneRestaction: the
	// error-aware Put-gate sinks make the seed honor the refresher's backstop
	// so the keepwarm sweep never blind-re-Puts degraded bytes over a warm cell.
	resCtx, stageErrSink := cache.WithStageErrorSink(resCtx)
	resCtx, extTouchedSink := cache.WithExternalTouchedSink(resCtx)
	resCtx, forbiddenSink := cache.WithPerIdentityForbiddenSink(resCtx) // #681
	// #398 — sensitive-resource sink: a resolve that dispatched a core
	// v1/secrets read must not be persisted by any resolved-output Put.
	resCtx, _ = cache.WithSensitiveTouchedSink(resCtx)
	// 1.12.3 A-1 / R-1 — install the UAF-touched sink around the WIDGET resolve.
	// This is the seed leg of the hot carrier: widgets.Resolve → resolveApiRef →
	// apiref.Resolve → restactions.Resolve folds the apiRef'd RA's refiltered
	// rows into status.widgetData, and the boot seed writes that under a
	// per-BINDING widgets key held by a cohort REPRESENTATIVE — so every co-bound
	// cohort member would read the representative's narrowing on their first
	// paint.
	//
	// WHY THERE IS NO PRE-RESOLVE SKIP HERE, unlike seedOneRestaction: the widget
	// CR declares no userAccessFilter of its own, and the apiRef chain is not
	// statically enumerable (nested and template-expanded), so "does this widget
	// reach a UAF RA?" is not answerable before resolving. The seed therefore
	// resolves and then declines. That costs the resolve; it is the price of the
	// carrier being transitive.
	resCtx, uafTouchedSink := cache.WithUAFTouchedSink(resCtx)

	// Step 2E (#275) — install the DARK shadow context on the widget seed resolve
	// ctx (the cohort identity is on resCtx via withCohortSeedContext). D is derived
	// from the PRE-resolve widget object (in.Object): the wrapper's derive runs
	// synchronously here, before widgetsResolveFn mutates `in`. Self-gated +
	// recover-isolated (no-op when off). classify fires at seedOneWidget return,
	// after the resolve fully returns (INVARIANT a).
	resCtx = installShadowParitySeedWidget(resCtx, in.Object)
	// #643 PR-B — name the unit (the widget + its apiRef RESTAction) so a
	// declined-external mark records what it retires on.
	{
		u := declineUnit{widget: cache.DepKey{GVR: e.GVR, Namespace: w.GetNamespace(), Name: w.GetName()}}
		if ref, err := widgets.GetApiRef(w.Object); err == nil {
			u.ra = raObjectRef(ref.Namespace, ref.Name)
		}
		resCtx = withDeclineUnit(resCtx, u)
	}
	// #214: seedOneWidget is the PREWARM-ONLY per-user widget seed (never the
	// serve dispatcher). Mark resCtx — the exact ctx handed to the resolver —
	// as a prewarm path so a resourceRef RBAC denial (the user lacks a write
	// verb on a Form's builder/publish ref) is Debug+counted in
	// resourcesrefs.resolveOne, not WARN-spammed (546 lines/12h on 057). Marked
	// at this choke (not the cohort-scope root) so it holds even if a future
	// caller reaches the resolve by another path, and so a seam-stub falsifier
	// can prove the resolver received a prewarm-marked ctx.
	resCtx = cache.WithPrewarmPath(resCtx)
	defer classifyShadowSeedResolve(resCtx)

	// 1.12.3 R-1 (adv-cache-isolation) — route through the SAME widgetsResolveFn
	// seam the dispatcher uses (dispatch_seams.go) instead of calling
	// widgets.Resolve directly. Two reasons, both about this file's UAF gate:
	//
	//  1. CONSISTENCY. The seed and the dispatcher fill the SAME per-binding
	//     widgets cell and now run the SAME decline gate over it. Having one of
	//     them bypass the seam meant the seed leg could only ever be tested at
	//     helper granularity, which is how it ended up as this package's one weak
	//     RED.
	//  2. CTX PROPAGATION IS THE FAILURE MODE THE AST GUARD CANNOT SEE. The
	//     structural enumeration guard proves seedOneWidget CONSULTS the gate; it
	//     cannot prove the resolve actually ran under the ctx carrying the sink
	//     the gate reads. Threading resCtx through the seam lets a falsifier
	//     assert the resolver received a ctx whose UAFTouchedSink is the SAME
	//     POINTER the gate below holds — bump it there, watch the Put decline.
	//
	// Behaviour is unchanged: the seam's production value IS widgets.Resolve.
	// #1319 — the seed's stage outcomes (its widget's apiRef RESTAction's),
	// kept on the entry so an L1 hit of the seeded cell answers with the header
	// a cold resolve would have.
	resCtx, stageOutcomes := restactionsapi.WithStageOutcomes(resCtx)
	res, err := widgetsResolveFn(resCtx, widgets.ResolveOptions{
		In: in,
		// Ship 0.30.230 fix-at-root: RC is the SA *rest.Config carried
		// on ctx by withCohortSeedContext upstream. Threading it here
		// fixes the nil-rc crash at crdschema.ValidateObjectStatus →
		// cache.GVRFor → discoverPluralInfo (the four-revert root cause).
		RC:      rcFromCtx(resCtx),
		AuthnNS: authnNS,
		// #966 — the pagination `key` above folds.
		PerPage: pg.PerPage,
		Page:    pg.Page,
		Extras:  e.Extras,
	})
	if err != nil {
		return fmt.Errorf("resolve widget %s/%s: %w", w.GetNamespace(), w.GetName(), err)
	}

	encoded, err := encodeResolvedJSON(res)
	if err != nil {
		return fmt.Errorf("encode widget %s/%s: %w", w.GetNamespace(), w.GetName(), err)
	}

	// #102 GTTL-1: decline the Put (best-effort, return nil) on a stage error
	// or external touch — a transient decline keeps any prior good entry; a
	// permanent one evicts an older entry, which no writer can replace (#1255).
	// #643 PR-B — resCtx (deps, stamp, decline unit); see seedRestactionResolveAndPutProd.
	verdict := cache.PutGateVerdict(cache.PutGateSinks{Stage: stageErrSink, Forbidden: forbiddenSink, External: extTouchedSink}, "widgets")
	if declineSeedPutOnError(resCtx, "widgets", w.GetNamespace()+"/"+w.GetName(), key, verdict, stageErrSink, extTouchedSink) {
		evictOnPermanentDecline(resCtx, inClassEvicter(resCtx, handle, inputs), verdict, key)
		return nil
	}

	// #561 — the widget seed's UAF fact, STAMPED rather than declined.
	//
	// Until #561 this site declined the Put outright: a refilter-narrowed widget
	// body resolved under a cohort REPRESENTATIVE must not land in a per-binding
	// cell every co-bound member reads. The key now separates them — widgets is
	// identity-BOUND and folds the requester's full binding set (#423), and two
	// members served different narrowings necessarily hold different binding sets
	// (uaf_shortttl.go carries the argument; #588 falsified the converse). The
	// representative's own binding set IS a group-only member's
	// (TestKey423_SeedRepresentativeParity), so the cell it warms is that cohort's
	// own, not a stranger's.
	//
	// The sink is the ONLY signal that can say the body is narrowed here — a
	// widget CR declares no userAccessFilter of its own; the declaration sits
	// several resolver frames down on the apiRef'd RA — so HasUAF is stamped from
	// it. Since #1651 it selects no TTL: the cell lives the standard store
	// lifetime.
	if inputs != nil && uafTouchedSink.Count() > 0 {
		inputs.HasUAF = true
	}
	// scope-waiver:TTLOverride: a permission-filtered cell lives the standard store lifetime (#1651): an RBAC change rotates its key and a listed-object change dirties it, so no per-entry bound is needed.
	entry := &cache.ResolvedEntry{
		RawJSON: encoded,
		Inputs:  inputs,
		// #130 F3 seed-attribution / #507 — PROVENANCE, carried, never manufactured;
		// the widgets twin of seedOneRestaction's tail. terminalGuard was captured at
		// seed entry above: true for a boot seed, otherwise the resident cell's own
		// flag, so an internal sweep write can no longer make a never-read cell test
		// warm (warmLocked) and ride #378's re-mint past #496's gate.
		SeededAtBoot: terminalGuard.seededAtBoot,
		// #841 — the seed class, kept only if this Put INSERTS the cell (the store
		// keeps a resident cell's own origin on a replace).
		SeedOrigin: cache.SeedOriginFromContext(resCtx),
		// #1319 — the widget's apiRef RESTAction's outcomes ("" = complete).
		StageOutcomes: storableStageOutcomes(stageOutcomes),
	}
	// #394 — generation-guarded terminal write for the post-readyz modes (plain
	// for boot); see seedOneRestaction's tail. A refusal skips the counter, the
	// seeded-set Mark, the dep Record and the 4a full-list pin below.
	if !seedTerminalPut(resCtx, handle, verdict, key, entry, terminalGuard) {
		logSeedTerminalPutRefused("widgets", w.GetNamespace()+"/"+w.GetName())
		return fmt.Errorf("widget %s/%s: %w", w.GetNamespace(), w.GetName(), errSeedTerminalPutRefused)
	}
	// counters-hygiene 2026-07-04 — see seedOneRestaction: this success Put is
	// a seed UNIT resolved+written; wired so snowplow_phase1_bindingset_seed_resolves_total
	// again means "seed units resolved+Put" (was dead-at-0 post-fold).
	pipBindingSetSeedResolvesTotal.Add(1)
	// #643 PR-C — see seedRestactionResolveAndPutProd.
	markPassDone(resCtx, key, entry)
	// #105 seeded-set — mirror of seedOneRestaction: record this genuine widget
	// Put into the boot-convergence seeded SET (keyed on the full per-cohort key).
	cache.BootSeededSetFromContext(ctx).Mark(key)

	// Record widget deps — self + apiRef + render-eligible
	// resourcesRefs. Matches widgets.go:230. recordWidgetDeps ensures
	// the informer for every recorded GVR is wired (AC-PIP.5 / falsifier
	// #5). #375 C3 — under resCtx (the terminal Put's sink) so a dep event in
	// [Put-check, Record) is re-checked.
	recordWidgetDeps(resCtx, slog.Default(), key, e.GVR, res)

	// Ship 4a (0.30.198) — prewarm + PIN the page-independent RAFullList
	// cell for this (widget→RESTAction × cohort). The cell survives LRU
	// thrash (resident region) so the cohort's FIRST paginated /call hits a
	// warm full-list and is served as a cheap Go-slice — the zero-cold-nav
	// requirement (feedback_zero_cold_navigations_hard_requirement). Best-
	// effort: a prewarm error is log-only and never fails the widget seed
	// (the cohort's per-user widget cell above already seeded; RAFullList is
	// an accelerator). NON-FATAL by design.
	// #42 FIX-G: seedRAFullListForWidget consults the caller's OWN per-key
	// sliceability verdict via the RA-CR-coordinate derivation (shared with
	// raFullListServe — G2-A), reading the cohort identity from resCtx. No
	// bindingUID is threaded (the eg1 defect was threading the WIDGET-coordinate
	// bindingUID, which key-diverged from the RA-CR verdict → G inert).
	//
	// #130 F4 Option 2 — SKIP the 4a full-list pin when THIS widget resolves
	// UNPAGINATED (pg.paginated() false — apiref.IsPaginatedResolve). The 4a
	// pin exists to warm a sliceable full-list for a subsequent PAGINATED /call
	// (shouldServeRAFullList engages only when perPage>0 && page>0). An
	// unpaginated-consuming widget (a Statistic/Tag widget counting `list:`
	// wholesale) resolves at (−1,−1), so its own /call never engages the
	// slice serve — the pin's second full ~18s benchapps materialization is pure
	// waste. Reuses the EXACT serve-gate pagination predicate (one derivation
	// site, no drift) and is DATA-DERIVED (reads the resolve tuple, never
	// widget-kind — feedback_no_special_cases / C-F4-7). A paginated widget is
	// byte-unchanged (still pins). Emits a greppable skip line for the falsifier.
	if !pg.paginated() {
		slog.Default().Info("phase1.seed.rafulllist.skip_unpaginated",
			slog.String("subsystem", "cache"),
			slog.String("widget", w.GetNamespace()+"/"+w.GetName()),
			slog.Int("perpage", pg.PerPage),
			slog.Int("page", pg.Page),
			slog.String("effect", "F4 Option 2 — widget consumes the list unpaginated; the 4a full-list "+
				"pin would never be slice-served on its own /call, so the redundant unpaginated re-resolve is skipped"),
		)
		return nil
	}
	seedRAFullListForWidget(resCtx, in, authnNS, w.GetNamespace(), w.GetName(), pg, e.Extras)
	return nil
}

// liveWidgetReadFn is the seed's one read of a widget CR: the informer
// indexer, the same read a customer /call is served from (objects.Get's
// informer branch), never the apiserver. A var only so a hermetic test can
// answer without an informer; production never reassigns it.
var liveWidgetReadFn = objects.GetFromInformer

// liveWidget reads the widget behind a harvested coordinate from the live
// informer, at the moment a seed unit resolves it. It returns a copy private
// to the caller.
//
//   - Present: the unit resolves the object the informer holds now.
//   - Absent (a servable informer whose indexer lacks the object): the widget
//     is gone. The coordinate is forgotten through the harvester's
//     forgetCoordinate, the one removal path it has, and the unit is skipped.
//   - Unknown (the widget GVR has no servable informer: not registered, not
//     synced, watch broken): no answer. The unit is declined, counted, and
//     the coordinate kept; the apiserver is never read. This differs from the
//     harvested copy this replaces only in that nothing can be resolved
//     without the object: the copy resolved a spec of unknown age instead.
//     Boot reaches the seed after the informer sync barrier, so the case is a
//     relist window or a broken watch, and the next pass resolves.
func liveWidget(e navWidgetEntry) (*unstructured.Unstructured, bool) {
	w, st := peekLiveWidget(e)
	switch st {
	case cache.ObjectPresent:
		return w, w != nil
	case cache.ObjectAbsent:
		seedWidgetLiveGoneTotal.Add(1)
		e.owner.forgetCoordinate(e.GVR, e.Namespace, e.Name)
	default:
		seedWidgetLiveUnknownTotal.Add(1)
	}
	return nil, false
}

// peekLiveWidget is liveWidget's pure read: the live object and its presence
// verdict, with no counting and no forgetting. An observation (the walk
// coverage figure) reads through it so it can never move a seed counter or
// drop a harvested coordinate; only the seed's liveWidget acts on a verdict.
func peekLiveWidget(e navWidgetEntry) (*unstructured.Unstructured, cache.ObjectPresence) {
	return liveWidgetReadFn(e.GVR, e.Namespace, e.Name)
}

// peekLiveWidgetOK adapts peekLiveWidget to liveWidget's (object, ok) shape.
func peekLiveWidgetOK(e navWidgetEntry) (*unstructured.Unstructured, bool) {
	w, st := peekLiveWidget(e)
	return w, st == cache.ObjectPresent && w != nil
}

// seedRAFullListForWidget prewarms + pins the page-independent RAFullList
// cell for a widget's underlying RESTAction, under the cohort ctx — Ship 4a
// (0.30.198). It resolves the widget's apiRef at the widget's own PAGINATED
// pagination pg (#966: the one its seed cell is keyed and resolved with —
// the caller only reaches here when pg is paginated) so apiref.Resolve
// engages raFullListServe,
// which: resolves the RA UNPAGINATED, byte-verifies sliceability for the
// apiRef shape, Puts the full cell (pinned when the cost predicate fires —
// envelope bytes ≥ threshold), and records the verdict. Reusing the serve
// path means ZERO duplicated slice/verify/pin logic and guarantees the
// prewarmed cell is byte-identical to what the first /call would build.
//
// Best-effort: the function swallows errors (log-only). A widget with no
// apiRef (e.g. a static-data widget) is a no-op. CACHE off → apiref.Resolve's
// raFullListServe nil-checks the cache and returns served=false → the resolve
// is a harmless extra read (only reached when ResolvedCacheEnabled, see the
// guard below). The whole block is gated under cache.ResolvedCacheEnabled()
// so a cache-off process never runs the extra resolve.
//
// requestExtras (#1792) are the extras the entry is seeded with (the ref's
// merged extras). The full-list is resolved with the apiRef-effective extras a
// customer request carrying them would use (widgets.ApiRefExtras), so the cell
// warmed is the one that request reads and an endpointRef they do not select is
// not rendered (#113/#1477).
func seedRAFullListForWidget(ctx context.Context, w *unstructured.Unstructured, authnNS, ns, name string, pg prewarmPagination, requestExtras map[string]any) {
	if !cache.ResolvedCacheEnabled() {
		return
	}
	apiRef, err := widgets.GetApiRef(w.Object)
	if err != nil || apiRef.Name == "" || apiRef.Namespace == "" {
		// No apiRef (static widget) or unparseable — nothing to prewarm.
		return
	}

	// inline-extras design P §5 / MUST-FIX #1 — PIP-seed key parity at the
	// RAFullList sub-cell. The dispatcher's apiRef path keys this sub-cell on
	// the apiRef-EFFECTIVE map (merge(apiRefInline, request)) via
	// apiref.Resolve → RAFullListKeyInputs (ra_full_list.go). The seed has no
	// request extras, so the effective map degenerates to the apiRef-inline
	// map read off the widget CR. Threading it into apiref.Resolve's Extras
	// below makes the seed's RAFullList key fold the SAME apiRef-inline map the
	// dispatcher's first /call will → seed-key == serve-key on this sub-cell.
	// The resourcesRefsTemplateExtras map is correctly NOT folded here — it
	// does not affect the apiRef fetch (§1). Absent ⇒ {} ⇒ byte-identical to
	// the pre-inline-extras nil Extras (extrasMinusSlice({}) → nil → no fold).
	// Computed BEFORE the pre-check so FIX-G's per-key raKey folds the SAME
	// extras the RAFullList cell keys on (raKey parity).
	apiRefInline := widgets.GetApiRefExtras(w.Object)
	if len(requestExtras) > 0 {
		// #1792 - what a request carrying them threads into the apiRef.
		apiRefInline = widgets.ApiRefExtras(ctx, w.Object, requestExtras)
	}

	// #42 FIX-B (shape-level) + FIX-G (per-key) — SKIP the whole prewarm resolve
	// when this apiRef→RESTAction is already known NOT sliceable, so the
	// discarded resolve #3 (design §A1; ~4.7s/identity on estate-graph, ~140s/
	// rank across the un-skipped heavy list widgets) never runs. On a
	// not-sliceable RA, apiref.Resolve's raFullListServe returns served=false and
	// Resolve falls through to a page-keyed resolve whose result THIS function
	// discards — pure waste. One objects.Get to derive the RA is cheap vs that
	// resolve. TWO checks, both drift-free (derived by the apiref helpers that
	// share raFullListServe's exact key+shape derivation):
	//   FIX-B: SHAPE-level negative — structurally non-sliceable under ANY
	//     identity (permanent-only, FIX-A shape set). Covers identities #2..N
	//     once the FIRST identity's first-sight records the permanent verdict.
	//   FIX-G: THIS identity's OWN PER-KEY verdict (permanent OR NOT) — recorded
	//     by the widgets.Resolve first-sight moments ago in THIS seedOneWidget
	//     call. Catches the NON-permanent list-shaped negatives FIX-B's
	//     permanent-only shape set does not, per-identity. G2-A: the per-key
	//     raKey is derived by SeedFullListPerKeyKnownNonSliceable off the RA-CR
	//     COORDINATES (via the shared seedFullListRAKey, reading identity from
	//     ctx) — the SAME derivation raFullListServe records under, so no
	//     producer/consumer key divergence (the eg1 defect was keying off the
	//     WIDGET's coordinate bindingUID). ctx carries the cohort identity.
	// The FIRST identity (both unknown) still runs the full first-sight that
	// RECORDS the verdict → nothing under-seeded; only later work skips.
	if got := objects.Get(ctx, apiRef); got.Err == nil && got.Unstructured != nil {
		var ra templatesv1.RESTAction
		if cerr := k8sruntime.DefaultUnstructuredConverter.FromUnstructured(
			got.Unstructured.Object, &ra); cerr == nil {
			shapeNeg := apiref.SeedFullListShapeKnownNonSliceable(got.GVR, apiRef.Namespace, apiRef.Name, &ra)
			perKeyNeg := apiref.SeedFullListPerKeyKnownNonSliceable(ctx, got.GVR, apiRef.Namespace, apiRef.Name, &ra, apiRefInline)
			if shapeNeg || perKeyNeg {
				reason := "shape-negative (FIX-A/B, structurally non-sliceable under any identity)"
				if !shapeNeg {
					reason = "per-key negative (FIX-G, this identity's own first-sight verdict — non-permanent list shape)"
				}
				slog.Default().Info("phase1.seed.rafulllist.skip_nonsliceable",
					slog.String("subsystem", "cache"),
					slog.String("widget", ns+"/"+name),
					slog.String("apiref", apiRef.Namespace+"/"+apiRef.Name),
					slog.Bool("shape_negative", shapeNeg),
					slog.Bool("per_key_negative", perKeyNeg),
					slog.String("effect", "known non-sliceable ("+reason+"); "+
						"skipping the discarded fallback resolve (design §A1 resolve #3 elimination)"),
				)
				return
			}
		}
	}
	// Resolve at the widget's own paginated pg so raFullListServe engages (it
	// requires perPage>0 && page>0) exactly as that widget's /call does. The
	// byte-verify + pin are per-(RA × shape), NOT per-page, so this single
	// prewarm populates+verifies+pins the cell for EVERY subsequent (page,
	// perPage) /call by this cohort. The result is discarded (we only want
	// the cell-populating side-effect).
	if !pg.paginated() {
		return // raFullListServe would not engage; the caller already skips this
	}
	if _, rerr := apiref.Resolve(ctx, apiref.ResolveOptions{
		ApiRef: apiRef,
		// Ship 0.30.230 fix-at-root: thread the SA rc explicitly so the
		// downstream restactions.ResolveOptions SArc field chain inside
		// apiref.Resolve carries a non-nil rc. The ctx upstream
		// (seedOneWidget's resCtx) already carries it via
		// withCohortSeedContext / WithInternalRESTConfig — this makes
		// the option-struct propagation explicit and matches the rest
		// of the construction-site fixes.
		RC:      rcFromCtx(ctx),
		AuthnNS: authnNS,
		PerPage: pg.PerPage,
		Page:    pg.Page,
		// inline-extras P §5 — fold the apiRef-inline map so the RAFullList
		// key matches the dispatcher's apiRef-effective key (seed has no
		// request extras). NOT the union — rrt-inline must not key this cell.
		Extras: apiRefInline,
	}); rerr != nil {
		slog.Default().WarnContext(ctx, "phase1.seed.rafulllist.skipped",
			slog.String("subsystem", "cache"),
			slog.String("widget", ns+"/"+name),
			slog.String("apiref", apiRef.Namespace+"/"+apiRef.Name),
			redact.UpstreamErr(rerr),
			slog.String("effect", "RAFullList prewarm skipped for this (widget,cohort); first /call cold-resolves + pins lazily"),
		)
	}
}

// declineSeedPutOnError is the #102 GTTL-1 error-aware Put-gate for the shared
// seed primitives — the seed-side mirror of the refresher's gate
// (resolve_populate.go:251-285). It returns true (decline the Put) when the
// seed re-resolve observed a swallowed/continueOnError'd STAGE error or touched
// a genuine EXTERNAL endpoint, in which case the caller MUST skip handle.Put
// and return nil (best-effort — NOT an error, so the engine seed loop's
// PROCESSED-not-SUCCEEDED latch decrement is unaffected and readyz never hangs).
//
// WHY (arch Option A, uniform across boot + keepwarm sweep): a stage-errored
// resolve produces degraded/under-populated bytes; a Put would (on the keepwarm
// sweep) blind-overwrite a good warm entry — the GTTL-1 defect — or (on boot)
// serve under-served content on first paint. An external touch has no dep edge
// to invalidate it. The prior good entry (if any) is kept; TTL is the outer net
// (§1.6). The gate keys on error PRESENCE, never on result emptiness — a
// legitimately-empty result produces no stage error (sink Count()==0) → NOT
// declined → its empty bytes ARE stored (mirrors resolve_populate.go:248-250).
//
// verdict is the shared Put-gate verdict (cache.PutGateVerdict) the caller took
// over this resolve's sinks, in the same function that builds the entry it
// Puts (scripts/check_resolved_entry_put_sites.sh). #681 C2 — an
// own-credential apiserver 403 (F2) is not a genuine external touch, at the
// mark AND at the decline. The sinks are read for the decline log only.
func declineSeedPutOnError(ctx context.Context, class, target, key string, verdict cache.PutVerdict,
	stageErrSink *cache.StageErrorSink, extTouchedSink *cache.ExternalTouchedSink) bool {

	// #643 PR-B (brief §1(c) as amended, #643 comment 6150618043) — mark on a
	// PERMANENT verdict, whichever reason declines: a genuine external touch (a
	// fetch abandoned at the boot-readiness bound bumps the stage-error sink
	// TOO, and returning from the stage-error branch first left exactly those
	// fetches — the bulk of the 057 ClickHouse load — unmarked and re-dialled
	// every pass), or a declared write (#903 F1: never storable). A transient
	// stage error never marks (it is retried).
	if verdict.Permanent() {
		markDeclinedExternal(ctx, key)
	}
	// #681 G — a result whose ONLY stage errors are per-identity forbidden is
	// seeded (shared DenialOnly predicate): first visit warm.
	if verdict.Store() {
		if verdict.DenialOnly() {
			cache.RecordDenialOnlyPut(cache.DenialOnlyPutSiteSeed)
		}
		return false
	}
	// Declined, whatever the reason (#912 re-review: the reason only selects the
	// counter and the log line; the seed's write takes the verdict too and would
	// refuse it anyway).
	switch verdict.Reason() {
	case cache.PutReasonDeclaredWrite:
		pipSeedSkippedDeclaredWriteTotal.Add(1)
		slog.Default().Info("phase1.seed.skip.declared_write",
			slog.String("subsystem", "cache"),
			slog.String("class", class),
			slog.String("target", target),
			slog.String("effect", "the RESTAction declares a write stage: never stored, every /call runs its write "+
				"(#903 F1); marked so later passes skip it"),
		)
	case cache.PutReasonExternal:
		pipSeedSkippedStageErrorTotal.Add(1)
		cache.BumpExternalSkippedPut()
		// #132 F4b Lever A / #643 — the declined-external mark for this EXACT key
		// (C-F4B-2) is taken above, so it covers every permanent reason. The set
		// is absent on /call and the refresher, so Mark is a nil-receiver no-op
		// there (C-F4B-3's request half, I-6).
		slog.Default().Info("phase1.seed.skip.external_touch",
			slog.String("subsystem", "cache"),
			slog.String("class", class),
			slog.String("target", target),
			slog.Int64("external_touches", extTouchedSink.Count()),
			slog.String("effect", "seed re-resolve touched an external endpoint (no dep edge to invalidate); "+
				"declining the Put — GTTL-1 backstop, uniform with the refresher"),
		)
	case cache.PutReasonStageError:
		pipSeedSkippedStageErrorTotal.Add(1)
		// Back-compat parity with the refresher's process-wide counter so
		// existing "how many degraded re-Puts were declined" dashboards see the
		// seed declines too (the seed-scoped counter above disambiguates source).
		cache.BumpRefresherSkippedStageError()
		stage, sampleErr := stageErrSink.Sample()
		slog.Default().Info("phase1.seed.skip.stage_error",
			slog.String("subsystem", "cache"),
			slog.String("class", class),
			slog.String("target", target),
			slog.String("reason", string(verdict.Reason())),
			slog.Int64("stage_errors", stageErrSink.Count()),
			slog.String("stage_err_stage", stage),
			sampleErr.LogAttr(), // the err group for a Status, a string for own text; never an upstream message (#1688)
			slog.String("effect", "seed re-resolve observed a swallowed stage error; declining the Put "+
				"(keeps any prior good entry; TTL is the outer net) — GTTL-1 backstop, uniform with the refresher"),
		)
	default:
		// Any other decline: today only cache.PutReasonUnobserved, a verdict
		// over Put-gate sinks that were not all installed on the resolve. It
		// admits nothing (#912 delta-3 item 3); never read as another reason.
		slog.Default().WarnContext(ctx, "resolve declined by the Put-gate verdict; declining to cache",
			slog.String("reason", string(verdict.Reason())),
			slog.String("effect", "body served; not persisted"),
		)
	}
	return true
}
