// phase1_walk.go — 0.30.102 Tag B Part 1 (recursive walker added in
// 0.30.105): the startup SA-credentialed resolution walk that warms the
// navigation-reached informers.
//
// This file lives in the dispatchers package because the widget /
// RESTAction resolution machinery (widgets.Resolve, the api resolver's
// lazyRegisterInnerCallPaths hook) is reachable from here without an
// import cycle. The cache package owns the Phase1Done state, the
// meta-query seed budget, and the CRD-watch (Part 2); main.go owns the
// startup wiring.
//
// THE WALK (Part 1, recursive as of 0.30.105; ConfigMap-derived roots as
// of 0.30.107):
//   1. READ the navigation roots from the frontend ConfigMap (NOT a
//      hardcoded GVR LIST). The frontend ConfigMap's `config.json`
//      declares the two `/call` entry points the frontend itself
//      dispatches on login — `.api.INIT` and `.api.ROUTES_LOADER`. Phase
//      1 parses each `/call?resource=...&apiVersion=...&name=...&
//      namespace=...` URL into an ObjectReference and fetches those EXACT
//      two widget CRs as the navigation roots. The resource names
//      (the former `navmenus` / `routesloaders`) appear NOWHERE as Go literals — they
//      arrive at runtime from config.json. If the frontend changes its
//      INIT widget, Phase 1 follows automatically. See phase1_roots.go.
//   2. Recursively resolve the navigation widget tree under the snowplow
//      service-account identity through the STANDARD widget resolver.
//      Each resolved widget returns `status.resourcesRefs.items[]`; every
//      item whose `verb == "GET"` is itself a `/call?...` widget endpoint
//      — the walker fetches that child widget CR and recurses into it.
//      Recursion proceeds Root -> Route -> Page -> Row/Column ->
//      DataGrid/Table leaf. A visited-set keyed on the child widget
//      endpoint dedupes shared subtrees and prevents cycles.
//
//      WHY verb == "GET" ONLY (load-bearing — correctness AND safety):
//      a non-GET resourcesRefs item is a mutation/action endpoint
//      (POST/PUT/PATCH/DELETE) bound to a widget's `actions`, never part
//      of the navigation/render tree. Following one would (a) walk an
//      edge that is not navigation and (b) — the SA walk runs with
//      privileged service-account credentials — issue a DESTRUCTIVE
//      apiserver mutation. The walk MUST stay strictly read-only.
//
//      WHY the `allowed` flag is NOT a recursion gate: Phase 1 walks the
//      FULL GET-navigation structure for informer DISCOVERY — informer
//      registration is identity-independent (the composition informer the
//      Compositions Page needs is the same object set no matter which user
//      can see it). The per-user `allowed` RENDER gate (which widgets to
//      show a logged-in user) belongs at real request time, not startup
//      warmup. Note: Phase 1 resolves under the snowplow service account's
//      CANONICAL username (system:serviceaccount:<ns>:<name>, derived from
//      the SA token's JWT `sub` claim — 0.30.108), and that SA holds a
//      native ClusterRoleBinding granting `*/*` get/list/watch, so
//      EvaluateRBAC correctly AUTHORIZES it; `allowed` is therefore true
//      for the navigation widgets anyway. It is still not used as the
//      recursion gate because discovery must not depend on render
//      authorization at all. See walkShouldRecurse for the full rationale.
//   3. As the RESTAction resolver processes inner-call paths (fired when
//      the recursion reaches an apiRef-bearing leaf such as the
//      Compositions Page DataGrid), the flag-independent
//      lazyRegisterInnerCallPaths hook auto-registers an informer for
//      every GVR the inner-call path touches AND feeds the CRD-watch's
//      auto-discover group set (e.g. composition.krateo.io). Informer
//      registration is a free side-effect — no separate GVR-collection
//      step.
//   4. The resolution OUTPUT is DISCARDED — Phase 1 is discovery-only.
//      It does NOT populate L1 (that is Phase 2, deferred). The resolver
//      mutates the in-memory CR copy but never persists status back to
//      the apiserver.
//
// CRITICAL — feedback_no_special_cases.md: Phase 1 seeds ONLY from the
// two resolved navigation roots. There is NO configured widget-GVR list
// and NO configured RESTAction list. RESTActions + downstream GVRs are
// discovered purely by recursively resolving the navigation roots — an
// orphan RESTAction wired to no navigation page is never reached and
// never registers an informer. The two roots themselves are NOT Go
// literals either: they are read from the frontend ConfigMap's
// config.json (.api.INIT / .api.ROUTES_LOADER) — the navigation contract.
// The ConfigMap pointer is config too (FRONTEND_CONFIG_CONFIGMAP env var
// + AUTHN_NAMESPACE). See phase1_roots.go.
//
// BEHAVIOR-NEUTRAL — the whole walk runs only when cache.PrewarmEnabled()
// (#57: implicit-on-cache, i.e. the cache subsystem is on). main.go does
// not call Phase1Warmup otherwise.

package dispatchers

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/maps"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	idynamic "github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/loopbacktoken"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sdynamic "k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
)

// phase1SAUsername resolves the CANONICAL Kubernetes ServiceAccount
// username for the pod Phase 1 runs as — the form
// `system:serviceaccount:<namespace>:<name>`.
//
// WHY canonical (0.30.108 — the bug 0.30.105–107 misdiagnosed): the
// resolution-context identity flows into snowplow's RBAC evaluator
// (rbac.EvaluateRBAC). Its subject matcher (anySubjectMatches →
// parseServiceAccountUsername) can only match a ServiceAccount-kind RBAC
// subject when the username carries the `system:serviceaccount:` prefix.
// The snowplow SA genuinely holds a native ClusterRoleBinding granting
// `*/*` get/list/watch — but that binding's subject is ServiceAccount-kind
// (name + namespace). A bare label like "snowplow-serviceaccount" has no
// prefix, so parseServiceAccountUsername returns isSA=false, the
// ServiceAccount-kind subject can never fire, and EvaluateRBAC DENIES a
// fully-authorized SA. The fix is to pass the canonical form so the
// evaluator can connect Phase 1's identity to the SA's real binding.
//
// DERIVATION (no hardcoded ns/name literals — feedback_no_special_cases.md):
// the in-cluster projected SA token is a JWT whose `sub` claim is EXACTLY
// `system:serviceaccount:<ns>:<name>`. Phase 1 already loads that token
// (idynamic.ServiceAccountEndpoint puts the raw JWT in saEP.Token), so we
// decode `sub` from it via jwtutil.ExtractUserInfo — the canonical
// username arrives verbatim from the runtime identity, never a Go literal.
// The pod's namespace and SA name are NOT named in code; they are whatever
// the apiserver minted into the token snowplow runs with.
//
// Returns ("", false) when the token is absent or its `sub` is not a
// canonical ServiceAccount username; the caller logs and proceeds (Phase 1
// is best-effort warmup — see resolveNavigationRoot).
func phase1SAUsername(saToken string) (string, bool) {
	if saToken == "" {
		return "", false
	}
	ui, err := jwtutil.ExtractUserInfo(saToken)
	if err != nil {
		return "", false
	}
	if _, _, isSA := splitCanonicalSAUsername(ui.Username); !isSA {
		return "", false
	}
	return ui.Username, true
}

// splitCanonicalSAUsername reports whether u is a canonical
// `system:serviceaccount:<ns>:<name>` username and, if so, returns its ns
// and name. It mirrors rbac.parseServiceAccountUsername so phase1SAUsername
// can VERIFY the JWT-decoded subject is the canonical form the RBAC
// evaluator will actually match — keeping the two in lockstep without an
// import cycle.
func splitCanonicalSAUsername(u string) (string, string, bool) {
	const prefix = "system:serviceaccount:"
	if !strings.HasPrefix(u, prefix) {
		return "", "", false
	}
	rest := u[len(prefix):]
	i := strings.Index(rest, ":")
	if i <= 0 || i == len(rest)-1 {
		return "", "", false
	}
	return rest[:i], rest[i+1:], true
}

// navigationRoot is a navigation-root widget plus the GVR the lister
// parsed it under — Ship G (0.30.16x). The dispatcher path composes
// widget keys from got.GVR (objects.Get's return), so the lister widens
// its return shape from a bare []*unstructured to []navigationRoot
// so the GVR threads through to the F2 walker's content-L1 Put site
// (populateWidgetContentL1) and the resulting key MATCHES the serve-
// time key. The GVR is parsed from the templatesv1.ObjectReference
// each /call URL decoded into — identical parse to util.ParseGVR.
type navigationRoot struct {
	Root *unstructured.Unstructured
	GVR  schema.GroupVersionResource
}

// rootsLister abstracts the navigation-root fetch so the no-hardcode falsifier
// test can substitute an in-memory inventory without a cluster.
//
// #483 — this comment used to say "Production lists BOTH routesloaders and
// navmenus", which had been false since 0.30.107 and described a LIST that no
// longer happens. The sole production implementation is
// listNavigationRootsFromConfigMap (phase1_roots.go, wired below): it reads the
// frontend ConfigMap, decodes the `.api.INIT` / `.api.ROUTES_LOADER` `/call`
// URLs into ObjectReferences and fetches each root BY NAME. It never LISTs a
// navigation kind, and both of those kinds have since been removed from the
// platform.
type rootsLister func(ctx context.Context) ([]navigationRoot, error)

// phase1RootsLister is Phase 1's navigation-root lister: the frontend ConfigMap
// and the root CRs it names, read under the SA-credentialed Phase 1 context
// (withPhase1SAContext). Phase1Warmup's, and the js/wasm arm's against the
// sandbox's fake apiserver (#1530), so the arm reads through the same wiring.
func phase1RootsLister(saEP endpoints.Endpoint, rc *rest.Config, dynCli k8sdynamic.Interface, cfgNamespace string) rootsLister {
	return func(lctx context.Context) ([]navigationRoot, error) {
		return listNavigationRootsFromConfigMap(withPhase1SAContext(lctx, saEP, rc), dynCli, cfgNamespace)
	}
}

// rootResolver abstracts resolving a single navigation-root CR (and, in
// production, recursively walking its widget subtree). Production passes
// resolveNavigationRoot (the standard widget resolver + recursive
// walker); the falsifier tests substitute a stub that drives the same
// informer-registration side effects deterministically.
type rootResolver func(ctx context.Context, root navigationRoot) error

// Phase1Warmup runs the Tag B Part 1 SA-credentialed recursive resolution
// walk, then blocks on the Phase 1 sync barrier and signals
// cache.Phase1Done.
//
// Sequence:
//   - register the 5 meta-query seeds (restactions + the 4 RBAC GVRs).
//     #483 removed routesloaders + navmenus; Ship 0 / 0.30.222 had already
//     removed customresourcedefinitions, so the count this listed (8) was
//     stale in two directions;
//   - start the CRD-watch (Part 2) so composition informers spawn as
//     their CRDs are observed for navigation-discovered groups;
//   - READ the navigation roots from the frontend ConfigMap (config.json
//     .api.INIT / .api.ROUTES_LOADER) and recursively resolve each
//     navigation tree under SA identity — the resolution auto-registers
//     an informer per touched GVR;
//   - let the registered set settle (the CRD-watch may still be adding
//     composition informers after the walk's last resolve);
//   - WaitAllInformersSynced — block until every registered informer
//     (including the CRD-watch-spawned composition informer) is synced;
//   - cache.MarkPhase1Done — flips the /readyz gate to 200 (Ship 2 /
//     0.30.196: this is the LAST cohort-INDEPENDENT step; readiness is
//     gated only on the substrate above, never on the per-cohort seed);
//   - launch the per-cohort prewarm seed (Step 7.6) as a bounded
//     best-effort BACKGROUND warm — outcome log-only, readiness already 200.
//
// engineProcessCtx is the PROCESS-LIFETIME context the prewarm engine
// worker runs under. Set ONCE at main.go startup via
// SetEngineProcessContext(cacheCtx) BEFORE Phase1Warmup is invoked.
// Read inside engineSeed (phase1_walk.go:engineSeed closure) where it
// is plumbed into StartPrewarmEngine as the worker's ctx.
//
// LIFETIME CONTRACT (Fix v2 / 0.30.248). The engine worker MUST outlive
// the boot-seed orchestration goroutine. Pre-Fix-v2 the worker
// inherited the boot-seed goroutine's bounded ctx and died the instant
// the boot scope completed (Trace v2 §1.5 + §4). Post-Fix-v2 the worker
// is bound to cacheCtx — it exits ONLY on process shutdown, so
// post-boot scopeKindGVRDiscovered enqueues are processed.
//
// Single-writer at boot, multiple-readers post-boot. No mutex needed
// because the write happens BEFORE Phase1Warmup spawns any goroutine
// that reads it (Go's happens-before guarantees the visibility).
var engineProcessCtx context.Context

// engineProcessCtxMissingOnce gates the one-time slog.Error emitted by
// engineSeed when engineProcessCtx is nil at the moment the engine
// would start. Single-shot so a misconfigured production environment
// doesn't spam the log; the message itself names the missing wiring
// (dispatchers.SetEngineProcessContext) so SRE can pinpoint the fix.
var engineProcessCtxMissingOnce sync.Once

// SetEngineProcessContext wires the process-lifetime context for the
// prewarm engine worker. MUST be called once at main.go startup,
// BEFORE Phase1Warmup is invoked, with cacheCtx (the same long-lived
// context cache.StartRefresher / cache.StartSliceabilityReverifier are
// bound to — see main.go around the cacheCtx construction).
//
// Idempotent — repeated calls overwrite the package var. Production
// today calls it exactly once. The engine worker reads the SAME ctx
// the first call wired; subsequent SetEngineProcessContext calls do
// NOT propagate to an already-running worker (StartPrewarmEngine's
// startedOnce makes the first ctx canonical for the worker's lifetime).
//
// Fix v2 / 0.30.248. Companion to phase1_walk.go's engineSeed closure
// and prewarm_engine.go's runWorker.
func SetEngineProcessContext(ctx context.Context) {
	engineProcessCtx = ctx
}

// resolveEngineProcessCtx returns the wired engineProcessCtx if set,
// otherwise context.Background() with a ONE-TIME slog.Error emit. PM
// Change #3 — separates the nil-check + log-once semantics into a
// dedicated helper so a unit test can drive it without invoking the
// whole Phase1Warmup machinery.
//
// One-time semantics via engineProcessCtxMissingOnce — sync.Once so
// repeated nil resolutions emit exactly one error (preserves operator
// signal without log spam).
func resolveEngineProcessCtx() context.Context {
	if engineProcessCtx != nil {
		return engineProcessCtx
	}
	engineProcessCtxMissingOnce.Do(func() {
		// log-ctx-waiver: boot: the engine lookup that found no process context, once
		slog.Error("engine.process_ctx.missing — falling back to context.Background()",
			slog.String("subsystem", "cache"),
			slog.String("hint", "main.go must call dispatchers.SetEngineProcessContext(cacheCtx) before Phase1Warmup; under unit-test wiring this fallback keeps the engine alive but the production wiring is broken if this fires in production logs"),
		)
	})
	return context.Background()
}

// ResetEngineProcessCtxForTest clears engineProcessCtx and resets the
// one-time error gate. TEST-ONLY — production lifecycle is set-once at
// boot.
func ResetEngineProcessCtxForTest() {
	engineProcessCtx = nil
	engineProcessCtxMissingOnce = sync.Once{}
}

// ctx bounds the whole walk + sync barrier (main.go gives it the
// startupProbe budget). On ctx cancellation Phase1Warmup still calls
// MarkPhase1Done — a pod that cannot warm in the budget is better
// Ready-and-degraded than CrashLoop. Phase1Warmup itself returns the first
// error encountered.
//
// #401: EVERY return of Phase1Warmup reaches a readiness decision (main.go's
// safety net does not flip when the cache is on with a watcher, so a return
// without one leaves /readyz 503 forever). The pre-walk aborts (no SA endpoint,
// no dynamic client) release readiness Ready-DEGRADED via
// releasePhase1BootAborted; the walk path flips inside phase1WarmupWith.
//
// MUST be called only when cache.PrewarmEnabled() — main.go enforces
// this. Calling it with the cache disabled / passthrough is a no-op.
func Phase1Warmup(ctx context.Context, rc *rest.Config, authnNS string) error {
	log := slog.Default()
	rw := cache.Global()
	if rw == nil {
		log.Info("phase1.warmup.skipped",
			slog.String("subsystem", "cache"),
			slog.String("reason", "cache disabled — no informer factory to warm"),
		)
		// #401: nothing to warm — flip here too, so "Phase1Warmup always calls
		// MarkPhase1Done" holds on every return (main.go's safety net also flips
		// this shape; both are idempotent and the exit is recorded once).
		RecordPhase1ReadinessExitNoSeed()
		cache.MarkPhase1Done()
		return nil
	}

	saEP, saErr := idynamic.ServiceAccountEndpoint()
	if saErr != nil {
		log.ErrorContext(ctx, "phase1.warmup.no_sa_endpoint",
			slog.String("subsystem", "cache"),
			redact.UpstreamErr(saErr),
			slog.String("effect", "Phase 1 cannot resolve under SA identity; readiness is released "+
				"Ready-DEGRADED with nothing prewarmed (lazy register-on-navigation still covers every GVR "+
				"on first request). Check the projected service-account volume: the token "+
				"file is empty or ca.crt is missing/unreadable."),
		)
		// #397: the stage this boot stopped at. #401: release readiness instead
		// of leaving /readyz 503 forever (resilience invariant). Reachable
		// causes: an EMPTY token file or a missing/unreadable ca.crt (an absent
		// token never gets here: rest.InClusterConfig fails first, the watcher
		// is nil and main.go's safety net flips). Both are a broken projected
		// volume, not a transient: no retry.
		setPhase1Stage(phase1StageNoSAEndpoint)
		releasePhase1BootAborted(phase1AbortNoSAEndpoint)
		return saErr
	}

	// #120: the boot-critical roots read must never wait on a client-side
	// rate limiter: on a slow-apiserver boot the frontend-config ConfigMap Get
	// lost client-go's 5/s token-bucket Wait to the startupProbe deadline before
	// the request was sent, so no roots were walked. #920: credhttp builds every
	// client without that limiter, this one included, so server-side Priority &
	// Fairness is authoritative here as everywhere else.
	dynCli, dynErr := credhttp.Dynamic(rc)
	if dynErr != nil {
		log.ErrorContext(ctx, "phase1.warmup.no_dyn_client",
			slog.String("subsystem", "cache"),
			redact.UpstreamErr(dynErr),
			slog.String("effect", "Phase 1 cannot read the navigation roots; readiness is released "+
				"Ready-DEGRADED with nothing prewarmed"),
		)
		// #401: the same never-Ready hole as the SA-endpoint abort above.
		releasePhase1BootAborted(phase1AbortNoDynClient)
		return dynErr
	}

	// The navigation-config namespace: snowplow's control-plane namespace
	// — the same authn-namespace it already runs in / authenticates
	// against. It is NOT a Go constant: it flows from the AUTHN_NAMESPACE
	// chart value via main.go's --authn-namespace flag.
	cfgNamespace := authnNS

	// listNavigationRootsFromConfigMap fetches the frontend ConfigMap and
	// the two named root CRs via objects.Get, which honours the
	// internal-dispatch context. So the lister runs under the same
	// SA-credentialed context the per-root resolver uses — built here
	// once via withPhase1SAContext.
	lister := phase1RootsLister(*saEP, rc, dynCli, cfgNamespace)

	// Ship F2 (0.30.125): the content-prewarm harvester. When
	// PREWARM_CONTENT_ENABLED is set, the discovery walk harvests every
	// widget's spec.apiRef into this shared set (Step 7.5a) and the
	// contentPrewarm callback below drains it (Step 7.5b). Flag-off the
	// harvester stays nil — the walk's harvestApiRef calls are no-ops and
	// the callback is nil, so startup is byte-identical to 0.30.124.
	var harvester *contentPrewarmHarvester
	var contentPrewarm func(context.Context)
	if cache.PrewarmEnabled() && PrewarmContentEnabled() {
		harvester = newContentPrewarmHarvester()
		contentPrewarm = func(cctx context.Context) {
			runContentPrewarmPass(cctx, harvester, *saEP, rc, authnNS)
		}
	}

	// Ship PIP (0.30.173): the per-identity prewarm seed harvester.
	// Sibling of the content-prewarm harvester. The discovery walk harvests
	// every resolved navigation widget CR + its (GVR, perPage, page) tuple
	// into this set (Step 7.6a); the ENGINE boot seed (rePrewarmBoot →
	// seedScopeYielding) drains it together with the apiRef set to seed the
	// top-level per-user resolved-output L1 for every per-binding target
	// BEFORE phase1Done flips. Harvester stays nil when prewarm is off —
	// startup byte-identical to the no-prewarm baseline.
	//
	// FOLDED 2026-07-03 (docs/prewarm-engine-implicit-on-cache-2026-07-03.md):
	// all three gates below are now implicit-on-cache (each returns
	// cache.PrewarmEnabled()), so this conjunction collapses to
	// cache.PrewarmEnabled(). The legacy runPIPSeed errgroup drain that used
	// to consume this harvester is DELETED; the engine boot seed is the ONLY
	// consumer (navHarvester shared by reference with it).
	var navHarvester *navWidgetHarvester
	if cache.PrewarmEnabled() && PrewarmContentEnabled() && PrewarmPIPEnabled() {
		navHarvester = newNavWidgetHarvester()
	}

	// 1.12.7 observability — publish both harvesters for the read-only debug
	// surface and the coverage alarm AS SOON AS THEY EXIST, before the walk
	// runs. Publishing later (at engine wiring) would leave the boot walk's own
	// coverage unobservable, which is the pass #220 regressed on.
	publishHarvestersForInspection(navHarvester, harvester)

	// Path 3.2.2.b (0.30.221) — the deferred apiRef pagination collector.
	// The walker writes jobs here during Phase 1 (cheap mutex append);
	// phase1WarmupWith drains them in a background goroutine AFTER
	// MarkPhase1Done so /readyz flips at the pre-3.2.2 baseline wall-clock
	// even at 50K-composition scale (the 0.30.220 boot-blocking inline
	// regression is structurally gone). Always-on when prewarm is enabled
	// (the 0.30.220 mechanism predicates already gate at COLLECT time on
	// widget shape + .slice.continue, so flag-off widgets pay no cost).
	// nil when cache.PrewarmEnabled()==false — walker falls back to
	// byte-identical-to-pre-3.2.2 page-1-only behaviour.
	var pagCollector *apiRefPaginationCollector
	if cache.PrewarmEnabled() {
		pagCollector = newApiRefPaginationCollector()
	}

	resolver := func(rctx context.Context, root navigationRoot) error {
		// #42 FIX-F seam — advance the config-root index before descending this
		// root so harvested widgets stamp the correct RootIndex (roots resolve
		// sequentially). Nil-safe when navHarvester is nil (prewarm off).
		navHarvester.BeginRoot()
		return resolveNavigationRoot(rctx, root.Root, root.GVR, *saEP, rc, authnNS, harvester, navHarvester, pagCollector)
	}

	// The unified dynamic cohort-prewarm engine. When prewarm is on (and the
	// PIP harvesters exist — the engine shares them), the seed goroutine
	// routes through the engine: it runs the post-sync re-walk (the boot-race
	// fix), builds the BindingsByGVR index over the navigated GVRs, and seeds
	// per-target-GVR-scoped cohorts. engineSeed is the callback
	// phase1WarmupWith invokes at Step 7.6.
	//
	// FOLDED 2026-07-03 (docs/prewarm-engine-implicit-on-cache-2026-07-03.md):
	// PrewarmEngineEnabled() is now implicit-on-cache (== cache.PrewarmEnabled()),
	// and navHarvester != nil iff cache.PrewarmEnabled() && PrewarmContentEnabled()
	// && PrewarmPIPEnabled() (all three now implicit-on-cache). So when
	// navHarvester != nil the engine gate is necessarily true — the engine is
	// the ONLY seed path. The legacy runPIPSeed errgroup fallback is DELETED
	// (its only reachable state, engine-off-cache-on, is now unreachable).
	// Back-out = CACHE_ENABLED=false.
	var engineSeed pipSeedFn
	if PrewarmEngineEnabled() && navHarvester != nil {
		deps := rePrewarmDeps{
			rw:        rw,
			lister:    lister,
			harvester: harvester,
			navHarv:   navHarvester,
			saEP:      *saEP,
			saRC:      rc,
			authnNS:   authnNS,
		}
		engineSeed = func(pctx context.Context) error {
			// #402: the F5 (#131) backstop-elapsed clock moved to the Step 7.6
			// block (steps.seed): the single backstop record lives there.
			//
			// bootDone is closed by the engine's scopeDone callback the
			// instant the BOOT scope finishes — so this goroutine returns at
			// ACTUAL completion (S2), not after the full pipGlobalTimeout.
			bootDone := make(chan struct{})
			var bootErr error
			var closeOnce sync.Once

			// #99 FIX-F / #130 F3b-r2: build the process first-nav latch BEFORE
			// enqueuing the boot scope so seedScopeYielding (deep inside the engine
			// worker) can reach the SAME latch this select awaits. The latch fires
			// the instant EVERY cohort's NAV WIDGETS have seeded (the widget-vs-RA
			// class boundary — F3b-r2 replaced the old RootIndex==0 dashboard
			// segment), or provably has none; this select waits on it instead of
			// the whole boot scope, so /readyz flips WITH every cohort's nav widgets
			// warm rather than at the PHASE1_TIMEOUT backstop with cold cells.
			// bootDone and the scopeDone callback are UNTOUCHED — the boot scope
			// keeps seeding the RA content tail in background after the flip.
			// #262: armFirstNavLatchForSeed also records the readiness backstop
			// deadline (pctx is the seed ctx: min(PHASE1_TIMEOUT, pipGlobalTimeout))
			// on the latch, so the boot pass admits pre-latch learned-class work only
			// within the time left.
			firstNav := armFirstNavLatchForSeed(pctx)

			// Fix v2 / 0.30.248: the engine worker MUST use a process-
			// lifetime ctx, NOT pctx. pctx is the boot-seed orchestration
			// goroutine's bounded ctx; the outer `defer seedCancel()` at
			// the bottom of the runPIPSeed-equivalent goroutine cancels
			// pctx the instant THIS function returns at <-bootDone, which
			// would also kill the engine worker — leaving post-boot
			// scopeKindGVRDiscovered enqueues unprocessed. Trace v2 §1.5
			// + §4 traces the empirical defect.
			//
			// resolveEngineProcessCtx returns the wired engineProcessCtx
			// (set at main.go boot via SetEngineProcessContext(cacheCtx))
			// or — soft-fallback — context.Background() with a one-time
			// slog.Error emit (PM Change #3). Production calls
			// SetEngineProcessContext at boot so the fallback fires only
			// under unit tests or misconfigured environments.
			processCtx := resolveEngineProcessCtx()

			// 1.12.7 F6b — subscribe both harvesters to the cache's GONE
			// verdict BEFORE the boot scope is enqueued, so a deletion
			// observed while the first seed is running is not missed.
			// Registration is idempotent at the cache side (fn pointer), and
			// the harvesters above are process-lived — the engine shares them
			// by reference for the life of the process, which is exactly the
			// retention this hook exists to bound.
			registerHarvesterGoneForgetHook(deps)

			// #1646 — the first-login lane: a new identity class's landing page
			// is built at sign-in by its own bounded worker, outside the
			// fleet-wide prewarm queue. Subscribed here, beside the engine, with
			// the same process-lifetime ctx.
			startFirstLoginLane(processCtx, deps)

			StartPrewarmEngine(processCtx, makeBootScopeHandler(deps), func(s prewarmScope, err error) {
				if s.kind == scopeKindBoot {
					// C-F4R-2: assign bootErr INSIDE closeOnce.Do. F.4's engine-owned
					// requeue makes a SECOND boot completion systematic (a cut chunk-1
					// followed by a completing chunk-2), so the FIRST completion's err
					// is the one bootDone reports; a later completion must not race the
					// :505-512 select's bootErr read. sync.Once serializes the write
					// with the close, and the close is the read's happens-before edge.
					closeOnce.Do(func() {
						bootErr = err
						close(bootDone)
					})
				}
			})
			// Ship 1 enqueues only the BOOT scope. Ship 2 Stage 2 (0.30.247)
			// wires scopeKindGVRDiscovered enqueues via the cache→engine
			// hook fired from discovery_lookup.go; Ship 2 Stage 2.5
			// (0.30.248, this fix) keeps the worker alive past boot so
			// those post-boot enqueues actually get processed.
			prewarmEngineSingleton().enqueueScope(prewarmScope{kind: scopeKindBoot})
			// Wait for boot completion OR pctx cancel — whichever first.
			//
			// LIFETIME CONTRACT (Fix v2, PM Change #5 — the comment that
			// caused the 0.30.247 ship regression is now TRUE):
			// the engine worker IS bound to processCtx (the cacheCtx
			// plumbed via SetEngineProcessContext above), NOT to pctx.
			// So when pctx cancels at engineSeed return (via the outer
			// goroutine's defer seedCancel), the worker survives and
			// continues draining future scopeKindGVRDiscovered enqueues
			// for the process lifetime. The engine genuinely "keeps
			// running for any future Ship 2 enqueues" — under the new
			// SetEngineProcessContext mechanism wired at main.go.
			// #99 FIX-F: unblock readiness on the FIRST of:
			//   - firstNav fired — the rank-1 first-nav segment is warm (or
			//     provably empty). This is the happy path: return nil so the
			//     deferred MarkPhase1Done flips Ready WITH the dashboard warm
			//     while the boot scope seeds the tail in background.
			//   - bootDone — the boot scope finished (or failed) BEFORE the
			//     latch could fire. This happens when the seed aborts early
			//     (roots_list_failed / re-walk error → seedScopeYielding never
			//     runs → latch never fires); return bootErr so a genuine boot
			//     failure still surfaces (and MarkPhase1Done fires the C2
			//     Ready-degraded backstop via the caller's defer).
			//   - pctx.Done() — the PHASE1_TIMEOUT parent / pipGlobalTimeout
			//     child backstop (§F.0/C2). UNCHANGED: readiness is never
			//     withheld forever; on backstop the pod goes Ready-degraded.
			return awaitEngineBootRelease(pctx, firstNav, bootDone, func() error { return bootErr })
		}
	}

	// The engine is the single seed path (implicit-on-cache, fold 2026-07-03).
	// engineSeed is nil only when the harvesters are absent (cache/prewarm
	// off — no prewarm at all); phase1WarmupWith treats a nil seedFn as "flip
	// Ready right after the sync barrier" (Step 8 else branch), the correct
	// byte-identical no-seed behaviour for the cache-off case.
	seedFn := engineSeed

	// Path 3.2 / 0.30.218 — Step 7.5 cluster_list cell pre-warm. Runs
	// BEFORE MarkPhase1Done (the cells must be warm by the time
	// /readyz flips so the first customer /call hits warm cells, not
	// the cold-fallback path). Nil-safe: when CACHE_ENABLED=false /
	// PREWARM_CONTENT_ENABLED=false (no harvested RA set), the hook
	// is no-op.
	var clusterListPrewarm clusterListPrewarmFn
	if harvester != nil {
		clusterListPrewarm = makeClusterListPrewarmFn(harvester, *saEP, rc, authnNS)
	}

	// Path 3.2.2.b (0.30.221) — the post-MarkPhase1Done pagination drain.
	// Closure over the collector + SA credentials so phase1WarmupWith can
	// launch the drain goroutine without knowing about endpoints (same
	// shape as pipSeed). nil when the collector is nil (cache /
	// prewarm OFF) — the drain step is a clean no-op.
	//
	// Task #318 Step 1 — collection robustness composes HERE, inside the
	// SAME post-MarkPhase1Done goroutine (no new loop, no new goroutine):
	//   1. drain the jobs the walk collected normally;
	//   2. run recollectPendingApiRefPaginationJobs — after an informer-settle
	//      delay it re-resolves page-1 for the eligible-but-no-continuation
	//      candidates (the post-storm zero-collection set) and, on continuation,
	//      hands them back to the collector;
	//   3. drain whatever the re-collection produced.
	// The re-collection seams (objects.Get / widgets.Resolve) ride the SA-
	// credentialed ctx, so we wrap dctx with withPhase1SAContext for the pass
	// (symmetric with drainApiRefPaginationJobs' own internal SA wrap).
	var paginationDrain paginationDrainFn
	if pagCollector != nil {
		paginationDrain = func(dctx context.Context) {
			drainApiRefPaginationJobs(dctx, pagCollector.drain(), *saEP, rc)
			// rc is threaded explicitly into the re-collection so its page-1
			// re-resolve carries the SA *rest.Config (nil-rc 500 class —
			// phase1_walker_new.go). The SA ctx wrap supplies the credentialed
			// transport for objects.Get; rc supplies ResolveOptions.RC.
			recollectPendingApiRefPaginationJobs(withPhase1SAContext(dctx, *saEP, rc), pagCollector, rc)
			// Drain any jobs the re-collection produced (a candidate whose
			// settled page-1 retry now signals continuation). Empty when the
			// post-storm window did not apply — a clean no-op.
			drainApiRefPaginationJobs(dctx, pagCollector.drain(), *saEP, rc)
		}
	}

	return phase1WarmupWith(ctx, rw, lister, resolver, contentPrewarm, clusterListPrewarm, seedFn, paginationDrain)
}

// paginationDrainFn is the Path 3.2.2.b (0.30.221) Step 7.7 callback
// that drains the deferred apiRef pagination jobs collected during the
// Phase 1 walk. phase1WarmupWith invokes it on a bounded background
// goroutine AFTER MarkPhase1Done — readiness is already 200; the drain
// fills identity-free widgetContent L1 cells for items 6..N of each
// apiRef+resourcesRefsTemplate widget without blocking /readyz.
//
// Lifecycle bound: paginationDrainTimeout (5 min). The drain dies with
// the process on shutdown via parent ctx cancellation. Outcome is
// log-only — never withholds readiness, never fail-closes; the page-1
// envelope (Put before MarkPhase1Done) covers items 1..5 for every
// widget regardless of drain progress.
//
// nil disables the step (flag-off / tests); production passes a closure
// over the walker's apiRefPaginationCollector + SA credentials.
type paginationDrainFn func(ctx context.Context)

// phase1WarmupWith is the testable core: it takes the watcher, the
// navigation-roots lister, and the per-root resolver as injected
// dependencies. Production wires the real cluster-backed versions;
// the no-hardcode + premature-Ready falsifier tests wire in-memory
// stubs.
//
// It NEVER calls cache.MarkPhase1Done on the error path before the sync
// barrier — Phase1Done must reflect a truly-warm informer set
// (premature-Ready falsifier). MarkPhase1Done is called exactly once,
// after WaitAllInformersSynced returns, regardless of walk errors:
// informer registration already happened, so the registered set IS what
// /readyz should gate on. A walk error (one root failed to resolve) is
// returned for logging but does not by itself withhold readiness — the
// other roots' informers are warm.
// contentPrewarm is the Ship F2 (0.30.125) Step-7.5 callback:
// phase1WarmupWith invokes it AFTER WaitAllInformersSynced and BEFORE
// MarkPhase1Done — behind the 503 readiness gate — so the SA content-
// population pass completes before the pod goes Ready. nil disables the
// step (flag-off / tests); production passes runContentPrewarmPass.
type contentPrewarm func(ctx context.Context)

// pipSeedFn is the Ship PIP (0.30.173) Step-7.6 callback.
//
// LINEAGE — Ship 2 / 0.30.196 → PREWARM-GATED READINESS (2026-07-02):
//   - 0.30.196 RE-WIRED this seed to a BACKGROUND best-effort warm and moved
//     MarkPhase1Done BEFORE it, for COHORT-COUNT-INDEPENDENT readiness: gate
//     only on the cohort-independent substrate (sync barrier + content pass),
//     never on the per-cohort seed. Rationale: a cold nav is served from the
//     in-memory informer substrate (0 apiserver round-trips), so the seed did
//     not carry the cold path. It also removed the not-Ready-forever landmine
//     (the PREWARM_PIP_COHORT_CAP fail-closed branch, DELETED — see runPIPSeed).
//   - 2026-07-02 REVERSES the ready-TIMING half (docs/readiness-gate-prewarm-
//     complete-2026-07-02.md, shape A): empirically (1.5.27 + the #86 aggregate
//     OOM serialize) a cold-but-synced pod serializes/503s the compositions-page
//     fan-out during the prewarm window, so "synced ≠ safe to route" for the
//     heavy composition surface. The seed now runs SYNCHRONOUSLY BEFORE
//     MarkPhase1Done (Step 7.6/8 in phase1WarmupWith) so /readyz gates on
//     prewarm-complete. The cohort-count-independence cost is re-bounded by the
//     seed's OWN pipGlobalTimeout backstop (the flip fires REGARDLESS at
//     min(seed-complete, pipGlobalTimeout) — the landmine guard is PRESERVED,
//     not resurrected). The cohort CAP stays DELETED.
//
// nil disables the step (flag-off / tests); production passes runPIPSeed.
type pipSeedFn func(ctx context.Context) error

func phase1WarmupWith(ctx context.Context, rw *cache.ResourceWatcher, lister rootsLister, resolve rootResolver, contentWarm contentPrewarm, clusterListPrewarm clusterListPrewarmFn, pipSeed pipSeedFn, paginationDrain paginationDrainFn) error {
	log := slog.Default()
	start := time.Now()
	// #397: per-step wall-clock for the prewarm.phase1.readiness_exit line, and
	// the /readyz warming `reason`. Instrumentation only.
	steps := noPhase1StepTimings()
	setPhase1Stage(phase1StageRootsWalk)

	// Step 1 — register the hardcoded meta-query seeds. This is the ONLY
	// place a hardcoded GVR is handed to the watcher at startup. Ship 0
	// / 0.30.222 removed the customresourcedefinitions GVR from this
	// set; Ship 0.5 / 0.30.223 (v6) DELETED the CRD informer entirely.
	// Composition GVRs are discovered by one-shot apiserver discovery
	// (cache.DiscoverGroupResources) invoked synchronously from the
	// walker the first time it reaches a templated apiserver path.
	rw.RegisterMetaQuerySeeds(ctx)

	// Step 2 — (Ship 0 / 0.30.222) the explicit StartCRDWatch call that
	// lived here was DELETED. Ship 0.5 / 0.30.223 (v6) DELETED the CRD
	// informer entirely. Composition GVR discovery is now a synchronous
	// side-effect of the walker's lazyRegisterInnerCallPaths hook
	// (resolve.go:958-961) — for every templated apiserver path the
	// walker invokes cache.AddNavigationDiscoveredGroup(grp) + cache.
	// DiscoverGroupResources(ctx, rc, grp). Diego's invariant 2026-06-01
	// — "no CRD informer if the CRD object itself is not walked in
	// frontend navigation" — is now even more strictly enforced (no
	// CRD informer at all).

	// Step 3 — READ the navigation roots from the frontend ConfigMap
	// (config.json .api.INIT / .api.ROUTES_LOADER → the two named root
	// widget CRs). No hardcoded GVR LIST.
	roots, listErr := lister(ctx)
	if listErr != nil {
		// BOOT-RACE-TOLERANT (shape A, docs/prewarm-boot-race-tolerant-2026-07-03.md
		// §2.2): SOFTENED — this branch no longer GIVES UP on warming. When
		// the config-vars ConfigMap is absent at boot (snowplow booted before
		// the frontend), the eager read finds nothing; we LOG + PROCEED, and
		// the config-vars ConfigMap informer (StartConfigVarsWatch) is the
		// authority that DRIVES a scopeKindBoot re-walk the instant the
		// ConfigMap lands — before OR after the readiness backstop, with zero
		// pod restart (§2.6 any-boot-order tolerance).
		//
		// HARD-2 — READINESS FLIP POINT PRESERVED. The prior branch had its
		// OWN early WaitAllInformersSynced + MarkPhase1Done + return, a
		// SEPARATE flip point that bypassed the Step 7.6 defer. Removing that
		// early flip does NOT advance the flip; it makes the roots-absent path
		// fall through to the SAME Step 7.6 defer-MarkPhase1Done (or the PIP-off
		// else) that every other path uses. Steps 4-7 run over the (empty)
		// roots set + the meta-query seeds exactly as before — the sync barrier
		// (Step 7) and the flip (Step 7.6/8) are unchanged and byte-identical
		// for the deps-present-at-boot path (this branch is not even entered
		// then). project_readyz_gates_on_prewarm_complete is intact.
		log.WarnContext(ctx, "phase1.warmup.roots_list_failed",
			slog.String("subsystem", "cache"),
			redact.UpstreamErr(listErr),
			slog.String("effect", "no roots to walk YET; the config-vars ConfigMap informer will drive a "+
				"scopeKindBoot re-walk when the ConfigMap appears (self-heal, no restart); "+
				"lazy register-on-navigation still covers GVRs on first request meanwhile"),
		)
		// roots stays nil → Steps 4-6 are no-ops over an empty set; Step 7
		// syncs the meta-query seeds; Step 7.6 flips readiness at the normal
		// (unchanged) point. Do NOT early-return / early-flip here.
		roots = nil
	}

	log.Info("phase1.warmup.roots_discovered",
		slog.String("subsystem", "cache"),
		slog.Int("roots_count", len(roots)),
	)

	// Step 4 — recursively resolve each navigation root under SA identity.
	// The resolution's inner-call walk auto-registers an informer per
	// touched GVR (lazyRegisterInnerCallPaths) and — for every templated
	// apiserver path — invokes cache.DiscoverGroupResources to register
	// every composition GVR in the encountered group (Ship 0.5 / v6).
	// Output discarded. Resolution errors are collected, not fatal: one
	// broken root must not block warming the rest.
	//
	// 1.12.7 / #220 — OPEN the coverage pass before the first root: it clears
	// the per-pass reach set so what this pass reaches is recorded from empty.
	// It does NOT roll the baseline or the forget window — those are promoted at
	// the completed evaluation below, so a partial pass can never install itself
	// as the baseline the next collapse is compared against. Both drivers go
	// through this one function, on the published instance recordWalkCoverage
	// reads. Inert for curRoot on this path — the constructor already starts it
	// at -1 and the boot walk runs once.
	beginWalkCoveragePass()

	var walkErr error
	resolved := 0
	for _, root := range roots {
		if ctx.Err() != nil {
			walkErr = ctx.Err()
			break
		}
		if err := resolve(ctx, root); err != nil {
			log.WarnContext(ctx, "phase1.warmup.root_resolve_failed",
				slog.String("subsystem", "cache"),
				slog.String("root", rootKey(root.Root)),
				redact.UpstreamErr(err),
			)
			if walkErr == nil {
				walkErr = err
			}
			continue
		}
		resolved++
	}

	// 1.12.7 / #220 — observe this pass's coverage. OUTCOMES, because a boolean
	// cannot express the first one: with no roots (the config-vars ConfigMap
	// absent at boot, `roots = nil` above) this driver walked NOTHING, and the
	// shipped `resolved == len(roots)` evaluated 0 == 0 and reported a completed
	// pass that never ran. The classification is on len(roots) == 0, not
	// roots == nil: the lister can legitimately return a non-nil empty slice,
	// and that shape would otherwise be left unclassified and fall through to
	// "completed". This driver never resumes — a roots-absent boot means there
	// was nothing to walk, which is its own counter and not a reuse. COMPLETED
	// means every root resolved and ctx never expired; a pass that lost a root
	// legitimately reaches less and publishes its figures without alarming.
	outcome := walkPassNoRoots
	if len(roots) > 0 {
		outcome = walkPassPartial
		if walkErr == nil && resolved == len(roots) {
			outcome = walkPassCompleted
		}
	}
	recordWalkCoverage(resolved, outcome)

	// Step 5 — (Ship 0.5 / 0.30.223, v6) DELETED. The pre-v6 path
	// invoked a CRD-store re-scan here to close the CRD-
	// informer initial-LIST replay-vs-discover race. v6 deletes the
	// CRD informer entirely; DiscoverGroupResources is a synchronous
	// transaction inside lazyRegisterInnerCallPaths, so there is no
	// replay window, no race, and nothing to reconcile. Composition
	// informers spawned during Step 4 are already in rw.informers by
	// the time Step 4 returns.

	steps.walk = time.Since(start)
	setPhase1Stage(phase1StageInformerSync)
	syncStart := time.Now()

	// Step 6 — let the registered set settle. A composition informer's
	// initial LIST runs asynchronously even though its EnsureResource-
	// Type registration is synchronous. Poll RegisteredGVRs until it
	// stops growing for one settle window, bounded by ctx.
	settleRegisteredSet(ctx, rw)

	// Step 7 — the Phase 1 sync barrier. Block until every registered
	// informer (meta-query seeds + resolution-discovered + CRD-watch-
	// spawned) reaches HasSynced, bounded by ctx.
	syncErr := rw.WaitAllInformersSynced(ctx)
	// Step 7.1 — #1233: every step below writes the cache, and the store admits
	// no write of a resolve that began on an incomplete RBAC snapshot. The RBAC
	// informers can be synced while the complete snapshot is not published yet
	// (the initial publish runs under the rebuild slot), so wait for the publish
	// itself, or a unit resolved now would be refused and never redone (#506).
	if err := cache.WaitRBACSnapshotComplete(ctx); err != nil {
		log.WarnContext(ctx, "phase1.rbac_snapshot_incomplete",
			slog.String("subsystem", "cache"),
			redact.UpstreamErr(err),
			slog.String("effect", "the content prewarm and the seeds below write nothing until the RBAC snapshot completes"),
		)
	}
	steps.syncWait = time.Since(syncStart)

	// Step 7.5 — Ship F2 (0.30.125): the SA content-population pass. Runs
	// AFTER the sync barrier (the informers it resolves against are warm)
	// and BEFORE MarkPhase1Done (still behind the 503 readiness gate — the
	// pod goes Ready only once the content cache is warm). nil when
	// PREWARM_CONTENT_ENABLED is off — flag-off this is byte-identical to
	// 0.30.124. The pass is best-effort: any failure is logged inside
	// runContentPrewarmPass and never blocks readiness.
	if contentWarm != nil {
		setPhase1Stage(phase1StageContentPrewarm)
		contentStart := time.Now()
		contentWarm(ctx)
		steps.content = time.Since(contentStart)
	}

	// Step 7.5 (Path 3.2 / 0.30.218) — cluster_list cell pre-warm. Runs
	// BEFORE MarkPhase1Done so the first customer /call after readiness
	// flip hits warm cluster_list cells, not the cold-fallback path.
	// Bounded by 60s (api.ClusterListPrewarmTimeout); on timeout
	// MarkPhase1Done fires regardless — the cluster_list cold-fallback
	// path covers any unwarmed cell at /call time. nil-safe when
	// cache off / no harvester.
	if clusterListPrewarm != nil {
		setPhase1Stage(phase1StageClusterListPrewarm)
		clusterListStart := time.Now()
		clusterListPrewarm(ctx)
		steps.clusterList = time.Since(clusterListStart)
	}

	// Step 7.6 — Ship PIP (0.30.173): the per-identity prewarm seed. Seeds
	// the per-user resolved-output L1 (top-level restactions + widgets cache
	// classes) for EVERY enumerated RBAC cohort. nil when PIP is off —
	// flag-off this is byte-identical to 0.30.172.
	//
	// PREWARM-GATED READINESS (2026-07-02, docs/readiness-gate-prewarm-complete-2026-07-02.md,
	// shape A): the seed runs SYNCHRONOUSLY here — BEFORE MarkPhase1Done
	// (Step 8) — so /readyz cannot flip 200 until the per-cohort first-nav L1
	// is warm. K8s withholds the pod from Service endpoints until then, so the
	// frontend is never routed to an informer-synced-but-cold pod that would
	// serialize/503 the compositions-page fan-out under the #86 aggregate OOM
	// gate. This REVERSES the Ship-2/0.30.196 background-rewire (which flipped
	// Ready BEFORE the seed to make boot cohort-count-independent); the Q4
	// backstop below re-bounds boot so the reversal cannot resurrect the
	// not-Ready-forever landmine.
	//
	// C2 BACKSTOP (fire-regardless, MANDATORY — mirrors clusterListPrewarm's
	// "MarkPhase1Done fires regardless" and Step 7.5). MarkPhase1Done is in a
	// DEFER placed BEFORE the seed call, so it fires on EVERY exit of this
	// block — normal seed return, seed error, ctx/pipGlobalTimeout expiry, OR
	// a panic unwinding through the recover. A stuck/panicking seed therefore
	// yields Ready-degraded (serve cold, foreground-resolve-on-miss per #41),
	// NEVER not-Ready-forever. The recover runs first (inner defer), then the
	// MarkPhase1Done defer — so the flip cannot be bypassed by a panic.
	//
	// C3 CTX: the seed shares the Phase1Warmup ctx (bounded by pipGlobalTimeout
	// via a child), NOT a context.Background() derivative. Safe under shape A
	// because Phase1Warmup no longer returns until the seed completes, so
	// main.go's p1Cancel (deferred to Phase1Warmup's return) cannot cancel the
	// seed ctx mid-seed. pipGlobalTimeout is the seed's own budget → Ready
	// flips at min(seed-complete, pipGlobalTimeout).
	if pipSeed != nil {
		func() {
			// F5 (#131): anchor the seed-block clock BEFORE the defers, so the
			// exit recorder (steps.seed, also the #402 single backstop record's
			// elapsed) covers a panic too (seedStart below is not yet in scope at
			// defer-declaration time).
			panicStart := time.Now()
			// C2: guaranteed flip — runs on normal return, error, timeout, AND
			// after a panic-recover. Innermost so it is the LAST deferred to run.
			defer cache.MarkPhase1Done()
			// #397: the readiness-exit record runs immediately BEFORE the flip
			// (#402: and it is the single site that records the F5 backstop for
			// this release)
			// (after the recover below), on every exit of this block.
			// Classification and recording both run inside recordPhase1SeedExit's
			// once + recover guard, so no panic from the instrumentation can
			// escape this defer chain (MarkPhase1Done still runs last, as
			// before). The ctx errors are captured the
			// instant pipSeed returns — by the time this defer runs, the
			// seedCancel defer has already cancelled seedCtx.
			var (
				parentErrAtExit  error
				seedCtxErrAtExit error
				seedErr          error
				seedPanicked     bool
			)
			setPhase1Stage(phase1StageBootSeed)
			defer func() {
				steps.seed = time.Since(panicStart)
				recordPhase1SeedExit(parentErrAtExit, seedCtxErrAtExit, seedErr, seedPanicked, time.Since(start), steps)
			}()
			defer func() {
				if r := recover(); r != nil {
					seedPanicked = true
					log.ErrorContext(ctx, "phase1.seed.panic",
						slog.String("subsystem", "cache"),
						slog.Any("panic", r),
						slog.String("effect", "per-cohort SYNC seed aborted; readiness flips to "+
							"Ready-DEGRADED (backstop) — first /call per cohort falls back to per-user resolve"),
					)
					// F5 (#131): a panicking seed is the WORST failure mode. #402:
					// its backstop (reason seed_panic) is recorded once by the
					// exit recorder in the defer above, not here.
				}
			}()
			// Bound the SYNC seed by pipGlobalTimeout (its own existing budget,
			// no new env) as a child of the warmup ctx (C3). On expiry the seed
			// ctx cancels, the seed returns best-effort, and the MarkPhase1Done
			// defer flips Ready-degraded regardless (Q4 backstop).
			seedCtx, seedCancel := context.WithTimeout(ctx, pipGlobalTimeout)
			defer seedCancel()
			seedCtx = xcontext.BuildContext(seedCtx, xcontext.WithLogger(slog.Default()))
			seedStart := time.Now()
			seedErr = pipSeed(seedCtx)
			parentErrAtExit, seedCtxErrAtExit = ctx.Err(), seedCtx.Err()
			if err := seedErr; err != nil {
				log.WarnContext(seedCtx, "phase1.seed.sync_incomplete",
					slog.String("subsystem", "cache"),
					redact.UpstreamErr(err),
					slog.String("effect", "readiness flips (backstop); first /call per affected "+
						"cohort falls back to per-user resolve"),
					slog.Int64("elapsed_ms", time.Since(seedStart).Milliseconds()),
				)
				// F5 (#131): the loud backstop signal (ERROR + expvar) for this
				// release is recorded ONCE by recordPhase1SeedExit in the defer
				// above, with the most specific cause (#402) — not here, where a
				// deadline (pctx.Err()) or boot error was counted a second time.
			}
		}()
	} else {
		// PIP off — nothing to seed; flip Ready right after the sync barrier +
		// content pass (byte-identical to the pre-gate flip point for this case).
		recordPhase1ReadinessExit(phase1ExitNoneConfigured, "", time.Since(start), steps)
		cache.MarkPhase1Done()
	}

	// Step 7.7 — Path 3.2.2.b (0.30.221) — the deferred apiRef pagination
	// drain. Runs AFTER MarkPhase1Done (Step 8 above) on a bounded
	// background goroutine — readiness is already 200; the drain fills
	// identity-free widgetContent L1 cells for items 6..N of each
	// apiRef+resourcesRefsTemplate widget without blocking /readyz.
	//
	// Path 3.2.2 (0.30.220) HARD REVERT root cause was that this work
	// ran INLINE on the Phase 1 walker goroutine; at 50K-composition scale
	// the per-widget pagination (up to 500 pages × ~125–500ms wall-clock
	// each) extended the walk past the kubelet startup probe budget so
	// the pod never became Ready. The MECHANISM (iterateApiRefPages) was
	// empirically validated correct — only the scheduling was wrong.
	//
	// Lifecycle bound: paginationDrainTimeout (5 min). The drain goroutine
	// is self-terminating (bounded by paginationDrainTimeout) and dies
	// with the process on shutdown — not a leak. A panic inside the drain
	// is recovered so a single bad job cannot crash the process. Outcome
	// is log-only; the page-1 envelope (Put before MarkPhase1Done) covers
	// items 1..5 for every widget regardless of drain progress.
	//
	// nil when cache.PrewarmEnabled()==false / tests — clean no-op.
	if paginationDrain != nil {
		go func() {
			defer func() {
				if r := recover(); r != nil {
					log.ErrorContext(ctx, "phase1.pagination_drain.panic",
						slog.String("subsystem", "cache"),
						slog.Any("panic", r),
						slog.String("effect", "background apiRef pagination drain aborted; "+
							"readiness UNAFFECTED (already 200) — page-1 cells still correct, "+
							"items 6..N fall back to per-user serve-time resolve"),
					)
				}
			}()
			drainCtx, drainCancel := context.WithTimeout(context.Background(), paginationDrainTimeout)
			defer drainCancel()
			// Same logger-injection rationale as the PIP seed above
			// (xcontext.Logger's hardcoded slog.LevelDebug fallback when
			// the ctx carries no logger). Level-only — log content unchanged.
			drainCtx = xcontext.BuildContext(drainCtx, xcontext.WithLogger(slog.Default()))
			paginationDrain(drainCtx)
		}()
	}

	log.Info("phase1.warmup.completed",
		slog.String("subsystem", "cache"),
		slog.Int("roots_total", len(roots)),
		slog.Int("roots_resolved", resolved),
		slog.Int("informers_registered", rw.RegisteredCount()),
		slog.Int64("elapsed_ms", time.Since(start).Milliseconds()),
		slog.Bool("sync_ok", syncErr == nil),
	)

	if walkErr != nil {
		return walkErr
	}
	return syncErr
}

// phase1SettleWindow is how long RegisteredGVRs must stay constant
// before the walk's registered set is considered settled.
const phase1SettleWindow = 750 * time.Millisecond

// phase1SettlePoll is the poll cadence for the settle check.
const phase1SettlePoll = 150 * time.Millisecond

// settleClock (#1166) is the clock settleRegisteredSet keeps its window on: the
// stableSince stamp, the poll ticker and the window's age are all read from it.
// nil is the wall clock (clock.RealClock: time.Now, time.NewTicker, time.Since),
// which is all production ever uses. A test installs a virtual clock so the same
// window logic runs on exact instants instead of 750 ms of real time per pass.
var settleClock atomic.Pointer[clock.WithTicker]

func settleClockOrReal() clock.WithTicker {
	if c := settleClock.Load(); c != nil {
		return *c
	}
	return clock.RealClock{}
}

// settleRegisteredSet polls the watcher's registered-GVR count until it
// holds steady for phase1SettleWindow, or ctx is cancelled. This lets
// the CRD-watch's asynchronous per-GVR registrations land before the
// sync barrier snapshots the informer set.
func settleRegisteredSet(ctx context.Context, rw *cache.ResourceWatcher) {
	clk := settleClockOrReal()
	last := rw.RegisteredCount()
	stableSince := clk.Now()
	t := clk.NewTicker(phase1SettlePoll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			now := rw.RegisteredCount()
			if now != last {
				last = now
				stableSince = clk.Now()
				continue
			}
			if clk.Since(stableSince) >= phase1SettleWindow {
				return
			}
		}
	}
}

// rootKey renders a navigation-root CR's namespace/name for logging.
func rootKey(root *unstructured.Unstructured) string {
	if root == nil {
		return "<nil>"
	}
	ns := root.GetNamespace()
	if ns == "" {
		return root.GetName()
	}
	return ns + "/" + root.GetName()
}

// phase1MaxWalkDepth bounds the recursive widget-tree descent. The portal
// navigation tree is shallow (Root -> Route -> Page -> Row/Column ->
// DataGrid/Table is ~5 levels); this cap is a defensive guard against a
// pathological CR graph that the visited-set somehow fails to dedupe. It
// is NOT a per-resource policy — it is a uniform recursion-safety bound.
const phase1MaxWalkDepth = 32

// resolveNavigationRoot resolves one navigation-root CR through the
// STANDARD widget resolver under the snowplow SA identity, then
// RECURSIVELY walks the resolved widget tree (0.30.105). The resolved
// output is discarded — Phase 1 is discovery-only. The resolution's side
// effects (informer auto-registration via lazyRegisterInnerCallPaths,
// CRD-watch group feed) are the whole point.
//
// The SA credentials are injected so the standard resolver runs unchanged
// under SA identity:
//   - xcontext.WithUserConfig(saEP): the endpoint shape the resolver
//     expects on the context (it carries the SA apiserver URL).
//   - xcontext.WithUserInfo({snowplow SA}): the resolver requires an
//     identity on the context.
//   - cache.WithInternalEndpoint(&saEP): the RESTAction resolver's
//     non-UAF inner-call endpoint resolution returns the SA endpoint
//     instead of looking up a (non-existent) `<sa>-clientconfig` Secret.
//   - cache.WithInternalRESTConfig(saRC): the LOAD-BEARING 0.30.103 fix.
//     saRC is the SA *rest.Config built by main.go from
//     rest.InClusterConfig — it carries the SA bearer token and CA with
//     the correct in-cluster semantics. The resolver's object-fetch sites
//     (objects.Get, resourcesrefs.Resolve) use it verbatim via
//     cache.ClientConfigFor instead of rebuilding a client from saEP
//     through kubeconfig.NewClientConfig.
//
// withSAIdentityContext is the IDENTITY part of withPhase1SAContext: the SA
// UserConfig, the canonical SA UserInfo, the internal endpoint and the internal
// REST config — exactly what objects.Get needs to serve an informer object
// under the SA (filterGetByRBAC) or fall through to the apiserver with the SA's
// credentials. It installs none of the walk/seed machinery (serve watcher,
// fallthrough scope, seed loopback token).
//
// #647: the resident enumeration (enumerateResident — the RBAC-shift reseed,
// the learned-class seed, the #258 rotated-target filter) uses it for the
// RESTAction target-GVR lookup only. That lookup is identity-free discovery
// ("which GVR does this RESTAction gate its LIST on"), the same read the boot
// precompute makes under withPhase1SAContext; without an identity the
// fail-closed RBAC filter refused every RESTAction and every RA unit was
// dropped. It never wraps a per-user serve.
func withSAIdentityContext(ctx context.Context, saEP endpoints.Endpoint, saRC *rest.Config) context.Context {
	opts := []xcontext.WithContextFunc{
		xcontext.WithUserConfig(saEP),
		xcontext.WithLogger(slog.Default()),
	}
	// The CANONICAL SA username: derived from the JWT `sub` claim of the
	// projected SA token saEP already carries. Without it (token absent /
	// malformed) Phase 1 still runs — it is best-effort warmup — but the
	// RBAC evaluator then has no SA subject to match; that degraded case
	// is logged at the call site (resolveNavigationRoot / the lister).
	if u, ok := phase1SAUsername(saEP.Token); ok {
		opts = append(opts, xcontext.WithUserInfo(jwtutil.UserInfo{Username: u}))
	}
	rctx := xcontext.BuildContext(ctx, opts...)
	rctx = cache.WithInternalEndpoint(rctx, &saEP)
	return cache.WithInternalRESTConfig(rctx, saRC)
}

// withPhase1SAContext builds the SA-credentialed context Phase 1
// resolution runs under. It is the SINGLE place the SA identity +
// internal-dispatch markers are installed, shared by the navigation-root
// lister (the ConfigMap read + root-CR fetch) and resolveNavigationRoot
// (the per-root recursive walk) so both run under exactly one identity.
//
// The context it installs:
//   - xcontext.WithUserConfig(saEP)   — the endpoint shape the resolver
//     expects on the context.
//   - xcontext.WithUserInfo({canonical SA username}) — the identity. The
//     username is the CANONICAL `system:serviceaccount:<ns>:<name>` form
//     (0.30.108) so rbac.EvaluateRBAC's ServiceAccount-kind subject
//     matcher can connect Phase 1's identity to the snowplow SA's real
//     ClusterRoleBinding (`*/*` get/list/watch). Derived from the SA
//     token's JWT `sub` claim — see phase1SAUsername.
//   - cache.WithInternalEndpoint(&saEP) — the RESTAction resolver's
//     non-UAF inner-call endpoint resolution returns the SA endpoint
//     instead of looking up a (non-existent) `<sa>-clientconfig` Secret.
//   - cache.WithInternalRESTConfig(saRC) — the SA *rest.Config built by
//     main.go from rest.InClusterConfig; the resolver's object-fetch
//     sites (objects.Get, resourcesrefs.Resolve) use it verbatim instead
//     of rebuilding a client from saEP through kubeconfig.NewClientConfig
//     (the LOAD-BEARING 0.30.103 fix — the SA's raw-PEM CA cannot survive
//     the base64/cert-only kubeconfig path).
func withPhase1SAContext(ctx context.Context, saEP endpoints.Endpoint, saRC *rest.Config) context.Context {
	rctx := withSAIdentityContext(ctx, saEP, saRC)
	// #121 1a — attach the shared watcher so the internal-dispatch LIST path
	// (dispatchViaInternalRESTConfig) can serve a servable GVR's LIST from the
	// synced informer indexer instead of a live 27.5s/60K paged apiserver LIST
	// (the boot-walk deadline-cut root cause). PREWARM-SCOPED: only this SA
	// walk/seed context carries it; per-user /call never does, so the customer
	// dispatch path is byte-identical. nil-safe (cache.Global() may be nil
	// under CACHE_ENABLED=false → WithServeWatcher returns ctx unchanged →
	// the live LIST runs as today).
	rctx = cache.WithServeWatcher(rctx, cache.Global())
	// Gate 1 (0.30.201-diag) — stamp the boot-prewarm-walk fallthrough scope so
	// the existing RecordApiserverFallthrough calls on the discovery-walk path
	// (KindFor at resourcesrefs/resolve.go, informer-not-synced/not-servable at
	// informer_dispatch.go) become LIVE during boot and land in
	// snowplow_apiserver_fallthrough_cells keyed "boot-prewarm-walk|<gvr>|
	// <reason>". Without this the walk context carries no scope
	// (fallthrough_ctx.go lists "Phase 1 walker" as a non-/call path) so those
	// recorders no-op and the Gate-1 sub-cause discrimination (discovery vs
	// informer-sync vs resolved-but-empty) would be blind.
	//
	// #42 Option-2 — this scope is now ALSO LOAD-BEARING for a behavioral gate:
	// apiref.shouldServeRAFullList EXCLUDES ScopeBootPrewarmWalk from the Ship-4a
	// unpaginated first-sight (the discovery walk harvests only nav STRUCTURE,
	// so the 60K unpaginated materialization is pure waste that blows the
	// PHASE1_TIMEOUT budget). DO NOT delete this stamp believing it
	// diagnostic-only — removing it re-introduces the ~411s re-walk. The
	// per-cohort SEED runs under this same rctx but OVERRIDES the scope with
	// ScopeBootPrewarmSeed (withCohortSeedContext) so its 4a full-list pin is
	// preserved.
	rctx = cache.WithFallthroughScope(rctx, cache.ScopeBootPrewarmWalk)
	// Ship 0.30.127 — FORK B (deliberate, Diego-confirmed). The
	// discovery walk does NOT mark its context cache.WithPrewarmIterSerial,
	// so the RESTAction resolver runs its inner-call iterator fan-out at
	// the DEFAULT bounded parallelism — iterParallelism(ctx) = GOMAXPROCS,
	// hard-capped at 32 (resolve.go). With phase1IteratorCap deleted this
	// ship, that bounded errgroup (g.SetLimit(iterParallelism(ctx))) IS
	// the storm guard for the now-uncapped iterator expansion — a real
	// [1,32] bound, not unbounded. The F2 content pass is the opposite:
	// it DOES set WithPrewarmIterSerial (iterParallelism = 1) because it
	// materializes the 49K-row JSON and is the genuine OOM risk. Fork B:
	// discovery = default-bounded-parallel, content pass = serial. The
	// cache.WithPhase1Resolution marker was REMOVED this ship — its sole
	// consumer (phase1IteratorCap) is gone, so the marker is dead.
	//
	// #57 (C-a) — SEED LOOPBACK TOKEN. The prewarm seed runs under the SA
	// identity but historically carried NO xcontext.WithAccessToken, so a
	// nested loopback `/call` api-step (a literal /call?... path with the
	// snowplow-endpoint EndpointRef) re-entered snowplow's own JWT-gated
	// /call with no Authorization → 401 "missing authorization header" →
	// the nested RA never warmed (rca-prewarm-nested-loopback-jwt §1-3).
	// The SA's apiserver token is the WRONG issuer for snowplow's
	// jwtutil.Validate (§4); the seed must present an authn-ISSUED JWT.
	// seedTokenProvider (wired from main.go to the authn.Client) fetches
	// one.
	//
	// #1530 — the context carries the token's SOURCE, not the token: the
	// bearer-carrying stage asks it, under its own context, once the bearer
	// decision says it carries one (restactions/api stageBearer). Before, the
	// token was fetched HERE, with a backoff bounded only by this context: every
	// SA context (the navigation-root read first) waited for authn as long as it
	// lasted, and with authn unavailable for all of PHASE1_TIMEOUT the lister
	// read the frontend ConfigMap on an expired context (the sandbox lost every
	// boot's whole Phase 1 that way). DEGRADE-not-fail (C-a) is unchanged: a
	// stage whose token cannot be had runs token-less (WARN + the expvar), and
	// the next stage that needs it, and the next config-vars re-drive, ask again.
	rctx = installSeedLoopbackTokenSource(rctx)
	// #720 — every phase-1 SA context is a PREWARM context: its callers are the
	// boot discovery walk, the post-Ready apiRef pagination drain and its
	// re-collection pass, the nav-root lister and the prewarm engine's re-walk.
	// None is a customer /call. Stamp WithPrewarmPath HERE, once, so a root
	// built through this builder cannot classify as a customer:
	//   - the nested-resolve admission gate (nested_resolve_bound.go) lets a
	//     customer tree bypass the memory ceiling; before this stamp the
	//     pagination drain (a context.Background() root, phase1_walk.go's drain
	//     goroutine → drainApiRefPaginationJobs) carried no marker and its
	//     page-N widget resolves bypassed the cap as "customers";
	//   - #563 attribution: WithPrewarmPath is the marker of "a prewarm walk,
	//     not a served request". The drain resolves the SAME walk's page-N
	//     jobs, so it belongs in the walk's prewarm-path cell, not in serve
	//     (and not in a background origin, which would also opt it into the
	//     refresher's #268/#269 re-gate semantics it does not need: this ctx
	//     is the SA identity, ServesUnnarrowed). A caller that names a
	//     background origin (the engine re-walk) keeps it: RefDenialOrigin
	//     reads the origin first.
	rctx = cache.WithPrewarmPath(rctx)
	return rctx
}

// seedTokenAcquirerCur is the shared acquisition of the seed's authn-issued JWT for the nested loopback /call
// (seed_token_acquirer.go). Wired ONCE at startup (main.go) to the authn.Client's Token method; nil when authn is
// not configured (then the seed runs token-less, the pre-#57 behaviour). Mirrors SetCustomerInflightHook /
// SetRefreshHook — a package-level injection, not a threaded parameter.
var (
	seedTokenProviderMu  sync.RWMutex
	seedTokenAcquirerCur *seedTokenAcquirer
)

// SetSeedLoopbackTokenProvider wires the seed's authn-token provider. Safe to call multiple times (later calls
// replace, with a fresh acquisition state). A nil fn disables the source (seed runs token-less — the pre-#57
// degrade posture).
func SetSeedLoopbackTokenProvider(fn func(ctx context.Context) (string, error)) {
	seedTokenProviderMu.Lock()
	defer seedTokenProviderMu.Unlock()
	if fn == nil {
		seedTokenAcquirerCur = nil
		return
	}
	seedTokenAcquirerCur = newSeedTokenAcquirer(fn)
}

// seedLoopbackTokenErrTotal counts failed token exchanges on the seed path (C-a observability; #1531: one per failed
// exchange of the shared acquisition, not one per asking stage nor per context build).
var seedLoopbackTokenErrTotal atomic.Uint64

// SeedLoopbackTokenErrTotal exposes the C-a degrade counter (expvar-published
// in the metrics block + read by the falsifier).
func SeedLoopbackTokenErrTotal() uint64 { return seedLoopbackTokenErrTotal.Load() }

// installSeedLoopbackTokenSource puts on ctx the source a bearer-carrying stage asks for the authn-issued token
// (#1530), and asks nothing itself: building a prewarm context never waits for authn. No provider wired (authn not
// configured) leaves ctx unchanged: such stages run token-less, the pre-#57 posture.
//
// The source is the shared acquisition (seedTokenAcquirer.ask): a stage that needs the token waits, within its own
// context, for the one exchange every asking stage shares, tried again while authn is not yet serving (the rt8rv
// boot race); the provider (authn.Client.Token) then serves later asks from its cache until shortly before the JWT
// expires. A stage whose context ends first runs token-less (the C-a degrade); nothing that does not need the token
// waits for it.
func installSeedLoopbackTokenSource(ctx context.Context) context.Context {
	seedTokenProviderMu.RLock()
	acq := seedTokenAcquirerCur
	seedTokenProviderMu.RUnlock()
	if acq == nil {
		return ctx // authn not configured — token-less seed (pre-#57 behaviour)
	}
	return loopbacktoken.WithSource(ctx, acq.ask)
}

func resolveNavigationRoot(ctx context.Context, root *unstructured.Unstructured, gvr schema.GroupVersionResource, saEP endpoints.Endpoint, saRC *rest.Config, authnNS string, harvester *contentPrewarmHarvester, navHarvester *navWidgetHarvester, pagCollector *apiRefPaginationCollector) error {
	rctx := withPhase1SAContext(ctx, saEP, saRC)
	// #643 PR-B2 (architect ruling (b)) — the pre-engine phase1 boot walk
	// carries the SAME engine-wide declined-external set as every engine scope,
	// so it marks the external widgets it resolves (observed touch only) and
	// the engine's boot re-walk, seconds later and still before Ready, replays
	// them instead of re-dialling. I-6 holds: this is a prewarm root, never a
	// /call or the refresher. Inert under Disabled().
	rctx = cache.WithSeedDeclinedExternalSet(rctx, cache.EngineDeclinedExternalSet())
	// #214 / #643 PR-B2 — this prewarm ROOT is marked as a prewarm walk: before
	// that the phase1 walk carried no marker at all, so cache.RefDenialOrigin
	// read it as a customer (its resourceRef denials WARNed as serve and its
	// external fetches counted as driver=serve). #720 moved the
	// cache.WithPrewarmPath stamp into withPhase1SAContext above, so every
	// phase-1 SA root (this walk, the pagination drain, its re-collection, the
	// engine re-walk) carries it from ONE place; the driver-level arm
	// (nested_bound_driver_ctx_720_test.go) goes RED if it is removed there.

	// Ship 0.30.232: type-safe construction via newPhase1Walker. rc is now
	// a REQUIRED positional parameter — the compiler enforces every
	// construction site supplies it, eliminating the recurring nil-rc
	// surface that produced six HARD REVERTs (0.30.226 → 0.30.231). See
	// phase1_walker_new.go for the constructor contract.
	w := newPhase1Walker(saRC, authnNS,
		withApiRefHarvester(harvester),
		withNavWidgetHarvester(navHarvester),
		withPagCollector(pagCollector),
	)
	// Ship G (0.30.16x): gvr is threaded from the lister
	// (listNavigationRootsFromConfigMap, phase1_roots.go) which parses
	// it from the templatesv1.ObjectReference each /call URL decoded
	// into. This is the EXACT same parse objects.Get + the dispatcher
	// use (util.ParseGVR), so the content-key shape MATCHES the
	// serve-time key composed by widgets.go from got.GVR — admin and
	// cyberjoker requesting the same root via dispatcher will hit the
	// SAME cell.
	//
	return w.walkRoot(rctx, root, gvr)
}

// walkRoot is the ONE entry of a walk into a navigation root, shared by the
// phase-1 walk (resolveNavigationRoot) and the engine's boot re-walk
// (rePrewarmBootScoped), so the two cannot choose different paginations (#966
// review F2). The root has no /call Path of its own: the frontend requests it
// with no page/perPage, so prewarmPaginationFor("") is the unpaginated
// (-1,-1), and the walk both resolves the root and keys its cell with it.
func (w *phase1Walker) walkRoot(ctx context.Context, root *unstructured.Unstructured, gvr schema.GroupVersionResource) error {
	// #1646 — the nav roots, in the order entered (INIT first): the first-login
	// lane's declared tree starts at INIT.
	w.navWidgetHarvester.noteRoot(gvr, root.GetNamespace(), root.GetName())
	return w.walk(ctx, root, gvr, 0, prewarmPaginationFor(ctx, ""), nil, walkOwner{})
}

// walkChild is the ONE entry of a walk into a child widget reached through a
// resourcesRefs item, shared by the page-1 children loop (descendChildren) and
// the deep-page drain's children loop (iterateApiRefPages), so the two cannot
// choose different paginations (#966 review F2). got is the child CR the
// caller fetched; the child's pagination comes from child.Path — the URL the
// browser requests for it — and the walk resolves AND keys with it.
//
// extras (#1792) are the request extras the child is reached with: its ref's
// own, narrowed to the keys it declares (childWalkExtras).
// parent names the walked widget the harvested seed entry belongs to
// ("" for none: an entry no walk of a parent prunes).
func (w *phase1Walker) walkChild(ctx context.Context, child navChildRef, got objects.Result, depth int, extras map[string]any, parent walkOwner) error {
	return w.walk(ctx, got.Unstructured, got.GVR, depth+1, prewarmPaginationFor(ctx, child.Path), extras, parent)
}

// Ship 0.30.127: the per-(parent,GVR) sample cap — phase1PerGVRSampleLimit,
// parentScopedGVRKey, the phase1Walker.gvrSamples field, and the FAL-126
// falsifier — were ALL DELETED. That count-cap heuristic (0.30.105,
// re-keyed 0.30.126) was the wrong mechanism: it pruned distinct
// navigation widgets by a sibling-count guess. The real data-fan-out
// bound is the DECLARED per-ref pagination — each widget resolves under the
// `slice` its parent's ref declares (carried on its `/call` Path), or
// unpaginated when none is declared, exactly as the browser requests it
// (#966 removed the PREWARM_PAGE_LIMIT default, which keyed a perPage=5 body
// as unpaginated). See walk()'s pg.

// phase1Walker carries the per-root recursive-walk state. A fresh walker
// is created per navigation root so the dedupe state never crosses roots
// — but because the two roots can share Page subtrees, dedupe WITHIN a
// root is what matters for cycle-safety; cross-root re-resolves are
// harmless (idempotent informer registration) and rare.
type phase1Walker struct {
	authnNS string
	// rc is the SA *rest.Config (the snowplow ServiceAccount transport)
	// the walker passes into widgets.ResolveOptions.RC at the construction
	// site. Ship 0.30.230 fix-at-root: prior to this ship the literal at
	// w.walk's widgets.Resolve call omitted RC entirely, so downstream
	// crdschema.ValidateObjectStatus → cache.GVRFor → discoverPluralInfo
	// received nil rc and 500'd ("plurals discovery: nil *rest.Config").
	// Set once at resolveNavigationRoot from the same saRC the walker's
	// SA ctx carries (withPhase1SAContext attaches it to ctx; here we
	// thread it explicitly for clarity).
	rc *rest.Config
	// visited dedupes by the child widget endpoint (resource+apiVersion+
	// namespace+name) so a shared subtree is resolved once and a cyclic
	// reference cannot loop forever. With the per-GVR sample cap removed
	// (Ship 0.30.127) the visited-set + phase1MaxWalkDepth are the walk's
	// only recursion bounds of a child without extras.
	//
	// #1792: a child reached with extras is one visit per distinct extras, and a
	// widget can compute a child's extras from its own, so this set alone does not
	// bound a widget that reaches itself: path does (claimExtrasChild).
	visited map[string]struct{}
	// path is the widgets (navWidgetCoordKey) from the root to the one being
	// walked. A drain walker starts from its job's.
	path []string
	// apiRefHarvester accumulates each resolved widget's spec.apiRef —
	// Ship F2 (0.30.125) Step 7.5a. Harvesting rides the EXISTING walk
	// (no second traversal). nil when PREWARM_CONTENT_ENABLED is off —
	// harvestApiRef is nil-safe so flag-off is a clean no-op.
	apiRefHarvester *contentPrewarmHarvester
	// navWidgetHarvester accumulates each resolved navigation widget CR
	// together with the GVR/pagination it was resolved under — Ship PIP
	// (0.30.173) Step 7.6a. Sibling of apiRefHarvester: harvested
	// alongside in walk() (no second traversal). Drained by runPIPSeed
	// for the per-cohort widgets top-level L1 seed loop. nil when PIP is
	// off — harvestNavWidget is nil-safe so the flag-off path is a clean
	// no-op.
	navWidgetHarvester *navWidgetHarvester
	// pagCollector is the Path 3.2.2.b (0.30.221) deferred apiRef
	// pagination collector. The walker writes a job per shape-eligible
	// apiRef+resourcesRefsTemplate widget whose `.slice.continue==true`;
	// the collector is drained AFTER MarkPhase1Done by a background
	// goroutine spawned in phase1WarmupWith. nil-safe: when nil the
	// walker falls back to byte-identical-to-pre-3.2.2 page-1-only
	// behaviour (no pagination). See phase1_walk_pagination_jobs.go for
	// the full rationale (deferred-not-inline scheduling fix for the
	// 0.30.220 boot-blocking inline pagination).
	pagCollector *apiRefPaginationCollector
}

// walk resolves widget `in` through the standard widget resolver under
// the SA-credentialed ctx, then recurses into every resolved
// `status.resourcesRefs.items[]` child whose verb == "GET" (and which is
// allowed). Resolution side effects (informer registration) are the
// point; the resolved output is read only to discover children, never
// persisted.
//
// Errors are NON-FATAL and not propagated upward past the immediate
// resolve: a single broken child widget must not abort warming the rest
// of the navigation tree. The function returns an error ONLY for the
// top-level root resolve failure, so the caller (phase1WarmupWith) can
// log a root as failed.
//
// pg is THE pagination of this widget's cell (#966): the walk resolves the
// widget with it AND keys the widget's content cell, its harvested seed entry
// and its deep-page job with it. The caller derives it once, from the `/call`
// Path that led here, with prewarmPaginationFor: the declared page/perPage when
// the Path carries them, otherwise the unpaginated (-1,-1) — exactly what the
// dispatcher's paginationInfo derives for a browser request of the same URL, so
// the stored body is the body that request would resolve.
//
// Before #966 the walk took TWO tuples: a resolve tuple bounded at
// page=1/perPage=5 for a widget with no declared slice (the 0.30.127 fan-out
// bound) and a key tuple of (-1,-1) (0.30.187 D2, so the cell matched the
// serve-time lookup). The cell then held a body resolved at perPage=5 under the
// unpaginated key: windowed rows for any jq that reads `.slice`, plus a
// status.resourcesRefs.slice the request never asked for. The bound on a list
// now comes from where the browser's bound comes from — the slice the chart
// declares on the ref.
//
// gvr is THIS widget's GroupVersionResource (Ship G, 0.30.16x) — threaded
// from the root site (passed by resolveNavigationRoot) and from the
// recursive site (got.GVR from objects.Get at the child fetch). It feeds
// populateWidgetContentL1's identity-free cache key so the F2 walker's
// Put MATCHES the serve-time dispatcher's key composition.
func (w *phase1Walker) walk(ctx context.Context, in *unstructured.Unstructured, gvr schema.GroupVersionResource, depth int, pg prewarmPagination, extras map[string]any, parent walkOwner) error {
	log := slog.Default()
	if in == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if depth > phase1MaxWalkDepth {
		log.WarnContext(ctx, "phase1.walk.max_depth",
			slog.String("subsystem", "cache"),
			slog.Int("depth", depth),
			slog.String("widget", rootKey(in)),
			slog.String("effect", "recursion capped — deeper navigation widgets covered by lazy register-on-navigation"),
		)
		return nil
	}

	defer w.enter(gvr, in)()

	// Ship F2 (0.30.125) Step 7.5a — harvest this widget's spec.apiRef
	// into the content-prewarm data-source set. This rides the EXISTING
	// walk — no second traversal. nil-safe: when PREWARM_CONTENT_ENABLED
	// is off the harvester is nil and this is a no-op.
	w.apiRefHarvester.harvestApiRef(in)

	// Ship PIP (0.30.173) Step 7.6a — harvest this navigation widget CR
	// together with the GVR + the pagination it was reached under so
	// the per-cohort seed loop (runPIPSeed) can Put a widgets top-level
	// L1 entry per cohort × widget. Sibling of apiRefHarvester; rides
	// the EXISTING walk, no second traversal. nil-safe — flag-off is a
	// clean no-op. #966: the seed resolves AND keys with this same pg.
	w.navWidgetHarvester.harvestNavWidget(in, gvr, pg, extras, parent)

	// #1477 — the #113 rule, inherited from the widget's apiRef RESTAction: the
	// walk resolves with no request extras, so a templated endpointRef that
	// reads one the widget does not supply inline renders a Secret no
	// customer's request selects. The widgetContent cell this resolve would Put
	// has no extras in its key, and every request that renders the template
	// carries the extra, so nothing can serve it. Not resolved, and so not
	// descended: the subtree below a widget whose body needs request extras is
	// reached by the navigation that carries them (lazy register-on-navigation).
	// The harvests above still run: the widget seed and the content prewarm
	// apply the same predicate to what they resolve.
	if widgetNeedsRequestExtras(ctx, in, extras) {
		logBackgroundResolveSkip(bgSkipSiteWalk, "widget", rootKey(in))
		return nil
	}

	// Ship G defect-fix (AC-G.5): install the widgetContent L1 key on the
	// ctx BEFORE widgets.Resolve. The resolver's inner-call dep recording
	// site (resolvers/restactions/api/resolve.go:467-485) reads
	// L1KeyFromContext and records each inner K8s call's dep edge against
	// THIS L1 key. Without this install the resolver sees "" and records
	// nothing — the content entry would be TTL-only stale-forever even
	// though populateWidgetContentL1 Puts it (AC-G.5 defect caught at
	// architect diff-review). Mirrors widgets.go:148-150 per-user path
	// exactly: cacheKey computed BEFORE Resolve, ctx decorated with
	// WithL1KeyContext, then Resolve called. The key MUST match the key
	// populateWidgetContentL1 Puts under — both call widgetContentL1Key
	// with the SAME tuple.
	//
	// #966: that tuple is pg — the one the resolve below also uses.
	//
	// #1792: a child reached with its ref's extras is keyed with them, as the
	// dispatcher keys its /call?extras= (effectiveKeyExtras); nil otherwise.
	wcKey, _ := walkContentL1Key(ctx, gvr, in, pg.PerPage, pg.Page, extras)
	// #323 — capture the content cell's generation BEFORE widgets.Resolve below, so
	// populateWidgetContentL1's post-readyz PutIfGen refuses (rather than
	// resurrecting) if a DELETE lands during this keep-warm / gvr-discovered
	// re-resolve. Cheap + nil-safe; used only on the post-readyz guarded path.
	wcGen0 := cache.ResolvedCache().CaptureGen(wcKey)

	// #643 PR-B2 — the walk consults the engine-wide declined-external set under
	// the key it Puts under (wcKey). A held mark whose facts still hold — the
	// live widget's uid+RV among them — means this widget's last walk resolve
	// touched an external endpoint, so its content Put is declined and a
	// re-resolve only re-dials. The skip REPLAYS the recorded walk output: the
	// children are recorded and descended exactly as after a resolve, so
	// discovery and the harvest (taken above, from `in`) are unchanged. No
	// pagination job: pages > 1 of an external-touched apiRef are declined too.
	// See walk_declined_external.go.
	if walkDeclinedExternalSkipEnabled && wcKey != "" {
		if replay, ok := walkDeclinedExternalReplay(ctx, wcKey, in, depth); ok {
			if replay.errored {
				// A LEAF whose external resolve errored: the error path made no
				// populate, no children and no descent — neither does the replay.
				return nil
			}
			// A replay is the record of an earlier resolve, not a read of what the
			// node lists now: it discovers and prunes nothing.
			return w.descendChildren(ctx, gvr, in, depth, replay.children, extras, pg, false)
		}
	}
	// The walked widget's identity as read live, BEFORE the resolve mutates
	// `in` (status only; captured first anyway) — folded into the walk mark.
	walkUID, walkRV := string(in.GetUID()), in.GetResourceVersion()

	resolveCtx := ctx
	if wcKey != "" {
		resolveCtx = cache.WithL1KeyContext(ctx, wcKey)
		defer cache.Deps().ReleaseUnstored(resolveCtx, wcKey) // #890/#893
	}
	// #643 PR-B2 — name the walked widget and its apiRef RESTAction on the
	// resolve ctx so a declined-external mark records what it retires on.
	// (Before withWidgetContentPutSinks below: #450 pins that helper as the LAST
	// assignment ahead of the populate.)
	resolveCtx = withDeclineUnit(resolveCtx, walkDeclineUnit(gvr, in))
	// Install EVERY sink populateWidgetContentL1 (below) gates the identity-free
	// widgetContent Put on — stage-error (#313 Cache-A), external-touched
	// (external-no-cache 2026-06-22), sensitive-touched (#398) and UAF-touched
	// (1.12.3 A-1/R-1) — on the
	// SAME resolveCtx that flows into widgets.Resolve AND into the populate, so
	// each post-resolve Count() reflects this widget's resolve. The set lives in
	// ONE helper shared with the deep-page drain (iterateApiRefPages), so both
	// widgetContent Put paths decline identically (#450); see
	// withWidgetContentPutSinks for why each gate exists — in particular why the
	// UAF gate must not rest on the isRBACSensitiveApiRefWidget heuristic.
	resolveCtx = withWidgetContentPutSinks(resolveCtx)

	// Resolve this widget. The resolver recursively reaches this widget's
	// apiRef RESTAction (firing lazyRegisterInnerCallPaths on any
	// apiRef-bearing leaf such as the Compositions Page DataGrid) and
	// returns status.resourcesRefs.items[] — the child widget endpoints.
	//
	// #966: resolved with pg, the pagination wcKey above folds and the
	// populate below Puts under — the pagination the browser's request for
	// this widget carries. A widget whose ref declares a slice resolves
	// windowed; one whose ref declares none resolves unpaginated, as that
	// request does.
	res, err := widgets.Resolve(resolveCtx, widgets.ResolveOptions{
		In:      in,
		RC:      w.rc,
		AuthnNS: w.authnNS,
		PerPage: pg.PerPage,
		Page:    pg.Page,
		Extras:  extras,
	})
	if err != nil {
		// A resolution error at depth>0 is non-fatal — log and stop
		// descending this branch. At depth 0 the caller treats a non-nil
		// return as a failed root.
		if depth == 0 {
			return err
		}
		// #643 PR-B2 ruling (c): an external-touched resolve that errored is
		// marked only on a structural LEAF (replayed as this same error path).
		walkMarkDeclinedExternal(resolveCtx, wcKey, in, walkUID, walkRV, nil, true)
		log.WarnContext(ctx, "phase1.walk.child_resolve_failed",
			slog.String("subsystem", "cache"),
			slog.Int("depth", depth),
			slog.String("widget", rootKey(in)),
			redact.UpstreamErr(err),
		)
		return nil
	}
	if res == nil {
		return nil
	}

	// Ship G (0.30.16x) — populate the identity-free widget content L1
	// layer as a free side-effect of widgets.Resolve. The walker resolves
	// under the SA identity (withPhase1SAContext); the stored body carries
	// SA-evaluated allowed=true flags on its resourcesRefs.items[] (the
	// snowplow SA's */* get/list/watch grant). They are NEVER served
	// verbatim — gateWidgetEnvelope at widgets.go re-derives every
	// `allowed` flag per-request under the request identity before the
	// body leaves the pod. Gated on cache.WidgetContentL1Enabled() —
	// flag-off this is a clean no-op and startup is byte-identical to
	// pre-Ship-G.
	//
	// extras=nil at prewarm — the walker does not receive user-supplied
	// extras; extras-bearing serve-time requests will MISS the prewarmed
	// entry and fall through to the existing per-user L1, the correct
	// degraded posture.
	//
	// #966: the cell is keyed with pg, the pagination res was resolved with.
	//
	// Ship 0.30.257 (#313): pass resolveCtx (NOT the bare ctx) so the
	// stage-error sink installed above — and bumped by this widget's
	// apiRef RESTAction resolve — reaches populateWidgetContentL1's
	// Cache-A gate. The bare ctx carries no sink; resolveCtx does.
	populateWidgetContentL1(resolveCtx, gvr, in, pg.PerPage, pg.Page, extras, res, wcGen0)
	// #1646 — whether this widget declares nav items is read from what the walk
	// just RESOLVED (the browser reads the resolved shape), not from the stored
	// spec: a portal nav stores `items: []` and fills it by widgetDataTemplate.
	w.navWidgetHarvester.noteNavDeclared(gvr, in.GetNamespace(), in.GetName(), res.Object)

	// Path 3.2.2.b (0.30.221) — DEFERRED apiRef pagination. Path 3.2.2
	// (0.30.220) ran iterateApiRefPages INLINE here on the Phase 1
	// walker goroutine; at 50K-composition scale the per-widget
	// pagination (up to 500 pages × ~125–500ms wall-clock each) extended
	// the walk past the 360s kubelet startup probe budget so the pod
	// never became Ready (HARD REVERT). The MECHANISM was empirically
	// validated correct; only the scheduling was wrong.
	//
	// Path 3.2.2.b fix: COLLECT a pagination job here (nil-cost mutex
	// append) and DRAIN them through the unchanged iterateApiRefPages
	// mechanism in a background goroutine launched by phase1WarmupWith
	// AFTER MarkPhase1Done. /readyz flips at the same wall-clock as the
	// pre-3.2.2 baseline; the pagination work runs post-readiness with
	// its own bounded budget (paginationDrainTimeout). nil-safe — when
	// pagCollector is nil the walker is byte-identical to pre-3.2.2.
	//
	// The collector enforces both predicates (isApiRefTemplateDriven +
	// resolverWantsContinue) at collect time, so the collected set
	// contains ONLY work that would actually paginate.
	w.pagCollector.collect(apiRefPaginationJob{
		In:       in,
		GVR:      gvr,
		Page1Res: res,
		Depth:    depth,
		// #966: the drain resolves AND keys each next page from this one
		// pagination (pg.pageAfter).
		Pagination: pg,
		// #1792 — the drain resolves and keys each next page with them.
		Extras:  extras,
		Path:    slices.Clone(w.path),
		AuthnNS: w.authnNS,
	})

	// Read status.resourcesRefs.items[] — the child widget endpoints.
	children := extractResourcesRefsItems(res.Object)

	// #643 PR-B2 — mark on an OBSERVED external touch only, recording the
	// children so a later walk can replay this node's discovery.
	walkMarkDeclinedExternal(resolveCtx, wcKey, in, walkUID, walkRV, children, false)

	// A resolve that hit any stage error is degraded: what it lists is partial.
	degraded := false
	if s := cache.StageErrorSinkFromContext(resolveCtx); s != nil && s.Count() > 0 {
		degraded = true
	}
	return w.descendChildren(ctx, gvr, in, depth, children, extras, pg, !degraded)
}

// descendChildren is the post-resolve half of walk: record the node's children
// (recordWalkChildren + the children_observed line) and descend into each.
// Shared by a resolve and a #643 PR-B2 declined-external replay, so the two
// cannot drift — discovery after a skip is byte-for-byte discovery after a
// resolve.
//
// extras (#1792) are the extras this node was walked with. They are the node's
// own: a child is reached with its ref's extras only, because that is what the
// reader sends (the SPA puts an item's extras on that item's read and hands its
// children none of them; a parent that wants a value further down passes it on in
// its own refs). pg is the node's own pagination; with extras it names the node's
// seed entry, which owns the extras-bearing entries its descent reaches. mayPrune
// is false for a walk that is not a complete read of what the node lists (a
// replay, a degraded resolve).
func (w *phase1Walker) descendChildren(ctx context.Context, gvr schema.GroupVersionResource, in *unstructured.Unstructured, depth int, children []navChildRef, extras map[string]any, pg prewarmPagination, mayPrune bool) error {
	log := slog.Default()

	// #1792 — the seed entries this walk's extras-bearing children harvest
	// belong to this node. A walk that reached every child and listed them is
	// positive evidence of what the node lists now: an entry it harvested
	// earlier that is no longer listed is removed (pruneExtrasChildren). A
	// walk that failed to fetch a child, or stopped early, removes nothing.
	owner := walkOwner{base: navWidgetHarvestKey(gvr, in.GetNamespace(), in.GetName(), pg.PerPage, pg.Page, extras), page: pg.Page}
	listed := map[string]struct{}{}
	fromIdentity := widgets.RefExtrasFromIdentity(in.Object)
	complete := mayPrune

	// Gate 1 (0.30.201-diag) — record the boot children-count for THIS
	// walked widget so the navmenu's boot-walk children-count is
	// deterministically readable over the LB at /debug/vars (expvar) AND
	// emitted as a bounded structured log line. recordWalkChildren
	// computes the recurse-pass + parse-pass counts over the same slice
	// the descent loop below consumes, so the published counts are
	// byte-faithful to what the walk actually descends. Telemetry-only —
	// no behaviour change.
	recordWalkChildren(gvr, in.GetNamespace(), in.GetName(), depth, children)
	{
		recurseCount, parseCount := 0, 0
		for _, child := range children {
			if walkShouldRecurse(child) {
				recurseCount++
			}
			if _, ok := objects.ParseCallPathToObjectRef(child.Path); ok {
				parseCount++
			}
		}
		log.Info("phase1.walk.children_observed",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.String("ns", in.GetNamespace()),
			slog.String("name", in.GetName()),
			slog.Int("depth", depth),
			slog.Int("children", len(children)),
			slog.Int("recurse", recurseCount),
			slog.Int("parse", parseCount),
		)
	}

	for _, child := range children {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if child.Failed {
			complete = false
		}
		// SAFETY + CORRECTNESS gate: recurse ONLY into verb=="GET" refs
		// that carry a path. walkShouldRecurse is the single auditable
		// predicate — see its doc for why verb=="GET" is the load-bearing
		// read-only invariant and why `allowed` is deliberately NOT a
		// gate here (Phase 1 is informer DISCOVERY, which is identity-
		// independent; the per-user `allowed` render gate belongs at real
		// request time).
		if !walkShouldRecurse(child) {
			continue
		}

		ref, ok := objects.ParseCallPathToObjectRef(child.Path)
		if !ok {
			// A child path that is not a /call?... widget endpoint
			// (external link, malformed) — nothing to recurse into.
			continue
		}
		// #74 Class 5 — skip a ref whose name/namespace still carries an
		// UNSUBSTITUTED widget-template token.
		if refHasUnresolvedTemplateToken(ref) {
			continue
		}
		// #1792 — a child reached with no extras is declared and claimed here,
		// before the fetch, as ever; one reached with some after the fetch, by the
		// subset of them it declares (it is that subset that picks its cell).
		reached := child.Extras
		if len(reached) == 0 {
			// #1646 — the declared edge parent -> child, also for a child already
			// walked (a widget shared by two pages hangs under both).
			w.declareChild(gvr, in, pg, extras, ref)
			if !w.claimVisit(walkVisitKey(ref, nil)) {
				// Already walked (cycle-safety + shared-subtree dedup). The
				// visited-set + phase1MaxWalkDepth are the ONLY recursion
				// bounds — Ship 0.30.127 removed the per-(parent,GVR) sample
				// cap; a list's fan-out is bounded by the slice its ref
				// declares, as the browser's request for it is.
				continue
			}
		}
		key := navWidgetEndpointKey(ref)

		// Fetch the child widget CR under the SA-credentialed ctx. The
		// resolver mutates the object in place, so a fresh fetch per
		// child is required.
		got := objects.Get(ctx, ref)
		if got.Err != nil {
			// 1.12.7 F6c — split this branch on NotFound. A child the
			// apiserver says is GONE is positive evidence, and it is the one
			// error here that must also drop the harvested copy: without it a
			// widget deleted after its first harvest keeps being re-resolved
			// from that copy and re-written into L1 on every seed pass.
			//
			// THE SAME TWO BOUNDS resolve_populate.go:562 already applies to
			// the refresher's self-gone verdict, and for the same reasons:
			//   - ONLY a definite 404. A 403, a 500, a timeout or a parse
			//     failure keeps the record — an apiserver hiccup must never
			//     empty the warm set.
			//   - NEVER the informer-only miss. Under
			//     cache.WithInformerOnlyReads objects.Get SYNTHESISES a
			//     NotFound (objects/get.go informerOnlyMiss) that means "not
			//     in the indexer", not "deleted from the cluster". The Phase-1
			//     walk does not mark its ctx that way today; the guard keeps
			//     the claim structural rather than contingent on the caller.
			//
			// PARTIAL, NOT PRIMARY. This fires for any child fetched under a
			// walked root, which is most of the walk, but it cannot reach a
			// widget only the routes loader would have found (#220). F6b is
			// the closer — it needs no walk at all.
			gone := w.forgetChildIfGone(ctx, ref, got.Err)
			if len(reached) > 0 {
				complete = false
				// #1792 - the key names only: the values are the widget's data.
				log.WarnContext(ctx, "phase1.walk.child_fetch_failed",
					slog.String("subsystem", "cache"),
					slog.Int("depth", depth),
					slog.String("child", key),
					slog.Any("extras_keys", extrasKeyNames(reached)),
					slog.Bool("gone", gone),
					objects.ErrAttr(got),
				)
			} else {
				log.WarnContext(ctx, "phase1.walk.child_fetch_failed",
					slog.String("subsystem", "cache"),
					slog.Int("depth", depth),
					slog.String("child", key),
					slog.Bool("gone", gone),
					objects.ErrAttr(got),
				)
			}
			continue
		}
		if got.Unstructured == nil {
			if len(reached) > 0 {
				complete = false
			}
			continue
		}
		childOwner := owner
		var childExtras map[string]any
		if len(reached) > 0 {
			if childExtras, childOwner, ok = w.claimExtrasChild(gvr, in, pg, extras, got, ref,
				prewarmPaginationFor(ctx, child.Path), reached, owner, fromIdentity, listed); !ok {
				continue
			}
		}
		// Recurse into the child widget subtree (#966: walkChild takes the
		// child's one pagination from child.Path).
		//
		// Ship G (0.30.16x): got.GVR is the child widget's GVR — threaded
		// from objects.Get's return shape (internal/objects/get.go:22-26)
		// so populateWidgetContentL1 down the recursion has the GVR the
		// serve-time dispatcher will compose its key under.
		_ = w.walkChild(ctx, child, got, depth, childExtras, childOwner)
	}
	if complete && ctx.Err() == nil {
		w.navWidgetHarvester.pruneExtrasChildren(owner, listed)
	}
	return nil
}

// claimExtrasChild is the visit rule for a child whose ref carries extras
// (#1792), shared by the page-1 children loop and the deep-page drain. gvr, in, pg
// and extras name the walked parent; reached is the ref's extras. The child is
// walked with the subset of them it declares, and the visit is claimed on (child,
// that subset); with an empty subset it is a child without extras. walkWith is
// that subset and parent the owner of the seed entry the walk harvests. ok is false
// when the child is not walked (again).
//
//   - LISTED. The seed entry the child names is recorded in listed, and owned by
//     this parent whether or not this walk is the first to reach it.
//   - ITSELF. A widget already on the path from the root is not walked again
//     below itself, whatever its extras. Extras can be computed from the parent's
//     own, so each level would be a new visit without end. This bounds a path by
//     the number of distinct widgets; how many children one resolve lists is
//     bounded by its data.
//   - THE VIEWER'S. A value the parent computed from the viewer's identity
//     (fromIdentity, widgets.RefExtrasFromIdentity) is the service account's here
//     and no other viewer's. The child is walked, to discover what it reads, with no
//     owner: an extras-bearing entry without one is not kept, so no class seeds it.
func (w *phase1Walker) claimExtrasChild(gvr schema.GroupVersionResource, in *unstructured.Unstructured, pg prewarmPagination, extras map[string]any,
	got objects.Result, ref templatesv1.ObjectReference, childPg prewarmPagination, reached map[string]any,
	owner walkOwner, fromIdentity map[string]struct{}, listed map[string]struct{}) (walkWith map[string]any, parent walkOwner, ok bool) {
	walkWith = childWalkExtras(got.Unstructured.Object, reached)
	if len(walkWith) == 0 {
		w.declareChild(gvr, in, pg, extras, ref)
		return nil, owner, w.claimVisit(walkVisitKey(ref, nil))
	}
	for k := range walkWith {
		if _, viewers := fromIdentity[k]; viewers {
			owner = walkOwner{}
			break
		}
	}
	hk := navWidgetHarvestKey(got.GVR, ref.Namespace, ref.Name, childPg.PerPage, childPg.Page, walkWith)
	if !owner.none() {
		listed[hk] = struct{}{}
	}
	if slices.Contains(w.path, navWidgetCoordKey(got.GVR, ref.Namespace, ref.Name)) {
		w.navWidgetHarvester.addOwner(hk, owner)
		return nil, owner, false
	}
	if !w.claimVisit(walkVisitKey(ref, walkWith)) {
		// The first visit may have been one that kept no entry.
		w.navWidgetHarvester.harvestNavWidget(got.Unstructured, got.GVR, childPg, walkWith, owner)
		return nil, owner, false
	}
	return walkWith, owner, true
}

// enter puts a widget on the walk's path; the returned func takes it off again.
func (w *phase1Walker) enter(gvr schema.GroupVersionResource, in *unstructured.Unstructured) (leave func()) {
	n := len(w.path)
	w.path = append(w.path, navWidgetCoordKey(gvr, in.GetNamespace(), in.GetName()))
	return func() { w.path = w.path[:n] }
}

// claimVisit records the first visit of a (child, extras) key in this walk and
// reports whether it was the first.
func (w *phase1Walker) claimVisit(key string) bool {
	if _, seen := w.visited[key]; seen {
		return false
	}
	w.visited[key] = struct{}{}
	return true
}

// forgetChildIfGone is the 1.12.7 F6c decision: does this child-fetch failure
// constitute positive evidence that the object is gone, and if so drop its
// harvested copy. Returns whether the error was an authoritative GONE, which
// the caller logs.
//
// It is a named method rather than an inline branch so the decision can be
// driven with REAL objects.Get results — a real apiserver 404, a real 500, a
// real 403 and the informer-only synthesised 404 — instead of hand-built
// error values. See issue216_f6c_walker_notfound_test.go.
//
// The two bounds are the ones resolve_populate.go:562 already applies to the
// refresher's self-gone verdict; the doc at the call site carries the full
// reasoning for each.
func (w *phase1Walker) forgetChildIfGone(ctx context.Context, ref templatesv1.ObjectReference, status *response.Status) bool {
	if w == nil || status == nil {
		return false
	}
	if status.Code != http.StatusNotFound {
		return false // 403 / 500 / timeout / parse — never evidence of deletion
	}
	if cache.InformerOnlyReadsFromContext(ctx) {
		return false // a SYNTHESISED 404: "not in the indexer", not "deleted"
	}
	w.forgetHarvestedRef(ref)
	return true
}

// forgetHarvestedRef drops a child widget's harvested copy from both Phase-1
// harvesters. 1.12.7 F6c — called ONLY from the child-fetch branch's confirmed
// NotFound leg, never on any other error and never on a path the walk simply
// failed to reach.
//
// The GVR is reconstructed from the ref the same way every other consumer of a
// parsed /call path does it (schema.ParseGroupVersion + WithResource; see
// widget_content.go:627). A ref whose apiVersion does not parse is left alone —
// there is no coordinate to act on, and doing nothing is the safe direction.
//
// Nil-safe on both harvesters (prewarm off leaves them nil).
func (w *phase1Walker) forgetHarvestedRef(ref templatesv1.ObjectReference) {
	if w == nil {
		return
	}
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return
	}
	gvr := gv.WithResource(ref.Resource)
	dropped := w.navWidgetHarvester.forgetCoordinate(gvr, ref.Namespace, ref.Name)
	dropped += w.apiRefHarvester.forgetCoordinate(gvr, ref.Namespace, ref.Name)
	if dropped == 0 {
		return
	}
	slog.Info("prewarm.harvest.forgot_gone_child",
		slog.String("subsystem", "cache"),
		slog.String("gvr", gvr.String()),
		slog.String("ns", ref.Namespace),
		slog.String("name", ref.Name),
		slog.Int("entries_dropped", dropped),
		slog.String("effect", "the apiserver confirmed this child is gone, so the per-binding seed will "+
			"no longer re-resolve and re-write a cell from the harvested copy"),
	)
}

// navChildRef is the subset of a resolved status.resourcesRefs item the
// walker needs: the navigation edge to a child widget. It mirrors the
// templatesv1.ResourceRefResult fields (id/path/verb/allowed) — the same
// shape the frontend ResourceRef carries.
type navChildRef struct {
	ID      string
	Path    string
	Verb    string
	Allowed bool
	// Extras are the ref's own evaluated extras (#1792; status.resourcesRefs
	// .items[].extras): the request extras the child is walked, keyed and
	// seeded with. nil for a ref that declares none.
	Extras map[string]any
	// Failed is true for a failure entry (status.resourcesRefs.items[].error,
	// #1564): the parent's resolve was degraded, and a walk that saw one is a
	// partial walk of what the parent lists.
	Failed bool
}

// walkShouldRecurse is the single, auditable predicate the recursive
// walk applies before descending into a resourcesRefs child.
//
// THE LOAD-BEARING GATE — verb == "GET" (case-insensitive):
//
//	A non-GET resourcesRefs item is a mutation/action endpoint
//	(POST/PUT/PATCH/DELETE) bound to a widget's `actions`, never part of
//	the navigation/render tree. Recursing into it is wrong navigation —
//	AND, because the Phase 1 walk runs with the snowplow service
//	account's PRIVILEGED credentials, following such a ref would issue a
//	DESTRUCTIVE apiserver mutation. verb == "GET" alone fully guarantees
//	the walk stays strictly read-only: a GET is non-destructive
//	regardless of any RBAC verdict.
//
// WHY `allowed` is DELIBERATELY NOT a recursion gate:
//
//	The `allowed` flag a resolved resourcesRefs item carries is set by
//	resourcesrefs.resolveOne via rbac.UserCan -> EvaluateRBAC — snowplow's
//	in-process evaluator of NATIVE Kubernetes RBAC (Role / RoleBinding /
//	ClusterRole / ClusterRoleBinding) keyed on the resolution-context
//	identity. It is the same answer the apiserver's RBAC would give, just
//	served from the informer cache.
//
//	Phase 1 resolves under the snowplow service account's CANONICAL
//	username (system:serviceaccount:<ns>:<name>, derived from the SA
//	token's JWT `sub` claim — 0.30.108 — see phase1SAUsername). That SA
//	holds a native ClusterRoleBinding granting `*/*` get/list/watch, and
//	with the canonical username EvaluateRBAC's ServiceAccount-kind subject
//	matcher connects the identity to that binding — so EvaluateRBAC
//	correctly AUTHORIZES every navigation read and `allowed` is true for
//	the navigation widgets.
//
//	`allowed` is STILL not used as the recursion gate: Phase 1 is informer
//	DISCOVERY, and discovery is identity-independent — the composition
//	informer the Compositions Page needs is the same object set no matter
//	which user can see it. The walk must register the informer for the
//	full GET-navigation STRUCTURE regardless of any per-user render
//	verdict. The frontend WidgetRenderer applies
//	items.filter(({allowed})=>allowed) because a denied widget must not
//	RENDER for a logged-in user — that per-user render gate is correctly
//	applied later, at real request time, not during startup warmup.
//	Gating discovery on a render verdict would couple two concerns that
//	must stay independent. Dropping `allowed` here does NOT weaken the
//	read-only guarantee — verb == "GET" is the sole safety invariant and
//	it is independent of RBAC.
//
//	(HISTORICAL: 0.30.105 misdiagnosed this as "the SA walk is
//	RBAC-denied because it carries no Krateo RBAC CRs" — there are no
//	"Krateo RBAC CRs"; EvaluateRBAC evaluates native Kubernetes RBAC. The
//	actual 0.30.105–107 defect was a MALFORMED SA username
//	("snowplow-serviceaccount", no system:serviceaccount: prefix) that
//	parseServiceAccountUsername could not resolve, so the SA's real
//	ClusterRoleBinding never matched and a fully-authorized SA was
//	silently denied. 0.30.108 fixes the username; see phase1SAUsername.)
//
// Also requires a non-empty path — nothing to fetch/recurse into
// otherwise.
func walkShouldRecurse(child navChildRef) bool {
	return strings.EqualFold(child.Verb, "GET") && child.Path != ""
}

// extractResourcesRefsItems reads status.resourcesRefs.items[] from a
// resolved widget object and returns the navigation child refs. The
// resolver stores items as a []any of map[string]any (the marshalled
// ResourceRefResult slice); this reads them defensively without coupling
// to the resolver's internal marshalling.
func extractResourcesRefsItems(obj map[string]any) []navChildRef {
	items, ok, err := maps.NestedSlice(obj, "status", "resourcesRefs", "items")
	if !ok || err != nil {
		return nil
	}
	out := make([]navChildRef, 0, len(items))
	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		ref := navChildRef{}
		if v, ok := m["id"].(string); ok {
			ref.ID = v
		}
		if v, ok := m["path"].(string); ok {
			ref.Path = v
		}
		if v, ok := m["verb"].(string); ok {
			ref.Verb = v
		}
		if v, ok := m["allowed"].(bool); ok {
			ref.Allowed = v
		}
		if v, ok := m["extras"].(map[string]any); ok && len(v) > 0 {
			ref.Extras = v
		}
		if _, ok := m["error"]; ok {
			ref.Failed = true
		}
		out = append(out, ref)
	}
	return out
}

// parseCallPathToObjectRef was LIFTED to internal/handlers/util/callpath.go
// at Ship 0.30.123 (#155) — util.ParseCallPathToObjectRef — so the
// resolver package (which cannot import dispatchers) can share the same
// /call decoder. Call sites here now use util.ParseCallPathToObjectRef.

// navWidgetEndpointKey renders an ObjectReference into the stable dedupe
// key the visited-set is keyed on.
func navWidgetEndpointKey(ref templatesv1.ObjectReference) string {
	return ref.APIVersion + "|" + ref.Resource + "|" + ref.Namespace + "|" + ref.Name
}

// declareChild records the declared edge parent -> child of a child reached
// without extras, for the first-login lane's declared tree (#1646): both descent
// loops (descendChildren and the deep-page drain, iterateApiRefPages) call it. A
// child reached with extras is declared by its owner edge (#1792).
func (w *phase1Walker) declareChild(gvr schema.GroupVersionResource, in *unstructured.Unstructured, pg prewarmPagination, extras map[string]any, ref templatesv1.ObjectReference) {
	w.navWidgetHarvester.noteEdge(gvr, in.GetNamespace(), in.GetName(), pg, extras,
		navChildKey{Resource: ref.Resource, Namespace: ref.Namespace, Name: ref.Name})
}

// refHasUnresolvedTemplateToken reports whether a resolved child ref still
// carries an UNSUBSTITUTED widget-template token ('{') in its name or
// namespace (#74 Class 5). A widget resourcesRefsTemplate may emit refs like
// name="{name}-composition-tablist" / namespace="{namespace}" whose `{…}`
// placeholders are substituted at FRONTEND render time, NOT at snowplow resolve
// time. The prewarm walk must NOT GET such a literal — it is a guaranteed 404
// (get.go) + ERROR log-noise, never a real object.
//
// PROVABLY NON-LOSSY: a Kubernetes object name/namespace cannot contain '{' (it
// is an RFC1123 label/subdomain — lowercase alphanumerics, '-', '.'), so a
// '{'-bearing ref can NEVER name a real resource; skipping it loses nothing.
// STRUCTURAL token test (feedback_no_special_cases) — keyed on "carries an
// unresolved template token", uniform across every ref, never a literal
// resource/name match.
func refHasUnresolvedTemplateToken(ref templatesv1.ObjectReference) bool {
	return strings.Contains(ref.Name, "{") || strings.Contains(ref.Namespace, "{")
}

// awaitEngineBootRelease is engineSeed's readiness-release select (#99 FIX-F),
// extracted so a test can drive the REAL release arms (#402). It returns on the
// FIRST of: the first-nav latch firing (nil), the boot scope finishing (its
// error, read through bootErr only after bootDone is closed), or pctx ending
// (pctx.Err()).
func awaitEngineBootRelease(pctx context.Context, firstNav *firstNavLatch, bootDone <-chan struct{}, bootErr func() error) error {
	select {
	case <-firstNav.wait():
		// Happy path — every cohort's nav widgets seeded. NOT a backstop.
		return nil
	case <-bootDone:
		// The boot scope finished before the latch could fire (or tied
		// with it). #402: the F5 backstop (#131) is NOT recorded here: the
		// Step 7.6 exit recorder records exactly one per release, from the
		// same classification as the readiness-exit outcome (boot_error).
		return bootErr()
	case <-pctx.Done():
		// PHASE1_TIMEOUT / pipGlobalTimeout backstop. #402: surfaced once by
		// the Step 7.6 exit recorder (outcome deadline, reason = the
		// deadline cause), not here — recording here AND on the returned
		// pctx.Err() double-counted every deadline release.
		return pctx.Err()
	}
}
