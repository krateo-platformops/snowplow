// phase1.go — 0.30.102 Tag B: startup informer-warmup state + the
// hardcoded meta-query seed budget + the all-informer sync-wait.
//
// Tag B premise (resting on Tag A 0.30.100): the resolver pivot (now
// implicit-on-cache, #57; historically gated by RESOLVER_USE_INFORMER=true)
// can only serve a GVR whose informer is registered AND synced. 0.30.99's
// bench failed because the navigated informers were registered lazily-late
// and never synced inside the navigation window — the pivot served nothing
// cold.
//
// Tag B closes that cold window with a startup PHASE 1: at boot, before
// traffic, the navigation roots named by the frontend ConfigMap are
// fetched and every one is RECURSIVELY
// resolved with the snowplow SERVICE-ACCOUNT identity through the
// standard widget/RESTAction resolver (0.30.105: the walk recurses
// Root -> Route -> Page -> Row/Column -> DataGrid/Table leaf via each
// resolved widget's status.resourcesRefs.items[]). As the resolver walks
// inner-call paths it auto-registers an informer for every GVR it
// touches via the flag-independent `lazyRegisterInnerCallPaths` hook —
// including the heavy `composition.krateo.io` informer behind the
// Compositions Page DataGrid. After the walk, Phase 1 BLOCKS until every
// registered informer reaches HasSynced, then signals Phase1Done. The
// /readyz probe gates pod readiness on Phase1Done so traffic only
// arrives once the navigated informers are warm, and also on the complete
// RBAC snapshot (#1231, rbac_readiness.go): Phase1Done alone is not Ready.
//
// CRITICAL — feedback_no_special_cases.md: Phase 1 does NOT consult any
// configured GVR / RESTAction list. The ONLY hardcoded budget is the 5
// meta-query seeds below — bare anchors needed to bootstrap discovery,
// not per-resource policy. Every BUSINESS GVR (widgets, panels,
// compositions) is discovered by recursively resolving the
// ConfigMap-named navigation roots.
//
// Ship 0 / 0.30.222: the customresourcedefinitions GVR was REMOVED from
// the seed set. Ship 0.5 / 0.30.223 (v6): the CRD informer is DELETED
// entirely. Composition GVRs are discovered by one-shot apiserver
// discovery (cache.DiscoverGroupResources, invoked synchronously from
// the walker) instead of via an in-process CRD-informer event stream.
//
// #483: the 4 RBAC GVRs + restactions remain primordial because they
// have justified chicken-and-egg semantics — the walk cannot evaluate
// an RBAC decision or follow an apiRef edge without them, so they must
// exist before it starts. `routesloaders` and `navmenus` were REMOVED.
// This header used to list them as primordial "because the walker
// queries them to start the walk", and that had been FALSE since
// 0.30.107: root selection moved to the frontend ConfigMap
// (listNavigationRootsFromConfigMap, dispatchers/phase1_roots.go),
// which decodes the `.api.INIT` / `.api.ROUTES_LOADER` `/call` URLs into
// ObjectReferences and fetches each one by name. A root is reachable
// whether or not its type was seeded, so neither GVR was ever a
// precondition for the walk; they were left behind as informer-anchor
// seeds only. Both kinds were then removed from the platform by the
// routing refactor (no CRD under any group, zero objects), so the seeds
// anchored informers for types that do not exist — a permanent
// reconnect loop, ~4 failed discovery requests/min, 6% of all log
// volume and a ~45s readiness tax per roll. The CRD GVR's removal had
// a different reason: it has no chicken-and-egg claim at all, since by
// the time the walker meets a templated path it is already running.
//
// IMPLICIT-ON-CACHE (#57) — PrewarmEnabled() is now implicit under the
// single CACHE_ENABLED master gate: prewarm runs whenever the cache
// subsystem is on, and never when it is off. The standalone
// PREWARM_ENABLED env flag was folded away in Task #57
// (project_single_cache_flag_direction: "prewarm implicit when cache
// on"). When cache is OFF: Phase 1 never runs and Phase1Done is pre-set
// true at startup so /readyz is an immediate-200 no-op. This is the
// transparent cache-off fallback (project_cache_off_is_transparent_fallback).

package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"log/slog"

	"github.com/krateo-platformops/plumbing/env"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientcache "k8s.io/client-go/tools/cache"

	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// PrewarmEnabled reports whether the Tag B startup warmup runs. Folded
// in Task #57 to be implicit-on-cache: prewarm is on iff the cache
// subsystem is on (CACHE_ENABLED truthy). The standalone PREWARM_ENABLED
// env flag was retired — see the package-doc IMPLICIT-ON-CACHE note. A
// stale PREWARM_ENABLED in the environment is ignored (main.go's
// retired-flag audit warns once); the only prewarm toggle is now
// CACHE_ENABLED. Cheap enough to read per call (delegates to Disabled()).
func PrewarmEnabled() bool {
	return !Disabled()
}

// phase1Done is the process-wide atomic that flips true exactly once,
// when the Phase 1 SA-credentialed resolution walk has finished AND
// every registered informer (including composition informers spawned
// via cache.DiscoverGroupResources during the walk) has reached
// HasSynced.
//
// When PrewarmEnabled()==false (cache off) the startup sequence calls
// MarkPhase1Done immediately (nothing to wait for) so /readyz is a
// no-op. When true (cache on), MarkPhase1Done is called only at the END
// of Phase1Warmup. /readyz returns 200 iff phase1Done.Load()==true.
var phase1Done atomic.Bool

// MarkPhase1Done flips the process-wide Phase1Done signal to true. Safe
// to call multiple times — atomic store is idempotent. Called once by
// the startup sequence (immediately when the cache subsystem is OFF —
// prewarm is implicit-on-cache, #57 — or at the tail of Phase1Warmup
// when ON).
//
// Task #221: also records the flip instant for the
// snowplow_prewarm_complete expvar (markPhase1DoneObserved is
// CompareAndSwap-once, so the boundary timestamp tracks the FIRST flip
// even under repeated idempotent calls). This is THE canonical wiring
// site — every flip path (dispatcher Step 8, cache-off else, readiness
// safety-net) funnels through here, so the expvar boundary is observed
// on all of them. See prewarm_complete_metric.go.
//
// #819 / #1458: the FIRST flip gives the bindings index its navigated set
// (settleBindingsIndexBeforeReady), on every readiness path. The #682 boot
// epoch settles when the index becomes ready, which readiness waits for
// (#1231).
func MarkPhase1Done() {
	if !phase1Done.Load() {
		settleBindingsIndexBeforeReady()
	}
	phase1Done.Store(true)
	markPhase1DoneObserved()
}

// IsPhase1Done reports whether the Tag B startup warmup has completed.
// The /readyz probe handler returns 200 iff this is true. Liveness
// (/health) does NOT consult this — a not-yet-warm pod is alive.
func IsPhase1Done() bool {
	return phase1Done.Load()
}

// ShouldFlipPhase1DoneOnStartup reports whether the startup safety-net
// at main.go's readiness-gate block should flip Phase1Done immediately
// (because there is nothing to warm), rather than wait for the
// Phase1Warmup goroutine to signal completion.
//
// The invariant: /readyz must return 200 once the pod is ready to serve
// traffic. When the cache subsystem is OFF, prewarm is OFF, or the
// watcher failed to construct, NO informer-warming work exists — the
// gate must flip at boot or the pod is stuck "warming" forever, the
// Service drops it from Endpoints, and the LB has 0 backends. The
// healthy cache-on path (with prewarm implicit-on-cache, #57) returns
// false here so Phase1Warmup retains ownership of the flip.
//
// 0.30.153 — Ship: introduced as a named helper to make the three-disjunct
// invariant testable and to retire the inline conditional at main.go that
// missed the cache-off + watcher-non-nil case (incident: pod stuck
// `{"status":"warming","phase1Done":false}`, Service endpoints empty,
// snowplow LB unroutable).
//
// Three reasons to flip (any one suffices):
//   - cacheEnabled == false — cache subsystem off, no informers exist
//   - prewarmEnabled == false — prewarm disabled, no warmup goroutine runs
//   - watcherIsNil == true — watcher construction failed, no informers exist
//
// #57 — the SIGNATURE is preserved verbatim (3 disjuncts) even though
// prewarm is now implicit-on-cache, so callers pass cache.PrewarmEnabled()
// which folds to !Disabled(); the middle disjunct then equals the first.
// The 0.30.153 incident was a MISSING disjunct readyz-hang, so the named
// 3-arg helper is the regression's encoded falsifier — collapsing it to 2
// disjuncts would erase that encoding for zero benefit.
//
// MarkPhase1Done is idempotent (atomic store) so a caller may invoke it
// unconditionally when this returns true.
func ShouldFlipPhase1DoneOnStartup(cacheEnabled, prewarmEnabled, watcherIsNil bool) bool {
	return !cacheEnabled || !prewarmEnabled || watcherIsNil
}

// ResetPhase1DoneForTest clears the Phase1Done signal. TEST-ONLY — the
// production lifecycle is set-once. Exported so the readyz handler test
// in another package can drive the gate deterministically.
func ResetPhase1DoneForTest() {
	phase1Done.Store(false)
}

// Ship 0.5 / 0.30.223 (v6): the apiextensions CRD GVR constant AND
// its accessor were DELETED. The CRD informer is no longer spawned
// anywhere in the cache codebase; the composition-GVR-discovery
// semantics it used to back are now satisfied by cache.
// DiscoverGroupResources (one-shot apiserver discovery, synchronous,
// invoked from the walker — see discovery_lookup.go).

// #483: routesLoadersGVR / navMenusGVR and their RoutesLoadersGVR() /
// NavMenusGVR() accessors were DELETED here, along with their entries in
// MetaQuerySeeds. They were informer-anchor seeds for the `routesloaders`
// and `navmenus` widget kinds, which the portal's routing refactor
// removed from the platform — `helm/portal/templates/menu.sidebar-nav.yaml`
// records the sidebar as "the SINGLE route source (no RoutesLoader)" and
// that "BOTH kinds were removed in the routing refactor". No CRD for
// either kind exists under any group and no objects exist, so the seeds
// registered informers for types the apiserver does not serve.
//
// They were NOT root-selection drivers and had not been since 0.30.107 —
// see the package header for that trace. Nothing in the walk depended on
// them: the only production consumer was MetaQuerySeeds, i.e. informer
// registration and nothing else.
//
// The seed set is now derived from its two sanctioned sources
// (restActionGVR + RBACResourceTypes), so re-adding a navigation kind
// cannot slip back in under a local alias —
// TestMetaQuerySeeds_IsDerivedFromItsTwoSanctionedSources fails on any
// seed that is not one of those.

// MetaQuerySeeds returns the COMPLETE hardcoded seed budget for Tag B —
// EXACTLY these 5 GVRs, nothing else (feedback_no_special_cases.md is a
// hard requirement here). Every entry is a meta-query INFORMER-ANCHOR
// seed: the watcher pre-registers an informer for the resource type so a
// `/call` to one of these can be served from cache. None of them is a
// root-SELECTION driver — the navigation roots come from the frontend
// ConfigMap (config.json .api.INIT / .api.ROUTES_LOADER; see
// dispatchers/phase1_roots.go).
//
// DERIVED, NOT ENUMERATED (#483). The set is the union of its two
// sanctioned sources and is written that way on purpose: a seed has to
// come from one of them, so there is no list for a new literal to be
// appended to. The two sources are the only ones with a chicken-and-egg
// claim on the walk.
//
//  1. restactions              — the restActionGVR anchor (already cited
//     by inventory.go; the resolver's apiRef edges target it).
//     2-5. the 4 RBACResourceTypes — roles / rolebindings / clusterroles /
//     clusterrolebindings (already bootstrap-registered in
//     NewResourceWatcher; included here so the seed set is the single
//     auditable source of truth).
//
// #483: `routesloaders` and `navmenus` were entries 1 and 2 until the
// routing refactor removed both kinds from the platform; see the note
// above their deleted declarations.
//
// Ship 0 / 0.30.222: customresourcedefinitions is NO LONGER a seed
// (Diego invariant: "no CRD informer if the CRD object itself is not
// walked"). Ship 0.5 / 0.30.223 (v6): the CRD informer was deleted
// entirely; composition GVRs are discovered by one-shot apiserver
// discovery (cache.DiscoverGroupResources) invoked synchronously from
// the walker.
//
// Every BUSINESS GVR — widgets, panels, compositions — is ABSENT from
// this set by construction. Those are discovered by RESOLVING the
// ConfigMap-derived navigation roots, never named in code.
// TestMetaQuerySeeds_IsDerivedFromItsTwoSanctionedSources recomputes this
// union from restActionGVR + RBACResourceTypes and requires set
// equality, so any added seed fails whatever it is named.
func MetaQuerySeeds() []schema.GroupVersionResource {
	seeds := []schema.GroupVersionResource{
		restActionGVR,
	}
	seeds = append(seeds, RBACResourceTypes...)
	return seeds
}

// RegisterMetaQuerySeeds registers an informer for the single non-RBAC
// meta-query seed (restactions) plus
// re-confirms the 4 RBAC GVRs (already registered by NewResourceWatcher
// — EnsureResourceType observes added=false for those) — 5 seeds total.
// Idempotent + singleflighted under rw.mu.
//
// #483: was 3 non-RBAC / 7 total, until the removed `routesloaders` and
// `navmenus` anchors stopped registering informers for kinds the
// apiserver no longer serves.
//
// Ship 0 / 0.30.222: the CRD GVR is no longer in this list. Ship 0.5
// / 0.30.223 (v6): the CRD informer is deleted; composition GVRs are
// discovered via cache.DiscoverGroupResources (one-shot apiserver
// discovery) invoked synchronously from the walker the first time a
// templated apiserver path is reached.
//
// This is the ONLY code that hands a hardcoded GVR to EnsureResourceType
// at startup. The Phase 1 walk registers everything else by resolution.
//
// Returns the count newly registered. Nil-receiver / passthrough are
// no-ops.
func (rw *ResourceWatcher) RegisterMetaQuerySeeds(ctx context.Context) int {
	if rw == nil || rw.mode == modePassthrough {
		return 0
	}
	registered := 0
	for _, gvr := range MetaQuerySeeds() {
		added, _ := rw.ensureResourceType(ctx, gvr)
		if added {
			registered++
		}
	}
	slog.Info("cache.phase1.meta_query_seeds_registered",
		slog.String("subsystem", "cache"),
		slog.Int("seed_count", len(MetaQuerySeeds())),
		slog.Int("newly_registered", registered),
		slog.String("note", "bare meta-query anchors only — every business GVR is discovered by resolution"),
	)
	return registered
}

// WaitAllInformersSynced blocks until EVERY registered informer reaches
// HasSynced or has its LIST refused (#1532, below), AND no new informer was
// registered DURING the wait, or ctx is cancelled. This is the Phase 1 sync barrier: after the SA-credentialed
// resolution walk has fanned out (registering an informer per touched
// GVR via lazyRegisterInnerCallPaths) AND every templated apiserver
// path has invoked cache.DiscoverGroupResources to spawn composition
// informers (v6, Ship 0.5), this call guarantees the navigated set is
// warm before Phase1Done flips.
//
// RE-SNAPSHOT LOOP — the load-bearing concurrency property. A single
// snapshot+wait has a race: a late EnsureResourceType (a composition
// informer spawned by a still-running DiscoverGroupResources, or by a
// late resolver inner-call touch) that lands AFTER the snapshot is
// taken but while WaitForCacheSync is blocked would NOT be in the sync
// set — Phase1Done could then flip while that composition informer is
// still cold, the exact premature-Ready failure /readyz exists to
// prevent. So this loop re-snapshots after every WaitForCacheSync pass
// and only returns when a full pass completed with the registered-
// informer count UNCHANGED across it (no registration occurred during
// the wait). A pass ends when one poll of client-go's WaitForCacheSync
// finds every informer in its snapshot synced or LIST-refused. The poll
// evaluates the informers one after another, not atomically, so "the
// pass ended" means: each informer was synced or refused at the instant
// that poll read it. A stable count across the pass means nothing new
// appeared.
//
// A REFUSED LIST ENDS THE WAIT FOR THAT INFORMER (#1532, owner ruling
// "stop waiting on refused feeds"). The reflector's latest List/Watch
// error being NotFound or Forbidden (rw.listRefused, #796, set by the
// watch-error handler) means the LIST does not heal by the reflector's own
// retry: only a CRD version or an RBAC grant heals it. HasSynced is set
// only by a successful LIST (client-go's FIFO `populated`), so waiting on
// such an informer could only run out a bound. WaitForGVRSync stops on the
// same predicate. The predicate is not monotonic: listRefused follows the
// LATEST error, so a later non-terminal error removes it (servable.go's
// watch-error handler) and so does a successful relist. That is enough for
// the exit: an informer read as refused that turns transient right after
// is simply unsynced, which is the state "good enough" below already lets
// readiness flip with (HasSynced is the only thing that ever makes an
// informer servable, so an unsynced one, refused or not, is served by the
// lazy-register fallthrough from the apiserver, and the reflector plus the
// discovery ticker heal it once it is served). The barrier therefore never
// claims every informer synced: its complete line names the refused ones
// (refused_count, refused_gvrs), and nothing downstream reads a nil return
// as "every informer warm" (Phase1Done gates readiness and the pre/post
// boundary of the boot writes, never servability).
//
// BOUNDED EXIT POLICY (Fix 1b, task #43) — the outer ctx
// (PHASE1_TIMEOUT_SECONDS) remains the absolute backstop, but the loop no
// longer relies on it as the ONLY bound. Two UNIFORM env knobs (no
// per-GVR/per-name branch — feedback_no_special_cases) bound the loop:
//
//   - PHASE1_SYNC_PASS_GRACE_SECONDS (default 45): each WaitForCacheSync
//     pass runs under a per-pass CHILD ctx, not the outer 900s ctx. A
//     single never-HasSynced informer can therefore only stall ONE pass
//     for `passGrace`, not the whole budget.
//   - PHASE1_SYNC_QUIESCENCE_SECONDS (default 10): once the registered set
//     has been STABLE (count unchanged) for this window AND every informer
//     that CAN sync has, the barrier returns "good enough" (nil error,
//     readiness flips) even if a stuck informer never reached HasSynced.
//     The stuck GVR set is named in the cache.phase1.sync_wait_good_enough
//     structured log.
//
// "Good enough" is SAFE because a late- or never-syncing informer is
// covered downstream: lazy register-on-navigation serves its first /call
// via the apiserver fallthrough (informer-fallthrough-not-synced), and the
// refresher converges its data into L1 as events land — readiness gates on
// "substrate mostly warm + set stopped growing", not "every version-pinned
// composition CRD finished its initial LIST". This extends the same
// readiness-independent-of-cluster-shape invariant Ship 2 / 0.30.196 used
// for the background cohort seed.
//
// INVARIANT the count-equality test depends on: the registered-informer
// set is append-only during Phase 1 in practice — RemoveResourceType is
// wired to the CRD-DELETE event bridge (live since Ship L/0.30.246; the
// #117 periodic sweep was closed superseded 2026-06-12), which fires
// during Phase 1 only if a CRD is deleted mid-walk (rare; a delete in
// that window could make COUNT-equality mask a set change for one pass).
// So an unchanged COUNT across a pass implies an unchanged SET. If a future change adds an in-Phase-1
// de-registration path, this proxy breaks and the loop must compare
// the GVR set, not the count.
//
// Returns nil on success, ctx.Err()/DeadlineExceeded on cancellation. In
// modePassthrough there are no informers — returns nil immediately.
func (rw *ResourceWatcher) WaitAllInformersSynced(ctx context.Context) error {
	if rw == nil || rw.mode == modePassthrough {
		return nil
	}

	start := time.Now()

	// Fix 1b (task #43): uniform bounds, read once. Per-pass grace caps how
	// long a single WaitForCacheSync pass can block on a slow/stuck informer
	// (a child ctx, NOT the outer 900s budget). Quiescence is the
	// set-stability window after which we accept "good enough".
	passGrace := phase1SyncPassGrace()
	quiescence := phase1SyncQuiescence()

	// Set-stability tracking across passes (touched only in this goroutine).
	lastCount := -1
	lastChange := start

	for pass := 1; ; pass++ {
		if ctx.Err() != nil {
			slog.WarnContext(ctx, "cache.phase1.sync_wait_incomplete",
				slog.String("subsystem", "cache"),
				slog.Int("pass", pass),
				slog.Int64("waited_ms", time.Since(start).Milliseconds()),
				redact.UpstreamErr(ctx.Err()),
			)
			return ctx.Err()
		}

		// Snapshot the informer set + count + GVRs under the lock so a
		// post-pass !HasSynced check can name the stuck GVRs.
		rw.mu.RLock()
		countBefore := len(rw.informers)
		syncs := make([]clientcache.InformerSynced, 0, countBefore)
		gvrs := make([]schema.GroupVersionResource, 0, countBefore)
		waited := make(map[schema.GroupVersionResource]struct{}, countBefore)
		for gvr, gi := range rw.informers {
			syncs = append(syncs, rw.syncedOrRefused(gvr, gi.Informer()))
			gvrs = append(gvrs, gvr)
			waited[gvr] = struct{}{}
		}
		rw.mu.RUnlock()
		rw.syncBarrierWaited.Store(&waited) // #1815: the set this pass waits on

		if len(syncs) == 0 {
			// Nothing registered — vacuously synced.
			return nil
		}

		// Track set-stability: a change resets the quiescence clock.
		if countBefore != lastCount {
			lastCount = countBefore
			lastChange = time.Now()
		}

		// Wait for this snapshot's informers to sync under a PER-PASS child
		// ctx (outside rw.mu, so concurrent registrations are not blocked).
		// A single never-HasSynced informer can stall at most this one pass
		// for `passGrace` — never the whole outer budget.
		passCtx, cancel := context.WithTimeout(ctx, passGrace)
		synced := clientcache.WaitForCacheSync(passCtx.Done(), syncs...)
		cancel()

		// The outer budget being exhausted is the hard backstop — surface it
		// as the existing incomplete warning regardless of pass outcome.
		if ctx.Err() != nil {
			slog.WarnContext(passCtx, "cache.phase1.sync_wait_incomplete",
				slog.String("subsystem", "cache"),
				slog.Int("pass", pass),
				slog.Int("informer_count", countBefore),
				slog.Int64("waited_ms", time.Since(start).Milliseconds()),
				redact.UpstreamErr(ctx.Err()),
			)
			return ctx.Err()
		}

		countAfter := rw.RegisteredCount()
		setStable := countAfter == countBefore

		if synced && setStable {
			// Happy path: every informer in a stable set synced, or had its
			// LIST refused (#1532: named here, the rest synced).
			refused := make([]string, 0)
			rw.mu.RLock()
			for _, gvr := range gvrs {
				if gi, ok := rw.informers[gvr]; ok && !gi.Informer().HasSynced() {
					if _, r := rw.listRefused[gvr]; r {
						refused = append(refused, gvr.String())
					}
				}
			}
			rw.mu.RUnlock()
			slog.Info("cache.phase1.sync_wait_complete",
				slog.String("subsystem", "cache"),
				slog.Int("passes", pass),
				slog.Int("informer_count", countAfter),
				slog.Int64("waited_ms", time.Since(start).Milliseconds()),
				slog.Int("refused_count", len(refused)),
				slog.Any("refused_gvrs", refused),
			)
			return nil
		}

		// Pass did NOT fully sync (or set still growing). If the registered
		// set has been STABLE for the quiescence window, accept "good
		// enough": the informers that can sync have, and the stuck ones are
		// covered by lazy-register fallthrough + the refresher. Name the
		// stuck GVRs so the operator can see exactly what was deferred.
		if setStable && time.Since(lastChange) >= quiescence {
			unsynced := make([]string, 0)
			rw.mu.RLock()
			for _, gvr := range gvrs {
				if gi, ok := rw.informers[gvr]; ok && !gi.Informer().HasSynced() {
					unsynced = append(unsynced, gvr.String())
				}
			}
			rw.mu.RUnlock()
			slog.Info("cache.phase1.sync_wait_good_enough",
				slog.String("subsystem", "cache"),
				slog.Int("passes", pass),
				slog.Int("informer_count", countAfter),
				slog.Int64("waited_ms", time.Since(start).Milliseconds()),
				slog.Int64("set_stable_ms", time.Since(lastChange).Milliseconds()),
				slog.Int("unsynced_count", len(unsynced)),
				slog.Any("unsynced_gvrs", unsynced),
				slog.String("reason", "registered set stable for the quiescence window; deferring still-unsynced informers to lazy-register fallthrough + refresher"),
			)
			return nil
		}

		// Set still changing OR not yet quiescent — re-snapshot and re-wait.
		slog.Info("cache.phase1.sync_wait_repass",
			slog.String("subsystem", "cache"),
			slog.Int("pass", pass),
			slog.Int("count_before", countBefore),
			slog.Int("count_after", countAfter),
			slog.Bool("pass_synced", synced),
			slog.Int64("set_stable_ms", time.Since(lastChange).Milliseconds()),
			slog.String("reason", "set still growing or not yet quiescent — re-snapshotting"),
		)
	}
}

// phase1SyncPassGrace is the bound of ONE Phase-1 sync pass
// (PHASE1_SYNC_PASS_GRACE_SECONDS, default 45): the longest one pass of the
// Step 7 barrier, or of WaitInformersSynced, waits on informers that do not
// sync.
func phase1SyncPassGrace() time.Duration {
	return time.Duration(env.Int("PHASE1_SYNC_PASS_GRACE_SECONDS", 45)) * time.Second
}

// phase1SyncQuiescence is the Step 7 barrier's "good enough" window
// (PHASE1_SYNC_QUIESCENCE_SECONDS, default 10): once the waited set has been
// stable this long, a pass that ends with informers still unsynced ends the
// wait.
func phase1SyncQuiescence() time.Duration {
	return time.Duration(env.Int("PHASE1_SYNC_QUIESCENCE_SECONDS", 10)) * time.Second
}

// syncedOrRefused is the Phase-1 sync waits' exit predicate for one informer
// (#1532): it has synced, or the apiserver refused its LIST terminally
// (NotFound / Forbidden), which no reflector retry heals. Shared by the Step 7
// barrier and WaitInformersSynced so the two cannot drift.
func (rw *ResourceWatcher) syncedOrRefused(gvr schema.GroupVersionResource, inf clientcache.SharedIndexInformer) clientcache.InformerSynced {
	return func() bool { return inf.HasSynced() || rw.listRefusedNow(gvr) }
}

// SyncBarrierWaitedOn reports whether the Step 7 barrier's last pass waited
// on gvr's informer (false before the barrier ran). A type it waited on, and
// gave up on if it is still unsynced, needs no second wait.
func (rw *ResourceWatcher) SyncBarrierWaitedOn(gvr schema.GroupVersionResource) bool {
	if rw == nil {
		return false
	}
	m := rw.syncBarrierWaited.Load()
	if m == nil {
		return false
	}
	_, ok := (*m)[gvr]
	return ok
}

// phase1SyncPoll is how often WaitInformersSynced re-reads its informers:
// client-go WaitForCacheSync's own poll period, which the Step 7 barrier uses.
const phase1SyncPoll = 100 * time.Millisecond

// WaitInformersSynced waits for the informers of gvrs to sync, ALL TOGETHER,
// under the Step 7 barrier's own policy (WaitAllInformersSynced): passes
// bounded by phase1SyncPassGrace (a child of ctx), the #1532 exit predicate
// (syncedOrRefused), the barrier's poll period, and the quiescence rule. The
// waited set is fixed, so it is stable from the start: the wait ends after
// the first pass in which every waited informer synced (or was refused), or
// after the first pass that ends at or past phase1SyncQuiescence from the
// start. Its bound is therefore at most quiescence + grace (one pass, the
// grace, at the defaults, where the grace exceeds the quiescence).
//
// onSynced (may be nil) is called once per waited gvr, as soon as its
// informer is seen synced (the first poll included, and a last poll after the
// wait ends), so a caller can start work on a synced type without waiting for
// the slowest one. It runs on the waiting goroutine and must not block.
//
// It returns the gvrs whose informer has synced when it returns, and the end
// of its first pass's bound (start + grace). A gvr with no registered
// informer is not waited on and is not in the result.
//
// Unlike WaitAllInformersSynced it waits only on gvrs, not on every
// registered informer, so an unrelated type the barrier already gave up on
// cannot cost another pass. A type whose LIST keeps failing transiently (a
// 5xx, a 429, a timeout) costs at most that bound, never the outer budget.
// #1815: the literal warm's second round.
func (rw *ResourceWatcher) WaitInformersSynced(ctx context.Context, gvrs []schema.GroupVersionResource, onSynced func(schema.GroupVersionResource)) (map[schema.GroupVersionResource]bool, time.Time) {
	out := map[schema.GroupVersionResource]bool{}
	passGrace, quiescence := phase1SyncPassGrace(), phase1SyncQuiescence()
	start := time.Now()
	passEnd := start.Add(passGrace)
	if rw == nil || rw.mode == modePassthrough || len(gvrs) == 0 {
		return out, passEnd
	}
	type waited struct {
		gvr      schema.GroupVersionResource
		inf      clientcache.SharedIndexInformer
		done     clientcache.InformerSynced
		reported bool
	}
	var ws []*waited
	rw.mu.RLock()
	for _, gvr := range gvrs {
		gi, ok := rw.informers[gvr]
		if !ok {
			continue
		}
		inf := gi.Informer()
		ws = append(ws, &waited{gvr: gvr, inf: inf, done: rw.syncedOrRefused(gvr, inf)})
	}
	rw.mu.RUnlock()
	if len(ws) == 0 {
		return out, passEnd
	}
	// poll reads every waited informer (not only up to the first unsynced
	// one, as WaitForCacheSync does), reports the newly synced ones, and
	// tells whether every one has synced or been refused.
	poll := func() bool {
		all := true
		for _, w := range ws {
			if !w.reported && w.inf.HasSynced() {
				w.reported = true
				if onSynced != nil {
					onSynced(w.gvr)
				}
			}
			if !w.done() {
				all = false
			}
		}
		return all
	}
	for {
		passCtx, cancel := context.WithTimeout(ctx, passGrace)
		synced := poll()
		ticker := time.NewTicker(phase1SyncPoll)
		for !synced {
			select {
			case <-passCtx.Done():
			case <-ticker.C:
				synced = poll()
				continue
			}
			break
		}
		ticker.Stop()
		cancel()
		if synced || ctx.Err() != nil || time.Since(start) >= quiescence {
			break
		}
	}
	poll() // a type that synced since the last tick is reported too
	for _, w := range ws {
		if w.reported {
			out[w.gvr] = true
		}
	}
	return out, passEnd
}

// TypeConfirmer confirms (conjunct 4) types as they are handed to it: each
// type that is registered and not confirmed yet, once, through the confirm
// steps every confirm path shares (lookupGroupVersions, applyConfirms).
//
// READS, one group/version at a time (single-flight): a type handed over
// while its group/version's read runs joins that read; a read is never
// started for a group/version while another one runs.
//
//   - A completed read that says the type IS served (and known) confirms it,
//     whenever the type was handed over: once listed, a type stays listed.
//   - Any other answer (absent, unknown, an error) is trusted only from a
//     read that STARTED after the type was handed over. Listing is not
//     settled when a type syncs: a CRD created after startup registers
//     before discovery publishes it, so an older read can omit a type that a
//     fresh one lists. Such a type waits for (or starts) a fresh read of its
//     group/version. At most two reads per type, then it is settled.
//
// It ONLY CONFIRMS: an answer that the type is not served is applied by no
// one here. Retractions stay with the paths that own them (the 30 s
// discovery tick, the registration's confirm, the CRD teardown), so an older
// read's "absent" can never undo a confirm another path made meanwhile.
//
// A group/version whose read hangs holds up only its own types. A type that
// joined a read started before its hand-over, which then hangs, can linger
// for up to two read timeouts (that read, then its own) after the round that
// handed it over: WaitUntil still stops at its deadline, and every goroutine
// is counted in the watcher's goroutineWG and ends when its read returns or
// the watcher stops. Each type is applied as soon as a read answers it, under a ctx the caller's cancellation
// does not reach (pagebudget.Detach, #1115; the registration's confirm-prime
// likewise runs under context.Background()): an answer that lands after the
// caller stopped waiting still applies. The discovery client's own request
// timeout bounds each read. #1815: the literal warm's second round.
type TypeConfirmer struct {
	rw   *ResourceWatcher
	ctx  context.Context
	mu   sync.Mutex
	seen map[schema.GroupVersionResource]struct{}
	gvs  map[string]*gvReads
	seq  uint64 // hand-overs so far; a read records it when it starts
	wg   sync.WaitGroup
	// inflight counts the types handed over and not yet settled, read
	// synchronously by WaitUntil (wg alone can only be waited on).
	inflight atomic.Int64
}

// gvReads is one group/version's read state, guarded by TypeConfirmer.mu.
type gvReads struct {
	running *gvRead // the read in flight, nil when none
	last    *gvRead // the last completed read, nil before the first
}

// gvRead is one discovery read of a group/version. startSeq is the number of
// hand-overs when it started, so it started after the hand-over of every type
// whose seq is <= startSeq. lookup and ok are set before done is closed; ok
// is false when the read was not made (ctx ended): then it answers nothing.
type gvRead struct {
	startSeq uint64
	done     chan struct{}
	lookup   gvServedLookup
	ok       bool
}

// NewTypeConfirmer returns a confirmer for rw (nil-safe: a nil or
// passthrough watcher confirms nothing).
func (rw *ResourceWatcher) NewTypeConfirmer(ctx context.Context) *TypeConfirmer {
	if ctx == nil {
		ctx = context.Background()
	}
	return &TypeConfirmer{
		rw: rw, ctx: pagebudget.Detach(ctx),
		seen: map[schema.GroupVersionResource]struct{}{}, gvs: map[string]*gvReads{},
	}
}

// Confirm starts the confirm of gvr if it is registered, not confirmed and
// not handed over before; it returns at once (it never blocks on discovery,
// so it may be called from a wait's onSynced).
func (c *TypeConfirmer) Confirm(gvr schema.GroupVersionResource) {
	if c == nil || c.rw == nil || c.rw.mode == modePassthrough {
		return
	}
	rw := c.rw
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, dup := c.seen[gvr]; dup {
		return
	}
	c.seen[gvr] = struct{}{}
	// The read lock is enough: Stop closes stopCh under the write lock, so a
	// goroutine counted here is counted before Stop's Wait.
	rw.mu.RLock()
	disco := rw.disco
	_, registered := rw.informers[gvr]
	_, confirmed := rw.confirmed[gvr]
	if disco == nil || !registered || confirmed || rw.stopRequestedLocked() {
		rw.mu.RUnlock()
		return
	}
	rw.goroutineWG.Add(1)
	rw.mu.RUnlock()
	c.seq++
	mySeq := c.seq
	c.wg.Add(1)
	c.inflight.Add(1)
	go func() {
		defer rw.goroutineWG.Done()
		defer c.wg.Done()
		defer c.inflight.Add(-1)
		c.settle(gvr, mySeq, disco)
	}()
}

// settle runs on the type's own goroutine (counted in rw.goroutineWG) until a
// read answers gvr: a served answer from any completed read, or any answer
// from a read that started after the hand-over (mySeq). It applies only a
// served answer.
func (c *TypeConfirmer) settle(gvr schema.GroupVersionResource, mySeq uint64, disco ResourceTypeDiscovery) {
	rw := c.rw
	gv := groupVersionString(gvr)
	for {
		c.mu.Lock()
		st := c.gvs[gv]
		if st == nil {
			st = &gvReads{}
			c.gvs[gv] = st
		}
		if last := st.last; last != nil && last.ok {
			r := last.lookup.resultFor(gvr.Resource)
			if r.served && r.known {
				c.mu.Unlock()
				rw.applyConfirms(c.ctx, []schema.GroupVersionResource{gvr}, map[string]gvServedLookup{gv: last.lookup}, true, confirmRetractWalkConfirm)
				return
			}
		}
		if last := st.last; last != nil && last.startSeq >= mySeq {
			c.mu.Unlock()
			// A read that started after the hand-over says not served, or
			// could not say: settled, nothing applied. An UNKNOWN answer is
			// still counted as a retain-on-unknown decision (#217), as the
			// shared apply step counts it.
			if last.ok {
				if r := last.lookup.resultFor(gvr.Resource); !r.known {
					recordConfirmRetainedUnknown(r.reason)
				}
			}
			return
		}
		read := st.running
		if read == nil {
			select {
			case <-rw.stopCh:
				c.mu.Unlock()
				return
			default:
			}
			read = &gvRead{startSeq: c.seq, done: make(chan struct{})}
			st.running = read
			rw.goroutineWG.Add(1) // this goroutine is counted, so the WaitGroup is not at zero
			go c.read(disco, gv, gvr, st, read)
		}
		c.mu.Unlock()
		select {
		case <-read.done:
		case <-rw.stopCh:
			return
		}
	}
}

// read makes one discovery read of gv and publishes it as st's last read.
func (c *TypeConfirmer) read(disco ResourceTypeDiscovery, gv string, gvr schema.GroupVersionResource, st *gvReads, read *gvRead) {
	defer c.rw.goroutineWG.Done()
	lookups, ok := lookupGroupVersions(c.ctx, disco, []schema.GroupVersionResource{gvr})
	c.mu.Lock()
	if ok {
		read.lookup, read.ok = lookups[gv], true
	}
	st.running = nil
	st.last = read
	c.mu.Unlock()
	close(read.done)
}

// WaitUntil waits until every type handed over so far has been applied, or
// until by, ctx's end or the watcher's stop. It reports whether they had all
// been applied. A by in the past still reports types already applied. After
// the watcher's Stop it reports true: the stopped goroutines leave without
// applying, and nothing is left in flight.
func (c *TypeConfirmer) WaitUntil(ctx context.Context, by time.Time) bool {
	if c == nil || c.rw == nil {
		return true
	}
	if c.inflight.Load() == 0 {
		return true
	}
	done := make(chan struct{})
	go func() { c.wg.Wait(); close(done) }() // ends with the last apply goroutine
	timer := time.NewTimer(time.Until(by))
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
	case <-ctx.Done():
	case <-c.rw.stopCh:
		// The waiting types leave at once on Stop, without applying: wait
		// for them to leave (still bounded by by), not for their reads.
		select {
		case <-done:
			return true
		case <-timer.C:
		case <-ctx.Done():
		}
	}
	return c.inflight.Load() == 0
}

// RegisteredGVRs returns a snapshot of every GVR with a registered
// informer. The no-hardcode falsifier asserts over this full set that
// the orphan GVR is absent — a stronger check than a single-GVR probe.
func (rw *ResourceWatcher) RegisteredGVRs() []schema.GroupVersionResource {
	if rw == nil || rw.mode == modePassthrough {
		return nil
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	out := make([]schema.GroupVersionResource, 0, len(rw.informers))
	for gvr := range rw.informers {
		out = append(out, gvr)
	}
	return out
}

// IsRegistered reports whether an informer exists for gvr. Convenience
// over RegisteredGVRs for single-GVR assertions (falsifier tests).
func (rw *ResourceWatcher) IsRegistered(gvr schema.GroupVersionResource) bool {
	if rw == nil || rw.mode == modePassthrough {
		return false
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	_, ok := rw.informers[gvr]
	return ok
}

// RegisteredCount returns the number of registered informers without
// allocating a slice. The Phase 1 walk driver polls this to detect when
// the CRD-watch + resolution fan-out has settled.
func (rw *ResourceWatcher) RegisteredCount() int {
	if rw == nil || rw.mode == modePassthrough {
		return 0
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	return len(rw.informers)
}

// Ship 0.30.127: WithPhase1Resolution / IsPhase1Resolution + their context
// key were removed (sole consumer — the deleted phase1IteratorCap).

// ctxKeyInternalEndpointType is the typed empty-struct context key for
// WithInternalEndpoint / InternalEndpointFromContext.
type ctxKeyInternalEndpointType struct{}

var ctxKeyInternalEndpoint = ctxKeyInternalEndpointType{}

// WithInternalEndpoint attaches an internal-dispatch apiserver endpoint
// to ctx. The RESTAction resolver's endpoint-resolution step consults
// this when a non-UAF api[] stage has NO EndpointRef AND the request is
// driven by an internal/startup path that has no per-user `-clientconfig`
// Secret to read.
//
// This is a GENERAL mechanism, not a per-resource carve-out
// (feedback_no_special_cases.md): any internal driver — Phase 1's
// SA-credentialed resolution walk today, a future background refresher
// tomorrow — can tell the standard resolver which endpoint to dispatch
// against instead of the per-user clientconfig lookup. The resolver
// stays one code path; only the endpoint SOURCE is parameterised.
//
// ep is carried as `any` so the cache package does not couple to the
// plumbing endpoints type; the resolver type-asserts to its endpoint
// type. nil ep returns the parent context unchanged.
func WithInternalEndpoint(ctx context.Context, ep any) context.Context {
	if ctx == nil || ep == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyInternalEndpoint, ep)
}

// InternalEndpointFromContext returns the internal-dispatch endpoint
// attached by WithInternalEndpoint, or (nil, false) when none was set
// (the ordinary per-user request path — the resolver then takes its
// standard per-user clientconfig lookup).
func InternalEndpointFromContext(ctx context.Context) (any, bool) {
	if ctx == nil {
		return nil, false
	}
	v := ctx.Value(ctxKeyInternalEndpoint)
	if v == nil {
		return nil, false
	}
	return v, true
}

// ctxKeyInternalRESTConfigType is the typed empty-struct context key for
// WithInternalRESTConfig / InternalRESTConfigFromContext.
type ctxKeyInternalRESTConfigType struct{}

var ctxKeyInternalRESTConfig = ctxKeyInternalRESTConfigType{}

// WithInternalRESTConfig attaches a ready-built apiserver *rest.Config to
// ctx. The snowplow object/resourceRef client-construction sites consult
// this when an internal/startup driver (Phase 1's SA-credentialed
// resolution walk) is in flight, and use it directly instead of rebuilding
// a client from the context endpoint via kubeconfig.NewClientConfig.
//
// 0.30.103 bug fix — WHY a *rest.Config and not just the endpoint:
// kubeconfig.NewClientConfig(ctx, ep) marshals the endpoint into a
// kubeconfig document and hands it to client-go's clientcmd loader. That
// path is CERT-AUTH-ONLY and base64-aware:
//   - it has NO token field — a token-bearing endpoint loses its only
//     credential (the SA client would then be unauthenticated);
//   - clientcmd base64-DECODES certificate-authority-data, so it requires
//     the CA to be base64-encoded. The per-user `<user>-clientconfig`
//     Secret stores credentials base64-encoded (the authn signup flow
//     base64-encodes them), so the per-user path works. But the snowplow
//     service account's in-cluster credentials — the projected
//     /var/run/secrets/.../token (a raw JWT) and ca.crt (raw PEM) — are
//     NOT base64-encoded. Feeding the raw-PEM SA CA through that path
//     fails with "illegal base64 data at input byte 0".
//
// So the SA cannot be expressed as a kubeconfig-loadable endpoint at all.
// The SA *rest.Config must be built directly from the raw in-cluster
// credentials (rest.InClusterConfig), then carried here so the resolver's
// client-construction sites use it verbatim — bypassing the
// base64/cert-only kubeconfig path entirely.
//
// This is a GENERAL mechanism, not a per-resource carve-out
// (feedback_no_special_cases.md): any internal driver can hand the
// resolver a pre-built *rest.Config; only the client SOURCE is
// parameterised, the resolver stays one code path. Ordinary per-user
// requests never set it and fall through to the unchanged
// kubeconfig.NewClientConfig path.
//
// rc is carried as `any` so the cache package does not couple to the
// k8s.io/client-go/rest type; the consuming site type-asserts to
// *rest.Config. nil rc returns the parent context unchanged.
func WithInternalRESTConfig(ctx context.Context, rc any) context.Context {
	if ctx == nil || rc == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyInternalRESTConfig, rc)
}

// InternalRESTConfigFromContext returns the internal-dispatch *rest.Config
// attached by WithInternalRESTConfig, or (nil, false) when none was set
// (the ordinary per-user request path — the caller then builds a client
// from the context endpoint via kubeconfig.NewClientConfig).
func InternalRESTConfigFromContext(ctx context.Context) (any, bool) {
	if ctx == nil {
		return nil, false
	}
	v := ctx.Value(ctxKeyInternalRESTConfig)
	if v == nil {
		return nil, false
	}
	return v, true
}

// ctxKeyServeWatcherType is the typed empty-struct context key for
// WithServeWatcher / ServeWatcherFromContext.
type ctxKeyServeWatcherType struct{}

var ctxKeyServeWatcher = ctxKeyServeWatcherType{}

// WithServeWatcher attaches the shared *ResourceWatcher to ctx so an
// internal-dispatch LIST can serve from the informer indexer instead of a
// live apiserver LIST when the GVR is servable — #121 1a.
//
// WHY (the #121 root cause): the internal-REST-config LIST path
// (dispatchViaInternalRESTConfig) ALWAYS issues a live paged apiserver LIST;
// it never consults the informer, even for a GVR whose informer is fully
// synced. At 50K compositions the boot re-walk's benchapps LIST is therefore
// a 27.5s / 60K-item live LIST that runs ~24s AFTER the informer already
// synced (measured: informer HasSynced ~3.9s, LIST at ~27.5s) — pure waste
// that eats the boot-scope budget and deadline-cuts the seed
// (docs/boot-walk-deadline-rootcause-2026-07-09.md).
//
// This mechanism is PREWARM-SCOPED by construction: only the Phase 1 walk /
// seed context attaches it (withPhase1SAContext, alongside the SA
// WithInternalRESTConfig it already sets). Ordinary per-user /call requests
// NEVER attach it, so their dispatch is byte-identical to pre-1a — the
// informer-serve branch is skipped entirely (ServeWatcherFromContext returns
// false) and the live LIST runs exactly as today.
//
// GENERAL, not a per-resource carve-out (feedback_no_special_cases): any
// internal driver can attach the watcher; the serve/fall-through decision is
// the uniform IsServable predicate over every GVR. nil rw returns the parent
// context unchanged (the fall-through-to-live-LIST path is preserved).
func WithServeWatcher(ctx context.Context, rw *ResourceWatcher) context.Context {
	if ctx == nil || rw == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyServeWatcher, rw)
}

// ServeWatcherFromContext returns the *ResourceWatcher attached by
// WithServeWatcher, or (nil, false) when none was set (the ordinary per-user
// request path — the caller then takes its unchanged live-LIST dispatch).
func ServeWatcherFromContext(ctx context.Context) (*ResourceWatcher, bool) {
	if ctx == nil {
		return nil, false
	}
	rw, ok := ctx.Value(ctxKeyServeWatcher).(*ResourceWatcher)
	if !ok || rw == nil {
		return nil, false
	}
	return rw, true
}
