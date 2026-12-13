// servable.go — Tag 0.30.98 (Tag A of the unified prewarm+pivot-
// servability design): the machinery behind conjuncts 3 and 4 of the
// four-conjunct servability gate.
//
//	servable(gvr) := registered(gvr)        // conjunct 1 — rw.informers
//	  AND HasSynced(gvr)                     // conjunct 2 — client-go latch
//	  AND watchHealthy(gvr)                  // conjunct 3 — this file
//	  AND resourceTypeConfirmed(gvr)         // conjunct 4 — this file (S4 fix)
//
// The predicate itself (servableLocked) lives in watcher.go alongside
// IsServable / ListObjectsServable. This file holds:
//
//   - ResourceTypeDiscovery: the narrow discovery interface conjunct 4
//     depends on (satisfied by k8s.io/client-go discovery.DiscoveryInterface).
//   - SetDiscoveryClient: startup wiring (main.go), mirrors SetMetadataClient.
//   - installWatchErrorHandler: SetWatchErrorHandler wiring for conjunct 3.
//   - RefreshDiscovery + StartDiscoveryRefresher: the ~30s ticker that
//     confirms resource types (flips a post-startup CRD unconfirmed->
//     confirmed) and clears watchBroken on a successful relist.
//
// CRITICAL — feedback_no_special_cases.md: there is ZERO hardcoded
// business-GVR list in this file. The discovery refresh iterates
// rw.informers (the set of registered GVRs) and runs the SAME
// ServerResourcesForGroupVersion check for every one. The ticker does
// NOT register GVRs — it only confirms ones already registered.

package cache

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/snowplow/internal/redact"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/informers"
	clientcache "k8s.io/client-go/tools/cache"
)

// discoveryRefreshInterval is the cadence of the conjunct-4 discovery
// ticker. ~30s is the design figure: short enough that a post-startup
// CRD flips confirmed within a single human-perceptible window, long
// enough that the periodic discovery LIST is negligible apiserver load
// (one ServerResourcesForGroupVersion call per registered group/version,
// deduped per refresh).
const discoveryRefreshInterval = 30 * time.Second

// ResourceTypeDiscovery is the narrow discovery surface conjunct 4
// (resourceTypeConfirmed) depends on. k8s.io/client-go's
// discovery.DiscoveryInterface satisfies it directly, so production
// wires a real (cached) discovery client; unit tests inject a double.
//
// ServerResourcesForGroupVersion returns the resources the apiserver
// currently serves for a group/version. A post-startup CRD's
// group/version returns an empty / 404 result until the CRD is
// installed and the apiextensions controller publishes its API — that
// transition is exactly what flips a GVR confirmed.
type ResourceTypeDiscovery interface {
	ServerResourcesForGroupVersion(groupVersion string) (*metav1.APIResourceList, error)
}

// SetDiscoveryClient wires the discovery client used by conjunct 4
// (resourceTypeConfirmed). Called once at startup from main.go AFTER
// NewResourceWatcher succeeds — mirrors SetMetadataClient.
//
// Passing nil clears the client. With no discovery client wired,
// resourceTypeConfirmedLocked returns true (degraded mode: the pivot
// keeps its pre-0.30.98 HasSynced-only behaviour). In production the
// discovery client MUST be wired so a post-startup CRD is correctly
// gated unconfirmed until the apiserver serves it.
//
// Nil-receiver safe (test path under CACHE_ENABLED=false).
func (rw *ResourceWatcher) SetDiscoveryClient(d ResourceTypeDiscovery) {
	if rw == nil {
		return
	}
	rw.mu.Lock()
	rw.disco = d
	rw.mu.Unlock()
}

// installWatchErrorHandler wires the conjunct-3 WATCH-error handler onto
// gi's informer. Callers MUST hold rw.mu.Lock() and MUST call this
// BEFORE Informer().Run — SetWatchErrorHandler returns an error once the
// informer has started.
//
// The closure fires whenever the reflector's ListAndWatch drops its
// connection with an error. It sets rw.watchBroken[gvr] so the next
// servability check falls through to apiserver. The flag is cleared by
// the discovery-refresh ticker once the informer's
// LastSyncResourceVersion advances (a successful relist) — see
// refreshOnceLocked. Rationale for that recovery hook: client-go re-arms
// ListAndWatch automatically after a watch error and the handler stays
// installed; there is no "watch healthy again" callback, so the cleanest
// in-process signal of a recovered relist is an advancing
// LastSyncResourceVersion.
//
// The closure captures gvr by value and references rw — it takes rw.mu
// itself, so it MUST NOT be invoked while the caller still holds the
// lock. client-go invokes it from the reflector goroutine, never under
// rw.mu, so that is safe in production. The FireWatchError test hook
// likewise invokes the closure without holding rw.mu.
func (rw *ResourceWatcher) installWatchErrorHandler(gvr schema.GroupVersionResource, gi informers.GenericInformer) {
	if gi == nil {
		return
	}
	rw.setWatchErrorHandlerLocked(context.Background(), gvr, gi, rw.watchErrorHandlerFor(gvr), true)
}

// installWatchErrorHandlerFor is installWatchErrorHandler for one informer
// INSTANCE (#870): the handler acts on the GVR's servability only while that
// instance is the live one. A build's candidate records its own watch state
// (copied in at the install) and aborts on a terminal LIST refusal; a retiring
// copy's errors change nothing. Callers MUST hold rw.mu.Lock().
func (rw *ResourceWatcher) installWatchErrorHandlerFor(ctx context.Context, gvr schema.GroupVersionResource, in *storeInstance) {
	if in == nil || in.gi == nil {
		return
	}
	rw.setWatchErrorHandlerLocked(ctx, gvr, in.gi, rw.watchErrorHandlerForInstance(gvr, in), rw.instances[gvr] == in)
}

func (rw *ResourceWatcher) setWatchErrorHandlerLocked(ctx context.Context, gvr schema.GroupVersionResource, gi informers.GenericInformer,
	handler func(*clientcache.Reflector, error), live bool) {
	if err := gi.Informer().SetWatchErrorHandler(handler); err != nil {
		// Reachable only if the informer already started — which the
		// callers guarantee against (handler installed pre-Run). Log a
		// WARN so the regression is visible without failing the boot.
		slog.WarnContext(ctx, "cache.watch.set_error_handler_failed",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			// #1684: client-go's own "informer has already started"; no
			// apiserver answer reaches this error (TestSetWatchErrorHandlerError_1684).
			redact.UpstreamErr(err),
		)
		return
	}
	if live {
		rw.markWatchHandlerInstalledLocked(gvr)
	}
}

// watchErrorHandlerFor builds the per-GVR reflector error handler.
//
// A NAMED CONSTRUCTOR, not an inline closure (1.12.7 review C-2): the ONLY
// thing worth asserting about this handler is that the count happens ABOVE the
// one-shot, and an arm can only assert that by driving the real handler twice.
// Hoisting it here is what lets the falsifier hold the installed closure rather
// than re-implement its arithmetic.
func (rw *ResourceWatcher) watchErrorHandlerFor(gvr schema.GroupVersionResource) func(*clientcache.Reflector, error) {
	return rw.watchErrorHandlerForInstance(gvr, nil)
}

// watchErrorHandlerForInstance is watchErrorHandlerFor bound to one informer
// instance (nil = whatever instance is live: the test hooks). The live check
// and the servability write happen under ONE rw.mu section, so a swap can never
// land between them.
func (rw *ResourceWatcher) watchErrorHandlerForInstance(gvr schema.GroupVersionResource, in *storeInstance) func(*clientcache.Reflector, error) {
	return func(_ *clientcache.Reflector, err error) {
		// #928 F1 — the instance's position at this error, read before rw.mu
		// (the reflector calls this handler with no lock of its own held).
		var pos string
		if in != nil {
			pos = in.gi.Informer().LastSyncResourceVersion()
		}
		rw.mu.Lock()
		if in != nil && rw.instances[gvr] != in {
			// #870 — not the live copy. A candidate keeps its own watch state
			// and its build aborts on a terminal LIST refusal (#796's
			// classification: only a CRD version or an RBAC grant heals it). A
			// retiring copy's error changes nothing. The state is the LATEST
			// error and the position at it; the install judges it by the live
			// copy's recovery rule (storeInstance.watchStateNow).
			refusedNow := apierrors.IsNotFound(err) || apierrors.IsForbidden(err)
			var aborted *buildAccount
			if b := rw.builds[gvr]; b != nil && b.inst == in {
				in.broken = true
				in.brokenAt = pos
				in.refused = refusedNow
				in.watchErrs.Add(1) // #1146 — the install's off-lock position read is judged against it
				if refusedNow {
					aborted = rw.abortBuildLocked(gvr)
				}
			}
			rw.unlockAndDetach() // #1146 — an abort retires the copy's delivery log
			recordWatchError()
			if aborted != nil {
				aborted.endAll(outcomeAbortRefused, windowNow())
				noteSwapOutcome(gvr, outcomeAbortRefused)
				// log-ctx-waiver: informer-event: a watch error on the reflector goroutine
				slog.Warn("cache.store.swap.aborted_refused",
					slog.String("subsystem", "cache"),
					slog.String("gvr", gvr.String()),
					slog.String("hint", "the replacement store's LIST was refused (not found / forbidden), so the "+
						"build was aborted; the live copy keeps serving and its known-stale keys stay counted"))
			}
			return
		}
		if rw.watchBroken == nil {
			rw.watchBroken = map[schema.GroupVersionResource]struct{}{}
		}
		_, already := rw.watchBroken[gvr]
		rw.watchBroken[gvr] = struct{}{}
		bumpServabilityEpoch(gvr) // #854 — an exit from servable
		// #796 — the LATEST error decides whether the LIST is refused: a
		// terminal NotFound / Forbidden (client-go wraps the LIST error with
		// %w, so apierrors classifies through it) sets the mark, any other
		// error removes it.
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			if rw.listRefused == nil {
				rw.listRefused = map[schema.GroupVersionResource]struct{}{}
			}
			rw.listRefused[gvr] = struct{}{}
		} else {
			delete(rw.listRefused, gvr)
		}
		rw.mu.Unlock()
		// 1.12.7 — count EVERY reflector error. The WARN below is one-shot per
		// GVR (map membership), which keeps a broken watch from flooding the
		// log but also hides the retry rate: one failure and a failure every
		// second look identical. The counter is what makes the rate visible.
		recordWatchError()
		// #260 change-4 — per-RBAC-GVR watch-error RATE (no-op for non-RBAC). A
		// forced-verification LIST is a LIST, never a WATCH, so it never reaches
		// this handler: this counter is #263-safe by code path.
		recordRBACWatchError(gvr)
		if !already {
			// log-ctx-waiver: informer-event: a watch error on the reflector goroutine
			slog.Warn("cache.watch.broken",
				slog.String("subsystem", "cache"),
				slog.String("gvr", gvr.String()),
				// #1684: the reflector's LIST/WATCH error is the apiserver's StatusError.
				redact.UpstreamErr(err),
				slog.String("effect", "servable=false until reflector relists; pivot falls through to apiserver"),
			)
		}
		// #807 — a 404 may mean the CRD retired this version. The check and the
		// teardown run on the CRD-lifecycle worker, never here: this is the
		// reflector goroutine of the very informer that would be stopped.
		if apierrors.IsNotFound(err) {
			crdDiscoverySingleton().submitListRefused(rw, gvr)
		}
	}
}

// markWatchHandlerInstalledLocked records a successful install.
//
// 0.30.99 Tag B — watch-handler coverage guard, so
// assertWatchHandlerCoverageLocked (run from the constructor's terminal block)
// can verify every registered GVR has a handler. Caller holds rw.mu.
func (rw *ResourceWatcher) markWatchHandlerInstalledLocked(gvr schema.GroupVersionResource) {
	if rw.watchHandlerInstalled == nil {
		rw.watchHandlerInstalled = map[schema.GroupVersionResource]struct{}{}
	}
	rw.watchHandlerInstalled[gvr] = struct{}{}
}

// assertWatchHandlerCoverageLocked verifies the 0.30.99 Tag B invariant:
// every GVR in rw.informers has had its conjunct-3 WATCH-error handler
// installed (recorded in rw.watchHandlerInstalled). Callers MUST hold
// rw.mu.
//
// Why a guard at all (architect's Tag B note): Tag A wires
// SetWatchErrorHandler on the three informer-creation paths, but its
// constructor install-loop only covers informers PRESENT at construction
// (the RBAC bootstrap set). A future pre-Start lazy-register path that
// routes around the constructor loop — e.g. if EnsureResourceType were
// ever invoked before NewResourceWatcher calls factory.Start — would
// register an informer the loop never sees. Without conjunct 3 that
// informer's pivot reads could serve a stale store after a dropped
// WATCH.
//
// 0.30.99 closes the gap STRUCTURALLY: addResourceTypeLocked now calls
// installWatchErrorHandler unconditionally at registration time (not
// only in the post-Start branch); addResourceTypeMetadataOnlyLocked
// already did. This assertion is the belt-and-braces check that the
// structural fix held — it runs once at startup and logs a loud WARN
// naming any GVR that slipped through, so a regression that reintroduces
// a coverage gap is visible at every boot rather than only under a
// dropped-WATCH incident.
//
// Logged-assertion (not panic): a missing handler degrades conjunct 3
// for one GVR but does not corrupt state — failing the boot would be a
// disproportionate response. The WARN is the SRE signal.
func (rw *ResourceWatcher) assertWatchHandlerCoverageLocked() {
	var missing []string
	for gvr := range rw.informers {
		if _, ok := rw.watchHandlerInstalled[gvr]; !ok {
			missing = append(missing, gvr.String())
		}
	}
	if len(missing) > 0 {
		// log-ctx-waiver: boot: the watcher constructor, once
		slog.Warn("cache.watch.handler_coverage_gap",
			slog.String("subsystem", "cache"),
			slog.Int("missing_count", len(missing)),
			slog.Any("missing_gvrs", missing),
			slog.String("effect", "conjunct 3 (watchHealthy) cannot fire for these GVRs — a dropped WATCH would not gate the pivot"),
			slog.String("hint", "a registration path bypassed installWatchErrorHandler — audit addResourceTypeLocked / addResourceTypeMetadataOnlyLocked"),
		)
		return
	}
	slog.Info("cache.watch.handler_coverage_ok",
		slog.String("subsystem", "cache"),
		slog.Int("informers", len(rw.informers)),
		slog.String("invariant", "every registered GVR has a WATCH-error handler (conjunct 3)"),
	)
}

// RefreshDiscovery runs ONE pass of the conjunct-4 discovery check over
// every currently-registered GVR and updates rw.confirmed. It also
// clears watchBroken for any GVR whose LastSyncResourceVersion has
// advanced since the previous pass (a successful relist).
//
// Exposed (not just ticker-internal) so main.go can prime confirmation
// once at startup before the first dispatch, and so the unit tests can
// drive the refresh deterministically. Safe for concurrent use; bounds
// every discovery call by ctx.
//
// Per feedback_no_special_cases.md: the GVR set is rw.informers — there
// is no parallel "prewarm set" and no hardcoded enumeration.
func (rw *ResourceWatcher) RefreshDiscovery(ctx context.Context) {
	if rw == nil || rw.mode == modePassthrough {
		return
	}

	// Snapshot the registered GVRs + the discovery client under the
	// lock; run the (potentially blocking) discovery calls WITHOUT the
	// lock; write results back under the lock.
	rw.mu.RLock()
	disco := rw.disco
	gvrs := make([]schema.GroupVersionResource, 0, len(rw.informers))
	gis := make([]informers.GenericInformer, 0, len(rw.informers))
	for gvr, gi := range rw.informers {
		gvrs = append(gvrs, gvr)
		gis = append(gis, gi)
	}
	rw.mu.RUnlock()

	// #1817 — the discovery observation of the served-group set: read it once
	// at boot, then, while a stage holds the apiserver's "not served" 404 for
	// some group/version, re-read it and dirty-mark the answers it now serves.
	// This is what reaches a group that appears with no CRD event (an
	// APIService) and no reader. A no-op, with no discovery call, once a list
	// was read and no answer is held. #1819 review round 3 SF-D: it starts the
	// read and does not wait for it — the read delivers its own marks — so the
	// confirm pass below never queues behind a slow discovery.
	if lister, ok := disco.(serverGroupsLister); ok && lister != nil {
		observeServedGroups(lister)
	}

	if len(gvrs) == 0 {
		return
	}

	// Resolve resource-type existence per group/version. Multiple GVRs
	// can share a group/version (e.g. several CompositionDefinition
	// versions) — dedupe so we issue one discovery call per gv.
	//
	// #483 — the dedupe is on the CALL, never on the ANSWER. One successful
	// discovery call returns the group/version's WHOLE resource list, so every
	// sibling is answered from it BY NAME (resultFor) instead of inheriting
	// whichever sibling Go's map iteration happened to reach first. Error and
	// nil-list answers are group/version-WIDE by construction and stay shared —
	// see gvServedLookup for why that asymmetry is load-bearing. Map presence is
	// the dedupe set, so no parallel `queried` map is needed.
	type gvKey = string
	lookups := map[gvKey]gvServedLookup{}
	if disco != nil {
		for _, gvr := range gvrs {
			if ctx.Err() != nil {
				return
			}
			gv := groupVersionString(gvr)
			if _, done := lookups[gv]; done {
				continue
			}
			lookups[gv] = groupVersionServed(disco, gv)
		}
	}

	// #1146 — each informer's position is read here, with no lock held:
	// LastSyncResourceVersion takes the informer's startedLock, which is never
	// waited on under rw.mu.
	rvs := make([]string, len(gis))
	for i, gi := range gis {
		rvs[i] = gi.Informer().LastSyncResourceVersion()
	}

	// Write confirmed + clear watchBroken on advanced RV, under the lock.
	rw.mu.Lock()
	defer rw.mu.Unlock()
	rw.ensureConfirmMapsLocked()
	for i, gvr := range gvrs {
		// disco == nil ⇒ lookups is empty ⇒ the zero lookup yields the zero
		// result ({false,false,""}), exactly as the pre-#483 zero-value map read
		// did; applyConfirmLocked ignores it under haveDisco==false either way.
		r := lookups[groupVersionString(gvr)].resultFor(gvr.Resource)
		// N2 (#1146 review) — re-read the informer under the write lock, as
		// the scoped passes do: a GVR torn down since the snapshot is skipped
		// (its confirmation and baseline must not be written back), and a
		// position read from an informer since replaced does not count for
		// its successor.
		cur, stillRegistered := rw.informers[gvr]
		if !stillRegistered {
			continue
		}
		rw.applyConfirmLocked(ctx, gvr, cur, positionIfCurrent(cur, gis[i], rvs[i]), disco != nil, r.served, r.known, r.reason, confirmRetractDiscoveryRefresh)
	}
}

// ensureConfirmMapsLocked lazily allocates the conjunct-3/4 state maps.
// Callers MUST hold rw.mu.Lock(). Shared by RefreshDiscovery and the
// scoped ConfirmResourceType so both write through the SAME maps.
func (rw *ResourceWatcher) ensureConfirmMapsLocked() {
	if rw.confirmed == nil {
		rw.confirmed = map[schema.GroupVersionResource]struct{}{}
	}
	if rw.lastSyncRV == nil {
		rw.lastSyncRV = map[schema.GroupVersionResource]string{}
	}
	if rw.retainUnknownWarned == nil {
		rw.retainUnknownWarned = map[schema.GroupVersionResource]struct{}{}
	}
}

// warnRetainUnknownLocked logs ONE WARN per GVR per #217 retain-on-unknown
// episode (rate-limited via rw.retainUnknownWarned). Callers MUST hold
// rw.mu.Lock() and MUST have called ensureConfirmMapsLocked. The counter
// (recordConfirmRetainedUnknown) carries the per-decision RATE; this log carries
// the human-readable episode edge without flooding on a sustained outage.
func (rw *ResourceWatcher) warnRetainUnknownLocked(ctx context.Context, gvr schema.GroupVersionResource, reason string) {
	if _, warned := rw.retainUnknownWarned[gvr]; warned {
		return
	}
	rw.retainUnknownWarned[gvr] = struct{}{}
	slog.WarnContext(ctx, "cache.servable.confirm_retained_unknown",
		slog.String("subsystem", "cache"),
		slog.String("gvr", gvr.String()),
		slog.String("reason", reason),
		slog.String("hint", "#217 conjunct-4 discovery was UNKNOWN (unavailable/errored); "+
			"the existing servability confirmation is being HELD OPEN rather than retracted — "+
			"fail-open on uncertainty. This warns once per GVR per flap episode; watch "+
			"snowplow_informer_confirm_retained_unknown_total for the rate."),
	)
}

// clearRetainUnknownWarnLocked ends a GVR's retain-on-unknown episode when a
// DEFINITE discovery answer (served or absent) arrives, re-arming the one-shot
// WARN for the next flap. Callers MUST hold rw.mu.Lock().
func (rw *ResourceWatcher) clearRetainUnknownWarnLocked(gvr schema.GroupVersionResource) {
	delete(rw.retainUnknownWarned, gvr)
}

// applyConfirmLocked is the per-GVR conjunct-3/4 update body extracted from
// RefreshDiscovery so the scoped ConfirmResourceType reuses the EXACT same
// confirm/recover logic — it does NOT fork a parallel predicate
// (feedback_no_special_cases / the architect's "reuse RefreshDiscovery's
// confirm logic" constraint). Callers MUST hold rw.mu.Lock() and MUST have
// called ensureConfirmMapsLocked.
//
//   - rv: gi's LastSyncResourceVersion, read by the caller with NO lock held
//     (#1146: it takes the informer's startedLock, which a RemoveEventHandler
//     can hold while it waits on a listener that waits on rw.mu). "" when the
//     caller has no reading of THIS informer (it was replaced between the read
//     and the lock): the recovery is then left to the next pass.
//
//   - haveDisco: a discovery client is wired (disco != nil). With no
//     discovery client, conjunct 4 is degraded-true (resourceTypeConfirmedLocked
//     returns true) so rw.confirmed is left untouched — identical to the
//     pre-extraction RefreshDiscovery branch.
//
//   - served/known/unknownReason: discovery's three-state answer for THIS GVR
//     (#217). served && known ⇒ confirm; !served && known ⇒ DEFINITE absent ⇒
//     retract; !known ⇒ UNKNOWN ⇒ fail-open (retain).
//
//     #483 — the answer is per RESOURCE, not per group/version. A caller
//     batching several GVRs of one group/version must project the shared
//     discovery call through gvServedLookup.resultFor(gvr.Resource) and must NOT
//     hand one sibling's verdict to the others; doing so retracted healthy
//     resources whose group/version mates were absent.
func (rw *ResourceWatcher) applyConfirmLocked(
	ctx context.Context,
	gvr schema.GroupVersionResource,
	gi informers.GenericInformer,
	rv string,
	haveDisco bool,
	served bool,
	known bool,
	unknownReason string,
	// 1.12.7 — which call path is re-evaluating conjunct 4, so a retraction
	// counted below names the code path rather than a category.
	reason string,
) {
	// Conjunct 4: confirm the resource type. With no discovery client,
	// haveDisco==false ⇒ resourceTypeConfirmedLocked already returns true,
	// so we leave rw.confirmed untouched here.
	if haveDisco {
		switch {
		case !known:
			// #217 UNKNOWN — discovery was unavailable/errored, so we could not
			// ask whether the type is served. FAIL OPEN: leave rw.confirmed
			// exactly as it is (mirrors groupAuthoritativelyAbsent registering
			// on uncertainty). A confirmed GVR STAYS confirmed — a transient
			// discovery blip must not un-serve a healthy informer; a
			// never-confirmed GVR stays unconfirmed (retain of nothing). Count
			// the retain-on-unknown DETECTOR — per decision, so it carries the
			// flap RATE — and WARN once per GVR per episode.
			recordConfirmRetainedUnknown(unknownReason)
			rw.warnRetainUnknownLocked(ctx, gvr, unknownReason)
		case served:
			rw.confirmed[gvr] = struct{}{}
			// A definite answer arrived — this GVR's retain episode (if any) is
			// over; re-arm the one-shot WARN for the next flap.
			rw.clearRetainUnknownWarnLocked(gvr)
		default:
			// DEFINITE absent: a SUCCESSFUL discovery whose list omits the
			// resource. Un-confirm it. This gates a post-startup CRD until the
			// apiserver publishes its API, and retracts a version pruned while
			// its group stays served. (A deleted CRD is retracted by the
			// dedicated RemoveResourceType teardown, not reached here.)
			//
			// 1.12.7 — count it, but ONLY when a confirmation actually existed:
			// this delete is unconditional and runs on every pass for a GVR that
			// was never confirmed, so counting the call would count non-events.
			if _, was := rw.confirmed[gvr]; was {
				recordConfirmRetracted(reason)
				// #237 B — a retraction does not change the store, but it does
				// end the validity of this GVR's last verification: while
				// retracted nothing serves from the store, and when it is
				// confirmed again the store it comes back with has not been
				// compared against anything. Resetting the epoch puts it back
				// in the deadline's queue rather than letting it inherit a
				// verification from before the gap.
				invalidateStoreVerification(gvr)
				bumpServabilityEpoch(gvr) // #854 — confirmation retracted: an exit from servable
			}
			delete(rw.confirmed, gvr)
			rw.clearRetainUnknownWarnLocked(gvr)
		}
	}

	// Conjunct-3 recovery: a successful relist advances the informer's
	// LastSyncResourceVersion. If it advanced since the last refresh AND
	// the informer is currently synced, the WATCH is healthy again — clear
	// watchBroken.
	prev := rw.lastSyncRV[gvr]
	if watchHealed(rv, prev, gi.Informer().HasSynced()) {
		delete(rw.listRefused, gvr) // #796 — a relist succeeded
		if _, broken := rw.watchBroken[gvr]; broken {
			delete(rw.watchBroken, gvr)
			slog.Info("cache.watch.recovered",
				slog.String("subsystem", "cache"),
				slog.String("gvr", gvr.String()),
				slog.String("reason", "LastSyncResourceVersion advanced — reflector relisted"),
			)
		}
	}
	if rv != "" {
		rw.lastSyncRV[gvr] = rv
	}
}

// watchHealed is THE recovery rule for a broken watch: the reflector has
// listed successfully since its position was prev — its position rv advanced
// past prev and the informer is synced. The live copy's conjunct-3 recovery
// (prev = the position the last confirm pass observed) and a build
// candidate's install (prev = its position at its latest error, #928 F1) both
// apply it.
func watchHealed(rv, prev string, synced bool) bool {
	return rv != "" && rv != prev && synced
}

// ConfirmResourceType runs ONE conjunct-3/4 confirmation pass SCOPED to a
// single gvr, reusing RefreshDiscovery's exact confirm/recover body
// (applyConfirmLocked) — it does NOT fork a parallel confirm predicate.
//
// Fix #1 (1b): primed on the api-step LIST register path (informer_dispatch.go
// Gate 6, after EnsureResourceType) and on the apistage content-HIT
// re-touch (1a) so the FIRST post-boot LIST of a registered GVR does not
// wait a full discoveryRefreshInterval (30s) tick to become servable, and a
// transient boot-time discovery flap self-corrects. Without this, a
// registered-but-unconfirmed GVR served from the apistage content cache
// stays latched not-servable to TTL — the stale-delete root cause
// (docs/rca-stale-delete-compositiondefinitions-informer-2026-06-25.md §4.3).
//
// Lazy + idempotent (feedback_bounding_mechanism_discipline): a no-op for
// an UNregistered gvr (nothing to confirm — the LIST register path calls
// EnsureResourceType first, so by the time this runs the informer exists or
// the call is a cheap miss) and re-runnable any number of times (confirming
// an already-confirmed GVR is a map write of an existing key). One discovery
// round-trip (ServerResourcesForGroupVersion) for gvr's group/version, off
// the lock; bounded by ctx.
//
// Concurrency: writes rw.confirmed / rw.watchBroken / rw.lastSyncRV under
// rw.mu.Lock() — the SAME maps + lock the discovery-refresh ticker uses, so
// the two are serialised (feedback_shared_vs_copy_is_a_concurrency_change;
// covered by TestFalsifierHealA_ScopedConfirmRace under -race).
//
// Nil-receiver / passthrough safe.
func (rw *ResourceWatcher) ConfirmResourceType(ctx context.Context, gvr schema.GroupVersionResource) {
	rw.confirmResourceTypeWithVerbs(ctx, gvr, nil)
}

// confirmResourceTypeWithVerbs is ConfirmResourceType's body, with ONE addition:
// an optional resource-verb list the caller has ALREADY fetched for gvr's
// group/version.
//
//   - verbs == nil → fetch via resourceTypeServed, exactly as before. This is
//     what ConfirmResourceType (and therefore the 30s RefreshDiscovery ticker
//     path, the dispatch re-touch and every other existing caller) does, so
//     those paths are untouched.
//   - verbs != nil → answer conjunct 4 from it and issue NO round-trip. Used
//     only by the lazy-register confirm-prime, which is reached from
//     EnsureResourceType immediately after the A2 gate live-fetched that very
//     list (see unregisterableReason). The gate's fetch REPLACES the prime's:
//     one round-trip per first touch, not two.
//
// EQUIVALENCE (why a verb map can answer a question about a resource LIST):
// resourceTypeServed asks ONLY whether gvr.Resource appears among the
// group/version's APIResources. resourceVerbsSnapshot keys that same list by
// r.Name for EVERY entry it contains, so map-presence and list-presence are the
// same predicate — including the empty-verbs case, where the resource is a key
// with a zero-length value and both answer PRESENT.
func (rw *ResourceWatcher) confirmResourceTypeWithVerbs(ctx context.Context, gvr schema.GroupVersionResource, verbs map[string]metav1.Verbs) {
	if rw == nil || rw.mode == modePassthrough {
		return
	}

	// Snapshot registration + discovery client under RLock; run the
	// (blocking) discovery call WITHOUT the lock; re-read the informer + write
	// back under Lock (N2 — the informer handle is re-read under the write
	// lock, not captured here, to survive a delete+recreate interleave).
	rw.mu.RLock()
	_, registered := rw.informers[gvr]
	disco := rw.disco
	rw.mu.RUnlock()
	if !registered {
		// Nothing to confirm — the GVR has no informer. Lazy: the LIST
		// register path (EnsureResourceType) runs first; a miss here is a
		// cheap no-op, not a registration.
		return
	}
	if ctx != nil && ctx.Err() != nil {
		return
	}

	var res gvServedResult
	if disco != nil {
		if verbs != nil {
			// Hand-off from the A2 gate's live fetch — no round-trip. Presence
			// in the by-name map IS resourceTypeServed's predicate; see the
			// EQUIVALENCE note on this function. The A2 gate's fetch is an
			// AUTHORITATIVE list, so this answer is always KNOWN (never
			// fail-open): #217's UNKNOWN state only arises from a discovery
			// round-trip that errored, which this branch does not make.
			_, present := verbs[gvr.Resource]
			res = gvServedResult{served: present, known: true}
		} else {
			s, known, reason := resourceTypeServed(disco, gvr)
			res = gvServedResult{served: s, known: known, reason: reason}
		}
	}

	// #1146 — the informer's position, read with no lock held; it counts
	// below only if that informer is still the registered one.
	readGI, readRV := rw.informerPositionOf(gvr)

	rw.mu.Lock()
	defer rw.mu.Unlock()
	// Re-check registration under the write lock: a concurrent
	// RemoveResourceType (CRD-DELETE teardown) could have unregistered gvr
	// between the RUnlock and here. Confirming a torn-down GVR would
	// resurrect a stale rw.confirmed entry the teardown meant to drop.
	//
	// N2 (architect): re-READ gi from rw.informers under the write lock
	// rather than trusting the gi captured under the earlier RLock. On a
	// delete+recreate interleave (RemoveResourceType then EnsureResourceType
	// of a fresh informer) the captured gi is stale; reading its
	// LastSyncResourceVersion in applyConfirmLocked would write rw.lastSyncRV
	// off the OLD reflector. The re-read binds the conjunct-3 recovery to the
	// CURRENT informer.
	curGI, stillRegistered := rw.informers[gvr]
	if !stillRegistered {
		return
	}
	rw.ensureConfirmMapsLocked()
	rw.applyConfirmLocked(ctx, gvr, curGI, positionIfCurrent(curGI, readGI, readRV), disco != nil, res.served, res.known, res.reason, confirmRetractScopedConfirm)
}

// ConfirmResourceTypes runs the scoped conjunct-3/4 confirmation pass over a
// caller-supplied SET of GVRs in one shot, reusing RefreshDiscovery's exact
// per-GV dedup + applyConfirmLocked body (it does NOT fork a parallel
// predicate). It is ConfirmResourceType's plural sibling: same confirm/recover
// semantics, but it issues ONE ServerResourcesForGroupVersion per distinct
// group/version across the whole set rather than one-per-GVR — so a walk that
// registers many GVRs sharing a group/version (e.g. several CompositionDefinition
// versions) costs one discovery round-trip per GV, not per GVR.
//
// Fix #130 F1: primed by the discovery-walk registration path
// (PrewarmRegisterFromNavigation, prewarm.go) so a GVR the walk lazily
// registers becomes conjunct-4 typeConfirmed within one discovery round-trip
// instead of waiting a full discoveryRefreshInterval (30s) ticker tick. The
// 1.7.3 serve_miss readout showed EVERY walk-registered GVR latched
// typeConfirmed:false (registered/hasSynced/watchHealthy all true) until the
// ticker — conjunct 4 was the sole universal blocker of informer-serve at boot.
//
// Only the SUBSET of gvrs currently registered is confirmed — an unregistered
// gvr in the set is a cheap no-op (nothing to confirm; the walk's
// EnsureResourceType runs first, so a walk-registered GVR is registered by the
// time this runs). Idempotent + re-runnable: confirming an already-confirmed
// GVR is a map write of an existing key. Discovery calls run OFF the lock and
// are bounded by ctx.
//
// Concurrency: writes rw.confirmed / rw.watchBroken / rw.lastSyncRV under
// rw.mu.Lock() — the SAME maps + lock the discovery-refresh ticker and the
// scoped ConfirmResourceType use, so all three are serialised. Informer handles
// are re-read under the write lock (N2), not captured under the earlier RLock,
// to survive a delete+recreate interleave.
//
// Nil-receiver / passthrough safe. Empty / nil set = no-op.
func (rw *ResourceWatcher) ConfirmResourceTypes(ctx context.Context, gvrs []schema.GroupVersionResource) {
	if rw == nil || rw.mode == modePassthrough || len(gvrs) == 0 {
		return
	}

	rw.mu.RLock()
	disco := rw.disco
	rw.mu.RUnlock()
	if ctx != nil && ctx.Err() != nil {
		return
	}

	// Resolve resource-type existence per group/version, deduped — identical
	// to RefreshDiscovery's dedup loop, run OFF the lock. One discovery call
	// per distinct gv across the whole set (the cost bound), not per GVR.
	//
	// #483 — like RefreshDiscovery, the dedupe covers the CALL and not the
	// ANSWER: each sibling is answered by name out of the shared successful
	// list. This loop is the second copy of the defect, and the walk-confirm
	// path reaches it with exactly the multi-version sets (several
	// CompositionDefinition versions sharing a group/version) the sharing bug
	// mis-answers, so it needs the same fix and its own arm.
	lookups := map[string]gvServedLookup{}
	if disco != nil {
		for _, gvr := range gvrs {
			if ctx != nil && ctx.Err() != nil {
				return
			}
			gv := groupVersionString(gvr)
			if _, done := lookups[gv]; done {
				continue
			}
			lookups[gv] = groupVersionServed(disco, gv)
		}
	}

	// #1146 — each informer's position, read with no lock held; a reading
	// counts below only if its informer is still the registered one.
	type readPosition struct {
		gi informers.GenericInformer
		rv string
	}
	reads := make(map[schema.GroupVersionResource]readPosition, len(gvrs))
	for _, gvr := range gvrs {
		gi, rv := rw.informerPositionOf(gvr)
		reads[gvr] = readPosition{gi, rv}
	}

	rw.mu.Lock()
	defer rw.mu.Unlock()
	rw.ensureConfirmMapsLocked()
	for _, gvr := range gvrs {
		// Re-read the informer under the write lock (N2): only confirm a GVR
		// that is CURRENTLY registered. A GVR unregistered between the walk's
		// EnsureResourceType and here (CRD-DELETE teardown) is skipped, so we
		// never resurrect a stale rw.confirmed entry.
		curGI, stillRegistered := rw.informers[gvr]
		if !stillRegistered {
			continue
		}
		r := lookups[groupVersionString(gvr)].resultFor(gvr.Resource)
		read := reads[gvr]
		rw.applyConfirmLocked(ctx, gvr, curGI, positionIfCurrent(curGI, read.gi, read.rv), disco != nil, r.served, r.known, r.reason, confirmRetractWalkConfirm)
	}
}

// informerPositionOf returns gvr's registered informer and its
// LastSyncResourceVersion, read with rw.mu NOT held (#1146). Callers MUST NOT
// hold rw.mu.
func (rw *ResourceWatcher) informerPositionOf(gvr schema.GroupVersionResource) (informers.GenericInformer, string) {
	rw.mu.RLock()
	gi := rw.informers[gvr]
	rw.mu.RUnlock()
	if gi == nil {
		return nil, ""
	}
	return gi, gi.Informer().LastSyncResourceVersion()
}

// positionIfCurrent keeps a position read off the lock (informerPositionOf)
// only if the informer it was read from is cur, the one registered now (N2:
// the recovery is bound to the CURRENT informer); "" otherwise.
func positionIfCurrent(cur, read informers.GenericInformer, rv string) string {
	if cur == nil || cur != read {
		return ""
	}
	return rv
}

// ServableGVRStatus is a read-only per-GVR servability snapshot row,
// surfaced by the /debug/servable diagnostic. It exposes the four
// servability conjuncts so an operator can see WHY a GVR is (not) servable
// without a kubectl exec into the pod.
type ServableGVRStatus struct {
	GVR         string `json:"gvr"`
	HasSynced   bool   `json:"hasSynced"`   // conjunct 2
	WatchBroken bool   `json:"watchBroken"` // conjunct 3 (true ⇒ not servable)
	Confirmed   bool   `json:"confirmed"`   // conjunct 4
	Servable    bool   `json:"servable"`    // all four conjuncts

	// 1.12.5 / #187 — FRESHNESS. The four conjuncts above say whether an
	// informer is ALLOWED to serve; none of them says whether what it holds
	// is current. During #187 the question that could not be answered from a
	// live pod was "does this indexer still hold the deleted object?", and
	// there was no field for it anywhere.
	//
	// IndexerCount is how many objects the informer's store holds right now —
	// compare it against `kubectl get <resource> -A | wc -l` and a divergence
	// IS the staleness, no inference needed.
	//
	// LastSyncResourceVersion is the RV the most recent discovery refresh
	// observed. It was tracked internally (to clear watchBroken on a
	// successful relist) and never published.
	//
	// LastEventAgeSeconds is the time since the bridge last delivered ANY
	// LIVE event for this GVR. The stamp sits AFTER the ADD gate, which drops
	// every initial-LIST ADD on client-go's isInInitialList however late the
	// handler receives it (#688; the old syncCh-only gate let a late replay
	// stamp it), so the initial LIST replay never stamps it.
	//
	// -1 (#249) is NOT a dead-watch signal on its own: it reads identically for
	// a healthy GVR with nothing to deliver and one whose watch died before
	// delivering. Disambiguate by reading IndexerCount ALONGSIDE it —
	//   idx == 0 && age < 0 → nothing to deliver (healthy empty collection);
	//   idx  > 0 && age < 0 → LISTed at boot, nothing since (benign by
	//                          construction, e.g. static config CRs);
	//   age > 0             → an event WAS genuinely delivered that long ago.
	// A positive value proves an event was delivered, NOT that none was missed
	// (a dead-watch kill needs this field JOINED with independent evidence —
	// the affected L1 cells' refresh ages, say; the field alone is not a kill).
	// A genuinely dead / never-synced watch is caught by WatchBroken / HasSynced,
	// not by this field. Interpretation only — no serve-path / JQ dependency.
	IndexerCount            int     `json:"indexerCount"`
	LastSyncResourceVersion string  `json:"lastSyncResourceVersion,omitempty"`
	LastEventAgeSeconds     float64 `json:"lastEventAgeSeconds"`

	// #237 B — VERIFICATION. The three fields above say what the store holds
	// and when it last heard anything; none of them says whether what it holds
	// has ever been checked against the apiserver. That was the gap #237 spent
	// two sessions in: divergent:0 was read as "the store is fine" when it
	// meant "nothing compared the store to anything".
	//
	// LastVerifiedAgeSeconds is the time since this GVR's full object set was
	// last compared against an authoritative set; -1 means NEVER — which is a
	// different answer from 0 and must not be rendered as one.
	//
	// LastVerifiedObjects is how many objects that comparison covered. Read it
	// against IndexerCount: the deadline chooses WHEN a GVR is verified, never
	// WHAT, so a comparison covering fewer objects than the store holds means
	// sampling has crept in and the coverage guarantee is gone.
	//
	// DivergentSinceBoot is the running total of all four divergence classes
	// for this GVR. It is NEVER reset by a repair — "has this GVR ever been
	// wrong" is the question an operator asks after the fact, and a counter
	// cleared by the fix cannot answer it.
	//
	// VerificationDecorated says whether the snapshot-time comparison covers
	// this GVR at all. False means only the deadline pass does, so its
	// divergence counters move at deadline cadence rather than at every
	// snapshot — and a zero for it is a much weaker statement.
	//
	// RepairSuppressed means the circuit breaker has latched for this GVR
	// after a relist failed to clear its divergence: detection continues, but
	// staleness here is now unbounded.
	LastVerifiedAgeSeconds float64 `json:"lastVerifiedAgeSeconds"`
	LastVerifiedObjects    int     `json:"lastVerifiedObjects"`
	DivergentSinceBoot     uint64  `json:"divergentSinceBoot"`
	VerificationDecorated  bool    `json:"verificationDecorated"`
	RepairSuppressed       bool    `json:"repairSuppressed"`
}

// ServableSnapshot returns a read-only per-GVR servability snapshot over
// every registered informer. READ-ONLY: it takes rw.mu in READ mode and
// mutates NO state (no confirm, no register, no watch-flag change) — it is
// safe to call from a diagnostic HTTP handler on every request.
//
// Returns nil for a nil receiver or passthrough mode (no informers to
// report). Deterministically ordered is NOT guaranteed (map iteration); the
// handler sorts for stable output.
func (rw *ResourceWatcher) ServableSnapshot() []ServableGVRStatus {
	if rw == nil || rw.mode == modePassthrough {
		return nil
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	out := make([]ServableGVRStatus, 0, len(rw.informers))
	for gvr, gi := range rw.informers {
		_, broken := rw.watchBroken[gvr]
		_, confirmed := rw.confirmed[gvr]
		// servableLocked is the single source of truth for the composite —
		// reuse it rather than re-deriving the conjunction here, so a future
		// conjunct change cannot make the diagnostic disagree with the gate.
		_, servable := rw.servableLocked(gvr)
		// Freshness (1.12.5 / #187). ListKeys allocates a []string of the
		// indexer's keys; at the ~169 registered informers of a production
		// cluster that is a handful of microseconds per row on a JWT-gated
		// diagnostic route, and the aggregate OTel path uses
		// InformerFreshnessSnapshot, which sums the same numbers once per
		// collection interval rather than per GVR series.
		indexerCount := 0
		if inf := gi.Informer(); inf != nil {
			if st := inf.GetStore(); st != nil {
				indexerCount = len(st.ListKeys())
			}
		}
		ageSeconds := float64(-1)
		if ns := rw.lastEventUnixNano(gvr); ns > 0 {
			ageSeconds = time.Since(time.Unix(0, ns)).Seconds()
		}
		// #237 B — the verification row. verificationRowFor takes its own
		// mutex and never takes rw.mu, so reading it from inside this
		// rw.mu-held loop respects the one-way lock order
		// (store_verify_state.go).
		verifiedAge := float64(-1)
		row, haveRow := verificationRowFor(gvr)
		if haveRow && row.verified {
			verifiedAge = time.Since(row.epoch).Seconds()
		}
		out = append(out, ServableGVRStatus{
			GVR:                     gvr.String(),
			HasSynced:               gi.Informer().HasSynced(),
			WatchBroken:             broken,
			Confirmed:               confirmed,
			Servable:                servable,
			IndexerCount:            indexerCount,
			LastSyncResourceVersion: rw.lastSyncRV[gvr],
			LastEventAgeSeconds:     ageSeconds,
			LastVerifiedAgeSeconds:  verifiedAge,
			LastVerifiedObjects:     row.lastObjects,
			DivergentSinceBoot:      row.divergentSinceBoot,
			VerificationDecorated:   row.decorated,
			RepairSuppressed:        row.suppressed,
		})
	}
	return out
}

// ServableCounts collapses the per-GVR servability picture into five
// bounded counts (1.12.4 §7c). It is the aggregate companion to
// ServableSnapshot: same rw.mu.RLock loop, same servableLocked source of
// truth, but it allocates NOTHING — no slice, no per-GVR struct — so it
// is safe to call on the OTLP collection interval over the ~169
// registered informers of a production cluster.
//
// WHY IT EXISTS. The per-GVR truth is already reachable, but only
// through /debug/servable, which is JWT-gated (1.12.3 O-D3) and
// per-GVR. There is no aggregate anywhere, so "how many of my informers
// can actually serve right now" is unanswerable from a dashboard. That
// number is the LEADING indicator for the informer-fallthrough-not-synced
// cell, which stood at 27,041 lifetime on krateo-057: it tells an
// operator a GVR is about to start missing before the misses accumulate.
//
// The five counts are deliberately not mutually exclusive — they are the
// conjuncts, so `registered - servable` is the gap and watchBroken /
// confirmed / synced say which conjunct is responsible:
//
//	registered  — informers built for a GVR
//	synced      — HasSynced() (conjunct 2)
//	watchBroken — the stale-delete latch is set (conjunct 3; >0 is an alarm)
//	confirmed   — resource type confirmed served by the apiserver (conjunct 4)
//	servable    — all conjuncts hold: this GVR can be served from cache
//
// Returns all zeros for a nil receiver or passthrough mode, matching
// ServableSnapshot's nil return.
func (rw *ResourceWatcher) ServableCounts() (registered, synced, servable, watchBroken, confirmed int) {
	if rw == nil || rw.mode == modePassthrough {
		return 0, 0, 0, 0, 0
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	for gvr, gi := range rw.informers {
		registered++
		if gi.Informer().HasSynced() {
			synced++
		}
		if _, broken := rw.watchBroken[gvr]; broken {
			watchBroken++
		}
		if _, ok := rw.confirmed[gvr]; ok {
			confirmed++
		}
		// servableLocked is the single source of truth for the composite —
		// reuse it rather than re-deriving the conjunction here, so a
		// future conjunct change cannot make this gauge disagree with the
		// gate that decides whether a request is served.
		if _, ok := rw.servableLocked(gvr); ok {
			servable++
		}
	}
	return registered, synced, servable, watchBroken, confirmed
}

// ServableCountsSnapshot is the package-level accessor over the global
// watcher, for the observability surfaces (expvar + the OTLP mirror in
// internal/metrics) which have no watcher handle of their own. Returns
// all zeros when the cache is off or the watcher is not yet built.
func ServableCountsSnapshot() (registered, synced, servable, watchBroken, confirmed int) {
	if Disabled() {
		return 0, 0, 0, 0, 0
	}
	return Global().ServableCounts()
}

// InformerFreshness is the BOUNDED aggregate of the per-GVR freshness fields
// (1.12.5 / #187), for the OTLP mirror.
//
// Aggregate, not per-GVR series, and that is a deliberate cardinality choice:
// a production cluster carries ~169 registered informers, so three per-GVR
// gauges would add ~500 series to every collection interval — the exact
// cardinality class 1.12.4 already had to cap with snowplow_metrics_series
// _truncated_total. The per-GVR truth stays on /debug/servable, where an
// operator asks about one GVR; the dashboard gets the numbers that say
// "something is stale" and the route says which.
type InformerFreshness struct {
	IndexerObjects    int64 // total objects across every registered indexer
	GVRsNeverEvent    int64 // registered GVRs the bridge has never delivered an event for
	MaxEventAgeSecs   int64 // oldest last-event age across GVRs that HAVE had one; 0 if none
	GVRsStaleOverHour int64 // GVRs whose last event is older than an hour
}

// InformerFreshnessSnapshot computes the aggregate under a single read lock.
// Allocates one []string per informer (ListKeys); called on the OTLP
// collection interval, not on any request path.
func (rw *ResourceWatcher) InformerFreshnessSnapshot() InformerFreshness {
	var out InformerFreshness
	if rw == nil || rw.mode == modePassthrough {
		return out
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	now := time.Now()
	for gvr, gi := range rw.informers {
		if inf := gi.Informer(); inf != nil {
			if st := inf.GetStore(); st != nil {
				out.IndexerObjects += int64(len(st.ListKeys()))
			}
		}
		ns := rw.lastEventUnixNano(gvr)
		if ns == 0 {
			out.GVRsNeverEvent++
			continue
		}
		age := int64(now.Sub(time.Unix(0, ns)).Seconds())
		if age > out.MaxEventAgeSecs {
			out.MaxEventAgeSecs = age
		}
		if age > 3600 {
			out.GVRsStaleOverHour++
		}
	}
	return out
}

// InformerFreshnessSnapshotGlobal is the package-level accessor the metrics
// package calls. Returns a zero value when the cache is off or unwired.
func InformerFreshnessSnapshotGlobal() InformerFreshness {
	if Disabled() {
		return InformerFreshness{}
	}
	return Global().InformerFreshnessSnapshot()
}

// resourceTypeServed reports whether the apiserver currently serves gvr's
// resource *type* — and, crucially, whether that answer is KNOWN. It asks
// discovery for the group/version's APIResourceList and checks the resource
// name appears.
//
// #217 three-state (mirrors groupAuthoritativelyAbsent's fail-open model). The
// pre-#217 signature returned a bare bool and folded a discovery ERROR into
// "not served", conflating "the apiserver does not serve this" (DEFINITE
// absent) with "we could not ask" (UNKNOWN). applyConfirmLocked then RETRACTED
// a granted confirmation on either, so a transient discovery blip un-served a
// healthy GVR (~10%-of-minutes eviction degradation). The answer is now
// (served, known, unknownReason):
//
//   - a successful list CONTAINING the resource   → (true,  true,  "")
//   - a successful list OMITTING the resource       → (false, true,  "")          DEFINITE absent
//   - a NotFound(404)/Gone(410) discovery error      → (false, true,  "")          DEFINITE absent (authoritative)
//   - a transient discovery error (timeout/5xx/…)     → (false, false, <err class>) UNKNOWN
//   - a nil list with no error                        → (false, false, nil_list)   UNKNOWN
//
// Only a KNOWN answer drives a retraction; UNKNOWN fails OPEN (retain), exactly
// as the #119 group pre-check registers on uncertainty. This does NOT weaken
// the CRD-deletion retraction: a deleted CRD is torn down by the dedicated
// RemoveResourceType path (confirmRetractCRDDeleted / _stale_version_pruned),
// which drops the informer entirely — RefreshDiscovery only ever sees a GVR
// whose GROUP is still served, where a successful-list omission is authoritative.
// It is a thin per-resource projection of groupVersionServed (#483): the
// error/nil-list ladder lives THERE, in one place, so the batch callers that
// answer many siblings from one call cannot drift from this one. Every caller
// of this function asks about a single GVR and is unaffected by #483.
func resourceTypeServed(disco ResourceTypeDiscovery, gvr schema.GroupVersionResource) (served bool, known bool, unknownReason string) {
	r := groupVersionServed(disco, groupVersionString(gvr)).resultFor(gvr.Resource)
	return r.served, r.known, r.reason
}

// groupVersionServed makes ONE discovery call for a whole group/version and
// returns an answer that can still be read per RESOURCE. It is the single
// implementation of discovery's error semantics; resourceTypeServed and both
// batch confirm loops project it.
//
// #483 — WHY THE RETURN IS NOT A BARE VERDICT. A successful list enumerates
// every resource the group/version serves, so it answers each resource
// independently. Every other outcome answers about the group/version as a
// whole. Pre-#483 both batch loops cached a bare verdict per group/version
// taken from ONE representative sibling, so a resource that discovery listed
// was retracted because a sibling sharing its group/version was not listed.
// See gvServedLookup for the measured customer impact.
func groupVersionServed(disco ResourceTypeDiscovery, gv string) gvServedLookup {
	list, err := disco.ServerResourcesForGroupVersion(gv)
	if err != nil {
		// #217 — an AUTHORITATIVE-absent discovery error is NOT uncertainty. A
		// 404 (NotFound) / 410 (Gone) is the apiserver stating that this
		// group/version does not exist — the discovery-level TWIN of a successful
		// list that omits the resource — so it must RETRACT (definite-absent),
		// not fail-open. Otherwise a genuine WHOLE-group/version removal whose
		// CRD-DELETE watch event was MISSED (dropped event / relist-window gap —
		// the exact #217/#218/#190 event-pipeline degradation) would be RETAINED
		// forever: RefreshDiscovery is the reconciling BACKSTOP for a missed
		// DELETE, and fail-open here would remove that backstop → unbounded
		// stale-serve. Only a transient class (timeout / 5xx / throttle /
		// transport / nil list below) is genuinely UNKNOWN → retain. The
		// asymmetry favours retract: a rare transient 404 self-heals as ONE
		// bounded retract-then-reconfirm flap, whereas retaining a genuine
		// removal is unbounded. This mirrors groupAuthoritativelyAbsent treating
		// a successful ServerGroups response that lacks the group as authoritative.
		//
		// #483 — this verdict is correctly GROUP/VERSION-WIDE and every sibling
		// must inherit it: the apiserver has stated that the whole group/version
		// is absent, so retracting only one resource would leave the rest
		// stale-serving exactly the removal this backstop exists to reconcile.
		if apierrors.IsNotFound(err) || apierrors.IsGone(err) {
			// authoritative absent → DEFINITE absent (retract), GV-wide
			return gvServedLookup{shared: gvServedResult{served: false, known: true}}
		}
		// Transient → UNKNOWN → retain, GV-wide: we could not ask about ANY
		// resource in this group/version, so no sibling may be retracted.
		return gvServedLookup{shared: gvServedResult{
			served: false, known: false, reason: classifyDiscoveryError(err),
		}}
	}
	if list == nil {
		// UNKNOWN, GV-wide — same reasoning as the transient branch.
		return gvServedLookup{shared: gvServedResult{
			served: false, known: false, reason: retainUnknownNilList,
		}}
	}
	// SUCCESSFUL list — the only per-resource outcome. Index the names the call
	// already returned; resultFor then answers each sibling from this set, so
	// the per-resource fix costs ZERO extra round-trips. Built from THIS direct
	// fetch and never from resourceVerbsSnapshot: per unregisterableReason's
	// note, a 30s-old memoised list must not be what confirms a post-startup CRD.
	byName := make(map[string]struct{}, len(list.APIResources))
	for _, r := range list.APIResources {
		byName[r.Name] = struct{}{}
	}
	return gvServedLookup{byName: byName, listOK: true}
}

// classifyDiscoveryError maps a discovery error onto a retain-on-unknown reason
// class (the CLOSED label set). Timeout/unavailable/throttle/internal are the
// canonical transient-apiserver classes; anything else is the generic bucket.
// The class only labels the DETECTOR counter — every non-nil error is UNKNOWN
// and fails open regardless of class.
func classifyDiscoveryError(err error) string {
	switch {
	case apierrors.IsServerTimeout(err),
		apierrors.IsTimeout(err),
		apierrors.IsServiceUnavailable(err),
		apierrors.IsInternalError(err),
		apierrors.IsTooManyRequests(err):
		return retainUnknownTimeout
	default:
		return retainUnknownDiscoveryError
	}
}

// gvServedResult carries resourceTypeServed's three-state answer for one
// group/version through the per-GV dedup maps to applyConfirmLocked.
type gvServedResult struct {
	served bool
	known  bool
	reason string // retain-on-unknown class when !known; "" when known
}

// gvServedLookup is ONE discovery call's answer for a whole group/version,
// projected onto a single resource by resultFor (#483).
//
// THE DISTINCTION IT EXISTS TO CARRY. A discovery outcome is one of two kinds:
//
//   - a SUCCESSFUL list — it names every resource the group/version serves, so
//     it answers PER RESOURCE: a listed sibling is served, an unlisted sibling
//     is definite-absent, each independently of the others. byName holds the
//     names and listOK is true.
//   - anything else (NotFound/Gone, a transient error, a nil list) — it says
//     nothing about any individual resource and everything about the
//     group/version as a whole, so every sibling shares it VERBATIM. listOK is
//     false and shared carries the verdict.
//
// That asymmetry is the whole correctness argument and it must not be
// "simplified" in either direction. Making the error paths per-resource would
// fail OPEN on a real group/version removal whose CRD-DELETE event was missed —
// RefreshDiscovery is the reconciling backstop for exactly that, so fail-open
// there means unbounded stale-serve. Making the successful-list path shared is
// the #483 defect: fail-CLOSED on healthy siblings, i.e. mass retraction.
//
// MEASURED (057, 1.12.38, two /debug/vars scrapes 61s apart):
// informer_confirm_retracted_by_reason.discovery_refresh = 5,182 on a cluster
// with NO CRD churn, where that counter must be flat at 0. Customer-visible as
// apiserver_fallthrough_cells.call-generic for
// composition.krateo.io/v0-1-0 Resource=eventsites = 19
// (informer-fallthrough-not-servable): `eventsites` does serve v0-1-0, but
// `meetupsites` shares its group/version and serves only v0-3-0, so whenever
// the map iteration elected meetupsites as the representative, eventsites
// inherited "absent" and stopped being servable.
type gvServedLookup struct {
	// byName indexes a SUCCESSFUL list's resource names. Meaningful only when
	// listOK; nil otherwise.
	byName map[string]struct{}
	// listOK is the discriminator: true iff the discovery call returned a
	// non-nil list without error.
	listOK bool
	// shared is the group/version-wide verdict every sibling inherits when
	// listOK is false.
	shared gvServedResult
}

// resultFor answers for ONE resource of the group/version this lookup
// describes.
//
// The discriminator is listOK rather than byName's nilness. To be precise
// about what that does and does not buy (#562 gate finding F1): the two are
// EQUIVALENT today on every rung, because groupVersionServed builds byName with
// make() unconditionally on the success path and make never returns nil. So
// this is not guarding a live mis-routing bug — a nil-map test would currently
// answer identically, including for a successful list carrying ZERO
// APIResources, which must be (and is) definite-absent for every resource in
// it.
//
// It guards a REFACTOR. The moment byName becomes lazily allocated — skipped
// for an empty list, or built only on first lookup — nilness would start
// meaning "empty list" as well as "no list", silently routing a
// successful-but-empty list to the shared verdict, which for a successful list
// is the zero gvServedResult (UNKNOWN) and would turn a legitimate retraction
// into a retain. An explicit flag cannot acquire that second meaning.
//
// The zero lookup, which the batch loops read when no discovery client is
// wired, yields the zero result {false,false,""} — identical to the pre-#483
// zero-value map read, and ignored by applyConfirmLocked under
// haveDisco==false.
func (l gvServedLookup) resultFor(resource string) gvServedResult {
	if !l.listOK {
		return l.shared
	}
	if _, present := l.byName[resource]; present {
		return gvServedResult{served: true, known: true}
	}
	// Successful list, this resource absent → DEFINITE absent for THIS resource
	// only. Its siblings are answered by their own lookup in this same set.
	return gvServedResult{served: false, known: true}
}

// groupVersionString renders gvr's group/version the way discovery keys
// it: "v1" for the core group, "group/version" otherwise.
func groupVersionString(gvr schema.GroupVersionResource) string {
	if gvr.Group == "" {
		return gvr.Version
	}
	return gvr.Group + "/" + gvr.Version
}

// --- #119 unserved-GROUP pre-check ----------------------------------------
//
// Reclassified #119 residual: an informer registered for an API GROUP the
// apiserver does NOT serve (a dead/typo'd apiGroup in an RBAC/RESTAction ref,
// or a group left over from an uninstalled operator) has a HasSynced that
// never flips → conjunct 2 never true → never servable → every dispatch falls
// through to a live apiserver 404, and the reflector's ListAndWatch churns 404
// forever (boot latency + perpetual watch-404 churn). The pre-check skips
// spawning that informer.
//
// GROUP granularity, NOT resource granularity (architect adjudication,
// docs/followup-119): a resource-level "not served right now" skip would
// regress the S4/stale-delete post-startup-CRD design (#50/#116), which
// DELIBERATELY registers a GVR whose RESOURCE type the apiserver does not yet
// serve and relies on the ~30s confirm-ticker (RefreshDiscovery) to heal it
// once the CRD lands. A dead group and a mid-install post-startup CRD are
// indistinguishable at a single RESOURCE-level snapshot — but a dead group is
// entirely ABSENT from ServerGroups(), whereas a Krateo post-startup CRD lands
// under a group that is ALREADY served (its siblings are served). So the
// unserved-GROUP boundary skips the churniest real case while leaving the
// register-then-confirm heal path intact for resource/version-level pending
// CRDs. The skip is NON-TERMINAL: a brand-new group's first CRD (group briefly
// absent from ServerGroups at first-touch) is recovered by the next dispatch's
// EnsureResourceType re-touch, which re-checks fresh discovery and registers
// once the group appears.

// envSkipUnservedGroupInformers gates the pre-check. Default ON — flips both
// ways (SkipUnservedGroupInformers).
const envSkipUnservedGroupInformers = "SKIP_UNSERVED_GROUP_INFORMERS"

// SkipUnservedGroupInformers reports whether the #119 unserved-group pre-check
// is active. Default ON; set SKIP_UNSERVED_GROUP_INFORMERS to false/0/no to
// restore the pre-#119 register-unconditionally behaviour. Read fresh per
// registration (cheap os.Getenv) so a deployer can flip it at pod start,
// matching the RefreshSSEEnabled string-toggle idiom.
func SkipUnservedGroupInformers() bool {
	switch os.Getenv(envSkipUnservedGroupInformers) {
	case "false", "0", "no":
		return false
	default:
		return true
	}
}

// serverGroupsLister is the NARROW discovery surface the group-absent pre-check
// needs. It is a SEPARATE interface from ResourceTypeDiscovery (which the
// confirm path uses) so the pre-check does NOT widen that shared interface —
// every existing ResourceTypeDiscovery double keeps compiling untouched, and a
// disco that does not implement ServerGroups simply fails the type assertion in
// groupAuthoritativelyAbsent → the pre-check fails safe open (registers). The
// production raw *discovery.DiscoveryClient (main.go) satisfies it directly.
type serverGroupsLister interface {
	ServerGroups() (*metav1.APIGroupList, error)
}

// servedGroupsFailuresLister is the discovery read that also reports the
// group/versions it could not read (client-go's AggregatedDiscoveryInterface
// method; *discovery.DiscoveryClient implements it, and its ServerGroups is
// this call with the failed set dropped).
//
// #1819 review SF1 — client-go v0.36.5, read in the module cache:
// discovery/aggregated_discovery.go convertAPIGroup leaves a version whose
// Freshness is Stale (its aggregated backend is down) OUT of the group's
// versions and records it in failedGVs (StaleGroupVersionError);
// discovery/discovery_client.go ServerGroups (:391-397) is
// `groups, _, _, err := d.GroupsAndMaybeResources()`, so it drops that set.
// A group whose v1beta2 backend is down is listed at v1beta1 only, and the
// apiserver answers a read of v1beta2 503, not the not-served 404. Only this
// read tells the two apart, so only a list read through it decides an absence
// answer (servedGroupsView.decides).
//
// #1819 review round 3 SF-B — and only when the SERVER answered in the
// aggregated format. client-go v0.36.5 (module cache) discovery_client.go:
// downloadLegacy (:245-302) and downloadAPIs (:308-351) return an empty
// failedGVs and a nil resource map for unaggregated (legacy) discovery, and
// GroupsAndMaybeResources keeps the resource map only when both /api and
// /apis came back aggregated (:225-231). So a nil resource map means the read
// could not report a failed version, whatever the client's type.
type servedGroupsFailuresLister interface {
	GroupsAndMaybeResources() (*metav1.APIGroupList, map[schema.GroupVersion]*metav1.APIResourceList, map[schema.GroupVersion]error, error)
}

// servedGroupsMemoTTL bounds the freshness of the cached served-group set the
// pre-check consults. A newly-installed group is skipped for at most this
// window before the memo re-reads and admits it (then the dispatch re-touch
// registers it). Mirrors the confirm-ticker cadence so the skip window matches
// the heal window. It also spaces the dispatch path's discovery reads (#1819
// review SF2: servedLastRead).
const servedGroupsMemoTTL = discoveryRefreshInterval

// servedGroupsMemo caches the groups ServerGroups() reported (each with the
// versions it serves), read with a short TTL. The pre-check reads the RAW disco
// (never the memcache-cached client — that client's event-driven global
// Invalidate can leave it stale-ABSENT on an un-served→served transition, which
// for a SKIP decision is a PERMANENT false-skip = data dropped forever; the
// confirm path tolerates staleness because it only falls through to apiserver,
// but a skip does not). This in-process memo bounds the raw round-trip cost to
// ~one ServerGroups per TTL window across all registration misses, WITHOUT the
// cached client's unsafe staleness semantics.
//
// #1817 review B1 — NO LOCK IS HELD ACROSS THE READ. ServerGroups downloads
// /api and /apis (a 32 s timeout each). The last successful read is published
// as an immutable view through an atomic pointer, so a reader never waits for
// another reader; at most ONE read is in flight (servedGroupsRead), every
// caller that needs a new list joins it, and a failed read is shared by all of
// them rather than repeated by each in turn. A dispatch-path decision
// (AnswerUnservedGroup) never waits for the read at all.
var (
	// servedView is the last successful read; nil before the first.
	servedView atomic.Pointer[servedGroupsView]
	// servedGen moves on every invalidation (InvalidateServedGroupsMemo): a
	// view read under an older generation is not fresh.
	servedGen atomic.Uint64

	servedReadMu       sync.Mutex
	servedReadInFlight *servedGroupsRead
	// servedLastRead is the last read started, successful or not (guarded by
	// servedReadMu). #1819 review SF2: the dispatch path starts a read only
	// when none started within servedGroupsMemoTTL under the current
	// generation, so a failing discovery is re-read at most once per TTL by
	// the #1817 decision, not once per decision.
	servedLastRead *servedGroupsRead
	// servedReadRerun, when set, asks for one more read as soon as the one in
	// flight ends: an observation found it started under an older generation
	// (requestServedGroupsRead). It holds the client of the latest such
	// observation, which the read reads (#1819 review round 4 N-5: not the
	// older read's). Guarded by servedReadMu.
	servedReadRerun serverGroupsLister

	// unservedMu guards the #1817 answer registry, and orders a published
	// read against a noted answer (unserved_group_answer.go).
	unservedMu sync.Mutex
)

// servedGroupsView is one successful discovery read: the served groups, each
// with the versions it lists, the groups with a version the read could not
// read, whether the read could report such versions at all, when the read
// started, and the invalidation generation it started under. Immutable once
// published.
type servedGroupsView struct {
	set      map[string]struct{}            // the served group names (#119)
	versions map[string]map[string]struct{} // group → the versions it lists
	// failed holds every group with a version the read reports failed (a
	// Stale aggregated version, a version whose discovery document failed).
	failed map[string]struct{}
	// decides: the read reported its failed versions — aggregated discovery
	// read through servedGroupsFailuresLister. A list without them cannot
	// tell a Stale version from an absent one, and decides no absence answer.
	decides   bool
	startedAt time.Time
	gen       uint64
}

func newServedGroupsView(groups *metav1.APIGroupList, failed map[schema.GroupVersion]error, decides bool, startedAt time.Time, gen uint64) *servedGroupsView {
	v := &servedGroupsView{
		set:       make(map[string]struct{}, len(groups.Groups)),
		versions:  make(map[string]map[string]struct{}, len(groups.Groups)),
		failed:    make(map[string]struct{}, len(failed)),
		decides:   decides,
		startedAt: startedAt,
		gen:       gen,
	}
	for _, g := range groups.Groups {
		v.set[g.Name] = struct{}{}
		vs := v.versions[g.Name]
		if vs == nil {
			vs = map[string]struct{}{}
			v.versions[g.Name] = vs
		}
		for _, gv := range g.Versions {
			vs[gv.Version] = struct{}{}
		}
	}
	for gv := range failed {
		v.failed[gv.Group] = struct{}{}
	}
	return v
}

// fresh reports whether v was read within servedGroupsMemoTTL and not
// invalidated since. A nil view is not fresh.
func (v *servedGroupsView) fresh() bool {
	return v != nil && v.gen == servedGen.Load() && time.Since(v.startedAt) < servedGroupsMemoTTL
}

// newerThan reports whether v may replace cur: cur is nil, or v started under
// a later generation, or under the same one, later.
func (v *servedGroupsView) newerThan(cur *servedGroupsView) bool {
	return cur == nil || v.gen > cur.gen || (v.gen == cur.gen && v.startedAt.After(cur.startedAt))
}

// serves reports whether v serves group at version. A group listed without
// any version is taken as served (the list does not decide it).
func (v *servedGroupsView) serves(group, version string) bool {
	vs, ok := v.versions[group]
	if !ok {
		return false
	}
	if len(vs) == 0 {
		return true
	}
	_, ok = vs[version]
	return ok
}

// absent reports whether v decides that group is not served at version: v
// reports its failed versions, none of them is in group, and group is not
// listed at version. A group with any failed version is undecided at every
// version (#1819 review SF1): which of its versions the failure hides is not
// known.
func (v *servedGroupsView) absent(group, version string) bool {
	if !v.decides {
		return false
	}
	if _, failed := v.failed[group]; failed {
		return false
	}
	return !v.serves(group, version)
}

// servedGroupsRead is one discovery read.
type servedGroupsRead struct {
	gen       uint64        // servedGen when the read started
	startedAt time.Time     // when the read started
	published chan struct{} // closed once its outcome is published
	finished  chan struct{} // closed once its dirty-marks are delivered
}

// startServedGroupsRead returns the read in flight, or starts one. The read
// runs on its own goroutine, which ends when the discovery call returns (the
// discovery client's own timeout bounds it).
func startServedGroupsRead(lister serverGroupsLister) *servedGroupsRead {
	servedReadMu.Lock()
	defer servedReadMu.Unlock()
	if r := servedReadInFlight; r != nil {
		return r
	}
	return startServedGroupsReadLocked(lister)
}

// kickServedGroupsRead is the #1817 decision's read: it starts one only when
// none is in flight and none started within servedGroupsMemoTTL under the
// current generation (#1819 review SF2). A failed read leaves no fresh list,
// so without the spacing every decision after it would start the next read.
// An invalidation (a new generation) allows one read at once: the list may
// be wrong. It never waits. (#119's servedGroupsSnapshot is not spaced: it
// starts a read on every call that finds the list stale, as before #1817.)
func kickServedGroupsRead(lister serverGroupsLister) {
	servedReadMu.Lock()
	defer servedReadMu.Unlock()
	if servedReadInFlight != nil {
		return
	}
	if r := servedLastRead; r != nil && r.gen == servedGen.Load() && time.Since(r.startedAt) < servedGroupsMemoTTL {
		return
	}
	startServedGroupsReadLocked(lister)
}

// requestServedGroupsRead is the observation's read (#1819 review round 3
// SF-D): it joins the read in flight when that read started under the current
// generation, asks for one more read right after it when it started under an
// older one, or starts one — and never waits. The read delivers its own
// dirty-marks on its own goroutine, so a caller has nothing to wait for.
func requestServedGroupsRead(lister serverGroupsLister) {
	servedReadMu.Lock()
	defer servedReadMu.Unlock()
	if r := servedReadInFlight; r != nil {
		if r.gen < servedGen.Load() {
			servedReadRerun = lister
		}
		return
	}
	startServedGroupsReadLocked(lister)
}

// startServedGroupsReadLocked starts a read. Caller holds servedReadMu, and
// no read is in flight.
func startServedGroupsReadLocked(lister serverGroupsLister) *servedGroupsRead {
	r := &servedGroupsRead{gen: servedGen.Load(), startedAt: time.Now(),
		published: make(chan struct{}), finished: make(chan struct{})}
	servedReadInFlight = r
	servedLastRead = r
	go runServedGroupsRead(lister, r)
	return r
}

// readServedGroups is one discovery read: through GroupsAndMaybeResources when
// the client has it, else through ServerGroups. decides holds only for an
// aggregated answer, the one that reports failed versions (a non-nil resource
// map; servedGroupsFailuresLister).
func readServedGroups(lister serverGroupsLister) (groups *metav1.APIGroupList, failed map[schema.GroupVersion]error, decides bool, err error) {
	if fl, ok := lister.(servedGroupsFailuresLister); ok {
		var resources map[schema.GroupVersion]*metav1.APIResourceList
		groups, resources, failed, err = fl.GroupsAndMaybeResources()
		return groups, failed, err == nil && resources != nil, err
	}
	groups, err = lister.ServerGroups()
	return groups, nil, false, err
}

// servedReadPublishedHook is a test seam (nil in production): it runs after a
// read's outcome is published and before the read leaves the in-flight slot
// (#1819 review N1's ordering).
var servedReadPublishedHook atomic.Pointer[func()]

func runServedGroupsRead(lister serverGroupsLister, r *servedGroupsRead) {
	groups, failed, decides, err := readServedGroups(lister)
	var appeared []schema.GroupVersionResource
	if err == nil && groups != nil {
		v := newServedGroupsView(groups, failed, decides, r.startedAt, r.gen)
		unservedMu.Lock()
		// #1819 review N1: only a newer list replaces the published one.
		if v.newerThan(servedView.Load()) {
			servedView.Store(v)
			appeared = takeServedAnswersLocked(v)
		}
		unservedMu.Unlock()
	}
	// A failed read publishes nothing: the earlier list is kept, and is not
	// fresh once it ages out.
	//
	// #1819 review N1: the outcome is published BEFORE the read leaves the
	// in-flight slot, so a caller that finds no read in flight finds its list.
	if h := servedReadPublishedHook.Load(); h != nil {
		(*h)()
	}
	servedReadMu.Lock()
	servedReadInFlight = nil
	if next := servedReadRerun; next != nil {
		servedReadRerun = nil
		startServedGroupsReadLocked(next)
	}
	servedReadMu.Unlock()
	close(r.published)
	markGroupsServed(appeared) // #1817: on this goroutine, never a resolver's
	close(r.finished)
}

// awaitServedGroupsRead waits for a read that started under generation gen or
// later — the one in flight, or a new one — to publish its outcome. Only the
// #119 registration check waits (servedGroupsSnapshot).
func awaitServedGroupsRead(lister serverGroupsLister, gen uint64) {
	for {
		r := startServedGroupsRead(lister)
		<-r.published
		if r.gen >= gen {
			return
		}
	}
}

// ResetServedGroupsMemoForTest clears the served-group memo so each test reads
// its freshly-installed discovery double. TEST-ONLY. Mirrors the exported
// Reset*ForTest convention (ResetNavigationDiscoveredGroupsForTest et al.).
// Every read started is waited for first, marks included.
func ResetServedGroupsMemoForTest() {
	waitServedGroupsReadsDone()
	servedReadMu.Lock()
	servedLastRead = nil
	servedReadRerun = nil
	servedReadMu.Unlock()
	unservedMu.Lock()
	servedView.Store(nil)
	servedGen.Store(0)
	unservedAnswered = map[schema.GroupVersionResource]uint64{}
	unservedLateMarks = map[schema.GroupVersionResource]struct{}{}
	unservedMu.Unlock()
}

// groupAuthoritativelyAbsent is the #119 pre-check's THREE-STATE predicate. It
// returns true ONLY when a SUCCESSFUL ServerGroups() response definitively
// lacks gvr's GROUP — the authoritative "this group is not served" signal.
// Every form of UNCERTAINTY fails SAFE OPEN (returns false → register):
//
//   - the core group ("")                        → never skip (always served)
//   - disco does not implement ServerGroups       → NOT authoritative (register)
//   - ServerGroups() errors                        → NOT authoritative (register)
//   - it returns a nil list                        → NOT authoritative (register)
//   - group PRESENT in the served set              → served (register)
//   - group ABSENT from a successful served set    → AUTHORITATIVE absent (SKIP)
//
// A false-skip of a genuinely-served-but-slow-to-discover group would silently
// drop real data forever (strictly worse than churn), so uncertainty NEVER
// skips. The served-group set is memoised with a short TTL (servedGroupsMemoTTL)
// off the RAW disco — see servedGroupsMemo.
func groupAuthoritativelyAbsent(disco ResourceTypeDiscovery, group string) bool {
	if group == "" {
		return false // core group is always served — never skip
	}
	lister, ok := disco.(serverGroupsLister)
	if !ok || lister == nil {
		return false // no ServerGroups surface — fail-safe open (register)
	}
	set, ok := servedGroupsSnapshot(lister)
	if !ok {
		return false // discovery unavailable/errored — fail-safe open (register)
	}
	_, present := set[group]
	return !present // absent from a SUCCESSFUL served set → authoritative absent
}

// servedGroupsSnapshot returns the memoised served-group name set, reading it
// from lister.ServerGroups() when the memo is empty, older than
// servedGroupsMemoTTL, or invalidated. Returns (set, true) on success; (nil,
// false) when the read fails AND no prior good list exists — the
// fail-safe-open signal. A failed read with a prior good list keeps serving the
// prior list (bounded staleness beats a false-skip storm).
//
// #1817 review B1: the read is the one shared read in flight (no lock is held
// across it); this #119 check waits for it, the dispatch-path decision does
// not.
func servedGroupsSnapshot(lister serverGroupsLister) (map[string]struct{}, bool) {
	if v := servedView.Load(); v.fresh() {
		return v.set, true
	}
	awaitServedGroupsRead(lister, servedGen.Load())
	if v := servedView.Load(); v != nil {
		return v.set, true
	}
	return nil, false
}

// StartDiscoveryRefresher launches the conjunct-4 discovery-refresh
// ticker goroutine. It runs RefreshDiscovery every discoveryRefreshInterval
// until ctx is cancelled or the watcher is Stop()ed — whichever fires
// first. Idempotent-safe to call once; main.go owns the single call.
//
// The goroutine's lifecycle is bound by BOTH ctx and rw.stopCh, so it is
// reliably reaped (no NEVER-use-go-func-without-lifecycle violation).
//
// In modePassthrough there is no informer to confirm — the goroutine is
// not spawned.
func (rw *ResourceWatcher) StartDiscoveryRefresher(ctx context.Context) {
	if rw == nil || rw.mode == modePassthrough {
		return
	}
	go func() {
		// Prime confirmation once immediately so the first dispatch
		// after startup does not wait a full interval.
		rw.RefreshDiscovery(ctx)

		t := time.NewTicker(discoveryRefreshInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-rw.stopCh:
				return
			case <-t.C:
				rw.RefreshDiscovery(ctx)
			}
		}
	}()
}

// --- Test hooks -----------------------------------------------------------
//
// FireWatchError / MarkWatchRecovered drive conjunct 3 deterministically
// from unit tests. A fake dynamic client never drops a real WATCH, so
// these exercise the SAME state transitions the production handler and
// the discovery-ticker recovery path perform — they do not bypass the
// gate, they trigger it.

// FireWatchError simulates the reflector dropping gvr's WATCH connection
// — the exact effect of the production SetWatchErrorHandler closure.
// After this call, servableLocked's conjunct 3 fails for gvr.
func (rw *ResourceWatcher) FireWatchError(gvr schema.GroupVersionResource) {
	if rw == nil {
		return
	}
	rw.mu.Lock()
	if rw.watchBroken == nil {
		rw.watchBroken = map[schema.GroupVersionResource]struct{}{}
	}
	rw.watchBroken[gvr] = struct{}{}
	bumpServabilityEpoch(gvr) // #854 — as the production handler does
	rw.mu.Unlock()
}

// InvokeWatchErrorHandlerForTest drives gvr's REAL reflector error handler
// (watchErrorHandlerFor) with err, as client-go would after a failed
// List/Watch. Unlike FireWatchError it classifies err (#796 listRefused).
// Tests only.
func (rw *ResourceWatcher) InvokeWatchErrorHandlerForTest(gvr schema.GroupVersionResource, err error) {
	if rw == nil {
		return
	}
	rw.watchErrorHandlerFor(gvr)(nil, err)
}

// MarkWatchRecovered simulates a successful relist clearing gvr's broken
// WATCH — the exact effect of the discovery-ticker recovery branch in
// RefreshDiscovery. After this call, servableLocked's conjunct 3 holds
// again for gvr (assuming the other three conjuncts hold).
func (rw *ResourceWatcher) MarkWatchRecovered(gvr schema.GroupVersionResource) {
	if rw == nil {
		return
	}
	rw.mu.Lock()
	delete(rw.watchBroken, gvr)
	delete(rw.listRefused, gvr)
	rw.mu.Unlock()
}

// HasWatchHandlerForTest reports whether gvr's informer had its
// conjunct-3 WATCH-error handler installed (recorded in
// rw.watchHandlerInstalled). It is the test surface for the 0.30.99
// Tag B watch-handler coverage guard — a unit test asserts every
// registered GVR, RBAC bootstrap and lazily-registered alike, returns
// true here, proving installWatchErrorHandler ran on its registration
// path. A fake dynamic client never drops a real WATCH, so this is the
// only deterministic way to assert install-time coverage (FireWatchError
// proves conjunct-3 GATING but writes watchBroken directly, bypassing
// the installed handler).
//
// Returns false for nil receivers, passthrough mode, or unknown GVRs.
// Safe for concurrent use; takes rw.mu in read mode.
func (rw *ResourceWatcher) HasWatchHandlerForTest(gvr schema.GroupVersionResource) bool {
	if rw == nil {
		return false
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	_, ok := rw.watchHandlerInstalled[gvr]
	return ok
}

// --- A2 unwatchable-RESOURCE pre-check (audit A2 / 1.12.8) -----------------
//
// Reclassified residual of the #119 work: EnsureResourceType gated only on
// whether the GROUP is served (groupAuthoritativelyAbsent above), never on what
// the RESOURCE can actually DO. A resource that does not advertise `watch`
// LISTs successfully and then fails WATCH forever — conjunct 3 (watchBroken)
// never clears, so it is never servable, so every dep-event probe on its
// coordinates is structurally unanswerable.
//
// LIVE WIRE SHAPE that motivated this (kubectl get --raw /apis/metrics.k8s.io/v1beta1):
//
//	{"name":"nodes","namespaced":false,"kind":"NodeMetrics","verbs":["get","list"]}
//	{"name":"pods", "namespaced":true, "kind":"PodMetrics", "verbs":["get","list"]}
//
// No `watch`. /debug/servable confirmed `watchBroken=true servable=false` for
// both, and the cost over a ~14-minute window on 057 was +236,300 dirty-marks,
// +236,329 refresher enqueues and +0 evictions — ~280 refresher enqueues per
// second of pure waste, with 92.5% of ALL dep-event probes returning UNKNOWN.
// It also buried the one genuinely broken informer on the pod (7 portalagents
// degrades under 5,021 structurally-unanswerable lines).
//
// The dependency contract for such a resource is already complete elsewhere: an
// entry stored while its GVR informer is not servable is stamped with the short
// CATALOG_UNSERVABLE_TTL_SECONDS, and an UNREGISTERED GVR takes that same
// branch. So the correct behaviour is simply to not create the informer. Live
// metrics are continuously varying by nature; a watch edge would be the wrong
// model even if the API offered one.

// resourceVerbsMemoTTL bounds the freshness of the cached per-resource verb
// data the unwatchable pre-check consults. It is the SAME window as the
// served-group memo and the confirm ticker, so the skip window matches the heal
// window.
//
// THE STALENESS BOUND IS THE SAFETY ARGUMENT: a skip is a decision made on
// possibly-stale data, and the neighbour's comment names the hazard exactly —
// a PERMANENT false-skip is data dropped forever. It is bounded here because a
// resource that GAINS `watch` after its entry was written is admitted within AT
// MOST ONE resourceVerbsMemoTTL (30s), when the memo expires wholesale and the
// next dispatch's re-touch re-reads discovery. The exposure is one TTL window,
// never indefinite.
const resourceVerbsMemoTTL = discoveryRefreshInterval

// resourceVerbsMemo caches the DISCOVERY DATA (per group/version, the verbs
// each resource advertises) — deliberately NOT the skip verdict. Caching the
// verdict would survive its own evidence: a resource that later gains `watch`
// would keep being skipped because the cached answer, not the cached input, was
// consulted. Caching the inputs means expiry re-derives the verdict from fresh
// discovery for free.
//
// The whole map carries ONE timestamp and is replaced WHOLESALE on expiry — it
// is not a per-GVR entry with its own lifetime, so nothing accretes and no
// removal path is needed. Growth within a window is bounded by the number of
// distinct group/versions touched in that window; expiry resets it.
//
// Reads the RAW disco for the same reason the served-group memo does: a
// memcache-backed client's global Invalidate can leave it stale, and for a SKIP
// decision stale means a false-skip. This in-process memo bounds the raw
// round-trip cost to ~one ServerResourcesForGroupVersion per group/version per
// TTL window across ALL registration misses — which matters because the miss on
// a skipped GVR is PERMANENT (it never registers), so an un-memoised gate would
// issue a discovery round-trip on every single dispatch that touches it.
var (
	resourceVerbsMu        sync.Mutex
	resourceVerbsByGV      map[string]map[string]metav1.Verbs
	resourceVerbsFetchedAt time.Time
)

// ResetResourceVerbsMemoForTest clears the resource-verb memo so each test
// reads its freshly-installed discovery double. TEST-ONLY. Mirrors
// ResetServedGroupsMemoForTest.
func ResetResourceVerbsMemoForTest() {
	resourceVerbsMu.Lock()
	resourceVerbsByGV = nil
	resourceVerbsFetchedAt = time.Time{}
	resourceVerbsMu.Unlock()
}

// ExpireResourceVerbsMemoForTest backdates the memo's timestamp past
// resourceVerbsMemoTTL while LEAVING THE CACHED MAP IN PLACE, so the next
// resourceVerbsSnapshot drives the REAL wholesale-expiry branch instead of the
// nil-map branch. TEST-ONLY.
//
// This exists rather than reusing ResetResourceVerbsMemoForTest because the
// staleness bound is a correctness claim, not a convenience: the arm that
// proves a resource which LATER gains `watch` is admitted within one TTL must
// actually execute the expiry code path. Resetting the map to nil would bypass
// the very branch under test and the arm would pass without testing it.
func ExpireResourceVerbsMemoForTest() {
	resourceVerbsMu.Lock()
	resourceVerbsFetchedAt = time.Now().Add(-2 * resourceVerbsMemoTTL)
	resourceVerbsMu.Unlock()
}

// ResourceVerbsMemoHasGVForTest reports whether the memo currently holds a live
// (non-expired) entry for gv. TEST-ONLY.
//
// It exists so the option-4 hand-off arms can ATTRIBUTE a discovery round-trip
// to the gate or to the confirm-prime, rather than infer it from a total count
// that cannot tell them apart. Only the A2 gate writes this memo — the confirm
// path (resourceTypeServed) never touches it — so:
//
//   - empty before a registration and populated after ⇒ the GATE live-fetched;
//   - already populated before a registration        ⇒ the gate CANNOT fetch,
//     so any round-trip observed during it is the PRIME's own.
//
// That second reading is what makes the memo-hit arm discriminating: an
// implementation that hands the memo to the prime in BOTH cases shows ZERO
// round-trips there and is caught, where a bare count would pass it.
func ResourceVerbsMemoHasGVForTest(gv string) bool {
	resourceVerbsMu.Lock()
	defer resourceVerbsMu.Unlock()
	if resourceVerbsByGV == nil || time.Since(resourceVerbsFetchedAt) >= resourceVerbsMemoTTL {
		return false
	}
	_, ok := resourceVerbsByGV[gv]
	return ok
}

// resourceVerbsSnapshot returns the memoised resource-name → verbs map for gv,
// refreshing from disco when the memo is empty or older than
// resourceVerbsMemoTTL. Returns (map, true, fresh) on success and
// (nil, false, false) on ANY uncertainty — the fail-safe-open signal.
//
// FRESH reports whether THIS call performed a live
// ServerResourcesForGroupVersion (true) or answered from the memo (false). It
// exists so the caller can hand a JUST-FETCHED list to the lazy-register
// confirm-prime, which would otherwise fetch the SAME list microseconds later —
// the gate's fetch REPLACES the prime's, keeping first-touch cost at exactly one
// discovery round-trip (the F1b cost guard). A memo HIT deliberately reports
// false so the prime does its own live fetch: priming off memo data up to one
// TTL old would delay a post-startup CRD's confirm by a ticker cycle, which is
// the heal property the #119 group-granularity ruling protects. Freshness is
// therefore a correctness signal, not an optimisation hint.
//
// A fetch error is deliberately NOT memoised. Caching "we could not tell" would
// let one transient discovery failure suppress registration decisions for a
// whole TTL window; re-asking is the conservative choice, and since the
// uncertain verdict REGISTERS, the cost of re-asking is bounded by how often a
// genuinely-broken group/version is touched.
//
// DELIBERATE DIVERGENCE FROM servedGroupsSnapshot — do NOT harmonise them.
// That memo, on a transient refresh error, RETURNS ITS PRIOR GOOD SNAPSHOT;
// this one RE-ASKS. The asymmetry is intentional because the two fail in
// OPPOSITE directions: the group memo's fallback exists because fail-open there
// means re-admitting every GVR of a dead group, i.e. a false-OPEN storm, so
// bounded staleness is the safer answer; here a memoised error would be
// consulted as evidence for a SKIP, i.e. a false-SKIP that silently drops real
// data. Both rules are the same invariant applied to different blast radii —
// UNCERTAINTY NEVER SKIPS. Replacing this re-ask with the neighbour's fallback
// reintroduces exactly the memoised-error false-skip it is written to prevent.
func resourceVerbsSnapshot(disco ResourceTypeDiscovery, gv string) (byName map[string]metav1.Verbs, ok, fresh bool) {
	resourceVerbsMu.Lock()
	defer resourceVerbsMu.Unlock()

	// Wholesale expiry: ONE timestamp for the entire map.
	if resourceVerbsByGV != nil && time.Since(resourceVerbsFetchedAt) >= resourceVerbsMemoTTL {
		resourceVerbsByGV = nil
	}
	if resourceVerbsByGV == nil {
		resourceVerbsByGV = map[string]map[string]metav1.Verbs{}
		resourceVerbsFetchedAt = time.Now()
	}

	if memoised, hit := resourceVerbsByGV[gv]; hit {
		return memoised, true, false // memo hit — NOT fresh
	}

	list, err := disco.ServerResourcesForGroupVersion(gv)
	if err != nil || list == nil {
		return nil, false, false // discovery unavailable/errored — fail-safe open
	}

	fetched := make(map[string]metav1.Verbs, len(list.APIResources))
	for _, r := range list.APIResources {
		fetched[r.Name] = r.Verbs
	}
	resourceVerbsByGV[gv] = fetched
	return fetched, true, true // live fetch — fresh
}

// resourceAuthoritativelyUnwatchable is the A2 pre-check's THREE-STATE
// predicate, with the IDENTICAL fail-safe-open discipline as its neighbour
// groupAuthoritativelyAbsent. It returns true ONLY when a SUCCESSFUL discovery
// response definitively shows the resource CANNOT sustain an informer.
//
// EXACTLY ONE STATE SKIPS:
//
//   - resource PRESENT in a successful list, Verbs non-empty, and those verbs
//     do NOT include both `list` and `watch`  → AUTHORITATIVELY unwatchable (SKIP)
//
// EVERY OTHER STATE REGISTERS (fail-safe open):
//
//   - disco == nil                                  → NOT authoritative (register)
//   - ServerResourcesForGroupVersion errors         → NOT authoritative (register)
//   - it returns a nil list                         → NOT authoritative (register)
//   - resource ABSENT from a successful list        → NOT authoritative (register)
//   - resource present but Verbs empty/nil          → NOT authoritative (register)
//   - verbs include list+watch                      → watchable (register)
//
// THE ABSENT CASE IS THE SUBTLE ONE, and reading it the other way would convert
// this fail-safe-OPEN check into a fail-safe-CLOSED one: absent is NOT
// unwatchable. A post-startup CRD that discovery has not published yet is
// absent from the list, and it MUST register — that is exactly the S4/
// stale-delete heal path (#50/#116) the group-granularity ruling was written to
// protect. Uncertainty NEVER skips, because a false-skip of a genuinely
// watchable resource silently drops real data forever, which is strictly worse
// than the churn this removes.
//
// EMPTY VERBS likewise register: aggregated API servers sometimes omit the
// field, and "no information" is not "cannot watch".
//
// PRIOR ART (feedback_check_k8s_clientgo_prior_art): the verb test is
// client-go's own discovery.SupportsAllVerbs (discovery/helper.go:138-144) —
// the canonical "can I build an informer on this?" predicate — not a
// hand-rolled verb-string scan. An informer's ListAndWatch needs BOTH `list`
// and `watch`, which is why both are required rather than `watch` alone.
//
// SECOND RETURN — the just-fetched list, or nil. It is non-nil ONLY when this
// call performed a LIVE discovery fetch (resourceVerbsSnapshot's `fresh`), and
// it is a DEFENSIVE COPY, never the memo's own map. The caller hands it to the
// lazy-register confirm-prime so the prime answers from it instead of
// re-fetching the identical list microseconds later; see
// primeConfirmAsyncLocked. A memo HIT returns nil, which makes the prime do its
// own live fetch — deliberately, so a later GVR in an already-memoised
// group/version never confirms off data up to one TTL old.
//
// The copy is what makes that hand-off safe: the prime reads the map from a
// goroutine that runs AFTER rw.mu releases, with no resourceVerbsMu held, while
// the memo's entry stays reachable from the package-global map
// (feedback_shared_vs_copy_is_a_concurrency_change). Copying is cheap — it
// happens once per live fetch, i.e. at most once per group/version per TTL.
func resourceAuthoritativelyUnwatchable(disco ResourceTypeDiscovery, gvr schema.GroupVersionResource) (bool, map[string]metav1.Verbs) {
	if disco == nil {
		return false, nil // no discovery surface — fail-safe open (register)
	}

	gv := groupVersionString(gvr)
	byName, ok, fresh := resourceVerbsSnapshot(disco, gv)
	if !ok {
		return false, nil // discovery unavailable/errored — fail-safe open (register)
	}

	var fetched map[string]metav1.Verbs
	if fresh {
		fetched = make(map[string]metav1.Verbs, len(byName))
		for name, verbs := range byName {
			fetched[name] = verbs
		}
	}

	verbs, present := byName[gvr.Resource]
	if !present {
		return false, fetched // ABSENT != unwatchable — a not-yet-published CRD must register
	}
	if len(verbs) == 0 {
		return false, fetched // no verb information at all — fail-safe open (register)
	}

	res := metav1.APIResource{Name: gvr.Resource, Verbs: verbs}
	return !discovery.SupportsAllVerbs{Verbs: []string{"list", "watch"}}.Match(gv, &res), fetched
}

// unregisterableReason is the single decision the EnsureResourceType pre-check
// asks: may we spawn an informer for gvr? It returns "" to REGISTER, or a
// human-readable reason to SKIP — the reason discriminator that keeps the two
// skip causes distinguishable in one log line rather than forking the log site.
//
// Both conjuncts are fail-safe open, so "" (register) is the answer to every
// form of uncertainty. Order matters only for the reason string: a group that
// is not served at all is the coarser and more actionable diagnosis, so it is
// reported in preference to the resource-level one.
//
// Honours SkipUnservedGroupInformers() for BOTH checks — flag-off restores
// register-unconditionally, exactly as before A2.
//
// SECOND RETURN — the resource-verb list this call LIVE-FETCHED for gvr's
// group/version, or nil. Threaded through to the confirm-prime so the gate's
// fetch REPLACES the prime's rather than adding to it: first touch of a new
// group/version costs ONE discovery round-trip, exactly as it did before A2
// (the F1b cost guard). Every path that did not live-fetch returns nil and the
// prime fetches for itself, byte-identically to today:
//
//   - kill-switch off        → returns before any fetch                → nil
//   - group absent (SKIP)    → no informer is registered, so no prime   → nil
//   - disco == nil           → no fetch possible; the prime also bails  → nil
//   - memo HIT               → nothing fetched HERE, and a 30s-old list
//     must not be what confirms a post-startup CRD → nil
func unregisterableReason(disco ResourceTypeDiscovery, gvr schema.GroupVersionResource) (string, map[string]metav1.Verbs) {
	if !SkipUnservedGroupInformers() {
		return "", nil
	}
	if groupAuthoritativelyAbsent(disco, gvr.Group) {
		// #215: promote the INFO-level skip breadcrumb to an always-on expvar.
		// This is the single decision point for the unserved-GROUP skip and its
		// one caller (EnsureResourceType) skips deterministically on this
		// reason, so a bump here == one bump per real skip. The sibling
		// resource-unwatchable branch below is a DIFFERENT cause and is
		// deliberately not counted here (group-granular counter).
		BumpLazyRegisterSkippedUnservedGroup()
		return "apiserver ServerGroups() authoritatively does not serve this group", nil
	}
	unwatchable, fetched := resourceAuthoritativelyUnwatchable(disco, gvr)
	if unwatchable {
		return "apiserver discovery declares this resource without list+watch — an informer on it can never become servable", nil
	}
	return "", fetched
}
