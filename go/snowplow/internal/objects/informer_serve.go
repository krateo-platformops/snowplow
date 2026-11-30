// informer_serve.go — Tag 0.30.96 Gap A: serve widget / RESTAction
// entry-CR object GETs from the in-process informer cache.
//
// Background. The 0.30.95 resolver pivot (`internal/resolvers/restactions/
// api/informer_dispatch.go`) routed RESTAction inner-call GET reads to the
// informer. It did NOT touch `objects.Get` — the entry point every widget
// object-read and every RESTAction entry-CR fetch goes through
// (`dispatchers.fetchObject` → `objects.Get`, and the apiref widget →
// RESTAction bridge `widgets/apiref.Resolve`). A re-audit (task
// a50caf240f3e2be19) proved `objects.Get`'s "routed branch" was a
// placeholder stub that unconditionally called `getFromAPIServer`, paying
// a full apiserver round-trip the informer already holds. 0.30.96 fills
// that gap.
//
// Gating (#57 — implicit-on-cache). The routed branch is now active
// whenever the cache subsystem is on (CACHE_ENABLED truthy) and inert
// when it is off. The standalone `RESOLVER_USE_INFORMER` env flag that
// formerly gated this branch (shared with the 0.30.95 pivot) was folded
// away in Task #57; informer-serve is implicit under the single
// CACHE_ENABLED master gate. With cache OFF the routed branch is a no-op
// and the binary is byte-identical to the apiserver path — preserves the
// architect's R-FALSE-1 invariant under the cache-off toggle. The gate
// helper `useInformer()` returns `!cache.Disabled()`; we deliberately do
// NOT import the `restactions/api` `resolverUseInformer()` helper:
// although `api` does not import `objects` today, adding an
// `objects → api` edge would be a fragile cross-package coupling that a
// future refactor could turn into an import cycle. `internal/cache` is
// already an `objects` dependency (get.go), so reusing `cache.Disabled()`
// is cycle-free and cheaper than the coupling risk.
//
// Byte-equivalence (`feedback_cache_must_not_constrain_jq.md`). The
// informer-served object MUST be stripped identically to
// `getFromAPIServer`'s output so the downstream JQ pipeline sees the same
// bytes regardless of which branch served the read. `getFromAPIServer`
// does exactly two strips: (1) deletes the
// `kubectl.kubernetes.io/last-applied-configuration` annotation, (2)
// `SetManagedFields(nil)`. `stripForServe` below applies precisely those
// two — see the inline cross-reference.
//
// Per `feedback_no_special_cases.md`: the routed branch is uniform across
// every GVR. The gate is cache-mode + informer-state predicates, not a
// per-resource switch.

package objects

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	resolveapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/workclass"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// useInformer reports whether the 0.30.96 routed branch is active.
// Folded in Task #57 to be implicit-on-cache: the branch is active iff
// the cache subsystem is on (CACHE_ENABLED truthy). The standalone
// `RESOLVER_USE_INFORMER` env flag was retired — see the package-doc
// gating note. A stale RESOLVER_USE_INFORMER in the environment is
// ignored (main.go's retired-flag audit warns once).
//
// Note: objects.Get already short-circuits to getFromAPIServer on
// cache.Disabled() (get.go) BEFORE this is read, so this gate only ever
// evaluates true on the cache-on path — but it is kept as the explicit
// uniform predicate the routed branch reads.
func useInformer() bool {
	return !cache.Disabled()
}

// Serve-rate counters for the 0.30.96 falsifier. Package-level atomics;
// safe to Add/Load without external locking. The bench could not measure
// the 0.30.95 pivot serve-rate from per-call debug logs at 50K volume —
// these counters surface a STABLE, greppable summary line instead.
var (
	// objectsGetInformerServed counts GETs answered from the informer
	// indexer (cache hit, byte-stripped, returned without apiserver I/O).
	objectsGetInformerServed atomic.Uint64
	// objectsGetApiserverFallthrough counts GETs that took the apiserver
	// branch — flag off, cache disabled, passthrough, metadata-only GVR,
	// not-synced informer, GET-miss, or parse failure.
	objectsGetApiserverFallthrough atomic.Uint64
)

// ObjectsGetStats is an atomic snapshot of the serve-rate counters.
// Numbers may drift between the two fields by a single in-flight call,
// which is fine for log aggregation.
type ObjectsGetStats struct {
	InformerServed       uint64
	ApiserverFallthrough uint64
}

// ObjectsGetStatsSnapshot returns the current counter values. Exported so
// tests can assert increments deterministically.
func ObjectsGetStatsSnapshot() ObjectsGetStats {
	return ObjectsGetStats{
		InformerServed:       objectsGetInformerServed.Load(),
		ApiserverFallthrough: objectsGetApiserverFallthrough.Load(),
	}
}

// objects_get summary goroutine knobs. Mirrors resolved.go's
// `RESOLVED_CACHE_SUMMARY_EVERY_SECONDS` pattern.
const (
	envObjectsGetSummaryEvery       = "OBJECTS_GET_SUMMARY_EVERY_SECONDS"
	defaultObjectsGetSummarySeconds = 60
)

var (
	objectsGetSummaryOnce sync.Once
	// objectsGetSummaryStop signals the summary goroutine to exit. Created
	// inside the sync.Once and read only there and by the test seam, so it
	// needs no separate lock. Production never closes it (the goroutine's
	// lifetime is the process's); the test seam does (#348, mirroring the
	// dispatch-summary #221 stop).
	objectsGetSummaryStop chan struct{}
	// objectsGetSummaryWG joins the summary goroutine so a stop can prove it
	// has actually exited — the goroutine-leak arm relies on this.
	objectsGetSummaryWG sync.WaitGroup
)

// startObjectsGetSummary launches a single bounded goroutine that emits
// an `objects_get.summary` INFO line every N seconds. Lifecycle bound: a
// sync.Once guarantees exactly one goroutine at a time; in production the
// process never stops it, but the loop now selects on a stop channel so the
// deferred `t.Stop()` is REACHABLE and the goroutine can be joined and
// drained by the test seam (#348 — an unstoppable goroutine that logs via the
// DEFAULT slog logger races every default-slog capture test, exactly the
// #221/#329 class the sibling `startDispatchSummary` already fixed).
//
// Started lazily on the first routed `Get` call rather than from main.go
// — avoids a startup-wiring change and keeps the goroutine from existing
// at all when the flag is never enabled.
func startObjectsGetSummary() {
	objectsGetSummaryOnce.Do(func() {
		every := time.Duration(objectsGetSummaryEverySeconds()) * time.Second
		stop := make(chan struct{})
		objectsGetSummaryStop = stop
		objectsGetSummaryWG.Add(1)
		go func() {
			defer objectsGetSummaryWG.Done()
			workclass.ClearGoroutine() // #871: process-lifetime; never charged to the unit that started it
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				select {
				case <-stop:
					return
				case <-t.C:
					s := ObjectsGetStatsSnapshot()
					// STABLE single-line falsifier shape (greppable):
					//   objects_get.summary informer_served=N apiserver_fallthrough=M
					slog.Info("objects_get.summary",
						slog.String("subsystem", "cache"),
						slog.Uint64("informer_served", s.InformerServed),
						slog.Uint64("apiserver_fallthrough", s.ApiserverFallthrough),
					)
				}
			}
		}()
	})
}

// stopObjectsGetSummaryForTest stops the summary goroutine started by
// startObjectsGetSummary, blocks until it has actually exited (joined
// WaitGroup), and resets the sync.Once so a subsequent start relaunches it.
// TEST-ONLY — production never stops the goroutine (its lifetime is the
// process's), mirroring startDispatchSummary's stopDispatchSummaryForTest
// (#221). Idempotent: safe to call when the goroutine was never started.
func stopObjectsGetSummaryForTest() {
	if objectsGetSummaryStop != nil {
		close(objectsGetSummaryStop)
	}
	objectsGetSummaryWG.Wait()
	objectsGetSummaryStop = nil
	objectsGetSummaryOnce = sync.Once{}
}

// ResetObjectsGetSummaryForTest is the EXPORTED variant of
// stopObjectsGetSummaryForTest, for cross-package tests (internal/handlers/
// dispatchers) that capture the default slog logger: it stops + joins the
// summary goroutine so its default-interval ticker cannot write into a test's
// captured buffer concurrently with the test's read (#348 — the leaked-
// goroutine-vs-log-capture race, the objects-get sibling of the dispatch-
// summary #221/#329 fix). Idempotent and restart-capable (the Once is reset),
// so a later routed Get relaunches the summary. Production MUST NOT call it
// (the goroutine's lifetime is the process's).
func ResetObjectsGetSummaryForTest() {
	stopObjectsGetSummaryForTest()
}

// StartObjectsGetSummaryForTest lazily launches the summary goroutine the way
// the first routed Get does, exposed so cross-package tests (internal/handlers/
// dispatchers) can prove quiesceDefaultSummaryForTest actually joins THIS
// emitter — without wiring a full objects.Get. TEST-ONLY; production starts the
// goroutine only through Get.
func StartObjectsGetSummaryForTest() {
	startObjectsGetSummary()
}

// ObjectsGetSummaryRunningForTest reports whether the summary emitter is
// currently running, read from the objects package's OWN lifecycle state
// (the stop channel the Once installs) rather than a process-global
// runtime.NumGoroutine() sample. TEST-ONLY. Order-independent: it reflects
// exactly this emitter, immune to goroutine churn from other tests.
func ObjectsGetSummaryRunningForTest() bool {
	return objectsGetSummaryStop != nil
}

// objectsGetSummaryEverySeconds resolves the summary interval from the
// env knob, falling back to the default on unset / non-int / non-positive.
func objectsGetSummaryEverySeconds() int {
	v := os.Getenv(envObjectsGetSummaryEvery)
	if v == "" {
		return defaultObjectsGetSummarySeconds
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return defaultObjectsGetSummarySeconds
	}
	return n
}

// stripForServe applies the EXACT field strips `getFromAPIServer`
// performs, so an informer-served object is byte-equivalent to an
// apiserver-served one for the downstream JQ pipeline.
//
// Cross-reference — getFromAPIServer (get.go) does precisely:
//
//	annotations := uns.GetAnnotations()
//	if annotations != nil {
//	    delete(annotations, lastAppliedConfigAnnotation)
//	    uns.SetAnnotations(annotations)
//	}
//	uns.SetManagedFields(nil)
//
// stripForServe mirrors that 1:1. The caller passes a DeepCopy so the
// strip never mutates the shared informer-store object.
func stripForServe(uns *unstructured.Unstructured) {
	annotations := uns.GetAnnotations()
	if annotations != nil {
		delete(annotations, lastAppliedConfigAnnotation)
		uns.SetAnnotations(annotations)
	}
	uns.SetManagedFields(nil)
}

// filterGetByRBAC — Tag 0.30.101: GET-verb RBAC check for the
// objects.Get informer-served branch. The GET-path sibling of Tag A
// (0.30.100), which fixed the same over-exposure class on the resolver
// pivot's LIST branch (filterListByRBAC, internal/resolvers/restactions/
// api/informer_dispatch_rbac.go).
//
// THE BUG: objects.Get's informer-served branch returned the raw
// informer object (rw.GetObject → stripForServe) with ZERO RBAC check.
// objects.Get's apiserver branch (getFromAPIServer) reads the per-user
// `<username>-clientconfig` endpoint via xcontext.UserConfig and issues
// the GET under the user's own bearer token — so the apiserver applies
// the user's RBAC. The informer branch bypasses that token entirely; a
// narrow-RBAC user GETting a known object name in a namespace they have
// no `get` grant for received the object.
//
// THE FIX: filterGetByRBAC runs the hit object through a `get`-verb
// EvaluateRBAC check against the in-process, tokenless typed-RBAC
// indexer (internal/rbac/evaluate.go) — the same evaluator the
// userAccessFilter refilter and Tag A's LIST filter use.
//
// Return contract:
//   - true  — identity present AND the user has a `get` grant for the
//     object's namespace. Caller serves the informer object.
//   - false — caller MUST NOT serve; fall through to getFromAPIServer
//     (which issues the GET under the user's own token — a denied GET
//     becomes the apiserver's authoritative 403). false covers every
//     fail-closed path: no identity on the context, an EvaluateRBAC
//     error, or an EvaluateRBAC deny. Under no path does an
//     unauthorized informer object reach the caller.
//
// gvr supplies the API group + resource for the EvaluateRBAC tuple; the
// verb is fixed "get". namespace is the object's OWN metadata.namespace
// (cluster-scoped object, namespace=="", evaluates against cluster-wide
// RBAC — the correct apiserver-equivalent semantics) — mirrors Tag A's
// filterListByRBAC, which uses each item's own namespace.
//
// We deliberately replicate the api package's filterGetByRBAC rather
// than import it: `objects` must not gain an `objects → restactions/api`
// import edge (the informer_serve.go package doc spells out the
// import-cycle risk). `internal/rbac` imports only `internal/cache`, so
// `objects → rbac` is cycle-free. The helper body is ~10 lines; the
// duplication is cheaper than the coupling.
//
// Per feedback_no_special_cases.md: uniform over every GVR — no
// per-resource carve-out.
func filterGetByRBAC(ctx context.Context, gvr schema.GroupVersionResource, obj *unstructured.Unstructured) bool {
	if obj == nil {
		// Defensive: the caller only reaches here on an indexer HIT
		// (obj non-nil), but the helper fails closed rather than trust
		// that invariant blindly.
		return false
	}
	return authorizeGetOf(ctx, gvr, obj.GetNamespace(), obj.GetName())
}

// authorizeGetOf is filterGetByRBAC's evaluation by coordinates: `get` of
// (gvr, namespace, name) for the ctx identity. A `get` verdict depends only on
// (identity, verb, GVR, namespace, name), never on the object's content, so the
// same call decides an object already in hand (filterGetByRBAC) and one not yet
// fetched (getFromAPIServer's authorize-before-dial step, #1483).
func authorizeGetOf(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) bool {
	allowed, decided := evaluateGetOf(ctx, gvr, namespace, name)
	return allowed && decided
}

// evaluateGetOf is authorizeGetOf's evaluation with its two outcomes kept
// apart: decided is false when no verdict was reached (no identity on ctx, or
// an evaluator error), true when the evaluator answered, allowed or not. A
// caller that falls through on "not allowed" reads only the conjunction
// (authorizeGetOf); a caller that must tell a deny from "not decided" (the
// absence answer, #1668) reads both.
func evaluateGetOf(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) (allowed, decided bool) {
	log := xcontext.Logger(ctx)

	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		// FAIL-CLOSED: no identity → cannot vouch for the object. Fall
		// through to the apiserver, whose per-user-token gate is the
		// authoritative answer.
		log.Log(ctx, resolveapi.FailureLevelOf(ctx, slog.LevelWarn, "objects.rbac.identity\x00"+gvr.String()+"\x00"+namespace+"/"+name, err),
			"objects.Get.rbac_get_filter.no_identity",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.String("namespace", namespace),
			slog.String("name", name),
			slog.Any("err", err),
			slog.String("action", "fallthrough_to_apiserver"),
		)
		return false, false
	}

	// #1046 — the check is about obj itself: rbac.ObjectCheck over the
	// object's own namespace AND name, so a resourceNames-scoped `get` grant
	// is served from the informer instead of falling through to the
	// apiserver (and, on the SA re-gate in getFromAPIServer, instead of
	// failing closed).
	// Ship 0.30.242 H.c-layered Phase 2 step 2a — per-item caller ignores
	// matchedBindingUID.
	opts := rbac.ObjectCheck(user.Username, user.Groups, "get", rbac.TargetOf(gvr, namespace, name))
	// Ship L1 (0.30.252): per-item caller discards matchedBindingUID — skip
	// the CRB/RB stable-sort.
	opts.SkipBindingUID = true
	allowed, _, err = rbac.EvaluateRBAC(ctx, opts)
	if err != nil {
		// FAIL-CLOSED: an evaluator hiccup never permits a serve.
		log.Log(ctx, resolveapi.FailureLevelOf(ctx, slog.LevelWarn, "objects.rbac.evaluate\x00"+gvr.String()+"\x00"+namespace+"/"+name, err),
			"objects.Get.rbac_get_filter.evaluate_error",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.String("namespace", namespace),
			slog.String("name", name),
			slog.Any("err", err),
			slog.String("action", "fallthrough_to_apiserver"),
		)
		return false, false
	}

	log.Debug("objects.Get.rbac_get_filter",
		slog.String("subsystem", "cache"),
		slog.String("gvr", gvr.String()),
		slog.String("namespace", namespace),
		slog.String("name", name),
		slog.Bool("allowed", allowed),
	)
	return allowed, true
}

// Informer-answered absences (#1668), by outcome. A closed set; the counter
// carries no identity, no GVR, no name.
const (
	absenceNotFound  = "not_found"
	absenceForbidden = "forbidden"
)

// InformerAbsenceOutcomes is the closed outcome set of the counter.
var InformerAbsenceOutcomes = []string{absenceNotFound, absenceForbidden}

var objectsInformerAbsence = map[string]*atomic.Uint64{
	absenceNotFound:  new(atomic.Uint64),
	absenceForbidden: new(atomic.Uint64),
}

// InformerAbsenceSnapshot returns the count of GETs answered from a synced
// informer's absence, by outcome.
func InformerAbsenceSnapshot() map[string]uint64 {
	out := make(map[string]uint64, len(objectsInformerAbsence))
	for k, v := range objectsInformerAbsence {
		out[k] = v.Load()
	}
	return out
}

// answerAbsence answers a GET of an object a SERVABLE informer does not hold,
// without the apiserver round trip the miss used to pay (#1668). It is the
// apiserver's own order: authorize, then look up.
//
//   - the ctx identity may `get` (gvr, namespace, name): 404, as the apiserver
//     answers an absent object. The informer is synced, so absence is exact;
//     an object created later reaches the indexer and is served from it.
//   - denied: the 403 the apiserver answers a caller with no `get` grant, whose
//     body does not depend on whether the object exists. A caller without
//     access therefore never learns whether it does (no existence oracle).
//
// The verdict is the in-process evaluator's (resourceNames honoured). ok is
// false, and the read falls through to the apiserver as before, whenever the
// verdict is not trustworthy: no identity or an evaluator error, a namespaced
// GVR read with no namespace (never authorized cluster-wide here), or a deny
// while no RBAC snapshot is published (#677's RC1 guard). Generic over every
// GVR; the caller has already established that the GVR is servable.
func answerAbsence(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) (res Result, ok bool) {
	if namespace == "" {
		if namespaced, err := preDialScopeFn(gvr); err != nil || namespaced {
			return res, false
		}
	}
	allowed, decided := evaluateGetOf(ctx, gvr, namespace, name)
	if !decided {
		return res, false
	}
	res.GVR = gvr
	if allowed {
		objectsInformerAbsence[absenceNotFound].Add(1)
		res.Err = response.New(http.StatusNotFound, apierrors.NewNotFound(gvr.GroupResource(), name))
		return res, true
	}
	if rbacSnapshotUnpublished() {
		return Result{}, false
	}
	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		return Result{}, false
	}
	objectsInformerAbsence[absenceForbidden].Add(1)
	res.Err = response.New(http.StatusForbidden, apierrors.NewForbidden(gvr.GroupResource(), name, errors.New(apiserverDenyMessage(user.Username, gvr, namespace))))
	res.PerIdentityDenied = true
	return res, true
}

// apiserverDenyMessage is the reason the apiserver's RBAC authorizer gives a
// denied `get`: the text after `<resource> "<name>" is forbidden: `.
func apiserverDenyMessage(username string, gvr schema.GroupVersionResource, namespace string) string {
	msg := fmt.Sprintf("User %q cannot get resource %q in API group %q", username, gvr.Resource, gvr.Group)
	if namespace == "" {
		return msg + " at the cluster scope"
	}
	return msg + fmt.Sprintf(" in the namespace %q", namespace)
}

// RecordInformerAbsenceForTest moves the counter the way an answered absence
// does, for the OTLP wiring test in internal/metrics. TEST-ONLY.
func RecordInformerAbsenceForTest(outcome string) {
	if c, ok := objectsInformerAbsence[outcome]; ok {
		c.Add(1)
	}
}
