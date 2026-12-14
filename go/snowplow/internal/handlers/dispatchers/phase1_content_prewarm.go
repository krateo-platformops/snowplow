// phase1_content_prewarm.go — Ship 0.30.125 (F2): the SA-driven
// content-population pass.
//
// THE NORTH-STAR SHIP. F1 (0.30.119) built the identity-free content L1;
// 0.30.123/124 made an SA-credentialed nested /call resolve correctly.
// F2 adds a new Step 7.5 to Phase-1 startup: after WaitAllInformersSynced
// and BEFORE MarkPhase1Done — i.e. behind the 503 readiness gate, so the
// pod goes Ready only once the content cache is warm — it resolves the
// data-source RESTAction set under the snowplow ServiceAccount and
// populates F1's content layer. The first real /call by any never-seen
// user is then a content_hit with zero resolve — cold navigations vanish.
//
// THE HARVEST (7.5a): the data-source RESTAction set is each widget's
// spec.apiRef. It is harvested DURING the existing discovery walk (the
// phase1Walker records every resolved widget's apiRef into a shared
// contentPrewarmHarvester) — NO second traversal. The set is small (one
// apiRef per navigation page / datagrid, tens total), derived purely
// from the resolved navigation — no hardcoded resource list.
//
// THE POPULATION RESOLVE (7.5b): for each harvested RESTAction a
// dedicated resolve (NOT through the widget walker) — objects.Get →
// FromUnstructured → restactions.Resolve with PerPage:-1/Page:-1 (F1's
// content key is (gvr,ns,name), pagination-free, so a full resolve warms
// exactly the entries any-perPage /call hits). The resolve runs under
// withContentPrewarmSAContext.
//
// OOM MITIGATIONS (load-bearing — uncapping the iterator does the full
// per-namespace fan-out, #159 territory). There are exactly TWO; both
// bound the TRANSIENT (the real #159 risk). Resident cost is bounded
// separately by F1's content-L1 LRU maxBytes.
//   1. SERIAL content pass — the 7.5b loop resolves harvested RESTActions
//      one at a time (sequential for, no errgroup). Behind the 503 gate:
//      no latency budget, trade wall-clock for peak RSS.
//   2. SERIAL inner-call fan-out — withContentPrewarmSAContext sets
//      cache.WithPrewarmIterSerial so iterParallelism returns 1.
//
// PREWARM_CONTENT_MAX_BYTES is NOT an OOM mitigation and NOT a circuit-
// breaker. By the time a resolved envelope's size is known, F1's
// apistageContentServe has ALREADY populated every per-K8s-call content
// entry — there is nothing left to skip, and skipping the Put would be a
// correctness regression (a cold miss that defeats F2). It is purely an
// OBSERVABILITY SIGNAL: an oversize resolved envelope emits a WARN
// (content.prewarm.envelope_oversize) so an operator can tune
// PREWARM_CONTENT_MAX_BYTES against the real data-source sizes. Size-
// keyed, no resource literal.
//
// Gated by PREWARM_CONTENT_ENABLED (chart default false — the production
// default is FAL-4's call). Flag-off Step 7.5 is a no-op and startup is
// byte-identical to 0.30.124.

package dispatchers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/apis"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	// envPrewarmContentMaxBytes is the per-envelope OBSERVABILITY
	// threshold (bytes) — NOT a circuit-breaker, NOT an OOM mitigation. A
	// prewarmed RESTAction whose resolved envelope exceeds it emits a WARN
	// so an operator can tune the value against real data-source sizes.
	// The content entries were already populated per-K8s-call during the
	// resolve; nothing is skipped.
	envPrewarmContentMaxBytes = "PREWARM_CONTENT_MAX_BYTES"

	// defaultPrewarmContentMaxBytes — ~32 MiB. compositions-list's
	// resolved envelope at 50K scale is ~26 MB, so 32 MiB admits the
	// real headline data source while still tripping on a pathological
	// over-large one.
	defaultPrewarmContentMaxBytes = 32 * 1024 * 1024
)

// PrewarmContentEnabled reports whether the F2 Step-7.5 content pass runs.
// FOLDED 2026-07-03 (docs/prewarm-engine-implicit-on-cache-2026-07-03.md): the
// standalone PREWARM_CONTENT_ENABLED env read is RETIRED (registered in
// cache.retiredFlags). It is now IMPLICIT-ON-CACHE — the content pass runs
// whenever prewarm runs, mirroring #57. (The sizing knob PREWARM_CONTENT_MAX_BYTES
// is NOT folded — it is an observability param, not an on/off gate. The
// pagination knob PREWARM_PAGE_LIMIT is RETIRED by #966: prewarm resolves each
// widget with the pagination its cell is keyed with — see prewarmPagination.)
func PrewarmContentEnabled() bool {
	return cache.PrewarmEnabled() // implicit-on-cache (#57); was env "PREWARM_CONTENT_ENABLED"=="true"
}

// prewarmContentMaxBytes returns the per-envelope oversize-WARN
// observability threshold, defaulting to defaultPrewarmContentMaxBytes.
func prewarmContentMaxBytes() int {
	return env.Int(envPrewarmContentMaxBytes, defaultPrewarmContentMaxBytes)
}

// contentPrewarmHarvester accumulates the deduplicated data-source
// RESTAction set harvested during the Phase-1 discovery walk (Step 7.5a).
// The phase1Walker writes into it as it resolves each widget; the Step
// 7.5b content pass drains it. Concurrency: the walk is single-threaded
// per root and roots resolve sequentially, but the mutex makes the
// harvester safe regardless of how the walk is scheduled.
type contentPrewarmHarvester struct {
	mu   sync.Mutex
	refs map[string]templatesv1.ObjectReference
}

// newContentPrewarmHarvester returns an empty harvester.
func newContentPrewarmHarvester() *contentPrewarmHarvester {
	return &contentPrewarmHarvester{refs: map[string]templatesv1.ObjectReference{}}
}

// harvestApiRef records a widget's spec.apiRef as a data-source
// RESTAction reference. Nil-safe (a nil harvester / nil widget is a
// no-op — flag-off Phase 1 passes no harvester). Deduplicated by
// (namespace,name): the same RESTAction reached from multiple widgets is
// resolved once.
func (h *contentPrewarmHarvester) harvestApiRef(w *unstructured.Unstructured) {
	if h == nil || w == nil {
		return
	}
	ref, ok := apiRefObjectReference(w)
	if !ok {
		return
	}
	h.mu.Lock()
	h.refs[ref.Namespace+"/"+ref.Name] = ref
	h.mu.Unlock()
}

// apiRefObjectReference is the data-source RESTAction a widget's CURRENT
// spec.apiRef names, as the ObjectReference the seed fetches it by. ok is
// false for a widget with no apiRef.
func apiRefObjectReference(w *unstructured.Unstructured) (templatesv1.ObjectReference, bool) {
	name, ns, ok := readApiRef(w)
	if !ok {
		return templatesv1.ObjectReference{}, false
	}
	return templatesv1.ObjectReference{
		Reference: templatesv1.Reference{Name: name, Namespace: ns},
		// apiRef always targets a RESTAction — the GVR is fixed
		// (restActionGVR, deps_extract.go). Render the apiVersion the
		// objects.Get fetch expects.
		APIVersion: restActionGVR.Group + "/" + restActionGVR.Version,
		Resource:   restActionGVR.Resource,
	}, true
}

// liveRestActionRefs is the set of data-source RESTActions the engine's seed
// paths seed (boot resume, keep-warm, reseed engine, learned/cohort seed,
// #258 rbac-shift, #262 class-seed): the spec.apiRef of every harvested
// widget as the live informer holds it NOW (#859), deduplicated by
// (namespace, name), in no particular order.
//
// It replaces the harvester's add-only union as the seed's source. An apiRef an
// edit moved stops being seeded as soon as no live widget names it (the union
// kept the old address until the pod restarted), and a widget that is gone, or
// whose GVR has no servable informer, contributes nothing (liveWidget).
//
// The harvester is not lost: its one producer is the walk, which harvests a
// widget's apiRef and the widget itself from the same sighting (walk(),
// harvestApiRef then harvestNavWidget), so every address it holds comes from
// a coordinate the nav harvester also holds. The harvester still feeds the
// one-shot boot content pass that drains it right after the boot walk, when
// the union is that walk's own sighting.
func liveRestActionRefs(ctx context.Context, navHarv *navWidgetHarvester) []templatesv1.ObjectReference {
	return liveRestActionRefsWalk(navHarv, liveWidget, func() bool {
		// One indexer read plus a copy per harvested widget (about 0.25 s per
		// 1000): the same per-unit customer-yield checkpoint every seed loop
		// takes, and a ctx cut returns the prefix reached.
		if ctx.Err() != nil {
			return false
		}
		engineYieldCheckpoint(ctx)
		return true
	})
}

// liveRestActionRefsWalk is liveRestActionRefs with the per-widget checkpoint
// injected: step runs before each harvested widget and returns false to stop
// with the prefix reached. A nil step never pauses. The walk coverage figure
// (an observation, never a seed) counts through it with no checkpoint, so it
// agrees with the seed on which apiRefs are live without parking.
func liveRestActionRefsWalk(navHarv *navWidgetHarvester, read func(navWidgetEntry) (*unstructured.Unstructured, bool), step func() bool) []templatesv1.ObjectReference {
	seen := map[string]struct{}{}
	var out []templatesv1.ObjectReference
	for _, e := range navHarv.snapshot() {
		if step != nil && !step() {
			return out
		}
		w, ok := read(e)
		if !ok {
			continue
		}
		ref, ok := apiRefObjectReference(w)
		if !ok {
			continue
		}
		k := ref.Namespace + "/" + ref.Name
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, ref)
	}
	return out
}

// forgetCoordinate drops the harvested apiRef for (gvr, ns, name). 1.12.7 F6b
// — the ONLY removal path on this harvester, driven exclusively by an
// authoritative GONE verdict from the dep tracker
// (cache.RegisterGoneForgetHook). Returns the number of entries dropped.
//
// SCOPED TO RESTActions. Every ref this harvester holds targets a RESTAction —
// harvestApiRef stamps restActionGVR unconditionally — so a verdict for any
// other kind cannot match and is declined here rather than being allowed to
// delete a same-named ref of a different kind.
func (h *contentPrewarmHarvester) forgetCoordinate(gvr schema.GroupVersionResource, ns, name string) int {
	if h == nil || name == "" || gvr != restActionGVR {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	k := ns + "/" + name
	if _, ok := h.refs[k]; !ok {
		return 0
	}
	delete(h.refs, k)
	// 1.12.7 observability — count the EFFECT, at the removal (see
	// harvestForgottenApiRefTotal). Dedupe is by (namespace,name), so this
	// moves at most once per gone RESTAction.
	harvestForgottenApiRefTotal.Add(1)
	return 1
}

// snapshot returns a copy of the harvested reference set, stable for the
// content pass to iterate.
func (h *contentPrewarmHarvester) snapshot() []templatesv1.ObjectReference {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]templatesv1.ObjectReference, 0, len(h.refs))
	for _, ref := range h.refs {
		out = append(out, ref)
	}
	return out
}

// withContentPrewarmSAContext builds the context the F2 content pass
// resolves under. It is a clone of withPhase1SAContext (SA identity,
// canonical system:serviceaccount: username, the SA-transport seam:
// WithUserConfig / WithInternalEndpoint / WithInternalRESTConfig) plus
// the content-pass markers:
//
//   - cache.WithApistagePrewarm — so apistageContentServe populates the
//     identity-free content L1 and skips the per-user gate (there is no
//     requester; the resolved dict is discarded, the warmed content
//     entry is the whole point).
//   - cache.WithPrewarmIterSerial — so iterParallelism returns 1 (OOM
//     mitigation 2 / Fork B's serial side): the content pass materializes
//     the 49K-row JSON and is the genuine OOM risk, so its inner-call
//     fan-out runs serially. Behind the 503 readiness gate there is no
//     latency budget to protect.
//
// The `dependsOn.iterator` runs FULLY for every resolve since Ship
// 0.30.127 deleted phase1IteratorCap — the content pass warms the WHOLE
// data set; the discovery walk relies on the resolver's default bounded
// errgroup as its storm guard (Fork B — see withPhase1SAContext).
func withContentPrewarmSAContext(ctx context.Context, saEP endpoints.Endpoint, saRC *rest.Config) context.Context {
	opts := []xcontext.WithContextFunc{
		xcontext.WithUserConfig(saEP),
		xcontext.WithLogger(slog.Default()),
	}
	if u, ok := phase1SAUsername(saEP.Token); ok {
		opts = append(opts, xcontext.WithUserInfo(jwtutil.UserInfo{Username: u}))
	}
	rctx := xcontext.BuildContext(ctx, opts...)
	rctx = cache.WithInternalEndpoint(rctx, &saEP)
	rctx = cache.WithInternalRESTConfig(rctx, saRC)
	rctx = cache.WithApistagePrewarm(rctx)   // populate content L1, skip the per-user gate
	rctx = cache.WithPrewarmIterSerial(rctx) // OOM mitigation 2 / Fork B serial — serial inner-call fan-out
	rctx = cache.WithPrewarmPath(rctx)       // #214: content prewarm reaches resourcesrefs.Resolve via nested_call; mark it so any denial here is Debug+counted, not WARN
	// #130 F2 — attach the shared watcher so the content pass's inner LIST calls
	// (dispatchViaInternalRESTConfig, resolve.go:849) serve a servable GVR's LIST
	// from the synced informer indexer instead of a live ~23s/60K paged apiserver
	// LIST. BYTE-IDENTICAL to the discovery walk's withPhase1SAContext
	// (phase1_walk.go:1029): without it the internal-dispatch informer-serve branch
	// (internal_dispatch.go:380, `ServeWatcherFromContext(ctx); haveRW`) is never
	// entered, so the content-prewarm benchapps LIST always took the live paged
	// LIST (the 3× residual traced in boot-1.7.5-t0.log). ctx is rebuilt from
	// scratch above (xcontext.BuildContext), so the watcher cannot be inherited
	// from the caller — it MUST be attached here. PREWARM-SCOPED: only this SA
	// content context carries it; per-user /call never does, so the customer
	// dispatch path is byte-identical. nil-safe (cache.Global() may be nil under
	// CACHE_ENABLED=false → WithServeWatcher returns ctx unchanged → the live LIST
	// runs as today).
	rctx = cache.WithServeWatcher(rctx, cache.Global())
	// Boot-readiness external-fetch wall-clock bound (external_seed_bound.go /
	// resolve.go:1106) — stamp the SAME boot-prewarm-walk scope the discovery
	// walk carries (withPhase1SAContext, phase1_walk.go:1084). The content pass
	// resolves the obs-* apiRef data sources (external ClickHouse widgets)
	// SERIALLY BEFORE MarkPhase1Done, so without a scope marker the
	// external-fetch bound would no-op on this vector and it could overrun the
	// 480s readiness budget alone. Reusing the walk scope (rather than a new
	// constant) is behavior-neutral for the content pass: the ONLY behavioral
	// consumer of ScopeBootPrewarmWalk is apiref.shouldServeRAFullList
	// (widgets/apiref/resolve.go:89), which reads the scope ONLY on a PAGINATED
	// resolve (perPage>0 && page>0). The content pass resolves at PerPage:-1/
	// Page:-1 (prewarmOneRESTAction, :394), and that -1/-1 pagination propagates
	// VERBATIM down the nested-widget path it CAN reach shouldServeRAFullList
	// through (restactions.Resolve → maybeResolveInProcess resolve_inprocess.go:174
	// → ResolveNestedCall nested_call.go:251 → widgets.Resolve widgets/resolve.go:253
	// → apiref.Resolve), so every resolve arrives as shouldServeRAFullList(ctx,-1,-1)
	// → IsPaginatedResolve(-1,-1)==false → short-circuits at the FIRST conjunct
	// BEFORE the scope is ever read. The walk-scope stamp therefore cannot alter
	// any content-pass behavior other than engaging the external-fetch bound it
	// is added for. (One benign non-behavioral side effect: the content pass now
	// records apiserver-fallthrough metrics under the boot-prewarm-walk label —
	// RecordApiserverFallthrough is "NO BEHAVIOUR CHANGE", a metrics-attribution
	// shift onto a label the discovery walk already emits.) Structural (an
	// existing scope constant, no host/name literal — feedback_no_special_cases).
	// nil-safe / inert under cache-off (WithFallthroughScope returns rctx
	// unchanged when Disabled()).
	rctx = cache.WithFallthroughScope(rctx, cache.ScopeBootPrewarmWalk)
	return rctx
}

// runContentPrewarmPass is Step 7.5b: the serial SA content-population
// resolve over the harvested data-source RESTAction set. Called by
// phase1WarmupWith between Step 7 (WaitAllInformersSynced) and Step 8
// (MarkPhase1Done) when PREWARM_CONTENT_ENABLED is set.
//
// It resolves each harvested RESTAction ONE AT A TIME (OOM mitigation 1
// — sequential, no errgroup): behind the 503 gate there is no latency
// budget, so it trades wall-clock for peak RSS. A single resolve failure
// is logged and the pass continues — a broken data source must not block
// warming the rest, and a missed entry is simply lazy-warmed on first
// request.
func runContentPrewarmPass(ctx context.Context, h *contentPrewarmHarvester,
	saEP endpoints.Endpoint, saRC *rest.Config, authnNS string) {

	log := slog.Default()
	// #1233 — the pass writes the cache: run it on a complete RBAC snapshot, or
	// its writes would be refused and its cells left cold.
	if err := cache.WaitRBACSnapshotComplete(ctx); err != nil {
		log.WarnContext(ctx, "content.prewarm.skipped",
			slog.String("subsystem", "cache"),
			slog.String("reason", "the RBAC snapshot did not complete before the pass's deadline"),
			redact.UpstreamErr(err),
		)
		return
	}
	refs := h.snapshot()
	if len(refs) == 0 {
		log.Info("content.prewarm.skipped",
			slog.String("subsystem", "cache"),
			slog.String("reason", "no apiRef data-source RESTActions harvested from the navigation walk"),
		)
		return
	}

	start := time.Now()
	maxBytes := prewarmContentMaxBytes()
	rctx := withContentPrewarmSAContext(ctx, saEP, saRC)

	// warmed counts data sources whose content entries were populated
	// (oversize ones are still warm — see the oversize branch). oversize
	// counts how many of those tripped the observability WARN. failed
	// counts resolve failures (those alone leave a content entry cold).
	// skipped (#1477) counts data sources not resolved because they need
	// request extras this resolve does not carry.
	var warmed, oversize, failed, skipped int
	log.Info("content.prewarm.started",
		slog.String("subsystem", "cache"),
		slog.Int("data_sources", len(refs)),
		slog.Int("max_bytes", maxBytes),
	)

	// #1815 S1 — every RESTAction is read once, here: the literal-stage warm
	// below and the full resolves after it share the read.
	fetched := make([]fetchedRESTAction, 0, len(refs))
	for _, ref := range refs {
		cr, err := fetchPrewarmRESTAction(rctx, ref)
		fetched = append(fetched, fetchedRESTAction{ref: ref, cr: cr, err: err})
	}

	// #1815 S1 — the literal stages of EVERY harvested RESTAction first
	// (phase1_literal_stage_warm.go): a stage whose call needs no request input
	// and no other stage's output is warmed even when its RESTAction's full
	// resolve below is skipped (request extras), fails, or is cut by the
	// budget. Each distinct call once; the warm never sends a stage's call to
	// the apiserver. The full resolves then hit those cells. Its second round
	// (the calls whose type had not synced) runs after the full resolves.
	literal := warmLiteralStages(ctx, rctx, fetched)

	for _, f := range fetched {
		ref := f.ref
		if ctx.Err() != nil {
			// Phase-1 budget exhausted — stop the pass; whatever is left
			// is lazy-warmed on first request.
			log.WarnContext(ctx, "content.prewarm.ctx_cancelled",
				slog.String("subsystem", "cache"),
				slog.Int("warmed", warmed),
				slog.Int("remaining", len(refs)-warmed-failed-skipped),
			)
			break
		}
		var envelopeBytes int
		err := f.err
		if err == nil {
			envelopeBytes, err = prewarmFetchedRESTAction(rctx, ref, f.cr, authnNS)
		}
		if errors.Is(err, errContentPrewarmNeedsRequestExtras) {
			skipped++
			continue
		}
		if err != nil {
			failed++
			log.WarnContext(ctx, "content.prewarm.resolve_failed",
				slog.String("subsystem", "cache"),
				slog.String("restaction", ref.Namespace+"/"+ref.Name),
				redact.UpstreamErr(err),
				slog.String("effect", "content entry stays cold — lazy-warmed on first request"),
			)
			continue
		}
		if envelopeBytes > maxBytes {
			// OVERSIZE-DATA-SOURCE OBSERVABILITY SIGNAL — NOT an OOM
			// mitigation, NOT a circuit-breaker. By the time the resolved
			// envelope's size is known, F1's apistageContentServe has
			// ALREADY populated every per-K8s-call content entry during
			// the resolve. There is nothing to skip — and skipping the Put
			// would be a correctness regression (a cold miss that defeats
			// F2). This branch only WARNs so an operator can tune
			// PREWARM_CONTENT_MAX_BYTES against the real data-source
			// sizes. The entry IS warm; the pass continues normally.
			oversize++
			log.WarnContext(ctx, "content.prewarm.envelope_oversize",
				slog.String("subsystem", "cache"),
				slog.String("restaction", ref.Namespace+"/"+ref.Name),
				slog.Int("envelope_bytes", envelopeBytes),
				slog.Int("max_bytes", maxBytes),
				slog.String("note", "oversize data source — review PREWARM_CONTENT_MAX_BYTES; "+
					"the content entry IS warm (not skipped)"),
			)
			// NOTE — no `continue`: the entry is warm, count it as warmed.
		}
		warmed++
	}

	// #1815 S-A — the literal warm's second round: wait for the types the
	// first round registered and found unsynced, together, bounded like one
	// Step 7 sync pass (never the phase-1 budget), and warm once more each
	// dropped call whose type synced, so a literal call of a type nothing else
	// registered is resident before Ready.
	retryNotSyncedLiteralCalls(ctx, rctx, literal)
	logLiteralStages(ctx, literal)

	log.Info("content.prewarm.completed",
		slog.String("subsystem", "cache"),
		slog.Int("data_sources", len(refs)),
		slog.Int("warmed", warmed),
		slog.Int("oversize_warned", oversize),
		slog.Int("failed", failed),
		slog.Int("skipped_needs_request_extras", skipped),
		slog.Int64("elapsed_ms", time.Since(start).Milliseconds()),
	)
}

// errContentPrewarmNeedsRequestExtras is prewarmOneRESTAction's skip (#1477):
// the RESTAction needs request extras this resolve does not carry.
var errContentPrewarmNeedsRequestExtras = errors.New("content prewarm: the RESTAction needs request extras this resolve does not carry")

// prewarmOneRESTAction resolves ONE data-source RESTAction under the
// content-prewarm SA context. The resolve's side effect — F1's
// apistageContentServe populating the identity-free content L1 for each
// inner K8s call — is the whole point; the resolved envelope size is
// returned only so the caller can emit the oversize-data-source WARN.
//
// rctx already carries withContentPrewarmSAContext (SA identity, SA
// transport, WithApistagePrewarm, WithPrewarmIterSerial).
//
// PerPage:-1 is DELIBERATE here — and, unlike the discovery walk, NOT a
// bug. The content cache keys K8s calls (gvr,ns,name); the warmed
// ENTRIES are slice-invariant. PerPage only narrows the K8s-call SET
// when a stage iterator is gated on dict["slice"], which NO current
// data-source RESTAction does (compositions-panels iterates namespaces;
// compositions-list has no slice). Resolving at -1 warms the COMPLETE
// first-paint-reachable content set; a bounded PerPage here would warm
// fewer entries and re-introduce cold misses. (The discovery walk is the
// opposite case — it must honour the declared per-widget slice; see
// phase1_walk.go.)
//
// #1477 — a RESTAction this no-extras resolve cannot render (its templated
// endpointRef reads a request extra) is not resolved: the return is
// errContentPrewarmNeedsRequestExtras, which the pass counts as skipped, not
// failed.
func prewarmOneRESTAction(rctx context.Context, ref templatesv1.ObjectReference, authnNS string) (int, error) {
	cr, err := fetchPrewarmRESTAction(rctx, ref)
	if err != nil {
		return 0, err
	}
	return prewarmFetchedRESTAction(rctx, ref, cr, authnNS)
}

// fetchedRESTAction is one harvested RESTAction as the content pass read it:
// cr when the read succeeded, else err.
type fetchedRESTAction struct {
	ref templatesv1.ObjectReference
	cr  *templatesv1.RESTAction
	err error
}

// fetchPrewarmRESTAction reads ref's RESTAction for the content pass.
func fetchPrewarmRESTAction(rctx context.Context, ref templatesv1.ObjectReference) (*templatesv1.RESTAction, error) {
	got := backgroundRESTActionGetFn(rctx, ref)
	if got.Err != nil {
		// #630 — keep the apiserver status typed; the text is unchanged.
		return nil, fmt.Errorf("fetch RESTAction %s/%s: %w", ref.Namespace, ref.Name, statusErrFromResult(got))
	}
	if got.Unstructured == nil {
		return nil, fmt.Errorf("fetch RESTAction %s/%s: nil object", ref.Namespace, ref.Name)
	}

	scheme := runtime.NewScheme()
	if err := apis.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("add apis to scheme: %w", err)
	}
	var cr templatesv1.RESTAction
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(
		got.Unstructured.Object, &cr); err != nil {
		return nil, fmt.Errorf("unstructured -> RESTAction %s/%s: %w", ref.Namespace, ref.Name, err)
	}
	return &cr, nil
}

// prewarmFetchedRESTAction is prewarmOneRESTAction after the read: the #1477
// skip, then the resolve.
func prewarmFetchedRESTAction(rctx context.Context, ref templatesv1.ObjectReference, cr *templatesv1.RESTAction, authnNS string) (int, error) {
	// #1477 — the #113 rule: this resolve carries NO extras (the harvest keeps
	// the RESTAction ref, not the widgets' inline extras, and the resolve below
	// passes none), so a templated endpointRef that reads a request extra
	// renders a Secret no customer's request selects: the stage misses its
	// endpoint and warms nothing a customer's resolve could hit. Not resolved.
	if restactionNeedsRequestExtras(cr, nil) {
		logBackgroundResolveSkip(bgSkipSiteContentPrewarm, "restaction", ref.Namespace+"/"+ref.Name)
		return 0, errContentPrewarmNeedsRequestExtras
	}

	// #250 — resolve under the BARE rctx: do NOT thread a restactions-class
	// WithL1KeyContext here. The content prewarm resolves purely to WARM the
	// per-K8s-call content L1: apistageContentServe (apistage.go) Puts each
	// call's cell under its
	// OWN identity-free contentKey AND record that cell's dep edge under the
	// SAME contentKey — so every entry this pass warms is invalidatable via
	// its own edge, independent of any ambient key. prewarmOneRESTAction
	// itself Puts NO restactions entry (the dispatcher/seed paths Put the
	// per-identity restactions serve cell, carrying their own edges). So the
	// former WithL1KeyContext(restactions,GVRNN) only anchored the resolver's
	// top-level dep edges (resolve.go:483/:1610) under a key that is NEVER
	// Put — a phantom invalidation target (dirty-marking a non-existent
	// entry: pure dep-index bloat + a no-op dirty-mark on every backing
	// change, sole-coverage = NO / double-covered). Dropping the install is a
	// no-behaviour-change cleanup: recordGetDep (objects/get.go:320-322) and
	// resolve.go:483/:1610 all guard `l1Key != ""` → a clean no-op under the
	// keyless ctx; the content cells keep their contentKey edges unchanged.
	//
	// #375 — the dep-gen SINK is separable from the #250 phantom KEY: install the sink
	// STANDALONE (WithDepGenSink, NOT WithL1KeyContext) so this resolve's gen-guarded
	// content Puts carry a real resolve-entry startSeq rather than a nil sink (which would
	// fail-fresh remark every warmed cell + bump unguarded_put_total on each boot /
	// keepwarm cycle). No L1 key is set, so no phantom restactions edge is recorded.
	rctx = cache.WithDepGenSink(rctx)
	res, err := restactionsResolveFn(rctx, restactions.ResolveOptions{
		In: cr,
		// Ship 0.30.230 fix-at-root: SArc threaded from ctx — the
		// content prewarm runs under withContentPrewarmSAContext which
		// installs the SA rc via cache.WithInternalRESTConfig upstream.
		SArc:    rcFromCtx(rctx),
		AuthnNS: authnNS,
		PerPage: -1,
		Page:    -1,
	})
	if err != nil {
		return 0, fmt.Errorf("resolve RESTAction %s/%s: %w", ref.Namespace, ref.Name, err)
	}
	// Size of the resolved envelope's status — the oversize-WARN signal.
	if res != nil && res.Status != nil {
		return len(res.Status.Raw), nil
	}
	return 0, nil
}
