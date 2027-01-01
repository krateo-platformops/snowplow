package dispatchers

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"k8s.io/client-go/rest"
)

func Widgets() http.Handler {
	// Part 1 (#268/#269): same shape as RESTAction() — the SA-credential ATTACH is
	// REMOVED (see ServeHTTP). Only the SA *rest.Config is captured once and passed
	// as ResolveOptions.RC (clientconfig-Secret read + CRD-status validation), never
	// put on the per-user ctx.
	saRC := snowplowSARC()
	return &widgetsHandler{
		authnNS: env.String("AUTHN_NAMESPACE", ""),
		verbose: env.True("DEBUG"),
		saRC:    saRC,
	}
}

type widgetsHandler struct {
	authnNS string
	verbose bool
	// saRC: see restActionHandler.saRC. Part 1 (#268/#269) removed the SA-credential
	// attach; saRC is passed ONLY as ResolveOptions.RC (clientconfig-Secret read +
	// CRD-status validation), never attached to the per-user request ctx. nil
	// out-of-cluster.
	saRC *rest.Config
}

var _ http.Handler = (*widgetsHandler)(nil)

func (r *widgetsHandler) ServeHTTP(wri http.ResponseWriter, req *http.Request) {
	// #443 (j) ingest — FIRST, before observeLiveCaller and the L1 key mint.
	req = reseedInertFromHeaders(req)
	req = reseedBackgroundFromHeaders(req)                        // #903
	req = reseedNoCallerFromHeaders(req)                          // #1870
	req = req.WithContext(api.WithCustomerResolve(req.Context())) // snowplow.restaction.source=customer (stage_trace.go)
	// #871 — measurement only: the dispatch's work class (customer, or a
	// demand revalidation's fill_bg, or a background caller's class across a
	// self-loopback) as a pprof label on req's context and goroutine.
	req, endWork := beginServeWorkClass(req)
	defer endWork()
	start := time.Now()
	// #1265 P0 — one serve outcome per top-level customer call (counter +
	// header). First, so the inline-object 400 below counts as refused.
	serve, serveEnd := beginCustomerServe(wri, req, serveHandlerWidgets)
	defer serveEnd()
	wri = serve.observeStatus(wri) // #1759: wri itself unless a read-set observer is registered

	// #443 part 2 — an inline object is a RESTAction only. BodyExtrasDecode
	// already refuses one addressed at the widgets group; this is the
	// handler-side backstop, so a widget can never be resolved from a body.
	if _, inline := util.InlineObject(req.Context()); inline {
		response.BadRequest(wri, fmt.Errorf("an inline object is accepted only for RESTActions (resource=restactions)"))
		return
	}

	// Ship 0.30.171-debug — per-/call structured timing log; see
	// restactions.go for the rationale. Emits dispatcher.call.complete
	// into the existing stdout->otel-daemonset->ClickHouse pipeline.
	pcs, pcEmit := beginPerCall(req, "widgets")
	defer pcEmit()

	// #547 — a demand revalidation re-enters this handler on a detached copy of
	// a request that was already served (demand_revalidate.go): no customer is
	// waiting on it and its caller was already observed.
	// #710 PR-2b — likewise a withdrawn stale serve's re-run (see restactions.go).
	demand := isDemandRevalidation(req) || isStaleRerun(req)
	if demand {
		pcs.l1Hit = "revalidate"
		if isStaleRerun(req) {
			pcs.l1Hit = "stale_rerun"
		}
	} else {
		// Ship 1 — customer-priority signal (see restactions.go). Marks this
		// /call as in-flight so the prewarm engine yields its background
		// re-seed work for the dispatch's duration.
		defer markCustomerInFlight()()
		// #262 S2 — see restactions.go.
		observeLiveCaller(req)
	}

	extras, err := util.ParseExtras(req)
	if err != nil {
		response.BadRequest(wri, err)
		return
	}

	// #375 — the dep-generation epoch is taken at handler ENTRY, BEFORE the dispatched
	// CR is read: an edit of that CR anywhere in [fetch, Put] must remark the Put (its
	// self-dep is pre-declared at the WithL1KeyContextFromEpoch site below; the apiRef
	// RA and resourcesRefs are read later under the sink and recorded at read).
	depEpoch := cache.DepGenEpochNow()
	got := fetchObjectFn(req)
	if got.Err != nil {
		if answerClientGone(req.Context(), req, wri, serve) { // #1705: a read cut by the client's leaving
			return
		}
		response.Encode(wri, got.Err)
		return
	}
	pcs.gvr = got.GVR.String()
	serve.readTarget(got.GVR, got.Unstructured.GetNamespace(), got.Unstructured.GetName()) // #1759

	log := xcontext.Logger(req.Context()).
		With(
			slog.Group("widget",
				slog.String("name", widgets.GetName(got.Unstructured.Object)),
				slog.String("namespace", widgets.GetNamespace(got.Unstructured.Object)),
				slog.String("apiVersion", widgets.GetAPIVersion(got.Unstructured.Object)),
				slog.String("kind", widgets.GetKind(got.Unstructured.Object)),
			),
		)

	// Revision 2 binding (0.30.4): cache=on mode gates every widget
	// dispatch by EvaluateRBAC. Cache=off skips the gate — fetchObject
	// already ran per-user against apiserver.
	if !cache.Disabled() {
		if !checkDispatchRBACFn(req.Context(), got.GVR, got.Unstructured) {
			log.WarnContext(req.Context(), "widget dispatch denied by EvaluateRBAC",
				slog.String("gvr", got.GVR.String()),
				redact.SnowplowForbiddenAttr(), // #1708
			)
			response.Encode(wri, response.New(http.StatusForbidden,
				fmt.Errorf("forbidden: cannot get %s in namespace %q",
					got.GVR.Resource, got.Unstructured.GetNamespace())))
			return
		}
	}

	// R (composition-resources loopback guard) — HTTP-edge cycle-stop (twin of
	// the restactions.go block; see there for the full rationale). PLACEMENT
	// (C3): strictly AFTER fetchObject + checkDispatchRBAC above and BEFORE any
	// L1 lookup below. TRUSTED self-loopback only (isTrustedSelfLoopback); an
	// untrusted caller's headers are ignored → no stop → normal resolve (C2). The
	// widget arm exists because a top-level widget whose nested resolve fans back
	// to ITSELF over HTTP hits the same self-recursion as a RESTAction (the seam
	// has a widget resolve arm, nested_call.go).
	if !cache.Disabled() {
		// Seed ONLY the inbound header ancestors (see restactions.go for the full
		// rationale — do NOT add THIS node before the check; a self-reference is
		// detected because a prior hop already put it in the emitted header set).
		guardCtx := reseedNestedGuardsFromHeaders(req.Context(), req)
		if stop, raw := httpEdgeGuardStop(guardCtx, log,
			got.GVR.Resource, got.Unstructured.GetNamespace(), got.Unstructured.GetName()); stop {
			if raw {
				encoded, encErr := encodeResolvedJSON(got.Unstructured.Object)
				if encErr != nil {
					response.InternalError(wri, encErr)
					return
				}
				writeResolvedJSON(wri, encoded)
				return
			}
			response.Encode(wri, credhttp.FailureStatus(http.StatusLoopDetected,
				fmt.Errorf("nested resolve depth limit exceeded (%d) for %s/%s/%s over HTTP self-loopback",
					cache.NestedCallMaxDepth(), got.GVR.Resource,
					got.Unstructured.GetNamespace(), got.Unstructured.GetName())))
			return
		}
	}

	perPage, page := paginationInfo(log, req)
	// #1334 — in the key and in the resolve only when the result can depend on them.
	used := widgetPagination(req.Context(), got.GVR, got.Unstructured.Object, prewarmPagination{PerPage: perPage, Page: page})
	perPage, page = used.PerPage, used.Page

	// inline-extras design P §1/§4.3 — the cache-key union. The widget CR is
	// already in hand (got.Unstructured, fetched above), so read BOTH
	// author-declared inline maps off it and fold their UNION with the
	// per-request extras (request wins). keyExtras is the body-dependency
	// fingerprint passed IN PLACE OF the bare request extras to every widget
	// key site below (content + per-cohort) and the two diagnostic emits, so
	// the widget keys vary across either inline map — without which two widgets
	// sharing the (gvr/ns/name/pagination/request-extras) tuple but differing
	// in apiRef.extras OR resourcesRefsTemplateExtras would collide on one
	// identity-free cell and serve each other's body (the make-or-break crux).
	// The apiRef sub-cell (RAFullList) is keyed separately by the apiRef-
	// effective map threaded through apiref.Resolve (resolveApiRef §4.1) — the
	// rrt-inline map deliberately does NOT enter that sub-cell. Absent both
	// blocks ⇒ both accessors return {} ⇒ keyExtras == request extras ⇒
	// byte-identical keys (backward-compat). The accessors return deep copies,
	// so keyExtras never aliases the shared CR.
	keyExtras := effectiveKeyExtras(req.Context(), got.Unstructured.Object, extras)

	// Ship G (0.30.16x) — identity-free widget content L1 lookup runs
	// FIRST. Same gating semantics as the per-user lookup below
	// (strictly after EvaluateRBAC at :62-72). The content key is
	// (gvr, ns, name, perPage, page, extras) — Username/Groups
	// OMITTED — so admin and cyberjoker hit the SAME cell. The
	// cached body carries SA-evaluated `allowed=true` flags
	// (the F2 walker resolved under the snowplow SA); gateWidgetEnvelope
	// OVERWRITES every status.resourcesRefs.items[].allowed per-request
	// via rbac.UserCan under THIS request's identity, so the body that
	// leaves the pod is per-user-narrowed. The body in the cache is
	// the SHELL — never served verbatim.
	//
	// On MISS we fall through to the existing per-user widget L1 lookup
	// below — the expected path when F2 has not warmed this
	// (gvr, ns, name, perPage, page) tuple.
	//
	// Ship (task #69) — RBAC-sensitivity routing guard. The identity-free
	// widgetContent layer's serve-gate (gateWidgetEnvelope) only narrows
	// status.resourcesRefs.items[].allowed per requester; it NEVER narrows
	// status.widgetData. An apiRef-driven render-template widget
	// (piechart/table over an aggregating apiRef RA) renders from
	// status.widgetData, so serving it from the shared identity-free cell
	// would leak the SA-maximal aggregate cross-user. isRBACSensitiveApiRefWidget
	// runs PRE-RESOLVE on the fetched widget CR (got.Unstructured carries
	// spec.apiRef / spec.widgetDataTemplate / spec.resourcesRefsTemplate —
	// no extra apiserver round-trip). When it classifies the widget, the
	// ENTIRE identity-free lookup block is skipped and control falls
	// straight through to the per-cohort `widgets` L1 lookup below
	// (dispatchCacheLookupKey), which is RBAC-narrowed at resolve under
	// each cohort's own identity → no shared cell, no leak.
	//
	// #547 — a demand revalidation resolves; it never reads a cell.
	if !demand && !isRBACSensitiveApiRefWidget(got.Unstructured.Object) {
		contentKey, contentHandle, _ := dispatchWidgetContentKey(req.Context(),
			got.GVR.Group, got.GVR.Version, got.GVR.Resource,
			got.Unstructured.GetNamespace(), got.Unstructured.GetName(),
			perPage, page, keyExtras)
		if contentHandle != nil {
			if entry, hit := contentHandle.GetReportingMiss(contentKey); hit.Miss == cache.LookupHit {
				gated, served, fillServedView := gateNotingServedView(req.Context(), entry, func() ([]byte, bool) {
					return gateWidgetEnvelope(req.Context(), entry.RawJSON)
				})
				if served {
					cache.RecordApiserverFallthrough(req.Context(),
						cache.ReasonWidgetContentHit, got.GVR.String())
					emitResolvedCacheLookup(log, "widgetContent", got.GVR.String(),
						contentKey, true, entry.SeededAtBoot, len(gated))
					pcs.l1Hit = "content-hit"
					setRefreshKeyHeader(wri, contentKey, "widgetContent")
					// #1324 — the GATED bytes this requester is served, not the shared shell.
					// #1430 — and that digest is what this identity's next arm compares.
					stampRefreshDigest(wri, func() string {
						d := cache.AnswerDigest(gated, entry.StageOutcomes)
						fillServedView(d)
						return d
					})
					// #1319 — the outcomes the walker's resolve stored with the shell.
					setWidgetStageOutcomesHeader(wri, entry.StageOutcomes)
					// #1062 — an armed hit on a dirty shared shell is an l1 stale
					// serve, timed until its replacing frame is written.
					cache.NoteStaleHit(req.Context(), contentKey, entry, hit, staleSubjectOf)
					serve.servedCell(contentKey, entry, hit)
					writeResolvedJSON(wri, gated)
					serve.servedObjects(nil, contentKey) // #1735: nil observer in production
					// #547 (owner ruling) — a KNOWN-STALE shared shell is SERVED
					// instantly (counted in the Get funnel) and revalidated in the
					// background by the refresher under its identity-free (SA)
					// identity — never under this requester, never read through.
					cache.RevalidateKnownStaleInBackground(contentKey)
					log.Info("Widget successfully resolved",
						slog.String("duration", util.ETA(start)),
						slog.String("l1", "content-hit"),
					)
					return
				}
				// served==false — fail-closed (no identity / malformed
				// stored envelope). Fall through to the existing per-user
				// L1 lookup, which symmetrically nil-checks UserInfo at
				// dispatchCacheLookupKey.
			}
			// Content-layer MISS — fall through to the per-user L1 lookup
			// below. Record the diagnostic counter.
			cache.RecordApiserverFallthrough(req.Context(),
				cache.ReasonWidgetContentMissPerUserFallback, got.GVR.String())
		}
	}

	// Tag 0.30.7: L1 resolved-output cache lookup. Same gating
	// semantics as restactions.go — strictly after EvaluateRBAC.
	// 0.30.8: cacheInputs is returned so we can stash it on the L1
	// entry for the refresher to drive a re-resolve on UPDATE.
	cacheKey, cacheHandle, cacheInputs := dispatchCacheLookupKey(req.Context(), "widgets",
		got.GVR.Group, got.GVR.Version, got.GVR.Resource,
		got.Unstructured.GetNamespace(), got.Unstructured.GetName(),
		perPage, page, keyExtras)
	if cacheInputs != nil {
		// #1793: the refresher resolves with the request part only (see
		// ResolvedKeyInputs.RequestExtras); inline values and identity are not
		// request extras.
		cacheInputs.RequestExtras = widgets.FilterDeclaredKeyExtras(got.Unstructured.Object, extras)
	}
	// Ship 0.30.188 — diagnostic slog: emit the dispatcher-side cache
	// key + its components so it can be diff'd against the PIP seed Put
	// log line at phase1_pip_seed.go and the per-user-fallback Put line
	// below. Pure-additive instrumentation per architect's TRACED diff.
	emitDispatchCacheKeyDiag(log, "dispatcher_get", req.Context(),
		cacheKey, cacheInputs, "widgets",
		got.GVR.Group, got.GVR.Version, got.GVR.Resource,
		got.Unstructured.GetNamespace(), got.Unstructured.GetName(),
		perPage, page, keyExtras)
	// #95 SECURITY (A4 serve side): a re-derived BindingUID of "" collapses the
	// key to the shared empty-identity row — treat it as a CACHE MISS and fall
	// through to a direct resolve under THIS request's identity; NEVER serve the
	// shared "" cell to a different ""-deriving identity (cross-identity read of
	// a cell resolved under someone else's narrowing). Sibling of FIX-C's
	// populate-side skip; uniform predicate (serveFromCacheEligible, helpers.go).
	lookupMiss := cache.LookupResult{Miss: cache.LookupAbsent}
	// #1646 — a build of THIS key already in flight (the first-login lane, a
	// seed, another request) is waited for, then the lookup below finds its
	// cell, or takes the older answer that the build handed over; see build_flight.go.
	joinable := joinableRequest(req, demand, cacheHandle, cacheInputs, cacheKey)
	olderCtx := api.WithOlderResponses(req.Context(), req.Header)
	joined := awaitInFlightBuild(olderCtx, joinable, cacheKey)
	defer joined.endPromoted() // a claim this call took over ends with the call, hit or not
	if !demand && cacheHandle != nil && serveFromCacheEligible(cacheInputs) {
		var entry *cache.ResolvedEntry
		if entry, lookupMiss = l1Get(req.Context(), cacheHandle, cacheKey); lookupMiss.Miss == cache.LookupHit {
			emitResolvedCacheLookup(log, "widgets", got.GVR.String(), cacheKey, true, entry.SeededAtBoot, len(entry.RawJSON))
			// #444 — the requester joins the cell's representative pool (the
			// refresher's replacement if the recorded representative drifts).
			entry.NoteHitter(cacheInputs.RepresentativeUsername, cacheInputs.RepresentativeGroups)
			pcs.l1Hit = "hit"
			// External-widget bounded-TTL cache (Option A, 2026-07-10) — C2
			// arming kill on the HIT branch. The entry may have been Put under
			// the external-TTL path (no dep edges, never publishes); a HIT does
			// NO resolve, so there is no context ExternalTouchedSink to read —
			// the PERSISTED entry.ExternalTTL marker is the only available
			// signal. Suppress the refresh-key header for such an entry so the
			// browser never arms a /refreshes subscription for a key that can
			// never fire. entry.ExternalTTL is false for every normal entry →
			// byte-identical header behavior when the feature is off (C4).
			setRefreshKeyHeaderUnlessExternal(wri, cacheKey, "widgets", entry.ExternalTTL)
			stampRefreshDigest(wri, entry.ContentDigest)                                       // #1324: the cell is served verbatim
			setWidgetStageOutcomesHeader(wri, entry.StageOutcomes)                             // #1319: the outcomes stored with the cell
			staleHitWritePoint(req.Context(), cacheKey, entry, lookupMiss, !entry.ExternalTTL) // #710 PR-2b; #1062 armed unless external-TTL
			noteStaleWrite(cacheKey, entry.StaleDerived, !entry.ExternalTTL)
			serve.servedCell(cacheKey, entry, lookupMiss)
			writeResolvedJSON(wri, entry.RawJSON)
			serve.servedObjects(nil, cacheKey) // #1735: nil observer in production
			// #547 — served (zero cold navigation); if the cell is KNOWN-STALE,
			// revalidate it on demand under this requester, detached.
			revalidateKnownStale(r, req, cacheKey)
			log.Info("Widget successfully resolved",
				slog.String("duration", util.ETA(start)),
				slog.String("l1", "hit"),
			)
			return
		}
		emitResolvedCacheLookup(log, "widgets", got.GVR.String(), cacheKey, false, false, 0)
		pcs.l1Hit = "miss"
	}
	serve.servedLive(coldCauseOfLookup(req.Context(), cacheHandle, cacheInputs, lookupMiss))
	serve.noteLedgerDecline(lookupMiss) // #1725
	if a := joined.older; a != nil && api.TakeOlder(olderCtx, a.sent, a.from) {
		api.StampAge(olderCtx, wri.Header(), 0)
		setWidgetStageOutcomesHeader(wri, a.stageOutcomes)
		serve.quietInputHandedOver(a)
		log.Info("Widget successfully resolved",
			slog.String("duration", util.ETA(start)),
			slog.String("l1", "joined"),
		)
		writeResolvedJSON(wri, a.body)
		return
	}
	// #1646 — this request builds the cell: later requests for the same key
	// wait for it. The flight ends where this request knows whether the cell
	// was stored: on a resolve error, or when the Put-gate chain below has
	// decided (accepted, declined or refused). The defer is the safety net for
	// every other exit.
	endBuild, build := leadBuild(joinable, joined, cacheKey)
	defer endBuild()

	// #189 — capture the widget key's generation BEFORE the resolve below, so the
	// tail PutIfGen (main per-user-fallback branch) refuses rather than
	// resurrecting a pre-delete body if the widget CR is DELETE-evicted during the
	// resolve. A cold miss is gen 0 → the fill still inserts. (The external-TTL
	// Put branch stays a plain Put — it is exempt: its dep-Record is declined, so a
	// widget DELETE never evicts that cell.) #429: cache-off yields a nil
	// cacheHandle INTERFACE (CaptureGen's nil-receiver safety does not cover
	// that), and the tail never Puts then — skip the capture.
	var cacheGen0 uint64
	if cacheHandle != nil {
		cacheGen0 = cacheHandle.CaptureGen(cacheKey)
	}

	ctx := xcontext.BuildContext(withFlightNotice(olderCtx, build, externalCacheTTLFromAnnotations(got.Unstructured) > 0))
	ctx = withShareOfPerson(ctx, req, demand) // #1646: while the first-login lane works on this person
	// Part 1 (#268/#269) — the SA-credential ATTACH is REMOVED (symmetric with
	// restactions.go). It put the SA endpoint + *rest.Config on THIS per-user ctx,
	// which #269 rode via objects.getFromAPIServer → cache.ClientConfigFor to fetch a
	// widget apiRef target the caller may not read, under the SA. With the attach
	// gone, ClientConfigFor returns the per-user config → the apiRef target is dialed
	// as the user (authoritative 403). saRC is still passed as ResolveOptions.RC
	// below (clientconfig-Secret read + CRD-status validation), never on the ctx.
	// 0.30.94 Edge type 3: attach the L1 key being populated so the
	// underlying restactions resolver (called transitively via apiRef)
	// records dep edges against each inner K8s call. Widget L1 key
	// flows through into the inner resolver — Edge type 3 correctly
	// records against the widget L1 key because the widget cache entry
	// depends on every K8s object its underlying RestActions touch.
	var staleSink *cache.StaleServeSink
	if cacheKey != "" {
		ctx = cache.WithL1KeyContextFromEpoch(ctx, cacheKey, depEpoch, cache.DepKey{
			GVR: got.GVR, Namespace: got.Unstructured.GetNamespace(), Name: got.Unstructured.GetName()})
		defer cache.Deps().ReleaseUnstored(ctx, cacheKey) // #890/#893 — see restactions.go
		// #710 PR-2b — armable response: its resolve may be served a known-stale
		// content cell at once (D2); see restactions.go.
		ctx, staleSink = cache.WithStaleServeSink(ctx, cacheKey, "widgets", staleSubjectOf(ctx))
		serve.readResolve(ctx) // #1759: the resolve's dep-gen sink is what the call read
	}
	// #83 Option A — seed THIS top-level widget as an ancestor of the
	// nested-resolve descent BEFORE resolving (symmetric with restactions.go).
	// The seam has a widget resolve arm (nested_call.go), so a top-level widget
	// whose nested resolve fans back to ITSELF would hit the same #79 off-by-one
	// as a self-referential RESTAction — the outermost node was never registered
	// so the cycle-stop fired one hop too late. Seeding it here makes the first
	// self-reentry an immediate cycle-stop. Same shared node derivation the
	// cycle-stop membership-checks (nested_call.go), so seed and check cannot
	// drift. No-op for a non-self-referential widget.
	ctx = cache.WithNestedResolveAncestor(ctx,
		nestedResolveNodeKey(got.GVR.Resource, got.Unstructured.GetNamespace(), got.Unstructured.GetName()))
	// R (composition-resources loopback guard) — re-seed the resolve ctx from the
	// inbound guard headers (TRUSTED self-loopback ONLY; no-op otherwise), twin of
	// restactions.go. Placed AFTER the #83 self-seed so the resolve ctx carries
	// {header ancestors} ∪ {this node}; the depth continues from the inbound hop.
	ctx = reseedNestedGuardsFromHeaders(ctx, req)

	// Ship 0.30.257 (#313) Cache-A — request-path error-aware Put-gate
	// (see restactions.go for the full rationale). A widget's apiRef
	// RESTAction is resolved transitively under THIS ctx; the api resolver
	// bumps the sink on any per-item iterator error. After #313 such a
	// partial-with-errors widget envelope is SERVED but MUST NOT be cached
	// in the per-cohort `widgets` L1 — gated on sink.Count()==0 below.
	ctx, stageErrSink := cache.WithStageErrorSink(ctx)
	// #681 — per-identity forbidden sink (see restactions.go).
	ctx, forbiddenSink := cache.WithPerIdentityForbiddenSink(ctx)
	// External-no-cache (proposal 2026-06-22) — install the external-touched
	// sink. A widget's apiRef RESTAction (and any nested resolve) runs under
	// THIS ctx; the api resolver bumps the sink when it reaches the live
	// external fetch. The Put-gate below declines to cache an external-touched
	// widget envelope. The sink reaches the external-fetch site via the
	// widget→apiref→RA ctx inheritance (context.WithValue is preserved down
	// the resolve chain). Additive to the stage-error sink.
	ctx, extTouchedSink := cache.WithExternalTouchedSink(ctx)
	// The dispatched CR was fetched before this sink existed: a fetch that left
	// snowplow under the requester's credential marks it now (objects.Result).
	if got.RequesterDialled {
		extTouchedSink.Bump()
	}
	// #398 — sensitive-resource sink: a resolve that dispatched a core
	// v1/secrets read must not be persisted by any resolved-output Put.
	ctx, _ = cache.WithSensitiveTouchedSink(ctx)
	// 1.12.3 A-1 / R-1 (SECURITY, cross-tenant) — install the UAF-touched sink,
	// third sibling of the two above. THIS IS THE HOT CARRIER. A widget's apiRef
	// RESTAction is resolved transitively under THIS ctx (widgets.Resolve →
	// resolveApiRef → apiref.Resolve → restactions.Resolve); when that RA
	// declares a userAccessFilter, the refilter narrows the rows PER REQUESTER
	// and they are folded into this widget's status.widgetData — which is then
	// Put under the widgets-class per-BINDING key, where two co-bound users
	// collide. The declaring CR is several resolver frames below the widget this
	// handler holds, so a declaration predicate here sees nothing; the sink is
	// the only signal that survives the distance. Measured live: 66 widgets
	// apiRef a UAF RA, and this cell served 298,064 hits vs 365 misses over 5d7h.
	ctx, uafTouchedSink := cache.WithUAFTouchedSink(ctx)

	// v7 Step 2D — DARK shadow-parity (twin of restactions.go). Install the
	// read-only shadow context (the widget cell's access domain D + requester
	// identity + projection digest) so the dark hook can compare R against the
	// live verdict on the widget's apiRef / resourcesRefs checks. Recover-
	// isolated; gated on the observability toggle (default-off) AND cache-on;
	// changes no verdict, served byte, or cache key.
	ctx = installShadowParityWidget(ctx, got.Unstructured.Object)

	// #1319 — the widget's apiRef RESTAction reports its per-stage outcomes
	// here (its top-level resolve claims the collector; a full-list slice or a
	// memo entry served without a resolve replays the stored ones). The header
	// is set before the error branch, as on a RESTAction /call, and only when a
	// stage did not succeed; the Puts below keep the same value on the cell.
	ctx, outcomes := api.WithStageOutcomes(ctx)
	// #2024 — asked only for an answer the store can take (the condition of the
	// Puts below): the resolve goes on without its client for that alone.
	readsComplete := false
	var askComplete *bool
	if cacheHandle != nil && cacheKey != "" && serveFromCacheEligible(cacheInputs) {
		askComplete = &readsComplete
	}
	res, err := widgetsResolveFn(ctx, widgets.ResolveOptions{
		In:            got.Unstructured,
		RC:            r.saRC,
		AuthnNS:       r.authnNS,
		PerPage:       perPage,
		Page:          page,
		Extras:        extras,
		ReadsComplete: askComplete,
	})
	stageOutcomes := storableStageOutcomes(outcomes)
	setWidgetStageOutcomesHeader(wri, stageOutcomes)
	api.StampAge(ctx, wri.Header(), 0) // for an answer that ends here; again below, with the children
	// #1705 — an answer that failed, or that the client's leaving may have cut,
	// ends here. A complete one goes on (#2024, below the encoding).
	if (err != nil || !readsComplete) && answerClientGone(ctx, req, wri, serve) {
		return
	}
	if err != nil {
		endBuild() // #1646: no cell will be stored; wake the joiners now
		// #1116 — the request's extras name a key the widget's apiRef
		// RESTAction writes itself: the same 400 a RESTAction /call answers,
		// naming the keys. Rendered before the ERROR line below: the refusal
		// is a client error, already logged once at WARN where it was decided
		// (api.RefuseReservedExtras), and nothing was read or dialled, so
		// there is no stale-derived pass to withdraw.
		if isReservedExtrasRefusal(err) {
			serve.refused() // #1265 — refused before anything was read: not a cold serve
			WriteReservedExtrasRefusal(wri, err)
			return
		}
		// #905 (c) — a stale-derived pass's error is withdrawn and re-run fresh
		// (twin of restactions.go).
		if staleWritePoint(r, wri, req, serve, staleSink, false, nil) {
			return
		}
		log.ErrorContext(ctx, "unable to resolve widget", redact.UpstreamErr(err))
		// #853 — the CR exists; a dependency's 404 is answered 424.
		encodeWidgetResolveError(ctx, wri, err)
		return
	}

	// #1892 — nothing of this one request goes into res: the bytes encoded below
	// are both the answer and the stored cell, which other requests are served
	// and the next refresh is compared with.

	// #72 inline-rendered-children PRODUCER (Phase 1, default-off): embed any
	// inline+allowed+GET resourcesRefs child's resolved envelope into
	// items[i].rendered, server-side under THIS per-user ctx (carrying
	// WithUserInfo + the SA transport + WithL1KeyContext(cacheKey)). No-op when
	// no item carries inline → byte-identical to today. Runs BEFORE the single
	// encodeResolvedJSON; each inline child is decoded into a map (deep-copy-safe,
	// A1 path i — NOT json.RawMessage, which panics the unstructured deep-copy)
	// and re-encoded once with the parent. RBAC is enforced per-child by ResolveNestedCall;
	// the inline widget is routed to the per-user `widgets` L1 (not the shared
	// content cell) by isRBACSensitiveApiRefWidget's hasInlineGETRef OR-clause.
	// #1793 — the children get the PARENT's already-stripped request extras (the
	// ones its key folds), never the raw request: otherwise a child could read an
	// extra the parent's key drops and put it into the parent cell's content. The
	// ref's own extras (#1792) merge over these; that mechanism is not on main yet.
	inlineExtras, _ := widgets.StripRequestExtras(got.Unstructured.Object, extras)
	// #2024 — a child is resolved in full, so it reads: none is started for a
	// client that left, and one that a leaving may have cut (it is then missing in
	// the answer) is not kept. A context never comes back to life: alive below,
	// no child was cut.
	embeds := embedsInlineChildren(res)
	if embeds && answerClientGone(ctx, req, wri, serve) {
		return
	}
	n := embedInlineChildren(ctx, log, res, perPage, page, inlineExtras)
	if embeds && answerClientGone(ctx, req, wri, serve) {
		return
	}
	if n > 0 {
		log.Info("inline-rendered-children embedded",
			slog.Int("count", n),
			slog.String("widget", got.Unstructured.GetNamespace()+"/"+got.Unstructured.GetName()),
		)
	}

	enc := slowcall.Start(ctx, slowcall.PhaseEncode) // #1054
	encoded, err := encodeResolvedJSON(res)
	enc.End()
	// #2024 — from here on as in restactions.go: a client that left gets 499, and
	// the finished answer goes through the same store rules as any other.
	clientLeft := answerClientGone(ctx, req, wri, serve)
	if clientLeft && (err != nil || !storableAfterClientLeft(readsComplete, widgetInformers(got.GVR, res)...)) {
		return
	}
	if clientLeft {
		log = slog.New(slog.DiscardHandler) // the lines below say that a body was served
	}
	if readsComplete {
		ctx = pagebudget.Outlive(ctx) // the store admits no write under a cancelled context
	}
	if err != nil {
		log.ErrorContext(ctx, "unable to encode widget response", redact.UpstreamErr(err))
		response.InternalError(wri, err)
		return
	}
	// #548 — the refresh-ARMING fact for the cold tail, declared BEFORE the
	// if/else-if Put-gate chain so the tail can read it on ALL paths. Set true at
	// EXACTLY ONE site: beside publishIfSubscribed inside the accepted-PutIfGen
	// block, because that is the only place this dispatch creates a cell any
	// publisher can ever announce. Every decline branch below, the external-TTL
	// Put (which deliberately never publishes — design §6.3, i.e. the pre-#548
	// servedExternalTTL arming kill this variable subsumes) and the no-branch
	// fall-through all leave it false, so none of them can tell the browser to
	// subscribe to a key nothing will ever publish to.
	refreshArmable := false
	externalStored := false // the external-TTL Put, which arms nothing

	// Ship 0.30.257 (#313) Cache-A — skip the Put on ANY per-item stage
	// error (symmetric with restactions.go + the refresher gate). The
	// partial-with-errors widget body is SERVED below; it is just not
	// PERSISTED, so a transient apiRef-item failure self-heals on the next
	// resolve instead of pinning a partial cell for the TTL.
	// 1.12.3 A-1 / R-1 (SECURITY, cross-tenant) — THE UAF DECLINE IS FIRST IN THE
	// CHAIN, and the position is load-bearing. The external-TTL branch below
	// also WRITES (under the opt-in `krateo.io/external-cache-ttl-seconds`
	// annotation). Gating only in front of the "genuine Put" branch would leave
	// a refilter-narrowed widget body reachable through it, under the same
	// shared per-binding key. A per-requester-narrowed body must not be
	// persisted by ANY branch, so the gate sits ahead of all of them. (1.12.6
	// C9 retired the other writer this comment used to name — the
	// PARTIAL_RESULT_TTL_SECONDS bounded-partial Put on the stage-error branch;
	// that branch is now a bare decline.)
	//
	// The envelope is still SERVED — the 200 with this requester's own narrowed
	// widgetData is written below either way; only the shared-cell write, its dep
	// Record and its /refreshes publish are skipped. Reverts in 1.13.0 when the
	// UAF-scope digest (v7) separates co-bound requesters in the key.
	// #424 — identity-class re-check FIRST (see restactions.go): a requester
	// whose RBAC class moved mid-resolve must not write into the pre-resolve
	// key. Ahead of the external-TTL branch too, since that branch also writes.
	// The widget's opt-in external-TTL cache (krateo.io/external-cache-ttl-seconds),
	// an input of its Put-gate verdict below (WithExternalTTL). With a kept response in
	// it, the answer is stored for the rest of that time, or not at all (StampAge).
	extTTL := api.StampAge(ctx, wri.Header(), externalCacheTTLFromAnnotations(got.Unstructured))
	if cache.Inert(ctx) {
		// #443 (g), widget twin — a widget reached by an inert (dry-run)
		// self-loopback hop skips the whole Put chain, decline counters
		// included, exactly like the RESTAction handler.
		log.Debug("Widget resolved inert (dry run); nothing persisted")
	} else if cache.DeclineSensitivePut(ctx) {
		// #398 — see restactions.go: a Secret-bearing envelope is never persisted,
		// and (#1255) an older cell of this key is evicted.
		evictUnstorable(ctx, dispatchEvicter(ctx, cacheHandle, cacheKey, cacheInputs), cacheKey, cache.UnstorableSensitive)
		serve.declinedBy(cache.DeclineSensitive) // #1725
		log.Debug("Widget resolve read a sensitive resource; declining to cache",
			slog.String("key_hash", cacheKey),
			slog.String("effect", "envelope served (200); not persisted — Secret reads are always live (#398)"),
		)
	} else if drift := identityClassDriftCtx(ctx, cacheInputs); cacheHandle != nil && cacheKey != "" && drift != "" {
		noteIdentityClassDrift("widgets", drift)
		noteDeclined(ctx, cacheHandle, cacheKey, cache.DeclineClassDrift) // #1265, #1725: the key is left with no cell
		serve.declinedBy(cache.DeclineClassDrift)
		log.Debug("Widget requester's RBAC class moved during the resolve; declining to cache",
			slog.String("key_hash", cacheKey),
			slog.String("drift", drift),
			slog.String("effect", "envelope served (200) for this requester; not persisted under the pre-resolve key (#424)"),
		)
	} else if declineWidgetUAFPut(cacheInputs, uafTouchedSink) {
		// #1255 — see restactions.go: an older cell of this key is evicted.
		evictUnstorable(ctx, dispatchEvicter(ctx, cacheHandle, cacheKey, cacheInputs), cacheKey, cache.UnstorableUAF)
		serve.declinedBy(cache.DeclineUAFIdentityFree) // #1725
		// DEBUG, not WARN: on a portal rendering UAF-backed widgets this fires on
		// essentially every /call, and LOG_LEVEL=warn is the production floor.
		// snowplow_widgets_uaf_put_declined_total carries the rate.
		log.Debug("Widget resolve ran a userAccessFilter refilter; declining to cache (per-requester narrowing is not folded into the key)",
			slog.Int64("uaf_touches", uafTouchedSink.Count()),
			slog.String("uaf_reason", uafDeclineObserved),
			slog.String("effect", "envelope served (200) narrowed for THIS requester; not persisted — the widgets cell is keyed per BINDING, so a co-bound user would be served these rows verbatim (1.12.3 A-1/R-1; 1.13.0 folds the UAF scope into the key)"),
		)
	} else if verdict := cache.PutGateVerdict(cache.PutGateSinks{Stage: stageErrSink, Forbidden: forbiddenSink, External: extTouchedSink}, "widgets").WithExternalTTL(extTTL > 0); !verdict.Store() {
		// The shared Put-gate verdict (cache.PutGateVerdict), twin of
		// restactions.go, with the widget's opt-in external-TTL cache applied
		// (WithExternalTTL: it turns an external-ONLY decline into a store, and
		// never a declared write (#915), the requester's identity in the body
		// (#1795), a stage error, or a touch that carried anything of the
		// requester (#1221)). Every decline ends
		// here; the reason only picks the log line and the counter.
		// #1255 — a PERMANENT decline also evicts an older cell of this key (see
		// restactions.go); a transient one keeps it.
		evictOnPermanentDecline(ctx, dispatchEvicter(ctx, cacheHandle, cacheKey, cacheInputs), verdict, cacheKey)
		serve.declinedBy(cache.DeclineReasonOfPut(verdict.Reason())) // #1725
		switch verdict.Reason() {
		case cache.PutReasonDeclaredWrite:
			// DEBUG: designed, and it fires on every /call of such a widget.
			log.Debug("Widget's RESTAction declares a write stage; declining to cache",
				slog.String("effect", "envelope served (200); not persisted — every /call runs its write (#903 F1)"),
			)
		case cache.PutReasonRequesterIdentity:
			// DEBUG: designed, and it fires on every /call of such a widget.
			log.Debug("Widget's answer contains the caller's identity from a nested widget; declining to cache",
				slog.String("effect", "envelope served (200); not persisted — a resolve:true stage of its RESTAction reaches a widget that declares identityContext, and this cell is shared by every caller with the same permissions (#1795)"),
			)
		case cache.PutReasonExternal:
			// #681 C2: an own-credential apiserver 403 is not an external touch.
			// External-no-cache (proposal 2026-06-22) — the widget's resolve
			// touched a genuine external endpoint (e.g. an external apiRef RA) and
			// did NOT opt in (default OFF). Serve the envelope but DECLINE the Put +
			// the dep Record (no informer edge can invalidate external data).
			// Re-fetched live on every /call. Byte-identical to pre-Option-A.
			cache.BumpExternalSkippedPut()
			log.WarnContext(ctx, "Widget touched an external endpoint; declining to cache (external data has no dep edge to invalidate)",
				slog.Int64("external_touches", extTouchedSink.Count()),
				slog.String("effect", "body served (200); not persisted — external API re-fetched live on every /call"),
			)
			// Only an older response keeps this answer out of the store: those who wait
			// for it can have it (build_flight.go).
			if v := verdict.WithExternalTTL(externalCacheTTLFromAnnotations(got.Unstructured) > 0); v.ExternalTTL() &&
				!staleSink.StaleDerived() && cache.AdmitUnstored(ctx, v) {
				build.handOver(&olderAnswer{body: encoded, stageOutcomes: stageOutcomes, sent: api.OldestUsed(ctx), from: api.KeptUsed(ctx),
					read: ctx, turn: serve.since()})
			}
		case cache.PutReasonStageError:
			// #681 — a denial-only envelope is cached below (twin of restactions.go).
			// A bare decline, twin of restactions.go: the partial envelope is
			// SERVED (written below) and not persisted. 1.12.6 C9 retired the D
			// bounded-partial Put that used to sit here (PARTIAL_RESULT_TTL_SECONDS).
			// DEBUG, not WARN, for the same reason as there (#1882).
			log.DebugContext(ctx, "Widget served with per-item stage error(s); declining to cache the partial result",
				slog.Int64("stage_errors", stageErrSink.Count()),
				slog.String("effect", "partial body served (200); not persisted — transient item failures self-heal on next resolve"),
			)
		default:
			// Any other decline: today only cache.PutReasonUnobserved, a verdict
			// over Put-gate sinks that were not all installed on the resolve. It
			// admits nothing (#912 delta-3 item 3); never read as another reason.
			log.WarnContext(ctx, "resolve declined by the Put-gate verdict; declining to cache",
				slog.String("reason", string(verdict.Reason())),
				slog.String("effect", "body served; not persisted"),
			)
		}
	} else if verdict.ExternalTTL() && cacheHandle != nil && cacheKey != "" && serveFromCacheEligible(cacheInputs) {
		// External-widget bounded-TTL cache (Option A, 2026-07-10) — the
		// widget's resolve touched a genuine external endpoint AND the widget
		// CR opted in via the `krateo.io/external-cache-ttl-seconds` annotation
		// (extTTL>0, capped). INVERT the decline below: Put the external result
		// under the UNCHANGED per-binding `widgets` cacheKey with a short
		// TTLOverride so it serves from L1 for at most the TTL, then TTL-evicts
		// and re-fetches live. Correctness basis = time-bounded staleness, NOT
		// dep-edge invalidation (design §2) — so we deliberately SKIP the
		// dep-Record and the publish (an external entry has no dep edges and
		// must never enter the /refreshes path, design §6.3).
		//
		// serveFromCacheEligible gates the same #95 "" BindingUID collapse as
		// the genuine-Put branch: a ""-derived key never populates the shared
		// empty-identity cell. The per-binding key is UNCHANGED — per-user
		// isolation rides on the existing BindingUID fold (ComputeKey), NEVER an
		// identity-free cell (design §4.1).
		//
		// ExternalTTL:true persists the C2 marker so the HIT-serve branch
		// suppresses the refresh-key header (the arming kill, §6). On THIS cold
		// tail the kill is now implied by #548 instead of flagged separately:
		// refreshArmable is set only beside publishIfSubscribed, and this branch
		// deliberately does not publish, so it leaves refreshArmable false and the
		// tail stamps nothing — the same arming kill through one mechanism rather
		// than two. No BumpExternalSkippedPut here — the Put was ALLOWED.
		emitDispatchCacheKeyDiag(log, "external_ttl_put", req.Context(),
			cacheKey, cacheInputs, "widgets",
			got.GVR.Group, got.GVR.Version, got.GVR.Resource,
			got.Unstructured.GetNamespace(), got.Unstructured.GetName(),
			perPage, page, keyExtras)
		// #710 PR-2b (architect F1) — NO customer-dispatcher Put site may store a
		// stale-derived body except the armable PutIfGen below. This one is never
		// armed (external data has no push path), and storing a stale-derived
		// body here would bake stale into a fresh-looking cell for up to extTTL
		// and end its known-stale state. On a stale-derived pass the write point
		// withdraws instead: the D2-disabled re-run reaches this branch with the
		// fresh body and stores THAT.
		if staleSink.StaleDerived() {
			noteCustomerPut(cacheKey, "external_ttl_skipped_stale", false)
		} else {
			noteCustomerPut(cacheKey, "external_ttl", staleSink.StaleDerived())
			// #547 — a plain Put, but this resolve's ctx carries the dep-gen sink: an
			// external widget whose RA also reads K8s is dirty-marked through its
			// inner-call edge, so a post-mark re-Put must end KNOWN-STALE — in the
			// write's own critical section (#734).
			//
			// This store does not check whether an input has changed since it was read, on
			// purpose: the entry follows no change, its lifetime ends it. A change of the widget
			// itself during the resolve is seen then, too.
			put := cacheHandle.PutResolvedEndingKnownStale(ctx, verdict, cacheKey, &cache.ResolvedEntry{
				RawJSON:       encoded,
				Inputs:        cacheInputs,
				TTLOverride:   extTTL,
				ExternalTTL:   true,
				StageOutcomes: stageOutcomes, // #1319
			})
			// #1321 B1 — this response arms nothing, but the key is the per-binding
			// widgets key, which an earlier non-external serve of the same widget
			// stamped. A tab still armed on it from then is told when this write
			// changed the bytes, like after every other write of an armable cell. A
			// no-op when nothing is armed on the key.
			publishIfSubscribed(cacheKey, put)
			externalStored = put.Stored()
		}
		log.Info("Widget touched an external endpoint; caching with bounded external TTL (opt-in annotation)",
			slog.Int64("external_touches", extTouchedSink.Count()),
			slog.String("external_ttl", extTTL.String()),
			slog.String("effect", "body served (200) + persisted under the per-binding widgets key with TTLOverride; served from L1 for <=TTL then re-fetched live; NO dep-Record, NO /refreshes arm (a change is announced only to a tab already armed on the key)"),
		)
	} else if verdict.ExternalTTL() {
		// Opted in, but this request's key may not populate the shared cell
		// (no handle / no key / the #95 "" BindingUID collapse): decline as the
		// external touch it is.
		// #681 C2: an own-credential apiserver 403 is not an external touch.
		// External-no-cache (proposal 2026-06-22) — the widget's resolve
		// touched a genuine external endpoint (e.g. an external apiRef RA) and
		// did NOT opt in (default OFF). Serve the envelope but DECLINE the Put +
		// the dep Record (no informer edge can invalidate external data).
		// Re-fetched live on every /call. Byte-identical to pre-Option-A.
		cache.BumpExternalSkippedPut()
		log.WarnContext(ctx, "Widget touched an external endpoint; declining to cache (external data has no dep edge to invalidate)",
			slog.Int64("external_touches", extTouchedSink.Count()),
			slog.String("effect", "body served (200); not persisted — external API re-fetched live on every /call"),
		)
	} else if cacheHandle != nil && cacheKey != "" && serveFromCacheEligible(cacheInputs) {
		// #95 SECURITY (A4 populate side, customer path) — the single-mechanism
		// closure. A re-derived BindingUID of "" collapses to the shared
		// empty-identity cell; do NOT POPULATE it from a customer request. The
		// request still resolved + served its own content above; it just never
		// writes the shared cell. This is load-bearing (not "dead weight"): a ""
		// BindingUID does NOT make cacheKey=="", so the refresher (refresher.go
		// Get→re-resolve→re-Put) and SSE subscription arming
		// (refresh_subscription.go) would READ/deliver a populated ""-cell — the
		// serve-guard alone leaves those readers exposed. Gating the Put closes
		// the population source once, uniformly (sibling of seed FIX-C's skip +
		// the serve-side #95 guard). serveFromCacheEligible is the SAME predicate
		// (helpers.go).
		//
		// Ship 0.30.188 — diagnostic slog: emit the per-user-fallback Put
		// site's cache key + components so they can be diff'd against the
		// dispatcher_get (above) and seed (phase1_pip_seed.go) emissions
		// for the SAME widget. If a PIP seed Put existed under a different
		// key, this Put establishes the cohort's "real" served cell; the
		// divergent field(s) identify the seed/dispatcher key mismatch.
		emitDispatchCacheKeyDiag(log, "per_user_fallback_put", req.Context(),
			cacheKey, cacheInputs, "widgets",
			got.GVR.Group, got.GVR.Version, got.GVR.Resource,
			got.Unstructured.GetNamespace(), got.Unstructured.GetName(),
			perPage, page, keyExtras)
		// #189 — generation-guarded write: refuse (do not resurrect a pre-delete
		// body) if a DELETE-eviction bumped the widget key's generation during the
		// resolve; a cold fill (key absent, gen 0) still inserts. The dep-Record +
		// publish run ONLY on an accepted write — a refused PutIfGen stored no
		// cell, so (same as the declined branches above) there is nothing to
		// dep-track or announce.
		// #561 WITHDREW THIS SITE'S scope-waiver:TTLOverride annotation and set
		// the field instead, because the waiver's stated reason is now FALSE.
		//
		// It used to read: "A refilter-touched envelope can no longer REACH this
		// Put: the UAFTouchedSink gate at the HEAD of this chain declines it, so
		// every cell written here is refilter-free and needs no UAF cap." That
		// was load-bearing on the blanket decline. #561 scopes the decline to
		// IDENTITY-FREE classes, and widgets is identity-BOUND — so a
		// refilter-touched envelope DOES reach this Put now, by design.
		//
		// Safe, because the widgets key folds the identity segment, and two
		// requesters served different narrowed bodies necessarily hold different
		// binding sets (#423; falsified in #588, and shown end-to-end by the A-1
		// cross-user arm). They therefore occupy DIFFERENT cells.
		//
		// The cell holds per-requester narrowed rows, but it needs no short cap
		// (#1651 removed the #118 (d) one): an RBAC change rotates the key and a
		// listed-object change dirties the cell. HasUAF is stamped from the sink
		// immediately below for the cached-UAF counter and the identity-free
		// decline; it selects no TTL.
		if uafTouchedSink.Count() > 0 && cacheInputs != nil {
			cacheInputs.HasUAF = true
		}
		noteCustomerPut(cacheKey, "putifgen", staleSink.StaleDerived())
		// scope-waiver:TTLOverride: a permission-filtered cell lives the standard store lifetime (#1651): an RBAC change rotates its key and a listed-object change dirties it, so no per-entry bound is needed.
		if put := cacheHandle.PutResolvedIfGenOutcome(ctx, verdict, cacheKey, &cache.ResolvedEntry{
			RawJSON:       encoded,
			Inputs:        cacheInputs,
			StaleDerived:  staleSink.StaleDerived(), // #710 PR-2b
			StageOutcomes: stageOutcomes,            // #1319
		}, cacheGen0); put.Stored() {
			if verdict.DenialOnly() {
				cache.RecordDenialOnlyPut(cache.DenialOnlyPutSiteCallWidget) // #681
			}
			// 0.30.8: record dep edges. Widget self-dep, apiRef→RestAction
			// dep, and render-eligible resourcesRefs deps (action-only
			// refs filtered out per Revision 14). Edge type 3 (inner K8s
			// calls inside the RestAction) is OUT OF SCOPE at this tag.
			recordWidgetDeps(ctx, log, cacheKey, got.GVR, res)

			// #62: GENUINE cold-dispatch Put (this else-if guarantees a real
			// Put + dep-Record — never the stage-error / external-skip declines
			// above). If a /refreshes connection is already armed for this key
			// (it re-armed after a TTL-eviction, and this cold-fill replaces the
			// evicted entry), announce the fill so the viewer's frame goes fresh
			// now instead of waiting for the next churn. No-op when unarmed.
			// (The widgetContent shell is written by the walker, which announces
			// its own writes the same way: widget_content.go, #1321 B1.)
			// #1321 — and only when the Put changed the stored bytes.
			publishIfSubscribed(cacheKey, put)

			// #548 — ARM the browser here, and ONLY here, on the cold path. This
			// block is the one place a cold widget dispatch stores a cell, so its
			// key is the only cold-path key a publisher can ever announce: this
			// publishIfSubscribed now, or the refresher's PublishRefresh on a later
			// dep-change (which can only replace a cell that EXISTS). Set AFTER the
			// Put so the fact tracks the write, not the intention.
			refreshArmable = true
		}
	}

	endBuild() // #1646: the Put-gate chain has decided; joiners re-read L1 now
	if clientLeft {
		if refreshArmable { // stored: a stale-derived cell is replaced soon, as after any answer
			staleWritePoint(r, wri, req, serve, staleSink, true, encoded)
		}
		xcontext.Logger(ctx).DebugContext(ctx, clientLeftStoreLine,
			slog.String("name", got.Unstructured.GetName()),
			slog.String("namespace", got.Unstructured.GetNamespace()),
			slog.Bool("stored", refreshArmable || externalStored),
		)
		return
	}
	log.Info("Widget successfully resolved",
		slog.String("duration", util.ETA(start)),
		slog.String("l1", "miss"),
	)

	// #548 — arm ONLY a response backed by a stored cell. This line serves ALL
	// non-HIT paths, and before #548 it stamped the header on every one of them:
	// the eight cache-key-bearing decline branches above (Secret-read,
	// identity-class drift, UAF, stage error, external touch, undeclared request
	// extras, the empty-BindingUID fall-through, and a refused PutIfGen) each told
	// the browser to subscribe to a key with NO cell and NO possible publisher,
	// and with per-widget live refresh default-ON and no second refresh path the
	// page then sat frozen at load. The external-TTL C2 arming kill (Option A,
	// 2026-07-10) was this same fact found one branch at a time; refreshArmable
	// generalises it to the whole chain. The inert branch was already safe for a
	// different reason — it mints no key at all (helpers.go dispatchCacheLookupKey)
	// — and stays so.
	// #710 PR-2b — a stale-derived body is written only behind an accepted Put
	// + the armed header (+ an owed-push mark); otherwise re-run fresh.
	if staleWritePoint(r, wri, req, serve, staleSink, refreshArmable, encoded) {
		return
	}
	if staleSink.StaleDerived() {
		serve.staleInputResolve() // #1265: the absent cell's live resolve was served a stale input
	}
	setRefreshKeyHeaderIfArmable(wri, cacheKey, "widgets", refreshArmable)
	stampRefreshDigest(wri, func() string { return cache.AnswerDigest(encoded, stageOutcomes) }) // #1324, #1319: the stored and written answer
	serve.quietInputResolve()
	noteStaleWrite(cacheKey, staleSink.StaleDerived(), refreshArmable)
	writeResolvedJSON(wri, encoded)
	serve.servedObjects(ctx, cacheKey) // #1735: nil observer in production
}
