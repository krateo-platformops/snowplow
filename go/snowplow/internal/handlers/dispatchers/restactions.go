package dispatchers

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/apis"
	v1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"github.com/krateo-platformops/snowplow/internal/statusdetails"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
)

func RESTAction() http.Handler {
	// Part 1 (#268/#269): the SA-credential ATTACH is REMOVED (see ServeHTTP). Only
	// the SA *rest.Config is captured ONCE at construction (Ship 0.30.167 cadence)
	// and passed as ResolveOptions.SArc — used solely to read the caller's own
	// <user>-clientconfig Secret (FromSecret, informer-miss fallback), never put on
	// the per-user ctx. Out-of-cluster (unit tests): snowplowSARC returns nil →
	// SArc nil → the unchanged empty-resolve behaviour (AC-307.7 preserved).
	saRC := snowplowSARC()
	return &restActionHandler{
		authnNS: env.String("AUTHN_NAMESPACE", ""),
		verbose: env.True("DEBUG"),
		saRC:    saRC,
	}
}

// RESTActionWithServiceAccountConfig is RESTAction() with an explicit
// ServiceAccount *rest.Config instead of the in-cluster one. It exists for
// out-of-cluster harnesses (the #443 kind arms), where snowplowSARC() is nil
// and every stage would resolve empty, which makes a stored-vs-inline parity
// comparison vacuous. The config is used exactly as saRC is in production:
// only as ResolveOptions.SArc, never attached to the per-user ctx.
func RESTActionWithServiceAccountConfig(saRC *rest.Config) http.Handler {
	return &restActionHandler{
		authnNS: env.String("AUTHN_NAMESPACE", ""),
		verbose: env.True("DEBUG"),
		saRC:    saRC,
	}
}

type restActionHandler struct {
	authnNS string
	verbose bool
	// saRC is the snowplow ServiceAccount *rest.Config captured at construction
	// (Ship 0.30.167 cadence). Post Part 1 it is passed ONLY as ResolveOptions.SArc
	// (read the caller's own clientconfig Secret + CRD-status validation); it is
	// NEVER attached to the per-user request ctx — that attach was the #268/#269
	// SA-serve leak vector and is removed. nil out-of-cluster.
	saRC *rest.Config
}

var _ http.Handler = (*restActionHandler)(nil)

func (r *restActionHandler) ServeHTTP(wri http.ResponseWriter, req *http.Request) {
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
	log := xcontext.Logger(req.Context())

	// #443 part 2 — an inline RESTAction is resolved, never stored. Echo it
	// before the first byte is written, so the echo rides every reply this
	// handler produces (2xx, a stage-error 200, a 4xx/5xx).
	_, inline := util.InlineObject(req.Context())
	if inline {
		wri.Header().Set(util.HeaderDryRun, "All")
		wri.Header().Set(util.HeaderResolveSource, util.ResolveSourceRequestBody)
	}

	start := time.Now()

	// Ship 0.30.171-debug — per-/call structured timing log. Emits
	// dispatcher.call.complete into the snowplow stdout -> otel-
	// daemonset filelog -> ClickHouse otel_logs pipeline at every
	// ServeHTTP exit (success, RBAC-deny, error). Used to identify
	// the slow /call class in the 8-cycle parallelism diagnostic.
	pcs, pcEmit := beginPerCall(req, "restactions")
	defer pcEmit()
	// #1265 P0 — one serve outcome per top-level customer call (counter + header).
	serve, serveEnd := beginCustomerServe(wri, req, serveHandlerRestactions)
	defer serveEnd()
	wri = serve.observeStatus(wri) // #1759: wri itself unless a read-set observer is registered

	// Ship 1 — customer-priority signal. Mark this /call as in-flight so
	// the prewarm engine yields its background re-seed work for the
	// duration of the dispatch (feedback_customer_priority_over_refresher).
	// Cheap atomic; deferred decrement covers every return path.
	//
	// #547 — not for a demand revalidation: it re-enters this handler on a
	// detached copy of a request that was already served (demand_revalidate.go).
	//
	// #710 PR-2b — nor for a withdrawn stale serve's re-run (stale_write_point.go):
	// the same customer request re-entering, already marked and observed, which
	// must resolve rather than read a cell (the first pass already counted its
	// L1 lookup). Its per-call record carries l1_hit="stale_rerun".
	demand := isDemandRevalidation(req) || isStaleRerun(req)
	if demand {
		pcs.l1Hit = "revalidate"
		if isStaleRerun(req) {
			pcs.l1Hit = "stale_rerun"
		}
	} else {
		defer markCustomerInFlight()()
		// #262 S2 — record the caller's identity class (in memory) so a class no
		// clientconfig Secret describes is still seeded. At the ServeHTTP entry,
		// never in the key-mint path the seeds also run through.
		observeLiveCaller(req)
	}

	extras, err := util.ParseExtras(req)
	if err != nil {
		response.BadRequest(wri, err)
		return
	}

	// A-3 (1.12.3) — WHY THE RESTAction PATH NEEDS NO IDENTITY SANITISER, while
	// the widget path does. This is a real structural difference, not an
	// oversight, and not "someone else's file".
	//
	// The A-3 defect is specific to the F6 fold-nothing key. widgets.go routes
	// request extras through effectiveKeyExtras → filterDeclaredKeyExtras, which
	// DROPS every key the widget did not declare in spec.keyExtras. Dropping them
	// from the key while still feeding them to the resolver is what lets one
	// user's extras-shaped body land in a cell a co-cohort user reads.
	//
	// restactions.go never calls effectiveKeyExtras. The raw `extras` map folds
	// straight into dispatchCacheLookupKey below (:172 / :180) AND into
	// restactionsResolveFn's ResolveOptions (:303) — the SAME map on both sides.
	// So every request extra, identity or not, PARTITIONS the restactions key:
	// a request carrying extras.username=evil derives its own cell that only an
	// identical request can ever reach, and a caller sending different extras (or
	// none) simply misses it. That is the pre-F6 self-quarantine, which F6 removed
	// for widgets and which was never removed here.
	//
	// If this path ever adopts a declared-key filter, it inherits the A-3 defect
	// with it and needs the same sanitiser — widgets.Resolve's
	// StripRequestExtras — applied to the resolve input.

	// #375 — the dep-generation epoch is taken at handler ENTRY, BEFORE the dispatched
	// CR is read: an edit of that CR anywhere in [fetch, Put] must remark the Put (its
	// self-dep is pre-declared at the WithL1KeyContextFromEpoch site below).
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

	// Revision 2 binding (0.30.4): in cache=on mode every RestAction
	// dispatch is gated by EvaluateRBAC against the CR being dispatched.
	// Cache=off skips this gate — fetchObject already runs per-user
	// against apiserver, which enforces RBAC inline.
	if !cache.Disabled() {
		if !checkDispatchRBACFn(req.Context(), got.GVR, got.Unstructured) {
			log.WarnContext(req.Context(), "RESTAction dispatch denied by EvaluateRBAC",
				slog.String("name", got.Unstructured.GetName()),
				slog.String("namespace", got.Unstructured.GetNamespace()),
				slog.String("gvr", got.GVR.String()),
				redact.SnowplowForbiddenAttr(), // #1708
			)
			response.Encode(wri, response.New(http.StatusForbidden,
				fmt.Errorf("forbidden: cannot get %s in namespace %q",
					got.GVR.Resource, got.Unstructured.GetNamespace())))
			return
		}
	}

	// R (composition-resources loopback guard) — HTTP-edge cycle-stop.
	// PLACEMENT (C3): strictly AFTER fetchObject + checkDispatchRBAC above
	// (the stop is NEVER an RBAC bypass — it fires only on an authorized, real
	// CR) and BEFORE the L1 lookup below. Re-seed the nested-resolve guards from
	// the inbound X-Snowplow-{Nested-Depth,Resolve-Ancestors} headers — but ONLY
	// for a TRUSTED self-loopback (isTrustedSelfLoopback; an untrusted/external
	// caller's headers are ignored → guardCtx carries no guards → no stop → a
	// normal full resolve, C2) — then add THIS request's own node and check the
	// HTTP-edge twin of the #79 in-process stop (nested_call.go:114,169). On a
	// self-reference over the HTTP boundary we serve the RAW CR (resolve:false
	// semantics) instead of recursing; the depth-8 backstop trips a bounded
	// error for a non-cyclic pathologically deep chain. guardCtx is throwaway
	// (only the stop decision is read from it); the resolve ctx is re-seeded
	// separately below so its guards flow into the resolver.
	if !cache.Disabled() {
		// Seed ONLY the inbound header ancestors (the parent descent path); do
		// NOT add THIS node before the check — the in-process contract
		// (nested_call.go Step 3.5) membership-checks the node against the
		// INBOUND ancestors BEFORE adding it, so a self-reference is detected
		// because a PRIOR hop of this same node already put it in the emitted
		// header set. Adding it here first would make every call self-match.
		guardCtx := reseedNestedGuardsFromHeaders(req.Context(), req)
		if stop, raw := httpEdgeGuardStop(guardCtx, log,
			got.GVR.Resource, got.Unstructured.GetNamespace(), got.Unstructured.GetName()); stop {
			if raw {
				// Self-reference: return the RAW CR (the same bytes the
				// in-process cycle-stop returns, nested_call.go:174) — the
				// outer resolve then completes with Count()==0 and caches.
				encoded, encErr := encodeResolvedJSON(got.Unstructured.Object)
				if encErr != nil {
					response.InternalError(wri, encErr)
					return
				}
				writeResolvedJSON(wri, encoded)
				return
			}
			// Depth-8 backstop: bounded 508-class error (never empty, never a
			// panic), mirroring the in-process depth guard (nested_call.go:114).
			response.Encode(wri, credhttp.FailureStatus(http.StatusLoopDetected,
				fmt.Errorf("nested resolve depth limit exceeded (%d) for %s/%s/%s over HTTP self-loopback",
					cache.NestedCallMaxDepth(), got.GVR.Resource,
					got.Unstructured.GetNamespace(), got.Unstructured.GetName())))
			return
		}
	}

	perPage, page := paginationInfo(log, req)
	// #1334 — in the key and in the resolve only when the result can depend on them.
	used := restActionPagination(req.Context(), got.GVR, got.Unstructured.Object, prewarmPagination{PerPage: perPage, Page: page})
	perPage, page = used.PerPage, used.Page

	// Tag 0.30.7: L1 resolved-output cache lookup. Runs strictly
	// AFTER the EvaluateRBAC gate above (Revision 2 binding) so the
	// permission check is never short-circuited by a cache hit. Cache
	// hits short-circuit the resolver + JSON re-encode; misses fall
	// through to the 0.30.6-equivalent resolve-and-encode path.
	//
	// Per feedback_l1_invalidation_delete_only.md:
	//   * DELETE evicts dependent L1 keys (0.30.8 dep tracker).
	//   * UPDATE/PATCH enqueue refresh via the background refresher
	//     (stale-while-revalidate; never evicts).
	//   * TTL remains the outer safety net.
	cacheKey, cacheHandle, cacheInputs := dispatchCacheLookupKey(req.Context(), "restactions",
		got.GVR.Group, got.GVR.Version, got.GVR.Resource,
		got.Unstructured.GetNamespace(), got.Unstructured.GetName(),
		perPage, page, extras)
	// Ship 0.30.188 — diagnostic slog: emit the dispatcher-side cache
	// key + components symmetrically with widgets.go for the PIP-seed
	// vs dispatcher-get key-divergence investigation.
	emitDispatchCacheKeyDiag(log, "dispatcher_get", req.Context(),
		cacheKey, cacheInputs, "restactions",
		got.GVR.Group, got.GVR.Version, got.GVR.Resource,
		got.Unstructured.GetNamespace(), got.Unstructured.GetName(),
		perPage, page, extras)
	// #95 SECURITY (A4 serve side) — sibling of FIX-C's populate-side skip,
	// uniform with widgets.go: a re-derived BindingUID of "" collapses the key
	// to the shared empty-identity row → treat as a CACHE MISS, fall through to
	// a direct resolve under THIS request's identity; never serve the shared ""
	// cell to a different ""-deriving identity. See serveFromCacheEligible.
	lookupMiss := cache.LookupResult{Miss: cache.LookupAbsent}
	// #1646 — a build of THIS key already in flight is waited for, then the
	// lookup below finds its cell (see build_flight.go).
	joinable := joinableRequest(req, demand, cacheHandle, cacheInputs, cacheKey)
	joined := awaitInFlightBuild(api.WithOlderResponses(req.Context(), req.Header), joinable, cacheKey)
	defer joined.endPromoted() // a claim this call took over ends with the call, hit or not
	if !demand && cacheHandle != nil && serveFromCacheEligible(cacheInputs) {
		var entry *cache.ResolvedEntry
		if entry, lookupMiss = l1Get(req.Context(), cacheHandle, cacheKey); lookupMiss.Miss == cache.LookupHit {
			emitResolvedCacheLookup(log, "restactions", got.GVR.String(), cacheKey, true, entry.SeededAtBoot, len(entry.RawJSON))
			// #444 — the requester joins the cell's representative pool (the
			// refresher's replacement if the recorded representative drifts).
			entry.NoteHitter(cacheInputs.RepresentativeUsername, cacheInputs.RepresentativeGroups)
			pcs.l1Hit = "hit"
			// #261 serve-time detector (observability only; the keying FIX is
			// v7-deferred — this changes NO serving behaviour, RawJSON below is
			// untouched). The at-risk carrier of the bounded self-stale-leak
			// class — case-2 (winning subject is an implicit group; an RBAC fact)
			// — was computed at KEY-MINT (dispatchCacheLookupKey) and carried on
			// cacheInputs.AtRiskClass. Here we merely READ that MARK and bump the
			// counter — never re-evaluating RBAC at the hit (pm load-bearing #4).
			// (Case-3, a binding skipped at the index build, was retired with
			// that skip: #1449.) Through such a binding a grant/revoke can shift the
			// serve-time first-match BindingUID with NO sub-gen bump, so a HIT of
			// the at-risk-keyed cell can serve potentially-stale bytes.
			// HIT-GATED ONLY: a MISS re-resolves under fresh perms (no stale), so
			// the bump lands exactly on a HIT of the at-risk-keyed cell. The
			// counter is a STRUCTURAL PROXY for the at-risk serve population, not a
			// confirmed-leak count (off-zero => reassess, never N leaks). The note
			// is METADATA-ONLY: class + coordinate {gvr,ns,name} + a HASHED
			// bindingUID — never the raw UID, never the response body. Guard ""
			// (serveFromCacheEligible already requires a non-empty BindingUID, but
			// keep the no-op explicit).
			if matchedBindingUID := cacheInputs.BindingUID; matchedBindingUID != "" &&
				cacheInputs.AtRiskClass != cache.AtRiskNone {
				var class string
				switch cacheInputs.AtRiskClass {
				case cache.AtRiskImplicitGroup:
					cache.ResolvedCache().BumpServeMissedRotationAtriskImplicitGroup()
					class = "implicit_group"
				}
				if class != "" {
					log.Debug("l1.serve_missed_rotation_atrisk",
						slog.String("subsystem", "cache"),
						slog.String("class", class),
						slog.String("gvr", got.GVR.String()),
						slog.String("namespace", got.Unstructured.GetNamespace()),
						slog.String("name", got.Unstructured.GetName()),
						slog.String("binding_uid_hash", redact.Digest(matchedBindingUID)),
					)
				}
			}
			setRefreshKeyHeader(wri, cacheKey, "restactions")
			stampRefreshDigest(wri, entry.ContentDigest) // #1324: the cell is served verbatim
			setStoredStageOutcomesHeader(wri, entry)     // #904
			// #710 PR-2b; #1062 — armed (the header above), for this requester.
			staleHitWritePoint(req.Context(), cacheKey, entry, lookupMiss, true)
			noteStaleWrite(cacheKey, entry.StaleDerived, true)
			serve.servedCell(cacheKey, entry, lookupMiss)
			writeResolvedJSON(wri, entry.RawJSON)
			serve.servedObjects(nil, cacheKey) // #1735: nil observer in production
			// #547 — served (zero cold navigation); if the cell is KNOWN-STALE,
			// revalidate it on demand under this requester, detached.
			revalidateKnownStale(r, req, cacheKey)
			log.Info("RESTAction successfully resolved",
				slog.String("name", got.Unstructured.GetName()),
				slog.String("namespace", got.Unstructured.GetNamespace()),
				slog.String("duration", util.ETA(start)),
				slog.String("l1", "hit"),
			)
			return
		}
		emitResolvedCacheLookup(log, "restactions", got.GVR.String(), cacheKey, false, false, 0)
		pcs.l1Hit = "miss"
	}
	serve.servedLive(coldCauseOfLookup(req.Context(), cacheHandle, cacheInputs, lookupMiss))
	serve.noteLedgerDecline(lookupMiss) // #1725
	// #1646 — this request builds the cell: later requests for the same key
	// wait for it. The flight ends where this request knows whether the cell
	// was stored: on a resolve error, or when the Put-gate chain below has
	// decided (accepted, declined or refused). The defer is the safety net for
	// every other exit.
	endBuild, build := leadBuild(joinable, joined, cacheKey)
	defer endBuild()

	// #189 — capture the cache key's generation BEFORE the resolve below. If the
	// RESTAction CR is DELETE-evicted during the (live-apiserver) resolve, the
	// tail PutIfGen refuses rather than resurrecting the pre-delete body.
	// On a cold miss the key is absent → gen 0 → the fill still inserts. #429:
	// cache-off yields a nil cacheHandle INTERFACE (CaptureGen's nil-receiver
	// safety does not cover that), and the tail never Puts then — skip the capture.
	var cacheGen0 uint64
	if cacheHandle != nil {
		cacheGen0 = cacheHandle.CaptureGen(cacheKey)
	}

	scheme := runtime.NewScheme()
	if err := apis.AddToScheme(scheme); err != nil {
		log.ErrorContext(req.Context(), "unable to add apis to scheme",
			redact.UpstreamErr(err))
		response.InternalError(wri, err)
		return
	}

	var cr v1.RESTAction
	err = runtime.DefaultUnstructuredConverter.FromUnstructured(got.Unstructured.Object, &cr)
	if err != nil {
		log.ErrorContext(req.Context(), "unable to convert unstructured to typed rest action",
			slog.String("name", got.Unstructured.GetName()),
			slog.String("namespace", got.Unstructured.GetNamespace()),
			redact.UpstreamErr(err))
		response.InternalError(wri, err)
		return
	}

	ctx := xcontext.BuildContext(withFlightNotice(api.WithOlderResponses(req.Context(), req.Header), build, false))
	// Part 1 (#268/#269) — the SA-credential ATTACH is REMOVED. Ship 0.30.166 put
	// the SA endpoint + *rest.Config on THIS per-user ctx
	// (WithInternalEndpoint/WithInternalRESTConfig) for a TLS-CA reason; that made
	// branch C and objects.getFromAPIServer (via cache.ClientConfigFor) dial tenant
	// data as the SA — the SA-serve leak. With the attach gone, a no-endpointRef
	// step's resolveOne(nil) falls to the per-user <user>-clientconfig (cert-auth,
	// apiserver-authoritative RBAC) and getFromAPIServer's ClientConfigFor dials as
	// the user. UAF stages still reach the SA endpoint via serviceAccountEndpointFn
	// (marked WithServiceAccountDial → the #267 file-backed token at the dial). The
	// TLS-CA reason is superseded by #229's owned-CA client (endpoints_tls.go).
	// 0.30.94 Edge type 3: attach the L1 key being populated so the
	// resolver can record dep edges for each inner K8s call it makes.
	// Empty cacheKey (L1 disabled, RBAC-skipped) is a no-op inside
	// WithL1KeyContext — the resolver sees an empty key and skips
	// recording.
	var staleSink *cache.StaleServeSink
	if cacheKey != "" {
		ctx = cache.WithL1KeyContextFromEpoch(ctx, cacheKey, depEpoch, cache.DepKey{
			GVR: got.GVR, Namespace: got.Unstructured.GetNamespace(), Name: got.Unstructured.GetName()})
		// #890/#893 — a resolve whose cell is not stored (refused, declined, failed)
		// leaves no edges behind; a stored cell keeps them (DepTracker.ReleaseUnstored).
		defer cache.Deps().ReleaseUnstored(ctx, cacheKey)
		// #710 PR-2b — this response is armable when its cell is stored, so its
		// resolve may be served a KNOWN-STALE content cell at once (D2, "show then
		// replace"); the sink carries the fact to the Put below (StaleDerived) and
		// the content layer's debt pushes this key once the fresh value lands.
		ctx, staleSink = cache.WithStaleServeSink(ctx, cacheKey, "restactions", staleSubjectOf(ctx))
		serve.readResolve(ctx) // #1759: the resolve's dep-gen sink is what the call read
	}
	// #83 Option A — seed THIS top-level RESTAction as an ancestor of the
	// nested-resolve descent BEFORE resolving. The #79 cycle-stop
	// (nested_call.go Step 3.5) only sees nodes registered on descent via
	// ResolveNestedCall; the OUTERMOST node (this request's own CR) was never
	// registered, so a composition RA whose allCompositionResources managed set
	// includes ITSELF recursed one full hop before the cycle detector could
	// fire — the inner self-resolve then ran its own top-level jq filter on an
	// empty `.discovery` stage (cannot iterate over: null), producing a per-item
	// stage error → decline-to-cache → permanent cold re-fan-out (~1500× per
	// /call, never converging). Seeding the node here makes the FIRST
	// self-reentry an immediate cycle-stop (1 hop, raw CR, no inner resolve, no
	// null-iterate, clean parent Put → convergence). The node string uses the
	// SAME shared derivation the cycle-stop membership-checks (nested_call.go),
	// so the seed and the check cannot drift. No-op for a non-self-referential
	// RA (the node is simply never reencountered on descent).
	ctx = cache.WithNestedResolveAncestor(ctx,
		nestedResolveNodeKey(got.GVR.Resource, got.Unstructured.GetNamespace(), got.Unstructured.GetName()))
	// R (composition-resources loopback guard) — re-seed the resolve ctx from
	// the inbound X-Snowplow-{Nested-Depth,Resolve-Ancestors} headers (TRUSTED
	// self-loopback ONLY — reseedNestedGuardsFromHeaders no-ops otherwise), so
	// the DEEPER descent's guards flow into the resolver: the next self-dispatch
	// emits depth+1 and the header ancestor set, and a deeper self-reentry stops
	// at THIS handler's HTTP-edge check (above) on the next hop. Placed AFTER the
	// #83 self-seed so the resolve ctx carries {header ancestors} ∪ {this node};
	// the depth-8 counter continues from the inbound hop's value.
	ctx = reseedNestedGuardsFromHeaders(ctx, req)
	// Ship 0.30.257 (#313) Cache-A — request-path error-aware Put-gate.
	// Install a stage-error sink on the resolve ctx (the SAME seam the
	// background refresher uses at resolve_populate.go:206). The api
	// resolver bumps it whenever it writes dict[errorKey] for a per-item
	// hard error (resolve.go error branches — UNCHANGED by #313). After
	// #313 a per-item iterator failure no longer truncates the result;
	// the partial-with-errors body is SERVED (200) but MUST NOT be
	// PERSISTED — caching a partial pins it for the TTL, so a transient
	// item failure would self-heal far slower. The Put below is gated on
	// sink.Count()==0 — exactly the 0.30.254 posture (never cache an
	// under-served result), reusing the existing sink (prior-art-in-repo,
	// no new mechanism). The request path installed NO sink before
	// 0.30.257, so this is the first request-path consumer; the resolver's
	// bump sites already existed.
	ctx, stageErrSink := cache.WithStageErrorSink(ctx)
	// #681 — the per-identity forbidden sink, sibling of the stage-error sink:
	// a result whose ONLY stage errors are certain is cached
	// (cache.DenialOnly), and an own-credential apiserver 403 is not an
	// external touch (cache.GenuineExternal).
	ctx, forbiddenSink := cache.WithPerIdentityForbiddenSink(ctx)
	// External-no-cache (proposal 2026-06-22) — install the external-touched
	// sink on the resolve ctx. The api resolver bumps it whenever a stage
	// reaches the live external fetch (httpFetchAllowingNonJSON); the Put-gate
	// below reads Count()>0 and declines to cache an external-touched result
	// (no informer/dep edge can invalidate it). Additive to the stage-error
	// sink — both gate the Put independently. nil-receiver-safe.
	ctx, extTouchedSink := cache.WithExternalTouchedSink(ctx)
	// The dispatched CR was fetched before this sink existed: a fetch that left
	// snowplow under the requester's credential marks it now (objects.Result).
	if got.RequesterDialled {
		extTouchedSink.Bump()
	}
	// #398 — sensitive-resource sink: a resolve that dispatched a core
	// v1/secrets read must not be persisted by any resolved-output Put.
	ctx, _ = cache.WithSensitiveTouchedSink(ctx)
	// 1.12.3 A-1 / R-1 — install the UAF-touched sink, third sibling of the two
	// above. Whatever bumps it, wherever that happens and however many resolver
	// frames down, the Put-gate below reads Count()>0 and declines.
	//
	// A NON-UAF RESTAction that NESTS a UAF one declares no userAccessFilter, so
	// the declaration limb (apiref.Resolve) is blind to it (asserted by
	// TestM1_DeclarationLimbIsBlindToNestedUAFChild, apiref), while its resolved
	// body still carries per-requester-narrowed rows. Two shapes, two gates:
	//   - IN-PROCESS nesting (a direct apiserver path with `resolve: true`): the
	//     child resolves under this ctx, so the refilter's execution-based bump
	//     (applyUserAccessFilterOnPig, present since 1.12.3) marks this sink.
	//   - HTTP SELF-LOOPBACK (a named snowplow endpoint calling /call): the child
	//     is a separate request and its refilter marks only that request's sink.
	//     This Put is declined by the external-touched verdict below instead —
	//     the dial is a branch-E send, which bumps extTouchedSink, and on this
	//     handler an external touch is a permanent decline.
	// TestA4_RefilterBumpsUAFTouchedSink pins that a refilter run marks the ctx
	// it runs under; no arm drives a nested in-process resolve against this sink.
	ctx, uafTouchedSink := cache.WithUAFTouchedSink(ctx)
	// v7 Step 2D — DARK shadow-parity. Install the read-only shadow context (the
	// cell's identity-free access domain D + this requester's identity + the
	// projection digest) on the resolve ctx so the dark hook inside EvaluateRBAC
	// can compare R against the live verdict on every served check the resolve
	// makes — WITHOUT changing any verdict, served byte, or cache key. Gated on
	// the observability toggle (default-off) AND cache-on; the whole derivation
	// is recover-isolated (a dark panic never crashes /call — it returns ctx
	// unchanged). No-op (ctx unchanged) in production until an observability
	// control turns the toggle on.
	ctx = installShadowParityRESTAction(ctx, &cr)
	// #443 part 2 / #904 — every RESTAction resolve reports its per-stage
	// outcomes in a header (stage names and reason codes only), outside the
	// body, so a caller can tell a half-done write sequence from a done one
	// even when the RESTAction's filter drops the error keys from the body.
	ctx, outcomes := api.WithStageOutcomes(ctx)
	readsComplete := false // #2024
	res, err := restactionsResolveFn(ctx, restactions.ResolveOptions{
		In:      &cr,
		SArc:    r.saRC,
		AuthnNS: r.authnNS,
		PerPage: perPage,
		Page:    page,
		Extras:  extras,
		// #443 part 2 — the ONE place Provenance is set: an inline body is
		// vouched for only by the caller, so its endpointRef Secrets and UAF
		// stages are read as the caller (api.ProvenanceCallerSupplied).
		Provenance:    provenanceFor(inline),
		ReadsComplete: &readsComplete,
	})
	wri.Header().Set(util.HeaderStageOutcomes, outcomes.HeaderValue())
	api.StampAge(ctx, wri.Header(), 0) // how old its oldest kept response is, if one was used
	// #1705 — an answer that failed, or whose reads the client's leaving may have
	// cut, ends here. A complete one goes on (#2024, below the encoding).
	if (err != nil || !readsComplete) && answerClientGone(ctx, req, wri, serve) {
		return
	}
	if err != nil {
		endBuild() // #1646: no cell will be stored; wake the joiners now
		// #1116 — extras that name a key the resolver writes: a 400 naming
		// the keys. Nothing was read or dialled, so there is no stale-derived
		// pass to withdraw.
		if isReservedExtrasRefusal(err) {
			serve.refused() // #1265 — refused before anything was read: not a cold serve
			WriteReservedExtrasRefusal(wri, err)
			return
		}
		// #905 (c) — an error from a stale-derived pass is withdrawn and the
		// request re-run with D2 disabled, exactly like a declined body: a write
		// held in that pass (rule a) makes a filter that needs its output fail,
		// and the fresh re-run is the one that sends the write.
		if staleWritePoint(r, wri, req, serve, staleSink, false, nil) {
			return
		}
		log.ErrorContext(ctx, "unable to resolve rest action",
			slog.String("name", cr.GetName()),
			slog.String("namespace", cr.GetNamespace()),
			redact.UpstreamErr(err))
		// #709 — a stage that failed without continueOnError is reported with
		// its upstream status (restactions.Resolve returns it typed), as the
		// widget handler already does for an apiRef error: a 404 stays a 404.
		//
		// #1429 — a `resolve: true` stage whose target's TYPE is not installed
		// is snowplow's own type-not-installed answer, as on every other route:
		// recognised by objects.Get's Go type, never by a status's shape.
		var notInstalled *statusdetails.TypeNotInstalledError
		if errors.As(err, &notInstalled) {
			response.Encode(wri, notInstalled.Status())
			return
		}
		var statusErr *apierrors.StatusError
		if errors.As(err, &statusErr) {
			// #1481 — the reason that agrees with the code
			// (credhttp.ReasonForCode): a 502 answers none.
			response.Encode(wri, credhttp.FailureStatus(int(statusErr.Status().Code), fmt.Errorf("%s", statusErr.Status().Message)))
			return
		}
		response.InternalError(wri, err)
		return
	}

	// Encode once, write once, and (if L1 is live) store the encoded
	// bytes for the next lookup. Sharing the same []byte between the
	// http.ResponseWriter write path and the cache entry is safe
	// because the cache treats RawJSON as immutable once put.
	enc := slowcall.Start(ctx, slowcall.PhaseEncode) // #1054
	encoded, err := encodeResolvedJSON(res)
	enc.End()
	// #2024 — the client can also leave during the final filter or the encoding,
	// when nothing is left to read: it is answered 499, and the finished answer
	// goes through the same store rules as any other, so the next call finds it.
	// Nothing more is written to the client. A resolve is never repeated for it.
	clientLeft := answerClientGone(ctx, req, wri, serve)
	if clientLeft && (err != nil || !storableAfterClientLeft(readsComplete, got.GVR)) {
		return
	}
	if clientLeft {
		// The lines of the chain below say that a body was served. The one line
		// about this answer is written at its end.
		log = slog.New(slog.DiscardHandler)
	}
	if readsComplete {
		// The store admits no write under a cancelled context (put_admission.go,
		// #1705: such a resolve may be cut). This one is proven whole, so its
		// cancellation says nothing about the answer. Every value on ctx (the
		// identity, the sinks, the trace) stays.
		ctx = pagebudget.Outlive(ctx)
	}
	if err != nil {
		log.ErrorContext(ctx, "unable to encode rest action response",
			slog.String("name", cr.Name),
			slog.String("namespace", cr.Namespace),
			redact.UpstreamErr(err))
		response.InternalError(wri, err)
		return
	}
	// Ship 0.30.257 (#313) Cache-A — skip the Put on ANY per-item stage
	// error. The body is already SERVED below (200 + all successful items +
	// the accumulated per-item errors); we just decline to PERSIST a
	// partial-with-errors result. Symmetric with the refresher Put-gate
	// (resolve_populate.go:242) and the 0.30.254 "never cache an under-served
	// result" posture. sink==nil is nil-receiver-safe (Count()==0). A clean
	// resolve (Count()==0) caches exactly as before.
	// 1.12.3 A-1 (SECURITY, cross-tenant) — record whether THIS RESTAction
	// declares a userAccessFilter stage on the carried Inputs, BEFORE the Put
	// chain. Two consumers read it: the decline gate at the head of the chain,
	// and (for a non-declined entry) the short UAF TTLOverride, which the
	// refresher re-Put re-derives from the SAME carried flag (C-118-6). HasUAF is
	// deliberately NOT key-folded — folding a bare boolean would not separate two
	// users' divergent narrowings anyway; the per-requester UAF SCOPE digest is
	// the 1.13.0/v7 key change.
	if cacheInputs != nil {
		cacheInputs.HasUAF = restactionHasUAFStage(&cr)
	}
	// #548 — the refresh-ARMING fact for the cold tail, declared BEFORE the
	// if/else-if Put-gate chain so the tail can read it on ALL paths. Twin of the
	// widgets.go declaration. Set true at EXACTLY ONE site: beside
	// publishIfSubscribed inside the accepted-PutIfGen block, because that is the
	// only place this dispatch creates a cell any publisher can ever announce.
	// Every decline branch below and the no-branch fall-through leave it false.
	refreshArmable := false
	// THE UAF DECLINE IS FIRST IN THE CHAIN, and the position is load-bearing.
	// In the widgets twin of this chain the external-TTL branch below also
	// WRITES (under an opt-in annotation); placing the UAF gate only in front
	// of the "genuine Put" branch would leave a UAF body reachable through it,
	// under the same shared per-binding key. A per-requester-narrowed body must
	// not be persisted by ANY branch, so the gate sits ahead of all of them.
	// (1.12.6 C9 retired the other writer this comment used to name — the
	// PARTIAL_RESULT_TTL_SECONDS bounded-partial Put on the stage-error branch;
	// that branch is now a bare decline.)
	//
	// The key this body would be stored under folds only BindingUID + RBACSubGen,
	// so a co-bound user with a DIFFERENT per-object narrowing derives the SAME
	// key and the hit path (above) would hand them these bytes verbatim. Serving
	// is unaffected — the 200 with this requester's own body is written below
	// either way; only the shared-cell write is skipped, so no other identity can
	// ever read it. Reverts in 1.13.0 when the UAF-scope digest (v7) separates
	// them in the key.
	// #424 — THE IDENTITY-CLASS RE-CHECK IS FIRST IN THE CHAIN. cacheKey was
	// minted before the resolve; if this requester's RBAC class moved since
	// (a grant/revoke landed mid-resolve), the body belongs to the NEW class
	// while cacheKey still names the OLD one, which every other old-class member
	// derives. Serve the body (it is correct for this requester), never write it.
	if cache.Inert(ctx) {
		// #443 (g) — an inert (dry-run) resolve skips the whole Put chain,
		// including the decline counters: dry-run traffic must not count as
		// a UAF, external or stage-error decline.
		log.Debug("RESTAction resolved inert (dry run); nothing persisted",
			slog.String("name", cr.Name),
			slog.String("namespace", cr.Namespace),
		)
	} else if cache.DeclineSensitivePut(ctx) {
		// #398 — the resolve read a sensitive resource (core v1/secrets): serve
		// the body, persist it nowhere. #1255 — and evict an older cell of this key
		// (a #547 demand revalidation re-enters here over one): no writer can
		// ever replace it.
		evictUnstorable(ctx, dispatchEvicter(ctx, cacheHandle, cacheKey, cacheInputs), cacheKey, cache.UnstorableSensitive)
		serve.declinedBy(cache.DeclineSensitive) // #1725
		log.Debug("RESTAction resolve read a sensitive resource; declining to cache",
			slog.String("key_hash", cacheKey),
			slog.String("effect", "body served (200); not persisted — Secret reads are always live (#398)"),
		)
	} else if drift := identityClassDriftCtx(ctx, cacheInputs); cacheHandle != nil && cacheKey != "" && drift != "" {
		noteIdentityClassDrift("restactions", drift)
		noteDeclined(ctx, cacheHandle, cacheKey, cache.DeclineClassDrift) // #1265, #1725: the key is left with no cell
		serve.declinedBy(cache.DeclineClassDrift)
		log.Debug("RESTAction requester's RBAC class moved during the resolve; declining to cache",
			slog.String("key_hash", cacheKey),
			slog.String("drift", drift),
			slog.String("effect", "body served (200) for this requester; not persisted under the pre-resolve key (#424)"),
		)
	} else if reason := uafDeclineReason(cacheInputs, uafTouchedSink); reason != "" {
		declineUAFPut(cacheInputs, uafTouchedSink) // bumps the class counter
		// #1255 — the same class-driven gate as the refresher's: an older cell of
		// this key can never be replaced, so it is evicted.
		evictUnstorable(ctx, dispatchEvicter(ctx, cacheHandle, cacheKey, cacheInputs), cacheKey, cache.UnstorableUAF)
		serve.declinedBy(cache.DeclineUAFIdentityFree) // #1725
		// DEBUG, not WARN: this fires on EVERY /call of a UAF RA and
		// LOG_LEVEL=warn is the production floor — a WARN here would flood.
		// snowplow_restactions_uaf_put_declined_total carries the rate.
		log.Debug("RESTAction resolve is userAccessFilter-narrowed; declining to cache (per-requester narrowing is not folded into the key)",
			slog.String("name", cr.Name),
			slog.String("namespace", cr.Namespace),
			slog.String("key_hash", cacheKey),
			slog.String("uaf_reason", reason),
			slog.Int64("uaf_touches", uafTouchedSink.Count()),
			slog.String("effect", "body served (200) narrowed for THIS requester; not persisted — a co-bound user would key onto the same cell and be served these rows (1.12.3 A-1; 1.13.0 folds the UAF scope into the key)"),
		)
	} else if verdict := cache.PutGateVerdict(cache.PutGateSinks{Stage: stageErrSink, Forbidden: forbiddenSink, External: extTouchedSink}, "restactions"); !verdict.Store() {
		// The shared Put-gate verdict (cache.PutGateVerdict): a declared write
		// (#903 F1), the requester's identity in the body (#1795), a stage error
		// that is not certain (#681), a genuine external touch. Each
		// reason keeps its own log and counter.
		// #1255 — a PERMANENT decline also evicts an older cell of this key (a
		// #547 demand revalidation re-enters here over a resident known-stale
		// one): no writer can ever replace it. A transient one keeps it.
		evictOnPermanentDecline(ctx, dispatchEvicter(ctx, cacheHandle, cacheKey, cacheInputs), verdict, cacheKey)
		serve.declinedBy(cache.DeclineReasonOfPut(verdict.Reason())) // #1725
		switch verdict.Reason() {
		case cache.PutReasonDeclaredWrite:
			// DEBUG: designed, and it fires on every /call of a write RESTAction.
			log.Debug("RESTAction declares a write stage; declining to cache",
				slog.String("name", cr.Name),
				slog.String("namespace", cr.Namespace),
				slog.String("effect", "body served (200); not persisted — every /call runs its write (#903 F1)"),
			)
		case cache.PutReasonRequesterIdentity:
			// DEBUG: designed, and it fires on every /call of such a RESTAction.
			log.Debug("RESTAction's answer contains the caller's identity; declining to cache",
				slog.String("name", cr.Name),
				slog.String("namespace", cr.Namespace),
				slog.String("effect", "body served (200); not persisted — a resolve:true stage reaches a widget that declares identityContext, and this cell is shared by every caller with the same permissions (#1795)"),
			)
		case cache.PutReasonStageError:
			// #681 — a result whose ONLY stage errors are certain
			// (cache.DenialOnly) is NOT declined here: it is correct and
			// deterministic for this requester's binding-set class, carries an
			// identity-free error body, and is cached below.
			//
			// A bare decline: the partial body is SERVED (written below) and not
			// persisted, so a transient item failure self-heals on the next
			// resolve. 1.12.6 C9 retired the D bounded-partial Put that used to
			// sit here (PARTIAL_RESULT_TTL_SECONDS, default-off, never enabled on
			// any deployment): a partial-with-errors body is exactly the kind of
			// wrong content the C4 terminal semantics and the C5 lifetime bound
			// exist to keep OUT of L1, and a second, parallel TTL layer for it was
			// one more mechanism to reason about for no measured gain.
			//
			// DEBUG, not WARN (#1882): the failed stage wrote its own line at its
			// level, and this one repeats on every visit, because nothing is
			// stored. snowplow_customer_serves_declined_total{reason=stage_error}
			// (serve.declinedBy above) counts every case.
			log.DebugContext(ctx, "RESTAction served with per-item stage error(s); declining to cache the partial result",
				slog.String("name", cr.Name),
				slog.String("namespace", cr.Namespace),
				slog.Int64("stage_errors", stageErrSink.Count()),
				slog.String("effect", "partial body served (200); not persisted — transient item failures self-heal on next resolve"),
			)
		case cache.PutReasonExternal:
			// External-no-cache (proposal 2026-06-22) — the resolve touched a
			// genuine external endpoint (no informer/dep edge to invalidate it).
			// #681 C2: an own-credential apiserver 403 is not one.
			// Serve the body (already encoded above) but DECLINE the Put so every
			// /call re-fetches the external API live (fresh). Declining the Put
			// also declines the self-dep Record below — an external RA never
			// enters the DepTracker. BumpExternalSkippedPut is the process-wide
			// "did the gate fire?" falsifier.
			cache.BumpExternalSkippedPut()
			log.WarnContext(ctx, "RESTAction touched an external endpoint; declining to cache (external data has no dep edge to invalidate)",
				slog.String("name", cr.Name),
				slog.String("namespace", cr.Namespace),
				slog.Int64("external_touches", extTouchedSink.Count()),
				slog.String("effect", "body served (200); not persisted — external API re-fetched live on every /call"),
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
	} else if cacheHandle != nil && cacheKey != "" && serveFromCacheEligible(cacheInputs) {
		// #95 SECURITY (A4 populate side, customer path) — sibling of the
		// widgets.go Put-gate + seed FIX-C: a re-derived BindingUID of "" must
		// NOT POPULATE the shared empty-identity cell (the refresher + SSE
		// subscription readers would otherwise deliver it — a "" BindingUID does
		// NOT make cacheKey==""). The request still served its own content; it
		// just never writes the shared cell. serveFromCacheEligible (helpers.go).
		//
		// Ship 0.30.188 — diagnostic slog: emit the per-user-fallback
		// Put site's cache key + components symmetrically with widgets.go.
		emitDispatchCacheKeyDiag(log, "per_user_fallback_put", req.Context(),
			cacheKey, cacheInputs, "restactions",
			got.GVR.Group, got.GVR.Version, got.GVR.Resource,
			got.Unstructured.GetNamespace(), got.Unstructured.GetName(),
			perPage, page, extras)
		// #561 — reaching here NO LONGER means the body is un-narrowed.
		//
		// It used to: the UAF gate at the head of this chain declined every
		// narrowed body, so the TTL override below could only ever have been a
		// no-op on this path. #561 scoped the decline to identity-free classes
		// and restactions is identity-bound, so a per-requester narrowed body
		// now reaches this Put by design — safely, because the key folds the
		// requester's full binding set (#423) and two requesters with divergent
		// narrowings cannot share it (#588).
		//
		// That makes the cap below load-bearing rather than decorative, so the
		// stamp has to be COMPLETE. The declaration limb was stamped before the
		// chain (restactionHasUAFStage); the OBSERVED limb is stamped here,
		// because an RA that declares no userAccessFilter of its own but NESTS
		// one produces a narrowed body no declaration can see — and without this
		// the cell would inherit the full store TTL.
		if cacheInputs != nil && uafTouchedSink.Count() > 0 {
			cacheInputs.HasUAF = true
		}
		{
			// #189 — generation-guarded write. Refuse (do not resurrect a pre-
			// delete body) if a DELETE-eviction bumped the key's generation during
			// the resolve; a cold fill (key absent, gen 0) still inserts.
			noteCustomerPut(cacheKey, "putifgen", staleSink.StaleDerived())
			// scope-waiver:TTLOverride: a permission-filtered cell lives the standard store lifetime (#1651): an RBAC change rotates its key and a listed-object change dirties it, so no per-entry bound is needed.
			put := cacheHandle.PutResolvedIfGenOutcome(ctx, verdict, cacheKey, &cache.ResolvedEntry{
				RawJSON:       encoded,
				Inputs:        cacheInputs,
				StaleDerived:  staleSink.StaleDerived(),        // #710 PR-2b
				StageOutcomes: storableStageOutcomes(outcomes), // #904
			}, cacheGen0)
			putStored := put.Stored()
			// #189 — the dep Record + the /refreshes publish run ONLY on an
			// accepted write. A refused PutIfGen (a DELETE-eviction bumped the gen
			// during the resolve) stored no cell, so — exactly like the declined
			// branches above (1.12.3 A-1) — there is nothing to dep-track and
			// nothing to announce.
			if putStored && verdict.DenialOnly() {
				cache.RecordDenialOnlyPut(cache.DenialOnlyPutSiteCallRA) // #681
			}
			if putStored {
				// 0.30.8: record the self-dep so a DELETE on this RestAction
				// CR evicts the cached entry, and an UPDATE re-resolves it.
				// Inner-K8s-call deps (edge type 3) are NOT recorded at this
				// tag — that would require a *RecordingDeps context threaded
				// through resolve.go, which is deferred to a future sub-ship.
				// TTL remains the outer safety net for changes the dep
				// tracker cannot see.
				//
				// 0.30.9 Sub-scope B: ensure the informer for got.GVR is
				// registered BEFORE recording the dep. Without this, a
				// previously-unseen RestAction GVR would record a forward
				// edge whose DELETE/UPDATE events the watcher never wires.
				ensureWatcherInformerForGVR(ctx, got.GVR)
				cache.Deps().Record(ctx, cacheKey, got.GVR, got.Unstructured.GetNamespace(), got.Unstructured.GetName())

				// #62: GENUINE cold-dispatch Put (this else-if guarantees a real
				// Put + dep-Record — never the stage-error / external-skip declines
				// above). If a /refreshes connection is already armed for this key
				// (it re-armed after a TTL-eviction, and this cold-fill replaces the
				// evicted entry), announce the fill so the viewer's frame goes fresh
				// now instead of waiting for the next churn. No-op when unarmed.
				// #1321 — and only when the Put changed the stored bytes.
				publishIfSubscribed(cacheKey, put)

				// #548 — ARM the browser here, and ONLY here, on the cold path.
				// This block is the one place a cold RESTAction dispatch stores a
				// cell, so its key is the only cold-path key a publisher can ever
				// announce: this publishIfSubscribed now, or the refresher's
				// PublishRefresh on a later dep-change (which can only replace a
				// cell that EXISTS). Set AFTER the Put so the fact tracks the
				// write, not the intention.
				refreshArmable = true
			}
		}
	}

	endBuild() // #1646: the Put-gate chain has decided; joiners re-read L1 now
	if clientLeft {
		if refreshArmable { // stored: a stale-derived cell is replaced soon, as after any answer
			staleWritePoint(r, wri, req, serve, staleSink, true, encoded)
		}
		xcontext.Logger(ctx).DebugContext(ctx, clientLeftStoreLine,
			slog.String("name", cr.Name),
			slog.String("namespace", cr.Namespace),
			slog.Bool("stored", refreshArmable),
		)
		return
	}
	log.Info("RESTAction successfully resolved",
		slog.String("name", cr.Name),
		slog.String("namespace", cr.Namespace),
		slog.String("duration", util.ETA(start)),
		slog.String("l1", "miss"),
	)

	// #548 — arm ONLY a response backed by a stored cell. This line serves ALL
	// non-HIT paths, and before #548 it stamped the header on every one of them,
	// including each cache-key-bearing decline branch above (Secret-read,
	// identity-class drift, UAF, stage error, external touch, the
	// empty-BindingUID fall-through, and a refused PutIfGen): the browser
	// subscribed to a key with NO cell and NO possible publisher and waited
	// forever. Twin of the widgets.go tail. The inert branch was already safe for
	// a different reason — it mints no key at all (dispatchCacheLookupKey).
	// #710 PR-2b — a stale-derived body is written only behind an accepted Put
	// + the armed header (+ an owed-push mark); otherwise re-run fresh.
	if staleWritePoint(r, wri, req, serve, staleSink, refreshArmable, encoded) {
		return
	}
	if staleSink.StaleDerived() {
		serve.staleInputResolve() // #1265: the absent cell's live resolve was served a stale input
	}
	setRefreshKeyHeaderIfArmable(wri, cacheKey, "restactions", refreshArmable)
	stampRefreshDigest(wri, func() string { return cache.AnswerDigest(encoded, storableStageOutcomes(outcomes)) }) // #1324, #1319: the stored and written answer
	serve.quietInputResolve()
	noteStaleWrite(cacheKey, staleSink.StaleDerived(), refreshArmable)
	writeResolvedJSON(wri, encoded)
	serve.servedObjects(ctx, cacheKey) // #1735: nil observer in production
}
