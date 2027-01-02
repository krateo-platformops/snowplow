// Package apiref resolves a widget's apiRef: it fetches the referenced
// RESTAction object and resolves it (through the restactions resolver),
// returning the resulting data dictionary for the widget to consume.
package apiref

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync/atomic"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/client-go/rest"
)

type ResolveOptions struct {
	RC      *rest.Config
	ApiRef  templatesv1.ObjectReference
	AuthnNS string
	PerPage int
	Page    int
	// Cursor (#874) — the data source's continuation token for THIS page (see
	// widgets.ResolveOptions.Cursor). A cursor page is not a function of
	// (perPage, page): it is resolved page-keyed, bypassing the Ship-4a
	// full-list serve and the seed resolve memo (both keyed by page alone).
	Cursor string
	Extras map[string]any
	// ReadsComplete (#2024) is passed to every run of the RESTAction, one after the
	// other under one cancellation, so the last run's answer holds for all of them:
	// a caller still there after it was there during the earlier ones. It stays as
	// it was when nothing ran (no apiRef, or a slice of a stored full list).
	ReadsComplete *bool
}

// shouldServeRAFullList is the SINGLE gate for the Ship-4a page-independent
// RAFullList serve at the apiRef chokepoint (single-derivation site so the
// decision is stated + tested once). It is true iff ALL hold:
//
//   - the request is PAGINATED (perPage>0 && page>0) — Ship 4a serves only a
//     bounded page window from the shared full list; an unpaginated (0,0)
//     resolve IS the first-sight that populates it and must not re-enter here;
//   - the cache is ON (cache.ResolvedCacheEnabled()) — flag-off (CACHE_ENABLED
//     =false) this is byte-identical to pre-4a (raFullListServe would decline
//     anyway; short-circuiting here keeps the pre-4a path clean);
//   - this resolve is NOT the boot prewarm DISCOVERY WALK.
//
// #42 Option-2 (boot-seed cold-dashboard enabler) — the last conjunct. The
// discovery walk stamps ctx cache.WithFallthroughScope(ScopeBootPrewarmWalk)
// (phase1_walk.go withPhase1SAContext — a plain context value that propagates
// UNCHANGED into this nested apiRef resolve; the resolver packages never
// re-stamp it). Ship-4a's
// first-sight resolves the RA UNPAGINATED (resolveRA(fullCtx,0,0) at
// ra_full_list.go:347) to establish the byte-verify sliceability verdict — which,
// for the 60K-composition compositions-panel RA, is a whole-GVR materialization
// (~22-28 s each, 4× per re-walk = ~411 s, blowing the PHASE1_TIMEOUT budget so
// the per-cohort first-nav seed never starts in budget → the first-nav latch
// never fires → per-cohort dashboard cells cold for the ~7 min backstop window).
// The nav-STRUCTURE harvest needs ONLY the widget's bounded page-1
// resourcesRefs.items[] (child nav endpoints), NOT composition DATA, and has no
// use for a serve-time page-independent slice cache. Excluding it here falls
// straight through to the page-keyed resolveRA(ctx, PerPage, Page) in Resolve,
// at the walk's own pagination for that widget (#966: the slice its ref
// declares — the walk resolves and keys each cell with the same pagination).
//
// SCOPE-PRECISE, NOT a resource/scale special-case (feedback_no_special_cases):
// the exclusion reads the EXISTING generic discovery-walk scope marker, so ANY
// GVR resolved by the discovery walk skips 4a first-sight (no benchapps/50K
// literal). It is deliberately NARROWER than BackgroundResolveFromContext: a
// per-user (foreground) /call never carries this scope AND the REFRESHER
// (resolveOnceProd → WithBackgroundResolve, resolve_populate.go:367) is NOT
// stamped ScopeBootPrewarmWalk, so the refresher's serve-time full-list re-pin is
// UNTOUCHED — only the discovery walk (which has no use for the slice cache) is
// suppressed. The serve-time slice cache is populated by the first real
// foreground /call, exactly as before this change.
// IsPaginatedResolve is the SINGLE pagination predicate that gates the Ship-4a
// full-list machinery: 4a serves a bounded page window from a shared full list,
// so it is meaningful ONLY for a paginated resolve (perPage>0 && page>0). An
// unpaginated resolve (0,0 / -1,-1) consumes the whole list wholesale (e.g. a
// Statistic/Tag widget counting `list:`) and gains nothing from the slice cache.
//
// #130 F4 Option 2 reuses this exact predicate at the seed to SKIP
// seedRAFullListForWidget for an unpaginated-consuming widget — the second full
// ~18s benchapps materialization that only ever pinned a slice cache the
// widget's own unpaginated /call would never engage. Data-derived (reads
// pagination only, never widget-kind — feedback_no_special_cases). Exported so
// the seed and the serve gate share ONE derivation and cannot drift.
func IsPaginatedResolve(perPage, page int) bool {
	return perPage > 0 && page > 0
}

// bumpUAFSinkIfDeclared marks the enclosing resolve as userAccessFilter-narrowed
// when the apiRef'd RESTAction declares a UAF stage. Extracted as a named
// function (rather than inlined at the one call site) so the A-1/R-1 falsifier
// can drive the REAL predicate-to-bump wiring with a real sink on ctx, without
// standing up objects.Get and a live RA fetch just to observe one bump.
//
// nil ra and a ctx with no sink are both no-ops.
func bumpUAFSinkIfDeclared(ctx context.Context, ra *templatesv1.RESTAction) {
	if ra.HasUserAccessFilterStage() {
		cache.BumpUAFTouched(ctx)
	}
}

// bumpAccessSinkIfDeclared marks the enclosing resolve as holding a
// caller-specific access verdict when the apiRef'd RESTAction declares an
// access stage (#1730). nil ra and a ctx with no sink are no-ops.
func bumpAccessSinkIfDeclared(ctx context.Context, ra *templatesv1.RESTAction) {
	if ra.HasAccessStage() {
		cache.BumpAccessTouched(ctx)
	}
}

// DeclaresExternalEndpoint reports, BEFORE any resolve, that Resolve(ctx, …)
// for this ref would dispatch at least one api[] stage against a named
// EndpointRef — an endpoint outside the apiserver, reached over HTTP (#594).
//
// It is the boot seed's COST-CLASS probe and NOTHING else: the seed uses it to
// order external-backed widget units LAST within their identity rank, so that a
// seed cut short by pipGlobalTimeout loses the units that can never publish and
// carry the shortest TTL (see RESTAction.HasExternalEndpointStage). It never
// skips a unit, so an answer that is wrong in either direction costs ordering,
// never coverage — which is why every failure path below answers false rather
// than guessing.
//
// EXACTNESS. It makes the SAME objects.Get under the SAME ctx and the SAME
// conversion as Resolve, so it sees exactly the RESTAction Resolve would load.
// The read is INFORMER-ONLY (cache.WithInformerOnlyReads): this runs once per
// harvested widget during the seed's precompute pass, and it must not become a
// burst of apiserver GETs on the readiness path — the very cost it exists to
// contain. A miss therefore answers false and the unit keeps its ordinary
// first-nav position.
//
// NOT A GATE. Nothing downstream reads this: the resolve, the Put, the dep
// Record and every counter are untouched. Contrast #403's pre-resolve skip,
// which used a sibling predicate to DROP units and became load-bearing on a
// gate that later moved (see the waiver lesson in #591) — ordering cannot,
// because the full unit set is still attempted whenever the budget allows.
func DeclaresExternalEndpoint(ctx context.Context, ref templatesv1.ObjectReference) bool {
	if ref.Name == "" || ref.Namespace == "" {
		return false
	}
	res := objects.Get(cache.WithInformerOnlyReads(ctx), ref)
	if res.Err != nil || res.Unstructured == nil {
		return false
	}
	ra, err := convertToRESTAction(res.Unstructured.Object)
	if err != nil {
		return false
	}
	return ra.HasExternalEndpointStage()
}

func shouldServeRAFullList(ctx context.Context, perPage, page int) bool {
	if !IsPaginatedResolve(perPage, page) || !cache.ResolvedCacheEnabled() {
		return false
	}
	if fs := cache.FallthroughScope(ctx); fs != nil && fs.Path == cache.ScopeBootPrewarmWalk {
		return false
	}
	return true
}

func Resolve(ctx context.Context, opts ResolveOptions) (map[string]any, error) {
	if opts.ApiRef.Name == "" || opts.ApiRef.Namespace == "" {
		return map[string]any{}, nil
	}

	// #411 — the dep-event epoch this resolve's body is fresh AS OF, taken
	// BEFORE the first read (the RESTAction fetch below). It stamps a memo entry
	// this resolve produces. The enclosing resolve's dep-gen sink startSeq
	// (the widget resolve's entry, #375) is earlier still and preferred — the
	// conservative choice; the local epoch is the fallback for a ctx with no sink.
	memoStamp, ok := cache.DepGenStartSeqFromContext(ctx)
	if !ok {
		memoStamp = cache.DepGenEpochNow()
	}

	res := objects.Get(ctx, opts.ApiRef)
	if res.Err != nil {
		// Task #272 / 0.30.251 — error-type preservation. Pre-fix,
		// the apiref boundary stripped the upstream apiserver status
		// code with `fmt.Errorf("%s", res.Err.Message)`. The downstream
		// dispatcher's `errors.As(err, *apierrors.StatusError)` check
		// (widgets.go:228-234) then failed and ALL apiRef-resolve
		// errors landed in `response.InternalError` → HTTP 500,
		// regardless of the apiserver's actual response code.
		//
		// Architect trace task-262-s8-cj-tablist-trace-2026-06-09.md
		// §3.3 documents the symptom: a cj `restactions:get` 403 from
		// the apiserver became an HTTP 500 on the SPA wire, so the
		// frontend could not distinguish "you lack permission" from
		// "snowplow exploded" and rendered .ant-result-error.
		//
		// Fix: reconstruct an `*apierrors.StatusError` from the code
		// already preserved in `res.Err` (objects.Get's apiserver
		// branch faithfully sets res.Err.Code per apierrors.IsForbidden
		// / IsNotFound — see internal/objects/get.go:209-214), then
		// wrap with `%w` so the dispatcher can recover the code via
		// errors.As. The wrapped chain also preserves the upstream
		// message + adds a `apiref resolve <group>/<resource>/<name>`
		// context prefix for log-side observability.
		statusErr := errorFromResult(res, opts.ApiRef)
		// #1476 — a Forbidden for the ctx identity (objects.Get decided it)
		// stays an expected per-identity deny on its way to the widget's log
		// site. The mark unwraps, so the StatusError chain is unchanged.
		if res.PerIdentityDenied {
			statusErr = api.MarkPerIdentityDenied(statusErr)
		}
		wrapped := fmt.Errorf("apiref resolve %s/%s/%s: %w",
			res.GVR.Group, res.GVR.Resource, opts.ApiRef.Name, statusErr)
		// Falsifier slog WARN: the runtime artifact tester / observer
		// uses to verify the StatusError chain is preserved. Single
		// emission per apiref error — no per-request fan-out.
		if log := xcontext.Logger(ctx); log != nil {
			log.Log(ctx, api.FailureLevelOf(ctx, slog.LevelWarn,
				"widget.apiRef.read\x00"+opts.ApiRef.Namespace+"/"+opts.ApiRef.Name, statusErr),
				"apiref.resolve.error_preserved",
				slog.Int("upstream_code", res.Err.Code),
				slog.String("upstream_reason", string(res.Err.Reason)),
				slog.String("gvr_group", res.GVR.Group),
				slog.String("gvr_resource", res.GVR.Resource),
				slog.String("name", opts.ApiRef.Name),
				slog.String("namespace", opts.ApiRef.Namespace),
				redact.UpstreamErr(statusErr), // #1708: err.deny_by names who decided a 401/403
			)
		}
		return map[string]any{}, wrapped
	}

	ra, err := convertToRESTAction(res.Unstructured.Object)
	if err != nil {
		// #1889 — the object is not a RESTAction: an error, never the result of
		// resolving the part of it that did convert.
		return map[string]any{}, fmt.Errorf("apiref resolve %s/%s/%s: not a valid RESTAction: %w",
			res.GVR.Group, res.GVR.Resource, opts.ApiRef.Name, err)
	}

	// 1.12.3 A-1 / R-1 (SECURITY, cross-tenant) — THE PRODUCTION BUMP FOR THE
	// WIDGET CARRIER, and this is the frame where it has to happen.
	//
	// The widgets/widgetContent Put sites gate on cache.UAFTouchedSink, but they
	// cannot detect a userAccessFilter themselves: a widget CR declares none, and
	// the RA that does sits several resolver frames below them. THIS function is
	// the apiRef chokepoint — every widget→RESTAction read funnels through it, and
	// it is the FIRST frame holding the typed RA, so it is the first place the
	// declaration is visible at all. Bumping here makes the sink non-empty for the
	// whole enclosing widget resolve, so the widget's Put declines.
	//
	// THE DECLARATION LIMB, ONE OF TWO. The refilter has its own,
	// execution-based bump (cache.BumpUAFTouched at the top of
	// applyUserAccessFilterOnPig, internal/resolvers/restactions/api/refilter.go;
	// TestA4_RefilterBumpsUAFTouchedSink pins that a refilter run marks the ctx
	// it runs under). Both shipped
	// in 1.12.3 (PR #173). The nested-chain case — a parent RA that declares
	// nothing but consumes a UAF child — is invisible to THIS bump (pinned by
	// TestM1_DeclarationLimbIsBlindToNestedUAFChild in this package). What
	// covers it depends on the shape:
	//   - IN-PROCESS nesting (a direct apiserver path with `resolve: true`): the
	//     child resolves under the outer resolve's ctx, so the refilter's bump
	//     marks the outer sink.
	//   - HTTP SELF-LOOPBACK (a named snowplow endpoint calling /call — TestM1's
	//     fixture shape): the child is a separate request and the refilter's
	//     bump marks only that request's sink. The outer Put is declined by the
	//     external-touched gate instead (the dial bumps the ExternalTouchedSink),
	//     except for a widget that opts into
	//     krateo.io/external-cache-ttl-seconds, whose verdict turns an
	//     external-only decline into a store.
	// The two UAF bumps are COMPLEMENTARY, not duplicates, and both are wanted:
	//   - THIS bump is declaration-based and fires whenever an apiRef'd RA
	//     DECLARES a UAF stage — even if the refilter then narrows nothing (an
	//     empty result set still means the body is requester-dependent), and even
	//     if a future short-circuit skips the refilter for some input.
	//   - THE REFILTER'S bump is execution-based and fires wherever a refilter
	//     actually runs under this ctx, including an in-process nested RA→RA
	//     hop that does not pass through apiref.
	// Double-bumping is harmless: the gate reads Count()>0, never an exact count.
	//
	// No-op when no sink is installed on ctx (BumpUAFTouched is nil-safe), so
	// every path that does not cache is byte-unchanged.
	bumpUAFSinkIfDeclared(ctx, &ra)
	// #1730 — the access limb, a SEPARATE sink: a RESTAction that declares an
	// access stage puts the CALLER's RBAC verdict in its body, which no
	// identity-free cell may store. Not the UAF sink (that one drives the UAF
	// short TTL; the verdict needs none, its key rotates on an RBAC change).
	bumpAccessSinkIfDeclared(ctx, &ra)

	// resolveRA is the page-keyed resolve seam: it runs the SAME
	// restactions.Resolve pipeline at the given pagination and returns the RA
	// Status map. A fresh shallow copy of the RA (Status reset) is resolved
	// each call so the unpaginated + page-keyed resolves of Ship 4a's
	// byte-verify do not clobber each other's Status (restactions.Resolve
	// mutates In.Status in place).
	//
	// The rctx parameter lets Ship 4a swap the L1-key context for the
	// UNPAGINATED resolve so the RA's inner-call dep edges attach to the
	// RAFullList key (the cell the refresher re-resolves + re-pins on a
	// dirty-mark). Dep recording is idempotent (sync.Map LoadOrStore), so a
	// page-keyed resolve under the widget's own L1 key and an unpaginated
	// resolve under the RAFullList key coexist safely.
	//
	// resolveRAEncoded also returns the exact bytes the Status map was decoded
	// from (#883 F4: what the resolve memo stores); resolveRA drops them.
	resolveRAEncoded := func(rctx context.Context, perPage, page int) (map[string]any, []byte, error) {
		local := ra
		local.Status = nil
		raopts := restactions.ResolveOptions{
			In:      &local,
			SArc:    opts.RC,
			AuthnNS: opts.AuthnNS,
			PerPage: perPage,
			Page:    page,
			Extras:  opts.Extras,
			// #874 — a non-empty cursor skips 4a (below), so it only ever
			// reaches the page-keyed resolve of the requested page.
			Cursor:        opts.Cursor,
			ReadsComplete: opts.ReadsComplete,
		}
		_, tree, exact, rerr := restactions.ResolveStatusTree(rctx, raopts)
		if rerr != nil {
			return nil, nil, rerr
		}
		// #1079 — the RESTAction's filter output is already a Go tree; the
		// bytes in Status.Raw were encoded from it a moment ago. When the tree
		// is exactly what decoding those bytes yields, take it instead of
		// re-parsing them (on run 20's refresher that decode was ~12% of all
		// CPU). Otherwise decode, as always.
		if exact {
			return tree, local.Status.Raw, nil
		}
		return rawExtensionToMapEncoded(local.Status)
	}
	resolveRA := func(rctx context.Context, perPage, page int) (map[string]any, error) {
		m, _, err := resolveRAEncoded(rctx, perPage, page)
		return m, err
	}

	// #130 F4 — the RA-resolve memo. Installed on the boot-seed context
	// (cache.WithSeedResolveMemo in withCohortSeedContext) and, since #598, on
	// the refresher's re-resolve context (resolveAndPopulateL1); nil (a strict
	// no-op) on the user /call path and the discovery walk, so the REQUEST path
	// is provably untouched (C-F4-8; joinShare, below, is another memory). #598 uses the same mechanism for the same
	// reason on a different caller: one dirty-mark burst re-resolves the same
	// RESTAction once per widget sharing it (44 widgets on one RA at the hottest
	// coordinate on 057). The memo collapses the
	// ~71 statistics/tag widgets that share a small set of heavy RESTActions
	// (compositions-list / dashboard-data — ~18s of gojq over the 60K benchapps
	// array each) to ONE real resolve per distinct (RA, identity, page, extras)
	// within the pass. Keyed by the FULL RBAC-determining identity (username +
	// sorted groups off ctx — the same tuple refilter/ra_full_list
	// read to FILTER the list) so a hit is only ever served to a caller who would
	// compute a byte-identical body; dropping identity would leak cohort A's
	// RBAC-filtered body to cohort B (C-F4-4, proven RED by the divergent-output
	// arm). The memo wraps BOTH the 4a serve and the page-keyed fallthrough: the
	// key includes (perPage, page), so the unpaginated first-sight (0,0), the 4a
	// paginated serve, and any page-keyed fallthrough occupy distinct memo slots
	// and never cross-serve.
	// l1Key is the WIDGET cell's key this resolve populates (set by the widgets
	// dispatcher / seedOneWidget before it calls apiref.Resolve). It anchors
	// BOTH the edge-3 memo capture and the memo-hit replay.
	l1Key := cache.L1KeyFromContext(ctx)

	memo := cache.SeedResolveMemoFromContext(ctx)
	if opts.Cursor != "" {
		memo = nil // #874: the memo key has no cursor dimension
	}
	outcomesCtx := ctx
	// serveStored hands out an answer that another resolve has stored, as if this one had
	// computed it.
	serveStored := func(body map[string]any, deps []cache.DepKey, states []cache.EdgeNarrowState, stamp uint64,
		layers cache.LayeredSources, effects cache.PutGateEffects) map[string]any {
		// #912 N1 — a hit is indistinguishable from the resolve it replaces:
		// replay what the producer recorded on the Put-gate sinks (stage
		// errors, per-identity forbiddens, external touches and the declared-
		// write mark, UAF refilters) onto THIS caller's sinks, so every Put rule
		// judges the memo-served body exactly as it judged the producer's.
		effects.Replay(ctx)
		// #1319 — and report the producer's stage outcomes as this
		// resolve's, so the widget cell the hitter stores (and its /call
		// header) reads exactly what the producer's did.
		api.ReplayStageOutcomes(ctx, effects.StageOutcomes)
		// #1569 — and note the producer's failures in THIS cell's
		// failure-log round (no line is logged: nothing ran), so the round
		// does not end as a success that wipes the cell's notes and the
		// cell's next real resolve logs an unchanged failure at DEBUG.
		api.ReplayFailures(ctx, effects.Failures)
		// #1883 — the lists the producer named and does not depend on.
		cache.ReplayUnreadLists(ctx, l1Key, effects.UnreadLists)
		// #277 / edge-3: replay the deps captured when this body was first
		// produced onto THIS widget's L1 key, so a memo-served widget cell
		// carries the same backing-GVR edges a real resolve would have
		// recorded (else it goes stale on a backing mutation). Load decodes
		// the stored bytes afresh (#883); safe to hand straight back.
		//
		// #411 C1: replay AS OF the entry's stamp, so this resolve's own
		// Put-check judges the reused deps from when the body was produced,
		// not from this resolve's entry. That closes the torn
		// [depEventSeq.Add → bucket stamp] window, where this resolve's
		// startSeq already counts an event whose bucket stamp this Load
		// did not yet see.
		//
		// #765 B: and carry the producer's per-edge interest states, so a
		// sibling narrows exactly when the producer did (a memo body is the
		// same RESTAction output the producer's read set was derived for).
		cache.Deps().ReplayEdgesAsOfWithStates(ctx, l1Key, deps, states, stamp, cache.ReplaySiteMemo)
		// #406: the body is a slice of the raKey version(s) the producer sliced —
		// carry them to THIS widget's Put too, so it is checked and recorded like
		// the producer (the memo-HIT seed driver).
		cache.ReplayRAFullListSlices(ctx, layers)
		return body
	}
	// #1646 — while the first-login lane works on this person, their answers are computed
	// once (cache/first_login_share.go). Whoever has that memory needs none of a pass.
	run, shared, sameRights := joinShare(ctx, res, opts, serveStored)
	if shared != nil {
		return shared, nil
	}
	if run != nil {
		memo = nil
		defer run.End(ctx)
	}
	var memoKey string
	var capBuf *[]cache.DepKey
	var layerMark, copiesMark int
	// #398 — the producing resolve's own sensitive-read sink (a child: every bump
	// still reaches the caller's sink, so the caller's Put declines as before).
	var memoSensitive *cache.SensitiveTouchedSink
	// #912 N1 — the producing resolve's own Put-gate sinks (children: every bump
	// still reaches the caller's sinks), so the memo stores what it recorded and
	// a hit replays it.
	var memoEffects *cache.PutGateCapture
	// memoProduce is the miss's measurement-only in-flight record.
	var memoProduce *cache.MemoProduce
	// #1319 — the producing resolve's own stage outcomes (a child collector),
	// stored with the memo entry; outcomesCtx is the caller's ctx, whose
	// collector a hit (or the producer, when it returns) reports into.
	var memoOutcomes *api.StageOutcomes
	// #1569 — the producing resolve's failures in this cell (see the hit).
	var memoFailures *api.FailureCapture
	if memo != nil {
		username, groups := identityForMemo(ctx)
		memoKey = memo.Key(opts.ApiRef.Namespace, opts.ApiRef.Name,
			username, groups, rbacClassForMemo(username, groups), cache.HashExtras(opts.Extras), opts.PerPage, opts.Page)
		// #411: Load serves the entry only if none of its captured deps moved
		// since the entry's stamp (the producer's entry epoch). A dep that moved
		// after the body was produced but before THIS resolve's entry is
		// invisible to this resolve's own #375 Put-check, so a stale entry is a
		// MISS here: fall through, resolve fresh, and storeMemo replaces it.
		if body, deps, states, stamp, layers, effects, ok := memo.LoadLayeredWithStates(memoKey, l1Key); ok {
			return serveStored(body, deps, states, stamp, layers, effects), nil
		}
		// MEASUREMENT ONLY: this miss's produce is in flight until Resolve
		// returns. A produce of the same memo key starting meanwhile would
		// have joined it, and counts as a would-join if the body this produce
		// stores passes the memo's freshness rule when it ends
		// (cache.SeedResolveMemo.BeginProduce). Nothing joins.
		memoProduce = memo.BeginProduce(memoKey)
		defer memoProduce.End()
	}
	if memo != nil || run != nil {
		layerMark, copiesMark = cache.LayeredSourcesMark(ctx), cache.MarksCopiesMark(ctx)
		// #277 / edge-3: open a capture over the PRODUCING block below so the
		// deps recorded under l1Key (including edge-3 REPLAYED by the 4a fast
		// path inside raFullListServe — THE blocking-finding composition) are
		// stored in the memo for sibling widgets to replay. The deferred
		// EndCapture is a safety net: it releases the capture on an early error
		// return; on the normal path storeMemo already ended it (a second
		// EndCapture on the same handle is a no-op).
		capBuf = cache.Deps().BeginCapture(l1Key)
		defer cache.Deps().EndCapture(l1Key, capBuf)
		// #398 — a memo HIT serves a stored body with NO dispatch, so it can never
		// re-bump the sensitive sink: a sibling widget served from the memo would
		// Put the Secret body its producer declined. So a body produced from a
		// sensitive read is never STORED in the memo (which also keeps the Secret
		// out of the per-pass memo itself); every sibling re-resolves live.
		ctx, memoSensitive = cache.WithSensitiveTouchedSink(ctx)
		ctx, memoEffects = cache.WithPutGateEffectsCapture(ctx)
		// #1319 — the producer reports into a child collector so the memo can
		// store its outcomes; when this resolve returns, error or not, they are
		// handed to the caller's collector exactly as a direct resolve would
		// have reported them.
		ctx, memoOutcomes = api.WithStageOutcomes(ctx)
		defer func() { api.ReplayStageOutcomes(outcomesCtx, api.StorableStageOutcomes(memoOutcomes)) }()
		// #1569 — the failures the producing resolve notes in this cell, stored
		// with the memo entry so a hit notes them in the hitter's cell.
		ctx, memoFailures = api.WithFailureCapture(ctx)
		if run != nil {
			ctx = run.On(api.WithOutsideNotice(ctx, run.Outside))
		}
	}

	// storeMemo stores the resolved body ENCODED (#883 F4), closes the edge-3
	// capture, and records BOTH under memoKey so sibling widgets hit the body AND
	// replay its deps. `encoded` is the RESTAction's own encoded result — the
	// bytes `out` was decoded from — when the caller has them (the page-keyed
	// resolve), so a hit is the miss path's decode of the miss path's bytes. The
	// Ship 4a serve hands nil (its body is a Go-slice of a decoded full list) and
	// the body is encoded here. Either way a hit decodes once, with the decoder
	// the miss path uses, and the memo holds no decoded tree between hits. No-op
	// when no memo is installed (nil memo / empty key). Called exactly once per
	// resolve.
	storeMemo := func(out map[string]any, encoded []byte) {
		if (memo == nil && run == nil) || out == nil {
			return
		}
		deps := cache.Deps().EndCapture(l1Key, capBuf)
		if run != nil && !run.Judge(ctx, sameRights()) {
			return
		}
		if memoSensitive.Count() > 0 {
			noteSensitiveMemoStoreSkipped()
			return // #398: never memoise a body produced from a sensitive read
		}
		if memoEffects.Retryable() {
			return // #1902: a failed resolve is run again, by its retry and by each sibling
		}
		// #411: the RESTAction CR is the body's first dep, but objects.Get
		// Records it under l1Key BEFORE the capture opens, so on the
		// unpaginated path (real restactions.Resolve, no raKey edge replay) it
		// is missing from the capture. Fold it in so an RA edit after this
		// production turns a sibling's hit into a miss. Replaying it onto a
		// hitter's key is idempotent: the hitter's own objects.Get Recorded it.
		if res.Unstructured != nil {
			raDep := cache.DepKey{GVR: res.GVR, Namespace: res.Unstructured.GetNamespace(), Name: res.Unstructured.GetName()}
			if !containsDep(deps, raDep) {
				deps = append(deps, raDep)
			}
		}
		// #765 B (C2): snapshot the producer's per-edge interest states HERE —
		// after the producing restactions.Resolve returned, so its commit (deferred
		// inside Resolve) has settled every edge it recorded.
		states := cache.Deps().EdgeNarrowStatesCtx(ctx, l1Key, deps)
		if encoded == nil {
			b, err := json.Marshal(out)
			if err != nil {
				return // not encodable: never memoise a body a hit could not reproduce
			}
			encoded = b
		}
		memoProduce.Produced(deps, memoStamp) // measurement only: what a joiner would have taken
		effects := memoEffects.Effects()
		effects.Ages = cache.CopyAgesFromContext(ctx, deps, memoStamp) // #1928
		effects.Copies = cache.MarksCopiesSince(ctx, copiesMark)
		// What the hitter's own caller replays:
		effects.StageOutcomes = api.StorableStageOutcomes(memoOutcomes) // #1319
		effects.Failures = memoFailures.Stored()                        // #1569
		effects.UnreadLists = cache.UnreadLists(ctx, l1Key)             // #1883
		layers := cache.LayeredSourcesSince(ctx, layerMark)
		if run != nil {
			run.Keep(encoded, deps, states, memoStamp, layers, effects)
			return
		}
		memo.StoreLayeredWithStates(memoKey, l1Key, encoded, deps, states, memoStamp, layers, effects)
	}

	// Ship 4a (0.30.198) — page-independent RAFullList serve at the apiRef
	// chokepoint. Engaged ONLY when shouldServeRAFullList (below) is true. On a
	// hit / verified-sliceable shape it serves a cheap Go-slice over the cached
	// full list, shared across pages AND widgets. On a miss / not-cleanly-
	// sliceable shape it transparently falls back to today's page-keyed resolve
	// below — NEVER a wrong result.
	if opts.Cursor == "" && shouldServeRAFullList(ctx, opts.PerPage, opts.Page) {
		if served, ok, serr := raFullListServe(ctx, res.GVR, opts.ApiRef.Namespace,
			opts.ApiRef.Name, &ra, opts.PerPage, opts.Page, opts.Extras, resolveRA); serr != nil {
			return map[string]any{}, serr
		} else if ok {
			storeMemo(served, nil)
			return served, nil
		}
		// served=false, no error — fall through to the page-keyed resolve.
	}

	out, encoded, err := resolveRAEncoded(ctx, opts.PerPage, opts.Page)
	if err != nil {
		return map[string]any{}, err
	}
	storeMemo(out, encoded)
	return out, nil
}

// identityForMemo reads the RBAC-determining identity (username + groups) off
// ctx — the SAME xcontext.UserInfo the RESTAction resolver reads to RBAC-filter
// the list (refilter.go / ra_full_list.go). On the seed path
// withCohortSeedContext installs it via xcontext.WithUserInfo(cohort.Username,
// cohort.Groups). A UserInfo-err (no identity on ctx) yields ("", nil) — a
// distinct, non-colliding identity segment; the memo simply never cross-serves
// an identity-less body to an identity-bearing one.
func identityForMemo(ctx context.Context) (string, []string) {
	ui, err := xcontext.UserInfo(ctx)
	if err != nil {
		return "", nil
	}
	return ui.Username, ui.Groups
}

// rbacClassForMemo is the identity's current RBAC class as #424 keys L1 cells
// by: the SubjectBindingSet digest plus the per-subject RBACSubGen (the same
// derivation identityClassDrift re-checks at Put). Folded into the memo key so
// a memo entry never crosses classes when the identity's RBAC moves mid-pass.
//
// The value is derived at the hitter's (and producer's) memo lookup, after the
// widget's own L1 key was minted. A class change between the two is caught
// downstream: the L1 key names the old class, #424's Put guard re-derives the
// new one and declines. A change during the producer's resolve (after its memo
// key) is caught the same way: any hitter still deriving the old memo key
// derived its L1 key before the change, and its Put is declined.
func rbacClassForMemo(username string, groups []string) string {
	return rbac.IdentityClassOf(jwtutil.UserInfo{Username: username, Groups: groups}).String()
}

// containsDep reports whether deps already holds dk.
func containsDep(deps []cache.DepKey, dk cache.DepKey) bool {
	for _, d := range deps {
		if d == dk {
			return true
		}
	}
	return false
}

// sensitiveMemoStoreSkipped counts SeedResolveMemo Stores skipped because the
// producing resolve read a sensitive resource (#398).
var sensitiveMemoStoreSkipped atomic.Uint64

func noteSensitiveMemoStoreSkipped() { sensitiveMemoStoreSkipped.Add(1) }

// SensitiveMemoStoreSkippedForTest reads the counter.
func SensitiveMemoStoreSkippedForTest() uint64 { return sensitiveMemoStoreSkipped.Load() }
