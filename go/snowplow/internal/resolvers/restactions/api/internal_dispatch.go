// internal_dispatch.go — 0.30.104 Phase-1 TLS-CA fix +
// 0.30.250 Task #268 paged-LIST fix.
//
// 0.30.250 Task #268 — paged LIST in the internal-REST-config dispatcher.
//
//   Symptom (TRACED 2026-06-09 — docs/task-267-s6-admin-2-widget-silent-skip-trace-2026-06-09.md):
//   under bench S6 admin Dashboard the 2 compositions-panel widgets
//   (`dashboard-compositions-panel-row-piechart` and `-table`) stayed in
//   `isLoading` indefinitely. Pod logs: `nri.List(ctx, metav1.ListOptions{})`
//   at the load-bearing site below issued an UNPAGINATED cluster-wide LIST
//   of 50K composition CRs, which took 2.9-162 s per /call. Browser nav
//   cadence (~5 s) cancelled the in-flight body read; client-go returned
//   `context canceled`; the dispatcher returned HTTP 500; React Query kept
//   the widget skeleton visible while retrying.
//
//   The fix wraps the LIST call in a continue-token paged walk mirroring
//   the prior art at internal/cache/streaming_list.go (the streaming
//   ListWatch used by the informer factory since R4/H2a). Per-page
//   limit = listPageLimit (500) — matches every other LIST in snowplow
//   and client-go's defaultPageSize. The walk accumulates items into a
//   single *unstructured.UnstructuredList; the served bytes are the E6
//   envelope (listenvelope.For, #674), the same one the request path and
//   the informer branch serve, so JQ downstream sees one shape
//   (feedback_cache_must_not_constrain_jq.md).
//
//   Behaviour-neutral for the no-internal-config branch (still served by
//   plumbing's httpcall.Do unchanged) AND for GET-by-name (the `if name
//   != ""` branch is untouched — pager.go's "1 page short-circuit"
//   semantics are already covered by a non-paged Get).
//
//   A WARN-level slog event `internal_dispatch.paged_list.completed` is
//   emitted once per LIST that ran the paged loop, carrying gvr / pages /
//   items / page_limit / total_ms — the falsifier event required by
//   feedback_falsifier_first_before_ship.md.
//
// 0.30.104 Phase-1 TLS-CA fix (unchanged):
//
// THE BUG (0.30.103 flag-ON re-bench, reproduced on every boot):
//
//   Phase 1's SA-credentialed startup walk resolves the `routesloaders`
//   navigation root under the snowplow service-account identity. The
//   walk's FIRST step after resolving the root is an inner api[] stage
//   that LISTs `/api/v1/namespaces` — the resolver dispatches it through
//   plumbing's httpcall.Do, which builds the HTTP client from the
//   plumbing Endpoint shape via HTTPClientForEndpoint -> tlsConfigFor.
//
//   plumbing's tlsConfigFor (http/request/transport.go) installs a custom
//   CA pool into RootCAs ONLY inside the `HasCertAuth()` branch. The
//   snowplow SA endpoint is TOKEN-auth (bearer JWT, no client cert), so
//   `HasCertAuth()` is false and tlsConfigFor returns at the
//   `!ep.HasCertAuth()` early-exit — the SA endpoint's
//   CertificateAuthorityData (the raw-PEM cluster CA) is NEVER applied.
//   The client then verifies the apiserver cert against the system root
//   store, which does not contain the cluster's self-signed CA:
//
//     ERROR api call response failure name=namespaces
//       path=/api/v1/namespaces
//       error="tls: failed to verify certificate: x509: certificate
//              signed by unknown authority"
//
//   The namespace LIST fails -> the walk never discovers the composition
//   GVR -> Phase 1 registers only the 8 infrastructure informers, not the
//   composition informer -> Phase 1 pre-warms nothing at scale.
//
//   plumbing is upstream (project_no_upstream_authority.md) — it cannot
//   be patched. plumbing's tlsConfigFor structurally has only two TLS
//   outcomes: Insecure (skip-verify) or HasCertAuth (build CA pool +
//   client cert). A token-auth endpoint carrying a custom CA cannot be
//   served by it at all.
//
// THE FIX (snowplow-side, behavior-neutral):
//
//   Phase 1 already attaches its SA *rest.Config — the value
//   rest.InClusterConfig() returns, which carries the cluster CA and the
//   SA bearer token with the correct in-cluster TLS semantics — to the
//   context via cache.WithInternalRESTConfig (used since 0.30.103 by the
//   objects.Get / resourcesrefs.Resolve fetch sites). 0.30.104 extends
//   that same context-carried *rest.Config to the api-stage K8s GET/LIST
//   dispatch: dispatchViaInternalRESTConfig is a sibling of
//   dispatchViaInformer wired into resolve.go's inner-call worker BEFORE
//   httpcall.Do. When the context carries an internal *rest.Config and
//   the call is a GET against an apiserver-shaped path, the dispatch goes
//   through a client-go dynamic client built from that *rest.Config —
//   client-go's transport installs the CA correctly. Every other call
//   shape (no internal config, non-GET verb, external/subresource path)
//   falls through to the unchanged httpcall.Do path.
//
//   KEYED ON CONTEXT STATE: the mechanism is uniform across GVRs, no
//   per-resource carve-out (feedback_no_special_cases.md).
//
//   AUTHORIZATION (#268/#269 Part 1): ordinary per-user in-cluster requests
//   do NOT carry cache.WithInternalRESTConfig any more. The 0.30.166 attach on
//   dispatchers/restactions.go + widgets.go was the SA-serve leak vector and was
//   REMOVED in Part 1 — a live per-user request now dials its own cert-auth
//   <user>-clientconfig (branch E), so branch C's Gate 1 (rc on ctx) is false for
//   it and it falls through to the per-user path. The SA *rest.Config reaches THIS
//   ctx only from an internal driver: the Phase-1 SA walk and the BACKGROUND
//   refresher / prewarm (resolve_populate.go, prewarm_engine_boot.go), which attach
//   it to their OWN re-resolve ctx. To avoid serving a denied read under the SA
//   identity, both serve points below re-gate the fetched bytes with the SAME
//   per-user RBAC helpers branch B uses (filterGetByRBAC / filterListByRBAC),
//   EXCEPT for genuine ServiceAccount / identity-free operations — see
//   internalDispatchServesUnnarrowed. (#268/#269 Part 2 extends the same re-gate to
//   the two sites this branch does not cover — branch E and
//   objects.getFromAPIServer — via rbac.MustRegateSADial.)
//
// CRITICAL — this path is validated ON-CLUSTER. Two prior Phase-1-SA
// fixes (0.30.102 base64, 0.30.103) passed unit tests and failed on the
// real cluster; a unit test cannot exercise the real cluster CA or a real
// apiserver TLS handshake. The falsifier in internal_dispatch_tls_test.go
// is necessary but not sufficient.

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/listenvelope"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sdynamic "k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// internalDispatchListPageLimit is the per-page limit for the paged
// LIST in dispatchViaInternalRESTConfig. 500 matches client-go's
// defaultPageSize AND snowplow's global informer-LIST limit
// (internal/cache/watcher.go:24-28, `listPageLimit`). Centralised so
// the falsifier test pins the value and a future bench-driven retune
// is a single-site change.
//
// Task #268 / 0.30.250 — picked from the architect's recommendation
// (docs/task-267-s6-admin-2-widget-silent-skip-trace-2026-06-09.md
// §10): at 50K compositions / ~500 items per page → ~100 round-trips
// of ~50-100 ms each → total wall-clock ~8 s (bounded, no `context
// canceled` body-read failure mode). The bench's nav-cadence is ~5 s
// so the LIST still spills into the next nav; the downstream cache /
// prewarm work is what brings the warm /call below the nav budget.
// Bounding the LIST is the necessary first step (it is no longer a
// 162 s body-read that the browser cancels).
const internalDispatchListPageLimit int64 = 500

// internalDispatchServeSyncWait bounds the per-GVR sync-wait the #121 1a
// informer-serve branch performs before falling through to the live paged
// LIST. SMALL by design (C1 "never worse"): the measured boot race has the
// composition informer synced ~24s BEFORE the walk's LIST dispatch, so in the
// common case WaitForGVRSync returns TRUE immediately (already synced) and
// this bound is never consumed. It exists only for the narrow window where a
// GVR lazy-registered mid-walk hasn't quite finished its initial LIST — a few
// seconds of wait then trades a 27.5s live LIST for an informer read. If the
// wait expires the branch falls through to the live LIST exactly as today
// (the ~136s headroom 1a frees dwarfs this bound, so a never-syncing GVR
// cannot re-create the seed deadline-cut). A const, not a CRD field: it is an
// internal timeout with no per-resource semantics (feedback_no_special_cases
// is about path/resource carve-outs, not tunables); centralised so the C1
// falsifier pins it.
const internalDispatchServeSyncWait = 5 * time.Second

// internalClientCache memoises the client-go dynamic client built from a
// given internal *rest.Config. Phase 1's walk fans out many inner api[]
// calls all carrying the SAME SA *rest.Config pointer; rebuilding the
// dynamic client per call would re-create the TLS transport each time.
// Keyed on the *rest.Config pointer identity — Phase 1 builds exactly one
// SA config and attaches it verbatim, so the pointer is a stable cache
// key for the process lifetime.
//
// The dynamic client is used directly with the parsed GVR — NO RESTMapper
// / discovery round-trip. The resolver's inner-call path has already
// produced a fully-qualified apiserver REST path; ParseAPIServerPathToDep
// extracts the exact (group, version, resource), so k8sdynamic's
// Resource(gvr) is sufficient and avoids the apiserver discovery I/O that
// a typed/mapped client would incur.
//
// Concurrency: resolve.go's inner-call worker is a bounded errgroup, so
// dispatchViaInternalRESTConfig is called from parallel goroutines. The
// map is guarded by internalClientMu. The cached dynamic.Interface itself
// is safe for concurrent use.
var (
	internalClientMu    sync.Mutex
	internalClientCache = map[*rest.Config]k8sdynamic.Interface{}
)

// internalClientFor returns a memoised client-go dynamic client for rc,
// building one on first use. rc carries the cluster CA + SA bearer token
// verbatim (it is the rest.InClusterConfig() value) so client-go's
// NewForConfig produces a transport that trusts the cluster CA. This is
// the load-bearing difference from plumbing's httpcall.Do path, whose
// tlsConfigFor drops the CA for token-auth endpoints.
func internalClientFor(rc *rest.Config) (k8sdynamic.Interface, error) {
	internalClientMu.Lock()
	defer internalClientMu.Unlock()
	if cli, ok := internalClientCache[rc]; ok {
		return cli, nil
	}
	cli, err := credhttp.Dynamic(rc)
	if err != nil {
		return nil, err
	}
	internalClientCache[rc] = cli
	return cli, nil
}

// resetInternalClientCacheForTest clears the memoised client map.
// TEST-ONLY — the production cache is set-once-per-config and never
// cleared. Exported within-package for the falsifier test.
func resetInternalClientCacheForTest() {
	internalClientMu.Lock()
	defer internalClientMu.Unlock()
	internalClientCache = map[*rest.Config]k8sdynamic.Interface{}
}

// internalDispatchServesUnnarrowed reports whether branch C may serve the
// SA-fetched apiserver bytes WITHOUT a per-user RBAC re-gate — i.e. the
// un-narrowed serve is correct for this ctx because the request is a genuine
// identity-free / ServiceAccount operation, NOT an end-user per-user read.
//
// Post-#268/#269 Part 1 the SA *rest.Config is on THIS ctx only for an internal
// driver (Phase-1 SA walk, or the BACKGROUND refresher / prewarm re-resolve —
// resolve_populate.go / prewarm_engine_boot.go), never a live per-user request
// (that attach was removed). When such a driver re-resolves under a REAL
// (representative) identity, branch C fetches under the SA client; without a
// re-gate a denied read would be served under the SA identity (the leak this
// predicate + the serve-point gates close). It returns TRUE (serve un-narrowed)
// iff ANY of:
//
//	(a) the Phase-1 SA walk / content-prewarm (serve-watcher on ctx) running
//	    under snowplow's OWN SA identity — see (d). Since #425 the serve-watcher
//	    alone exempts nothing: the cohort seed carries one but resolves as the
//	    cohort representative, and narrows.
//	(b) the ctx is marked an api-stage CONTENT resolve
//	    (cache.WithApistageContentResolve) — an identity-free content-cell
//	    populate whose per-user gate runs later at the stage loop's single
//	    gate site; narrowing here would poison an identity-free content
//	    entry with one user's view.
//	(c) no UserInfo on the ctx (xcontext.UserInfo error) — a truly
//	    identity-free populate. No subject exists
//	    to narrow against; the shared substrate is populated un-narrowed and
//	    the per-user gate runs on read.
//	(d) UserInfo present AND its Username EQUALS the subject of the snowplow SA
//	    credential on the ctx (rbac.isSnowplowSAIdentity) — the refresher's
//	    identity-free path carries that SA identity. Since #427 a merely
//	    canonical ServiceAccount form (e.g. a tenant SA representative) narrows.
//
// CRITICAL (RC2): a group-only end-user (empty Username, NON-empty Groups)
// is a REAL end-user and is NOT exempt. Clause (c) does not fire (UserInfo
// is PRESENT — an empty Username is a valid value, not a lookup error) and
// clause (d) does not fire (an empty Username is not a canonical SA). It
// falls through to narrowing. Exempting on Username=="" would re-open the
// leak for group-only identities.
func internalDispatchServesUnnarrowed(ctx context.Context) bool {
	// Part 2 (#268/#269): single source of truth. The predicate (clauses (a)
	// ServeWatcher, (b) ApistageContentResolve, (c) no-UserInfo, (d) canonical SA
	// username; a real/representative/group-only end-user → false) now lives in
	// rbac.ServesUnnarrowed so BOTH carriers — branch C here, branch E, and
	// objects.getFromAPIServer — and the Part-2 rbac.MustRegateSADial guard share
	// ONE derivation and cannot drift.
	return rbac.ServesUnnarrowed(ctx)
}

// internalDispatchRBACSnapshotUnpublished reports whether the RBAC snapshot
// the narrowing helpers consult has NOT been published yet — the one clean
// "cannot evaluate yet" signal cache exposes (cache.Global()==nil or
// cache.LiveRBACSnapshot()==nil, i.e. pre-readiness). It is consulted ONLY
// on a narrowing DENY: when a deny COINCIDES with an unpublished snapshot the
// dispatcher falls through (nil,false,nil) instead of serving/storing a
// spurious Forbidden (GET) or an empty LIST, either of which would
// re-populate a warm cell empty for the refresher's per-cohort
// Representative identity (the RC1 residual).
//
// RESIDUAL (documented, deliberately NOT guarded — no clean signal exists):
// a MID-REBUILD transient incoherence, where rbacSnap holds a non-nil but
// momentarily-incoherent snapshot during a whole-shard swap, is NOT exposed
// by any per-call signal and is NOT covered here. EvaluateRBAC already
// declines to CACHE a deny for exactly this reason (evaluate.go — "NEVER
// cache a deny"). What a cell stored from such a deny relies on is its KEY, not a
// later refresh: since #1883 a refused list is no dependency of the cell, so no
// refresh may ever come. The deny is stored under the RBAC class of that moment,
// and the rebuild that corrects it moves the class of everyone it concerns
// (dispatchers/issue1883_refusal_window_test.go evaluates inside the rebuild, at
// each of its steps). Inventing a per-call incoherence signal was out of scope
// (do-not-guess).
func internalDispatchRBACSnapshotUnpublished() bool {
	if cache.Disabled() {
		// cache=off narrows via a live SelfSubjectAccessReview against the
		// apiserver — a real per-user answer, no snapshot. The guard does
		// not apply.
		return false
	}
	return cache.Global() == nil || cache.LiveRBACSnapshot() == nil
}

// dispatchViaInternalRESTConfig attempts to serve `call` through a
// client-go dynamic client built from the context-carried internal
// *rest.Config (cache.WithInternalRESTConfig). It is the api-stage
// sibling of dispatchViaInformer and is wired into resolve.go's inner-
// call worker BEFORE httpcall.Do.
//
// Returns (rawBytes, true, nil) when the call was served — the caller
// feeds rawBytes to call.ResponseHandler exactly as it does for the
// informer-pivot branch. Returns (nil, false, nil) for every gate that
// must take the unchanged httpcall.Do path:
//
//   - no internal *rest.Config on the context — a LIVE per-user request (the
//     0.30.166 attach was removed in #268/#269 Part 1, so a live request dials its
//     own <user>-clientconfig at branch E), or an OUT-of-cluster dev / unit test;
//     it is present only for an internal driver (Phase-1 walk / background
//     refresher / prewarm), see the header;
//   - the context value is the wrong type / a nil pointer;
//   - non-GET verb (POST/PUT/PATCH/DELETE — client-go dynamic Get/List
//     here is read-only; writes are not a Phase-1 shape and stay on the
//     unchanged path);
//   - a non-apiserver path (external URL, JQ-leaked `${...}`, malformed
//     shape) — the internal dispatcher only owns apiserver GVR paths;
//   - a subresource path (.../status, .../scale, ...) — no dynamic-Get
//     shape, same gate as the informer pivot.
//
// Returns (nil, false, err) when the apiserver call itself errored after
// the dispatcher committed to serving (client build failed, or the Get/List
// returned a non-recoverable error), OR when a per-user GET is DENIED by the
// RBAC re-gate (err is an apierrors.NewForbidden — a denied per-user read is
// no longer served under the SA identity). resolve.go treats a non-nil err
// here exactly as it treats an httpcall.Do StatusFailure — it does NOT
// silently fall through to httpcall.Do, because that would just re-hit the
// same broken plumbing TLS path. Surfacing the error keeps the failure
// diagnosable (the real apiserver error, e.g. a 403 or a genuine
// connectivity fault) rather than masking it behind a second x509 error.
//
// Returns (nil, false, nil) — fall through to httpcall.Do — additionally
// when the RBAC re-gate DENIES but the RBAC snapshot is not yet published
// (the RC1 guard, internalDispatchRBACSnapshotUnpublished): the per-user
// apiserver path then answers rather than a spurious empty/forbidden serve.
//
// On the served path the LIST output is wrapped in the apiserver LIST
// envelope (apiVersion/kind/items), narrowed to the ctx identity's
// authorized subset unless the request is a genuine SA / identity-free
// operation (internalDispatchServesUnnarrowed); a GET-by-name returns the
// bare object. The bytes are byte-equivalent to what httpcall.Do would have
// delivered for an authorized read, so the downstream JQ pipeline is
// invariant (feedback_cache_must_not_constrain_jq.md).
func dispatchViaInternalRESTConfig(ctx context.Context, call httpcall.RequestOptions) ([]byte, bool, error) {
	// Gate 1: internal *rest.Config present? Absent => ordinary per-user
	// request => behavior-neutral fall-through to httpcall.Do.
	v, ok := cache.InternalRESTConfigFromContext(ctx)
	if !ok {
		return nil, false, nil
	}
	rc, rcOK := v.(*rest.Config)
	if !rcOK || rc == nil {
		// An internal driver attached the wrong shape (not a *rest.Config,
		// or a nil pointer). Fall through to httpcall.Do — but WARN: a
		// mis-wired internal driver's apiserver dispatches will silently
		// take the plumbing path, which drops the SA CA for a token-auth
		// endpoint and fails with the x509 error. Loud so a future caller
		// passing the wrong shape is diagnosable (mirrors resolveOne's
		// WithInternalEndpoint wrong-type warning).
		xcontext.Logger(ctx).Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "dispatch.internalRESTConfig", fmt.Sprintf("wrong_type:%T", v)),
			"dispatchViaInternalRESTConfig: internal REST config present but not a usable *rest.Config; falling through to httpcall.Do",
			slog.String("subsystem", "cache"),
			slog.String("got_type", fmt.Sprintf("%T", v)),
			slog.String("hint", "an internal driver (e.g. Phase 1) must pass *rest.Config to cache.WithInternalRESTConfig"),
		)
		return nil, false, nil
	}

	// Gate 1b (#1017): the internal rest config is THIS cluster's
	// ServiceAccount. A stage whose endpoint names another cluster
	// (targetsOwnCluster) is never answered with it: it falls through to the
	// dispatch on its own endpoint.
	if !targetsOwnCluster(ctx) {
		return nil, false, nil
	}

	// Gate 2: verb. client-go dynamic Get/List is read-only.
	if !isPlainGet(call.Verb) { // #1011: the one read-optimisation verb predicate
		return nil, false, nil
	}

	// Gate 3: subresource path. Same exclusion as the informer pivot —
	// status/scale/log/exec/binding/proxy have no dynamic-Get shape.
	if hasSubresourceSuffix(call.Path) {
		return nil, false, nil
	}

	// Gate 4: parse path -> GVR + namespace + name. Non-apiserver paths
	// (external URLs, unresolved `${...}`) return ok=false; the internal
	// dispatcher only owns apiserver GVR paths.
	gvr, namespace, name, parseOK := cache.ParseAPIServerPathToDep(call.Path)
	if !parseOK {
		return nil, false, nil
	}

	// Gate 4a (#618): the query string. The parse above discarded it, and
	// this dispatcher used to LIST with bare ListOptions — a selector stage
	// on the SA/refresher path got the unselected list. A query whose
	// semantics are exact (labelSelector, metadata.name / namespaced
	// metadata.namespace fieldSelector) is handed to the live LIST below as
	// ListOptions; anything else is NOT this dispatcher's to answer
	// (served=false), the same contract as the subresource gate above: the
	// later branches dispatch the path with its query intact.
	query := planListQuery(call.Path, name == "", namespace != "")
	if !query.applicable {
		recordListQuery(query)
		return nil, false, nil
	}

	// Per-user RBAC re-gate decision (defensive authorization). Reaching here means
	// the SA *rest.Config is on the ctx — post-#268/#269 Part 1 that is an internal
	// driver (Phase-1 walk / background refresher / prewarm re-resolve), never a live
	// per-user request. When such a driver re-resolves under a REAL identity, branch C
	// fetches under the SA client; unless this is a genuine SA / identity-free
	// operation, the fetched bytes MUST be re-gated with the ctx identity at both
	// serve points below (mirrors the branch-B informer gate). Computed once here; the
	// two serve points (GET-by-name, LIST) consult it.
	serveUnnarrowed := internalDispatchServesUnnarrowed(ctx)

	cli, err := internalClientFor(rc)
	if err != nil {
		return nil, false, err
	}

	// Select the resource interface. namespace=="" => cluster-scoped
	// (the /api/v1/namespaces LIST itself, and any cluster-scoped GVR);
	// a non-empty namespace => the namespaced resource interface.
	ri := cli.Resource(gvr)
	var nri k8sdynamic.ResourceInterface = ri
	if namespace != "" {
		nri = ri.Namespace(namespace)
	}

	// Served path. Two shapes — GET-by-name and LIST (name=="").
	if name != "" {
		// #677 — AUTHORIZE BEFORE THE DIAL. A `get` grant depends only on
		// (identity, verb, GVR, namespace, name), never on the object's
		// content, so the per-identity verdict is known before the SA client
		// fetches anything. authorizeGetByRBAC is the SAME evaluation the
		// post-fetch re-gate below runs (filterGetByRBAC delegates to it), with
		// the REF's coordinates. A deny returns the same typed Forbidden the
		// post-fetch deny returns, with NO SA dial: on krateo-057 a correctly
		// denied cohort re-dialled one ConfigMap ~117/min, fetched only to be
		// thrown away. The RC1 fall-through is unchanged. A namespaced GVR
		// whose ref carries no namespace is never authorized cluster-wide here:
		// it falls back to the post-fetch path (preDialAuthzNamespace).
		//
		// INTENDED BEHAVIOUR CHANGE: a denied GET of an object that does NOT
		// exist is now a 403 instead of the apiserver's 404 — the apiserver's
		// own authorize-before-lookup order.
		//
		// The LIST shape below is unchanged (its narrowing is per item).
		preDialAuthorized := false
		if !serveUnnarrowed {
			if preNS, ok := preDialAuthzNamespace(gvr, namespace); ok {
				if !authorizeGetByRBAC(ctx, gvr, preNS, name) {
					if internalDispatchRBACSnapshotUnpublished() {
						// RC1 guard (same as the post-fetch deny below).
						return nil, false, nil
					}
					recordPreDial(preDialDenied)
					return nil, false, newRegateForbidden(gvr, namespace, name)
				}
				recordPreDial(preDialAllowed)
				preDialAuthorized = true
			} else {
				recordPreDial(preDialScopeFallback)
			}
		}
		// #1054 — one apiserver GET: its attempts (client-go retries a 429),
		// statuses and retry sleeps ride dctx to slowcall.Transport.
		dctx, dial := slowcall.StartDial(ctx, slowcall.BranchInternalRESTConfig, "get", gvr.String())
		obj, getErr := nri.Get(dctx, name, metav1.GetOptions{})
		dial.EndErr(ctx, getErr)
		if getErr != nil {
			// #1080 N2 — a NotFound AFTER this identity's `get` was authorized
			// is this identity's answer (the apiserver's own authorize-before-
			// lookup order). Without the pre-dial step (an un-narrowed serve, a
			// scope fallback) the SA's NotFound says nothing about the identity:
			// it stays a plain error.
			if preDialAuthorized && apierrors.IsNotFound(getErr) {
				return nil, false, newAuthorizedNotFound(getErr)
			}
			// #1858 — a NotFound carries a not-served candidate (not_served.go):
			// free, nothing is sent; discovery is asked only by a consumer of
			// the answer. Any other error is returned unchanged.
			return nil, false, notServedCandidateOf(rc, gvr, getErr)
		}
		// Per-user RBAC re-gate on the GET-by-name (defensive authorization).
		// obj is already the *unstructured.Unstructured client-go decoded;
		// filterGetByRBAC evaluates `get` for the ctx identity against the
		// object's own namespace/name — the SAME helper branch B uses. KEPT
		// after #677's pre-dial step: it judges the object the apiserver
		// actually returned, not the ref.
		if !serveUnnarrowed && !postFetchRegateFn(ctx, gvr, obj) {
			if internalDispatchRBACSnapshotUnpublished() {
				// RC1 guard: the deny coincides with an unpublished RBAC
				// snapshot — fall through to the per-user apiserver path
				// rather than forbid, so a mid-rebuild refresher does not
				// overwrite a warm cell with a spurious 403.
				return nil, false, nil
			}
			// Denied per-user GET → forbidden per-item error (resolve.go
			// records it as an internal-rest-config-error, honouring
			// ContinueOnError). This is the leak fix: a denied per-user read
			// is no longer served under the SA identity.
			return nil, false, newRegateForbidden(gvr, namespace, name)
		}
		raw, mErr := json.Marshal(obj.Object)
		if mErr != nil {
			return nil, false, mErr
		}
		return raw, true, nil
	}

	// Task #118 — unintended-collapse WARN (diagnostic only, NO behavior
	// change). The by-name GET branch above is taken when the resolved path
	// carries a non-empty terminal name segment; falling through to here
	// means name=="" and we are about to serve a cluster/namespace-wide LIST.
	//
	// That is CORRECT for an intentional LIST step (an RA whose api-step path
	// authored NO name segment, e.g. `.../compositiondefinitions`). But it is
	// ALSO where a by-name step SILENTLY collapses: when an RA authors a name
	// (and/or namespace) path segment via a jq concat template
	// (`... + "/compositiondefinitions/" + .name`) and the fed value is
	// null/absent, gojq's `string + null == string` folds the segment away,
	// leaving a TRAILING SLASH (`.../compositiondefinitions/`) or an EMPTY
	// INTERIOR SEGMENT (`.../namespaces//...`). ParseAPIServerPathToDep strips
	// the trailing slash and parses name=="" — so the by-name GET the author
	// intended becomes an unbounded cluster LIST. Downstream jq that expects a
	// single object then chokes (the blueprint-formdef "split cannot be
	// applied to: null" class traced in task #117). EMPIRICALLY VERIFIED
	// (jqutil.Eval probe): the concat idiom renders exactly these shapes,
	// while an authored nameless LIST and a resolved by-name GET do NOT — so
	// pathHasNullPathSegment discriminates the unintended collapse from the
	// legitimate LIST. (The interpolation idiom `\(.name)` renders the literal
	// "null" and takes the GET branch above instead, so it never lands here.)
	//
	// This is a WARN only. The dispatch still LISTs exactly as before — the
	// served envelope is byte-identical to pre-#118. The single log line lets
	// an operator see that a caller supplied a null where a name was expected,
	// instead of the failure only surfacing as a confusing downstream jq error.
	if pathHasNullPathSegment(call.Path) {
		xcontext.Logger(ctx).Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "dispatch.nullSegment\x00"+call.Path, "unintended_collapse"),
			"internal_dispatch.list.unintended_collapse: api-step path resolved to a cluster LIST because a name/namespace path segment was null — check the caller's extras",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.String("namespace", namespace),
			redact.PathAttr("resolved_path", call.Path),
			slog.String("note", "Task #118 — a jq-templated name/namespace segment folded to empty (string+null); the intended by-name GET became a cluster-wide LIST"),
		)
	}

	// Task #268 / 0.30.250 — paged LIST walk.
	//
	// The pre-0.30.250 code issued ONE call: `nri.List(ctx, ListOptions{})`
	// — unpaginated. At 50K composition CRs that single call took 2.9-162 s,
	// the browser cancelled the in-flight body, client-go returned
	// `context canceled`, the resolver surfaced HTTP 500, React Query
	// kept the widget skeleton visible (TRACED — task-267 trace doc).
	//
	// The paged walk uses the same continue-token contract as client-go's
	// pager.ListPager (k8s.io/client-go/tools/pager/pager.go:80-167) and
	// snowplow's existing streaming_list.go (`for { ...; if cont == ""
	// break; opts.Continue = cont }`). Each iteration:
	//
	//   1. issues nri.List with opts.Limit = internalDispatchListPageLimit
	//      and opts.Continue = previous page's continue token;
	//   2. accumulates `page.Items` into the result list's Items slice;
	//   3. CAPTURES the FIRST page's envelope identity (apiVersion / kind /
	//      metadata.resourceVersion) onto the result list's Object — these
	//      are RV-pinned by the apiserver at page 1 of a paged walk and
	//      every subsequent page reports the same snapshot RV (the
	//      apiserver contract — streaming_list.go BLOCKER 1);
	//   4. clears opts.ResourceVersion on subsequent pages so the
	//      apiserver's "specifying resource version is not allowed when
	//      using continue" error cannot fire (pager.ListPager line 160-164).
	//
	// The result list's Object map is built from page 1's Object plus the
	// accumulated `Items` slice. `list.UnstructuredContent()` then folds
	// the Items back into an `items` key — IDENTICAL marshal shape to the
	// pre-0.30.250 single-LIST path. The downstream JQ pipeline sees the
	// same envelope; the LIST-envelope guard from the 0.30.104 falsifier
	// (TestInternalRESTConfigDispatch_TrustsClusterCA) still passes.
	//
	// nri.List error semantics: client-go returns ALL apiserver errors
	// (including 410-Gone "Expired") wrapped as `*apierrors.StatusError`.
	// We surface them verbatim — the dispatcher's existing error path
	// (resolve.go:784-833) records them with `dispatch=internal-rest-config-error`
	// and the resolver surfaces an HTTP 500 with the original error. No
	// `pager.FullListIfExpired`-style fallback — at 50K the unpaginated
	// fallback is exactly the failure mode the fix exists to remove. A
	// 410 here is rare (the apiserver compacted between pages) and the
	// caller (or the prewarm refresher) will retry with a fresh RV.
	// #121 1a — INFORMER-SERVE BRANCH. Before paying the live paged LIST,
	// try to serve this cluster/namespace-wide LIST from the (already-synced)
	// informer indexer. The root cause of the boot-walk deadline-cut is that
	// this dispatcher ALWAYS ran the live LIST — even for a GVR whose informer
	// was fully synced — so the 50K-composition boot re-walk paid a 27.5s /
	// 60K-item live LIST ~24s AFTER the benchapps informer had synced (pure
	// waste that ate the boot-scope budget and deadline-cut the seed;
	// docs/boot-walk-deadline-rootcause-2026-07-09.md).
	//
	// SCOPE: gated on a serve-watcher being attached to ctx. ONLY the Phase 1
	// prewarm walk/seed context attaches it (withPhase1SAContext); ordinary
	// per-user /call requests do NOT, so their dispatch is byte-identical to
	// pre-1a — rw==false here → the whole branch is skipped and the live LIST
	// runs exactly as today. NEVER WORSE (C1): a bounded WaitForGVRSync then
	// an IsServable re-check; on any miss (no watcher, unregistered, unsynced
	// past the bound, or not-servable) we fall through to the live paged LIST
	// below unchanged.
	//
	// RBAC: the walk runs under the SA identity and the live LIST it replaces
	// is the SAME cluster/namespace-wide SA read: it gets the full informer
	// set, byte-parity with the SA LIST. So does a stage whose own stored
	// userAccessFilter narrows the answer afterwards (withFilterAfter), as in
	// the api-stage content layer. Everybody else (the cohort seed resolves as
	// the cohort) is decided by narrowListToRequester, as the live LIST below
	// is and as the informer path decides the same LIST of the same type.
	//
	// #618: a selector LIST is served from the informer too, filtered with the
	// SAME predicate the request path uses (listQuery.matches) — only the
	// exact subset reaches here (gate 4a refused the rest). Bypassing this
	// branch would put selector stages back on live paged LISTs for the boot
	// walk and every SA-path refresh, which is what #121 1a removed.
	//
	// A type whose informer does not sync and whose live LIST fails is waited for
	// once, not at every read (cache/unreadable_note.go).
	var note cache.UnreadableNote
	waitRanOut := false
	if rw, haveRW := cache.ServeWatcherFromContext(ctx); haveRW {
		var keep func(*unstructured.Unstructured) bool
		if !query.empty() {
			keep = func(u *unstructured.Unstructured) bool {
				return query.matches(u.GetName(), u.GetNamespace(), u.GetLabels())
			}
		}
		// Bounded per-GVR sync-wait (returns immediately when already synced —
		// the common boot case), then the SAME four-conjunct IsServable gate
		// ListObjectsServable enforces. Both must hold to serve from cache.
		note = rw.UnreadableNoteFor(gvr)
		skipped, synced := note.Holds(), false
		if !skipped {
			waitStart := time.Now()
			syncWait := slowcall.StartWait(ctx, slowcall.PhaseInformerSyncWait, "informer_sync", "", gvr.String()) // #1054
			synced = rw.WaitForGVRSync(ctx, gvr, internalDispatchServeSyncWait)
			syncWait.EndRelease(syncWaitRelease(ctx, synced))
			recordServeSyncWait(time.Since(waitStart)) // #796
		}
		if synced && rw.IsServable(gvr) {
			var served []byte
			var ok bool
			if serveUnnarrowed || filterAfter(ctx) {
				served, ok = rw.ListServableEnvelopeJSONWhere(ctx, gvr, namespace, keep, query.exactName()...)
			} else if items, servable := rw.ListObjectsServable(ctx, gvr, namespace, query.exactName()...); servable {
				selected := make([]*unstructured.Unstructured, 0, len(items))
				for _, it := range items {
					if it != nil && (keep == nil || keep(it)) {
						selected = append(selected, it)
					}
				}
				kept, decided, gateErr := narrowListToRequester(ctx, call.Path, gvr, namespace, selected)
				if !decided {
					return nil, false, gateErr
				}
				raw, mErr := marshalAsList(apiVersionForGVR(gvr), listKindForResource(gvr.Resource), kept)
				if mErr != nil {
					return nil, false, mErr
				}
				served, ok = raw, true
			}
			if ok {
				recordListQuery(query) // applied in process (no-op without a query)
				xcontext.Logger(ctx).Info("internal_dispatch.list.informer_served",
					slog.String("subsystem", "cache"),
					slog.String("gvr", gvr.String()),
					slog.String("namespace", namespace),
					slog.Int("bytes", len(served)),
					slog.String("note", "Task #121 1a — served the prewarm-walk LIST from the synced informer instead of a live paged apiserver LIST"),
				)
				return served, true, nil
			}
		}
		// Serve branch NOT taken — capture the four servability conjuncts under
		// one read lock so the boot log discriminates ALL miss reasons (sync
		// timeout, unregistered, watch-broken, or typeConfirmed=false) before
		// we fall through to the live paged LIST. Diagnostic only (Task #130 F1);
		// the dispatch flow below is byte-identical whether or not this fires.
		snap := rw.ServabilitySnapshotFor(gvr)
		reason := serveMissReason(snap)
		if skipped && reason == serveMissSyncTimeout {
			reason = serveMissWaitSkipped
		}
		waitRanOut = reason == serveMissSyncTimeout
		recordServeMiss(reason) // #796 — the shipped surface
		xcontext.Logger(ctx).Info("internal_dispatch.list.serve_miss",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.Bool("registered", snap.Registered),
			slog.Bool("hasSynced", snap.HasSynced),
			slog.Bool("watchHealthy", snap.WatchHealthy),
			slog.Bool("typeConfirmed", snap.TypeConfirmed),
			slog.Bool("listRefused", snap.ListRefused),
			slog.Bool("waitSkipped", skipped),
		)
		// Fall through to the live paged LIST below (never worse).
	}

	listStart := time.Now()
	resultList := &unstructured.UnstructuredList{}
	opts := metav1.ListOptions{
		Limit: internalDispatchListPageLimit,
		// #618: the call's own selectors, canonicalised (empty without one).
		// Applied by the APISERVER here, so not counted as in_process.
		LabelSelector: query.labelStr,
		FieldSelector: query.fieldStr,
	}
	pages := 0
	totalItems := 0
	for {
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		default:
		}
		dctx, dial := slowcall.StartDial(ctx, slowcall.BranchInternalRESTConfig, "list", gvr.String()) // #1054: one LIST page
		page, pageErr := nri.List(dctx, opts)
		dial.EndErr(ctx, pageErr)
		if pageErr != nil {
			if waitRanOut && ctx.Err() == nil && typeUnreadable(pageErr) {
				note.Set(namespace)
			}
			// #1858 — see the GET above: a LIST of a type that is not served.
			return nil, false, notServedCandidateOf(rc, gvr, pageErr)
		}
		pages++

		// First page — capture envelope identity (apiVersion / kind /
		// metadata.resourceVersion) onto the result list. Subsequent
		// pages report the SAME envelope (apiserver paged-LIST contract),
		// so we only need page 1. Guard with `== nil` / `== ""` so a
		// future page that drifts (proxy edge) cannot last-write-wins
		// overwrite the page-1 snapshot RV.
		if resultList.Object == nil {
			// Shallow-copy page 1's Object map onto the result list. We
			// rebuild `items` below from accumulated Items via
			// UnstructuredContent(), so dropping page 1's items key (if
			// any) here is fine — but copy every OTHER envelope scalar
			// (apiVersion, kind, metadata sub-map, etc.) verbatim.
			//
			// R3 — OWNERSHIP NOTE (architect 0.30.250 review): page.Object
			// is freshly allocated by client-go's UnstructuredList.Unmarshal
			// on every nri.List call (it is NOT shared with any cache or
			// reused buffer — client-go builds a new map for each LIST
			// response). After the shallow-copy below the *map[string]any
			// values nested under `metadata`/`metadata.continue` are still
			// the page-1 map's children; the subsequent SetContinue("") /
			// SetRemainingItemCount(nil) calls mutate THAT map. This is
			// safe because we own page.Object's tree — page-1 goes out of
			// scope at the next loop iteration and only this resultList
			// retains a reference to it.
			resultList.Object = make(map[string]interface{}, len(page.Object))
			for k, v := range page.Object {
				if k == "items" {
					continue
				}
				resultList.Object[k] = v
			}
		}

		// Append this page's items into the accumulated list. page.Items
		// is the typed []Unstructured slice; appending is O(items-in-page)
		// — at 500-per-page / 50K total, ~100 iterations of 500-element
		// appends.
		resultList.Items = append(resultList.Items, page.Items...)
		totalItems += len(page.Items)

		// Drive the loop on the page's `continue` token. Empty token =>
		// last page; break out of the loop.
		cont := page.GetContinue()
		if cont == "" {
			break
		}
		opts.Continue = cont
		// Clear ResourceVersion on subsequent pages — same rationale as
		// pager.ListPager (line 160-164): a continue token fully
		// determines the page; carrying an RV alongside it errors with
		// "specifying resource version is not allowed when using continue".
		opts.ResourceVersion = ""
		opts.ResourceVersionMatch = ""
	}
	if query.empty() { // a selector may leave out what can't be read
		note.Clear(namespace)
	}

	// CRITICAL — clear page 1's `metadata.continue` and
	// `metadata.remainingItemCount` on the accumulated list. Page 1's
	// envelope (copied verbatim into resultList.Object above) carries a
	// non-empty `continue` token (since the paged walk continues past
	// page 1); leaking that token into the served LIST would tell
	// downstream JQ filters and the JS pagination state that the list
	// is PARTIAL — but it is not, we've accumulated every page. The
	// unpaginated pre-0.30.250 path returned `continue=""` and no
	// `remainingItemCount` here; preserve byte-equivalence by clearing
	// both on the materialised list.
	resultList.SetContinue("")
	resultList.SetRemainingItemCount(nil)

	// Falsifier event — proves the paged path executed (per
	// feedback_falsifier_first_before_ship). One event per served LIST,
	// not per page (to keep the log volume bounded at scale).
	//
	// LEVEL — DEBUG (#170). This is a success/completion event, not a
	// fault. It fires once per served paged LIST, i.e. at the /call rate,
	// which on a healthy portal at scale is ~253K/week — a firehose that
	// drowns real warnings now that LOG_LEVEL=warn is the steady-state prod
	// floor (#163). The old R2 note kept it at WARN to survive a floor
	// raise, but LOG_LEVEL is now an explicit knob: this event stays fully
	// visible (with its pages/items/total_ms fields) at LOG_LEVEL=debug when
	// you actually need it, and the per-cell counters/metrics are unaffected.
	xcontext.Logger(ctx).Debug("internal_dispatch.paged_list.completed",
		slog.String("subsystem", "cache"),
		slog.String("gvr", gvr.String()),
		slog.String("namespace", namespace),
		slog.Int("pages", pages),
		slog.Int("items", totalItems),
		slog.Int64("page_limit", internalDispatchListPageLimit),
		slog.Int64("total_ms", time.Since(listStart).Milliseconds()),
		slog.String("note", "Task #268 / 0.30.250 — paged LIST walk replaces unpaginated nri.List"),
	)

	// Per-user RBAC re-gate on the LIST (defensive authorization). See the
	// GET branch above: branch C reads under the SA client, so an un-narrowed
	// LIST would serve every namespace's items to a denied per-user caller.
	// A caller who may `list` on NO scope the request covers gets the typed
	// re-gate Forbidden (#961) — the apiserver's own answer for that caller,
	// and the informer path's: filterListByRBAC decides it from the RBAC rules,
	// never from how many items survive. An allowed LIST keeps the caller's
	// items (possibly none).
	if !serveUnnarrowed {
		items := make([]*unstructured.Unstructured, len(resultList.Items))
		for i := range resultList.Items {
			items[i] = &resultList.Items[i]
		}
		filtered, decided, gateErr := narrowListToRequester(ctx, call.Path, gvr, namespace, items)
		if !decided {
			return nil, false, gateErr
		}
		narrowed := make([]unstructured.Unstructured, len(filtered))
		for i, p := range filtered {
			narrowed[i] = *p
		}
		resultList.Items = narrowed
	}

	// E6 (#603 §1, #674) — NORMALISE to the envelope every other path
	// serves: exactly {apiVersion, kind, items}, apiVersion/kind synthesized
	// from the GVR (listenvelope.For), byte-identical to the request path's
	// marshalAsList and to the informer branch above for the same items. The
	// live list's metadata (resourceVersion; continue and remainingItemCount
	// were already cleared) is DROPPED: the request path never carries it,
	// so no JQ can depend on it, and keeping it made a branch-C re-resolve
	// differ from the request path by resourceVersion alone (spurious #612
	// "changed" verdicts) and broke the E6 invariant the #603 read-set
	// analysis rests on (reviewer-603, #676). Pinned by
	// TestE6_BranchCLiveListMatchesTheRequestPath (envelope_e6_test.go).
	itemList := make([]any, 0, len(resultList.Items))
	for i := range resultList.Items {
		itemList = append(itemList, resultList.Items[i].Object)
	}
	raw, mErr := json.Marshal(listenvelope.For(gvr.Group, gvr.Version, gvr.Resource, itemList))
	if mErr != nil {
		return nil, false, mErr
	}
	return raw, true, nil
}

// narrowListToRequester leaves of items, a LIST this dispatcher read as snowplow
// (live, or from the informer), what the ctx identity may list. path is the
// request as written, query included (#1049).
//
// decided is false when nothing may be served. err then says why: the typed
// re-gate Forbidden of a LIST the identity may not make at all (#961), or nil when
// there is no verdict (the RC1 guard: no published RBAC snapshot, so a deny would
// say nothing; no identity; an evaluator error). Without a verdict the caller
// falls through instead of serving or storing an empty LIST.
func narrowListToRequester(ctx context.Context, path string, gvr schema.GroupVersionResource, namespace string, items []*unstructured.Unstructured) (kept []*unstructured.Unstructured, decided bool, err error) {
	if internalDispatchRBACSnapshotUnpublished() {
		return nil, false, nil
	}
	_, rawQuery, _ := splitPathQuery(path)
	kept, gateErr := filterListByRBAC(ctx, gvr, namespace, rawQuery, items)
	if isRegateDenied(gateErr) {
		return nil, false, gateErr
	}
	if gateErr != nil {
		return nil, false, nil
	}
	return kept, true, nil
}

// filterAfterKey is the ctx key of withFilterAfter.
type filterAfterKey struct{}

// withFilterAfter marks the read of a stage whose own STORED userAccessFilter
// narrows the answer afterwards (jsonHandlerCore). That filter needs the whole
// LIST: what it checks can differ from the right to the LIST itself.
func withFilterAfter(ctx context.Context) context.Context {
	return context.WithValue(ctx, filterAfterKey{}, true)
}

func filterAfter(ctx context.Context) bool {
	marked, _ := ctx.Value(filterAfterKey{}).(bool)
	return marked
}

// pathHasNullPathSegment reports whether a RESOLVED apiserver path carries the
// fingerprint of a jq-templated segment that folded to empty — i.e. a TRAILING
// SLASH (`.../compositiondefinitions/`) or an EMPTY INTERIOR SEGMENT
// (`.../namespaces//...`). Task #118.
//
// This is the discriminator between the two ways name=="" is reached in the
// LIST branch of dispatchViaInternalRESTConfig:
//
//   - Unintended collapse (returns true): an RA authored a name and/or
//     namespace segment through a jq concat template
//     (`... + "/<resource>/" + .name`) and the fed value was null/absent.
//     gojq evaluates `string + null == string`, so the segment disappears and
//     the path keeps the separator slash that framed it — a trailing '/' when
//     the last segment folded, an empty '//' when an interior segment folded.
//     ParseAPIServerPathToDep then strips the trailing slash and parses
//     name=="", turning the intended by-name GET into a cluster-wide LIST.
//
//   - Intentional LIST (returns false): the RA authored NO name segment
//     (`.../compositiondefinitions`, or `.../namespaces/<ns>/<resource>`), so
//     the resolved path has neither a trailing slash nor an empty interior
//     segment. This is a legitimate "list all of kind X" step and MUST NOT
//     warn — else every legitimate LIST spams the log.
//
// The query string is stripped first (a resolved path may carry `?extras=...`);
// the check is purely on path structure. Note this also flags a null-namespace
// collapse that still carries a name (`.../namespaces//<resource>/foo`) — that
// too is an unintended collapse (an empty interior segment addresses the wrong
// scope), which the caller can log even though such a path takes the GET
// branch; here it is only consulted on the LIST branch, so it fires precisely
// on the null→cluster-LIST case task #118 targets.
func pathHasNullPathSegment(path string) bool {
	path, _, _ = splitPathQuery(path) // fragment and query dropped (#1073 F1)
	if path == "" {
		return false
	}
	// A trailing slash means the terminal templated segment folded to empty.
	if strings.HasSuffix(path, "/") {
		return true
	}
	// An empty interior segment ("//") means an interior templated segment
	// (typically the namespace) folded to empty. TrimPrefix the leading '/'
	// so the mandatory leading separator is not mistaken for an empty segment.
	return strings.Contains(strings.TrimPrefix(path, "/"), "//")
}

// typeUnreadable reports whether a failed LIST says that the TYPE can't be read
// now, for whoever asks. A 4xx is about the request or the account that sent it (a
// selector the apiserver doesn't know, a right that is missing in this namespace, a
// continue token that expired), except a 404 (the type is not served) and a 429
// (also the answer while the type's storage isn't ready). No status at all is a LIST
// that got no whole answer.
func typeUnreadable(err error) bool {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return true
	}
	code := status.Status().Code
	return code < 400 || code >= 500 || code == http.StatusNotFound || code == http.StatusTooManyRequests
}

// syncWaitRelease is why a bounded informer sync wait ended (#1054): the
// informer synced (completed), the caller's ctx ended, or the bound ran out
// first (timeout).
func syncWaitRelease(ctx context.Context, synced bool) slowcall.Release {
	if synced {
		return slowcall.ReleaseCompleted
	}
	if err := ctx.Err(); err != nil {
		return slowcall.CauseOf(err)
	}
	return slowcall.ReleaseTimeout
}
