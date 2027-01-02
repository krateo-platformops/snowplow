// Package objects is the leaf entry point for fetching a single Kubernetes
// object referenced by a resolver. objects.Get serves the object from the
// in-process informer cache when possible (with RBAC narrowing and cache
// dependency recording) and falls back to a direct apiserver GET otherwise.
// It also hosts the shared /call query-param to ObjectReference decoder used
// by the in-process nested-call loopback.
package objects

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/apipath"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	resolveapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/statusdetails"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	lastAppliedConfigAnnotation = "kubectl.kubernetes.io/last-applied-configuration"
)

type Result struct {
	GVR          schema.GroupVersionResource
	Unstructured *unstructured.Unstructured
	Err          *response.Status
	// TypeNotInstalled is set, with Err, when this read decided that its type
	// is not installed on the cluster (#1414). It is the only place that
	// decision is made and the only place the error is created; a caller that
	// turns Err into an error passes THIS on, so the answer is recognised by
	// its Go type and never by what a Status looks like (#1429).
	TypeNotInstalled *statusdetails.TypeNotInstalledError
	// RequesterDialled: the read left snowplow under the requester's own
	// credential (getFromAPIServer). It also marked the ExternalTouchedSink on
	// ctx; a caller that installs its sinks only after the read (the dispatcher's
	// fetch of the dispatched CR) marks them from this.
	RequesterDialled bool
	// PerIdentityDenied (#1476): Err is a Forbidden for the ctx identity, not
	// for snowplow's own credential: the apiserver's 403 refusing THIS read
	// (its typed details name the requested resource) on a read made with the
	// requester's credential or impersonating the ctx identity, or the
	// ServiceAccount read re-gated and denied for the ctx identity. A caller
	// reports it as an expected per-identity deny (WARN), never as a fault. The
	// ServiceAccount's own 403, the impersonation refused included, is not one.
	PerIdentityDenied bool
	// SnowplowDenied (#1708): Err is a 401 or 403 snowplow itself decided, not one
	// an apiserver answered: the ServiceAccount read re-gated and denied for the
	// ctx identity (regateForbidden), or no user endpoint for the caller. A caller that turns Err into an error or a
	// log attribute carries it (ErrAttr, AsError), so deny_by is snowplow.
	SnowplowDenied bool
}

// AsError is err marked as a refusal snowplow decided when this read's Err was
// one (SnowplowDenied), else err unchanged. The conversion of a Result's Err
// into an error rebuilds it from a Status, which carries no origin; this keeps it.
func (r Result) AsError(err error) error {
	if r.SnowplowDenied {
		return redact.SnowplowDeny(err)
	}
	return err
}

func Get(ctx context.Context, ref templatesv1.ObjectReference) (res Result) {
	// #1257 / #1414 — THE REFERENCE IS AN APISERVER PATH OR IT IS REFUSED.
	// A reference reaches this read from a request's query, a nested call's
	// path, a cache entry's inputs or CR content (an apiRef, a walked child),
	// and under the requester's credential or snowplow's own. Whatever its
	// source and credential, its group, version, resource, namespace and name each
	// become one segment of the apiserver path (package apipath, the one rule), or the
	// read is refused here with a 400: before the informer, before any
	// discovery, before any dial.
	if st := checkReference(ref); st != nil {
		// A page's subscription names its parts itself, and one that isn't there is no
		// failure of snowplow's (informerOnlyMiss): DEBUG, as for any other.
		level := slog.LevelError
		if cache.InformerOnlyReadsFromContext(ctx) {
			level = slog.LevelDebug
		}
		xcontext.Logger(ctx).Log(ctx, resolveapi.FailureLogLevel(ctx, level, getTarget("objects.reference", ref), strconv.Itoa(st.Code)),
			"reference is not an apiserver path",
			redact.UpstreamStatus(st.Code, string(st.Reason), st.Message)) // #1682, #1688
		res.Err = st
		return res
	}

	// R5 (0.30.110): resolver-side dep recording. When this Get runs
	// under a cache.WithL1KeyContext ctx, the fetched object becomes a
	// dependency of the L1 entry being populated — record the edge so a
	// later DELETE / ADD / UPDATE of the object invalidates that entry.
	//
	// Gated hard on !cache.Disabled(): with the cache subsystem off
	// there is no DepTracker store to invalidate and no L1 entry to key
	// against; recording would be dead weight. The deferred call reads
	// the FINAL res (after whichever path produced the object) so it
	// covers both the informer-served and apiserver-served branches.
	if !cache.Disabled() {
		defer recordGetDep(ctx, &res)
	}

	log := xcontext.Logger(ctx)

	// Cache routing gate. When the cache subsystem is disabled
	// (CACHE_ENABLED unset/false) there is no informer to serve from;
	// every read goes straight to the apiserver. We do NOT increment the
	// fallthrough counter here — the counters measure the 0.30.96 routed
	// pivot's serve rate, and cache-disabled is "pivot inactive", not a
	// pivot fallthrough.
	if cache.Disabled() {
		// #101: an informer-only ctx (cache.WithInformerOnlyReads — the
		// /refreshes arming path) must NOT reach the apiserver even when the
		// cache subsystem is off: there is no informer to serve from, so the
		// correct informer-only answer is a NotFound-shaped miss, never the
		// endpoint-less-ctx apiserver ERROR. This is the reachable cache-off
		// site (the flag-off branch below is structurally dead — useInformer()
		// folds to !cache.Disabled(), #57).
		if cache.InformerOnlyReadsFromContext(ctx) {
			return informerOnlyMiss(ctx, ref)
		}
		return getFromAPIServer(ctx, ref)
	}

	// 0.30.96 Gap A — routed branch. Serve widget / entry-CR object GETs
	// from the in-process informer cache. #57: implicit-on-cache —
	// useInformer() now folds to !cache.Disabled() (the standalone
	// RESOLVER_USE_INFORMER flag was retired). With cache off the
	// cache.Disabled() short-circuit above already returned, so this
	// block runs only on the cache-on path; the binary is byte-identical
	// to the apiserver path under cache-off (R-FALSE-1 invariant
	// preserved via the single CACHE_ENABLED master gate).
	//
	// Per feedback_no_special_cases.md: the branch is uniform across
	// every GVR — the gate is cache-mode + informer-state predicates,
	// never a per-resource switch.
	if useInformer() {
		// Lazy-start the objects_get.summary goroutine the first time
		// the pivot is exercised (sync.Once-bounded; never started when
		// the flag stays off for the process lifetime).
		startObjectsGetSummary()

		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err == nil {
			gvr := gv.WithResource(ref.Resource)
			rw := cache.Global()
			// Passthrough mode has no informers (cache=off diagnostic
			// mode); metadata-only GVRs carry only ObjectMeta — neither
			// can satisfy a full-object resolver read.
			if rw != nil && !rw.IsPassthrough() && !rw.IsMetadataOnly(gvr) {
				// 0.30.97: gate the served path on IsServable
				// (registered AND HasSynced) — the uniform servability
				// predicate also used by the resolver pivot. A
				// not-yet-fully-synced widget GVR must never serve a
				// stale/partial object: its indexer partition can still
				// be draining even after HasSynced has flipped at the
				// start of the processor drain, and a pre-sync miss is
				// indistinguishable from a real NotFound. Anything
				// non-servable falls through to the apiserver.
				if !rw.IsServable(gvr) {
					// Not registered / not yet synced. Fire best-effort
					// lazy registration so a SUBSEQUENT call can serve;
					// EnsureResourceType is idempotent + singleflighted
					// under rw.mu. This call still falls through to the
					// apiserver — pre-sync reads would look identical to
					// a real NotFound.
					_, _ = rw.EnsureResourceTypeFor(ctx, gvr)
					log.Debug("objects.Get: informer not servable; apiserver fallthrough",
						slog.String("gvr", gvr.String()),
						slog.String("ns", ref.Namespace),
						slog.String("name", ref.Name))
				} else if obj, hit := rw.GetObject(ctx, gvr, ref.Namespace, ref.Name); hit && filterGetByRBAC(ctx, gvr, obj) {
					// Cache hit AND the context's user is RBAC-authorized
					// to `get` this object.
					//
					// Tag 0.30.101: filterGetByRBAC is the GET-verb RBAC
					// check — the GET-path sibling of Tag A (0.30.100,
					// the resolver pivot's LIST filter). The informer
					// branch bypasses the per-user `<username>-
					// clientconfig` bearer token that getFromAPIServer
					// reads, so without this check a narrow-RBAC user
					// GETting a known object name in a namespace they
					// have no `get` grant for would receive it.
					// FAIL-CLOSED: a denied GET, a missing identity, or
					// an evaluator error all return false → this branch
					// is skipped → the call falls through to
					// getFromAPIServer, which issues the GET under the
					// user's own token (the apiserver's authoritative
					// 403). See filterGetByRBAC (informer_serve.go).
					//
					// DeepCopy so the strip never mutates the shared
					// informer-store object, then apply the EXACT same
					// field strips getFromAPIServer performs (see
					// stripForServe — byte-equivalence is mandatory per
					// feedback_cache_must_not_constrain_jq.md).
					out := obj.DeepCopy()
					stripForServe(out)
					objectsGetInformerServed.Add(1)
					log.Debug("objects.Get: served from informer",
						slog.String("gvr", gvr.String()),
						slog.String("ns", ref.Namespace),
						slog.String("name", ref.Name))
					res.GVR = gvr
					res.Unstructured = out
					return res
				} else if !hit {
					// #1668 — a synced informer that does not hold the object
					// answers its absence itself, in the apiserver's own order:
					// authorize, then look up. See answerAbsence.
					if absent, ok := answerAbsence(ctx, gvr, ref.Namespace, ref.Name); ok {
						return absent
					}
				}
				// Fall through to the apiserver for either:
				//   - GET-miss (informer synced, object absent) whose
				//     verdict is not trustworthy (#1668: otherwise
				//     answerAbsence has answered above);
				//   - GET-hit but RBAC-denied / no-identity / evaluator
				//     error (Tag 0.30.101 filterGetByRBAC) — the
				//     apiserver issues the GET under the user's own
				//     token and returns the authoritative 403.
			}
		}
		// #101: informer-only reads. On an endpoint-less internal route (the
		// /refreshes arming path, cache.WithInformerOnlyReads) the apiserver
		// fallthrough is unreachable-by-design — getFromAPIServer dies at the
		// UserConfig read with a noisy 401-shaped ERROR and the coord is
		// fail-closed-skipped anyway. Return the NotFound-shaped Err the caller
		// already handles, quietly, WITHOUT attempting the doomed apiserver GET.
		// Placed AFTER the informer-serve attempt so a genuine informer HIT still
		// serves; only the fallthrough is short-circuited (serve set unchanged).
		if cache.InformerOnlyReadsFromContext(ctx) {
			return informerOnlyMiss(ctx, ref)
		}
		// Any fall-through inside the routed branch — parse failure,
		// nil/passthrough/metadata-only watcher, not-synced, GET-miss,
		// RBAC-denied GET — is an apiserver-served call under the active
		// pivot.
		objectsGetApiserverFallthrough.Add(1)
		return getFromAPIServer(ctx, ref)
	}

	// Flag off: pivot inactive. Take the apiserver branch unchanged from
	// pre-0.30.96. No counter increment — see the cache.Disabled() note.
	// #101: the informer-only guard for the cache-off case lives at the
	// cache.Disabled() early-return above (the reachable site); this branch is
	// structurally dead (useInformer() == !cache.Disabled(), #57), so no guard
	// is needed here.
	return getFromAPIServer(ctx, ref)
}

// getTarget names a read of ref as a failure target of one log site (#1569):
// the site and the reference's coordinates. Only its digest is held.
func getTarget(site string, ref templatesv1.ObjectReference) string {
	return site + "\x00" + ref.APIVersion + "\x00" + ref.Resource + "\x00" + ref.Namespace + "/" + ref.Name
}

// checkReference is nil for a reference whose group, version, resource, namespace
// and name are each one apiserver path segment, else the 400 that refuses it. An
// empty namespace or name is left to the read (a cluster-scoped object has no
// namespace), and so is a group/version that does not parse: the read answers its
// own 400 for it.
func checkReference(ref templatesv1.ObjectReference) *response.Status {
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return nil
	}
	if err := apipath.CheckGVR(gv.WithResource(ref.Resource), apipath.Reference); err != nil {
		return response.New(http.StatusBadRequest, err)
	}
	for _, f := range []struct{ field, value string }{{"name", ref.Name}, {"namespace", ref.Namespace}} {
		if f.value == "" {
			continue
		}
		if err := apipath.Segment(apipath.Reference(f.field), f.value); err != nil {
			return response.New(http.StatusBadRequest, err)
		}
	}
	return nil
}

// informerOnlyMiss returns the NotFound-shaped Result an informer-only ctx
// (#101, cache.WithInformerOnlyReads) yields on a routed-branch fallthrough,
// WITHOUT touching the apiserver. It fills res.GVR (best-effort parse) so the
// caller's telemetry keeps the coordinate, and a NotFound-coded res.Err so the
// existing fail-closed skip (subscriptionKeyExtras: got.Err != nil → skip)
// applies unchanged. Logged at Debug only — this is the expected quiet path on
// an endpoint-less route, NOT the "unable to get user endpoint" ERROR it
// replaces.
func informerOnlyMiss(ctx context.Context, ref templatesv1.ObjectReference) (res Result) {
	if gv, err := schema.ParseGroupVersion(ref.APIVersion); err == nil {
		res.GVR = gv.WithResource(ref.Resource)
	}
	xcontext.Logger(ctx).Debug("objects.Get: informer-only ctx, apiserver fallthrough suppressed",
		slog.String("gvr", res.GVR.String()),
		slog.String("ns", ref.Namespace),
		slog.String("name", ref.Name))
	// #1811 — the object the request addressed, as the dialled 404 below
	// names it.
	res.Err = statusdetails.WithObjectAt(response.New(http.StatusNotFound,
		apierrors.NewNotFound(res.GVR.GroupResource(), ref.Name)), res.GVR.GroupResource(), ref.Name)
	return res
}

// preDialScopeFn resolves whether a GVR is namespaced, through the process-wide
// ServiceAccount discovery singleton (shape metadata only), as #677's branch C
// does. A seam only so the hermetic arms can answer without a cluster;
// production never reassigns it.
var preDialScopeFn = dynamic.SharedSAScopeForGVR

// preDialGetDenied reports whether the ctx identity's `get` of (gvr, namespace,
// name) is denied before any fetch (#1483). It is false, leaving the decision to
// the dial and the post-fetch re-gate, when it cannot decide: a namespaced GVR
// (or one whose scope cannot be read) referenced without a namespace is never
// authorized cluster-wide, and a deny that coincides with an RBAC snapshot not
// yet published is not trusted (#677's RC1 guard).
func preDialGetDenied(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) bool {
	if namespace == "" {
		namespaced, err := preDialScopeFn(gvr)
		if err != nil || namespaced {
			return false
		}
	}
	if authorizeGetOf(ctx, gvr, namespace, name) {
		return false
	}
	return !rbacSnapshotUnpublished()
}

// rbacSnapshotUnpublished is #677's RC1 signal (internalDispatchRBACSnapshotUnpublished
// in restactions/api): the RBAC snapshot the evaluator reads is not published
// yet. With the cache off the evaluator asks the apiserver, so it never applies.
func rbacSnapshotUnpublished() bool {
	if cache.Disabled() {
		return false
	}
	return cache.Global() == nil || cache.LiveRBACSnapshot() == nil
}

// regateForbidden is the 403 a ServiceAccount read re-gated and denied for the
// ctx identity returns, decided before the dial or after the fetch: one body.
// #1811: its details name the object the request addressed (group, resource,
// name), as the dialled 403 does.
func regateForbidden(gvr schema.GroupVersionResource, namespace, name string) *response.Status {
	return statusdetails.WithObjectAt(response.New(http.StatusForbidden,
		apierrors.NewForbidden(gvr.GroupResource(), name,
			fmt.Errorf("user not authorized to get %s/%s", namespace, name))), gvr.GroupResource(), name)
}

// regateDenyAttr is the err group of the 403 the re-gate decided: status,
// reason and err.deny_by=snowplow, no message (#1708).
func regateDenyAttr() slog.Attr {
	return redact.SnowplowDenySample(http.StatusForbidden, string(response.StatusReasonForbidden)).LogAttr()
}

func getFromAPIServer(ctx context.Context, ref templatesv1.ObjectReference) (res Result) {
	log := xcontext.Logger(ctx)

	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		log.Log(ctx, resolveapi.FailureLevelOf(ctx, slog.LevelError, getTarget("objects.groupVersion", ref), err),
			"unable to parse group version", slog.Any("reference", ref), redact.UpstreamErr(err))
		res.Err = response.New(http.StatusBadRequest, err)
		return
	}
	res.GVR = gv.WithResource(ref.Resource)
	ep, err := xcontext.UserConfig(ctx)
	if err != nil {
		log.Log(ctx, resolveapi.FailureLevelOf(ctx, slog.LevelError, getTarget("objects.userEndpoint", ref), err),
			"unable to get user endpoint", redact.UpstreamErr(err))
		res.Err = response.New(http.StatusUnauthorized, err)
		res.SnowplowDenied = true // #1708: snowplow found no credential for the caller; no apiserver was asked

		return
	}

	// 0.30.103: ClientConfigFor returns the context-injected
	// internal-dispatch *rest.Config when an internal/startup driver
	// (Phase 1's SA-credentialed walk) is in flight, else delegates to
	// the unchanged kubeconfig.NewClientConfig per-user path. This is
	// what makes Phase 1's SA fetch work — the SA's raw-PEM CA cannot
	// survive kubeconfig.NewClientConfig, which base64-decodes it (see
	// cache.WithInternalRESTConfig). A token-only per-user endpoint (the
	// sandbox visitor's) does: plumbing v1.68.0 carries its bearer token
	// (token_only_endpoint_dial_test.go).
	rc, err := cache.ClientConfigFor(ctx, ep)
	if err != nil {
		log.Log(ctx, resolveapi.FailureLevelOf(ctx, slog.LevelError, getTarget("objects.clientConfig", ref), err),
			"unable to create kubernetes client config", redact.UpstreamErr(err))
		res.Err = response.New(http.StatusInternalServerError, err)
		return
	}

	// #1483 — AUTHORIZE BEFORE THE DIAL, as #677 did for branch C. A ServiceAccount
	// read for a narrowing identity (rbac.MustRegateSADial) is re-gated below
	// with the `get` verdict for (identity, GVR, namespace, name), which does not
	// depend on the object's content. So the verdict is known before the
	// ServiceAccount fetches anything: a deny returns the same 403 the post-fetch
	// re-gate returns, with no apiserver round trip. On krateo-057 the cohort
	// seed fetched ~1,960 RESTActions a day only to discard them.
	//
	// Same fall-throughs as #677: the verdict is not decided here, and the dial
	// and the post-fetch re-gate run as before, when the ref has no namespace for
	// a GVR that is namespaced or whose scope cannot be read, and when the deny
	// coincides with an RBAC snapshot not yet published (the RC1 guard).
	if rbac.MustRegateSADial(ctx) && preDialGetDenied(ctx, res.GVR, ref.Namespace, ref.Name) {
		log.Log(ctx, resolveapi.FailureLogLevel(ctx, slog.LevelWarn, getTarget("objects.regate", ref), resolveapi.ClassPerIdentityDenied),
			"objects.getFromAPIServer: SA-credentialed fetch re-gated and DENIED for the ctx identity; failing closed",
			slog.String("subsystem", "cache"),
			slog.String("gvr", res.GVR.String()),
			slog.String("namespace", ref.Namespace),
			slog.String("name", ref.Name),
			slog.String("decided", "before_dial"),
			slog.String("sa_regate_origin", rbac.SARegateOrigin(ctx)),
			slog.String("sa_regate_trigger", rbac.SARegateTrigger(ctx)),
			slog.String("sa_regate_scope", rbac.SARegateScope(ctx)),
			slog.String("key_hash", rbac.SARegateKeyHash(ctx)),
			regateDenyAttr(), // #1708
		)
		res.Err = regateForbidden(res.GVR, ref.Namespace, ref.Name)
		res.PerIdentityDenied = true // #1476 — denied for the ctx identity
		res.SnowplowDenied = true    // #1708
		return
	}

	// Ship D (0.30.141) — F-6: objects.getFromAPIServer is the routed
	// pivot's apiserver fall-through arm. Record BEFORE the upstream
	// client build so a panicking construction still increments the
	// counter (AC-D.3 ordering).
	cache.RecordApiserverFallthrough(ctx, cache.ReasonClientBuild, res.GVR.String())
	// #1115 — the client is this request's: its RESTMapper discovery runs on
	// client-go's own context.TODO(), so the budget is bound to the client.
	cli, err := dynamic.NewClient(credhttp.BindRequestBudget(ctx, rc))
	if err != nil {
		log.Log(ctx, resolveapi.FailureLevelOf(ctx, slog.LevelError, getTarget("objects.dynamicClient", ref), err),
			"unable to create kubernetes dynamic client", redact.UpstreamErr(err))
		res.Err = response.New(http.StatusInternalServerError, err)
		return
	}

	// A read under the requester's own credential returns what the APISERVER
	// allows THIS requester, which the in-process snapshot may not know: on a
	// partial snapshot two identities can share a key while the apiserver
	// allows one and refuses the other. So it marks the resolve as dialled by
	// the requester, exactly as a stage's dial does (resolve.go), and every Put
	// gate declines it. Marked BEFORE the dial, so a failed read still counts.
	// Never a third-party touch: the credential is the requester's.
	//
	// An internal driver's read is not marked here. A plain ServiceAccount read
	// is re-gated below against the same snapshot that made the key, which only
	// lacks bindings, so it cannot carry one identity's view to another. An
	// IMPERSONATED read (the refresher's, #574) is not re-gated (MustRegateSADial
	// skips it) and is not marked either: it can store the representative's view
	// in a shared cell on a partial snapshot. That route is #1233, fixed apart.
	if cache.RequesterCredentialFor(ctx) {
		cache.ExternalTouchedSinkFromContext(ctx).Bump()
		res.RequesterDialled = true
	}
	// #1115 — the request's own ctx, so a customer read carries its page
	// budget to the round trip (credhttp.BudgetTransport); background work has
	// none and is unchanged by it.
	named, listed, _ := dynamic.ServedName(res.GVR)
	registeredAtSend := cache.Global().IsRegistered(named)
	uns, sent, err := readObject(ctx, cli, res.GVR, named, listed, ref)
	if sent == named && !registeredAtSend && (err == nil || (apierrors.IsNotFound(err) && namesRequested(err, sent, ref.Name))) {
		// The object, or the object's own 404: the apiserver serves the type and
		// lets the caller read it. The type's 404 comes also from a read that
		// discovery sent on: its list lags behind a removal. A type that was
		// registered when the read went out and isn't now was removed in between:
		// this answer is older.
		cache.Global().EnsureAnsweredType(ctx, sent)
	}
	if err == nil {
		// The cluster's own name of the type. Another spelling of it reaches the
		// same object, and what is stored, watched and counted for the read goes
		// by this name. A failure keeps the name the request gave.
		res.GVR = sent
	}
	if err != nil {
		log.Log(ctx, resolveapi.FailureLevelOf(ctx, slog.LevelError, getTarget("objects.get", ref), err),
			"unable to get resource",
			slog.String("name", ref.Name), slog.String("namespace", ref.Namespace),
			// #1684: this error is the apiserver's (or a conversion webhook's, or an
			// aggregated API's) StatusError, whose text can name the requesting
			// user unquoted: status, reason, digest, service accounts only.
			slog.String("gvr", res.GVR.String()), redact.UpstreamErr(err))

		// #1811 — a 403 or 404 names the object the REQUEST addressed
		// (res.GVR's group and resource, ref.Name): err is the apiserver's (or
		// an aggregated API's, or a conversion webhook's) decoded body, and its
		// details (name, group, kind, uid, causes) are never copied (#1681).
		// Any other failure (the 500 below) names no object.
		res.Err = response.New(http.StatusInternalServerError, err)
		if st, ok := credhttp.BudgetStatus(err); ok {
			res.Err = st // #1115 — 504 Timeout
		} else if apierrors.IsForbidden(err) {
			res.Err = statusdetails.WithObjectAt(response.New(http.StatusForbidden, err), res.GVR.GroupResource(), ref.Name)
			res.PerIdentityDenied = dialsAsCtxIdentity(ctx, rc) && forbidsRequested(err, res.GVR, ref.Name)
		} else if dynamic.IsNotServed(err) {
			// #1414 — 424, before the object's 404.
			res.TypeNotInstalled = typeNotInstalled(res.GVR)
			res.Err = res.TypeNotInstalled.Status()
		} else if apierrors.IsNotFound(err) {
			res.Err = statusdetails.WithObjectAt(response.New(http.StatusNotFound, err), res.GVR.GroupResource(), ref.Name)
		}

		return
	}

	// Part 2 (#269 site 3): re-gate the SA-credentialed fetch. cli.Get above ran
	// under the ctx *rest.Config, which for the BACKGROUND refresher is the SA
	// config (cache.ClientConfigFor) even though the ctx identity is a
	// per-user-cohort REPRESENTATIVE (non-SA). Without this gate the refresher's
	// re-resolve serves a denied object under the SA and re-populates a per-user L1
	// cell cross-user. mustRegateSADial is FALSE for a live request (no SA cred on
	// ctx post-Part-1 → dials as the user, authoritative 403) and for a genuine
	// SA / identity-free operation (serveUnnarrowed) — so both are unchanged; it is
	// TRUE only for an SA-credentialed dispatch under a real narrowing identity,
	// where we apply the SAME per-user gate the informer branch uses (filterGetByRBAC)
	// and FAIL CLOSED on deny. No per-resource carve-outs (feedback_no_special_cases).
	if rbac.MustRegateSADial(ctx) && !filterGetByRBAC(ctx, res.GVR, uns) {
		// #574 — attribute the refusal to its driver and cell (see
		// rbac/sa_regate_attribution.go).
		log.Log(ctx, resolveapi.FailureLogLevel(ctx, slog.LevelWarn, getTarget("objects.regate", ref), resolveapi.ClassPerIdentityDenied),
			"objects.getFromAPIServer: SA-credentialed fetch re-gated and DENIED for the ctx identity; failing closed",
			slog.String("subsystem", "cache"),
			slog.String("gvr", res.GVR.String()),
			slog.String("namespace", ref.Namespace),
			slog.String("name", ref.Name),
			slog.String("decided", "after_fetch"),
			slog.String("sa_regate_origin", rbac.SARegateOrigin(ctx)),
			slog.String("sa_regate_trigger", rbac.SARegateTrigger(ctx)),
			slog.String("sa_regate_scope", rbac.SARegateScope(ctx)),
			slog.String("key_hash", rbac.SARegateKeyHash(ctx)),
			regateDenyAttr(), // #1708
		)
		res.Unstructured = nil
		res.Err = regateForbidden(res.GVR, ref.Namespace, ref.Name)
		res.PerIdentityDenied = true // #1476 — denied for the ctx identity
		res.SnowplowDenied = true    // #1708
		return
	}

	annotations := uns.GetAnnotations()
	if annotations != nil {
		delete(annotations, lastAppliedConfigAnnotation)
		uns.SetAnnotations(annotations)
	}
	uns.SetManagedFields(nil)

	res.Unstructured = uns
	res.Err = nil
	return
}

// readObject reads the object ref names, and returns the type the read went out
// for: gvr, or the type its name stands for.
//
// A read through the client's mapper downloads discovery first, with the
// caller's credential, and the caller may be one who isn't allowed to. When the
// process holds the type's name already (listed: named is it, dynamic.ServedName),
// the read goes out under it at once. The apiserver authorizes a read before it
// looks anything up, so what it answers is the answer, but for a 404 that doesn't
// name the object: that one can be the type's. It is left to the mapper, and so
// is every read of a type the process doesn't hold: a type that was installed a
// moment ago, or one that nothing serves (424 for everybody).
func readObject(ctx context.Context, cli dynamic.Client, gvr, named schema.GroupVersionResource, listed bool, ref templatesv1.ObjectReference) (uns *unstructured.Unstructured, sent schema.GroupVersionResource, err error) {
	opts := dynamic.Options{Namespace: ref.Namespace, GVR: gvr, Sent: &sent}
	if listed {
		direct := opts
		direct.GVR, direct.AsNamed = named, true
		uns, err = cli.Get(ctx, ref.Name, direct)
		if !apierrors.IsNotFound(err) || namesRequested(err, named, ref.Name) {
			return uns, sent, err
		}
	}
	uns, err = cli.Get(ctx, ref.Name, opts)
	return uns, sent, err
}

// dialsAsCtxIdentity reports whether a read built from rc presents the ctx
// identity to the apiserver (#1476): the requester's own credential, or a
// config that impersonates an identity (the refresher's, #574). A 403 to such
// a read is that identity's answer; a 403 to the ServiceAccount's own
// credential is snowplow's.
func dialsAsCtxIdentity(ctx context.Context, rc *rest.Config) bool {
	if cache.RequesterCredentialFor(ctx) {
		return true
	}
	if rc == nil {
		return false
	}
	imp := rc.Impersonate
	return imp.UserName != "" || imp.UID != "" || len(imp.Groups) > 0
}

// forbidsRequested reports whether a Forbidden's typed Status details name the
// object the read asked for (#1476): its group, resource AND name, so the
// apiserver's authorization of THIS read refused it. A Forbidden that names
// anything else is not an answer about the read: the apiserver refusing the
// impersonation itself names the impersonated user, group or ServiceAccount
// (the ServiceAccount's own fault, #608), including when the read is of a
// serviceaccounts object. By type only, never the message.
//
// The one case it cannot tell apart: the read of the very ServiceAccount
// being impersonated, refused at impersonation, names the same group,
// resource and name as the read; it is marked as the identity's deny.
func forbidsRequested(err error, gvr schema.GroupVersionResource, name string) bool {
	return namesRequested(err, gvr, name)
}

// namesRequested reports whether err's typed Status details name the object the
// read asked for. The 404 of a type the apiserver doesn't serve doesn't: it is
// plain text, and the Status that client-go's dynamic client makes of it names
// nothing.
func namesRequested(err error, gvr schema.GroupVersionResource, name string) bool {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return false
	}
	d := status.Status().Details
	return d != nil && d.Group == gvr.Group && d.Kind == gvr.Resource && d.Name == name
}

// ReasonFailedDependency is the Status reason of a 424 answer
// (statusdetails.ReasonFailedDependency, the one definition).
const ReasonFailedDependency = statusdetails.ReasonFailedDependency

// typeNotInstalled is the answer to a read whose type the apiserver does not
// serve (#1414): 424 Failed Dependency, not 404. A 404 says an OBJECT is not
// there: a reader retries it as a cold start and takes it, on a refetch, as a
// confirmed delete. Here nothing was deleted and no retry can help: something
// the read needs is not installed on this cluster.
//
// The message is shown to users as it is, so it is built from the type's
// coordinates alone: no object name or namespace, no identity, none of the
// apiserver's text. One rule for every type. The body, with the type in its
// details (#1429), is the error's Status().
//
// This is the ONLY constructor of the error in the module
// (statusdetails/typenotinstalled_fence_test.go).
func typeNotInstalled(gvr schema.GroupVersionResource) *statusdetails.TypeNotInstalledError {
	return &statusdetails.TypeNotInstalledError{
		GVR:     gvr,
		Message: statusdetails.TypeNotInstalledMessage(gvr),
	}
}

// recordGetDep registers an exact-object dependency edge for a
// successful objects.Get, keyed by the L1 key carried in ctx.
//
// R5 (0.30.110): invoked deferred from Get, only when the cache
// subsystem is enabled (the caller gates on !cache.Disabled()). It is a
// no-op when:
//
//   - ctx carries no L1 key (cache.L1KeyFromContext == "") — the Get is
//     not populating a cacheable L1 entry; recording would be a stray
//     edge. This is the AC-R5 negative case.
//   - the Get did not produce an object (res.Err set or res.Unstructured
//     nil) — there is nothing to depend on.
//
// The recorded tuple is (res.GVR, namespace, name): a DELETE of that
// object self-evicts the L1 entry; an ADD/UPDATE dirty-marks it.
func recordGetDep(ctx context.Context, res *Result) {
	l1Key := cache.L1KeyFromContext(ctx)
	if l1Key == "" {
		return
	}
	if res == nil || res.Err != nil || res.Unstructured == nil {
		return
	}
	cache.Deps().Record(ctx, l1Key, res.GVR, res.Unstructured.GetNamespace(), res.Unstructured.GetName())
}

// ErrAttr is the log attribute of a Get result's Err (#1684). Err is a
// response.Status whose message can be the apiserver's (or a conversion
// webhook's) own text, which names the requesting user in shapes no pattern
// lists. Only status, reason, digest and service accounts are logged; the
// digest correlates the line to the objects.get line and to the caller's body.
func ErrAttr(res Result) slog.Attr {
	st := res.Err
	if st == nil {
		return slog.String(redact.ErrKey, "")
	}
	smp := redact.StatusSample(st.Code, string(st.Reason), st.Message)
	if res.SnowplowDenied {
		smp = smp.DecidedBySnowplow() // #1708
	}
	return smp.LogAttr()
}
