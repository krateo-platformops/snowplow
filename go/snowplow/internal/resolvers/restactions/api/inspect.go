// inspect.go — the dispatch-free RESTAction read-set enumeration that backs
// the snowplow `GET /rbac` endpoint (design docs/restaction-rbac-endpoint-design.md).
//
// PURPOSE: core-provider needs the full set of (group, resource, verb) tuples
// that resolving a given RESTAction WILL read, so it can pre-generate the
// RBAC (Roles/RoleBindings) a user needs BEFORE the first `/call`. This file
// enumerates that read-set from the RA's `api[]` stages WITHOUT dispatching —
// no apiserver reads of the referenced data, no per-user creds. Every
// primitive it calls is existing snowplow code (the §3 reuse map); only the
// enumeration walk is new.
//
// ZERO dispatch-path modification: InspectReadSet is a read-only sibling of
// Resolve; it does NOT touch Resolve, the dispatcher, or the refilter. It
// lives in package `api` only because the primitives it reuses
// (topologicalSort, createRequestOptions, resolveUAFResources,
// discoveryClientFor) are package-private here — exporting one orchestrator is
// cleaner than exporting four internals.
//
// CLASSIFICATION mirrors resolveStageEndpoint's PRECEDENCE (resolve.go:370-392):
// uafActive is checked BEFORE the EndpointRef branch, so a stage with BOTH a
// userAccessFilter AND an endpointRef dispatches via the SA + refilters — it is
// a UAF stage, NOT an external one. The classification order therefore is:
//   - UserAccessFilter != nil      → EMIT one row per resolved plural, with
//                                    the UAF's own verb verbatim (refilter.go:260).
//                                    Takes precedence over EndpointRef.
//   - EndpointRef != nil (no UAF)  → OMIT (external; not an in-cluster read).
//   - otherwise (in-cluster GET)   → EMIT one `get` row for the stage's GVR.
//
// At inspect time the dict holds ONLY `extras`, seeded in the SAME SHAPE the
// dispatcher uses before the first stage — extras at TOP LEVEL
// (resolve.go, `dict = maps.DeepCopyJSON(opts.Extras)`), not nested under an
// "extras" key. #512: this comment used to claim "the same map the dispatcher
// would seed it with" while the code nested them, so `${ "/api/v1/namespaces/"
// + .nsName }` — the shape of the real fixture at
// testdata/widgets/button.extras.apiref.yaml:26 — rendered `.nsName` as null at
// enumeration time and as the caller's value at dispatch. No templated path had
// ever rendered a real value through this pass.
//
// A stage whose path templates off an UPSTREAM stage's output (not present in
// the seed dict) cannot be materialized → it is reported as UNRESOLVABLE (a
// fail-loud non-200 at the handler), never silently dropped.

package api

import (
	"context"
	"fmt"
	"log/slog"
	"sort"

	xcontext "github.com/krateo-platformops/plumbing/context"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/redact"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/plumbing/maps"
)

// Resource is one (group, version, resource, namespace, verb) tuple the
// RESTAction's resolve would read. `name` is always "" — RBAC pre-generation
// grants at the resource level, not the object level. The full tuple is the
// dedupe key (design §4).
type Resource struct {
	Group     string `json:"group"`
	Version   string `json:"version"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name,omitempty"`
	Verb      string `json:"verb"`
	// NonReadVerb flags a row whose Verb is not a read verb (get/list/watch —
	// uafVerbIsRead, refilter.go). Only a userAccessFilter stage can produce
	// one: its verb is threaded verbatim into rbac.EvaluateRBAC, so a UAF
	// authored (or written straight to etcd) with a write verb would otherwise
	// suggest a Role granting that write verb (#179). The verb is still emitted
	// verbatim — bounding it would corrupt the read-set for the legit
	// `verb: create` portal pickers (refilter.go warn-only rationale) — but the
	// flag lets the caller (core-provider) refuse to mint a write-granting Role.
	// omitempty: read rows omit it, so every existing response stays
	// byte-identical (design §4).
	NonReadVerb bool `json:"nonReadVerb,omitempty"`

	// NamespaceUnknown says the stage reads a NAMESPACED resource whose
	// namespace is not yet determined — the template interpolates it, and at
	// /rbac time there is no composition instance to interpolate from. That is
	// the NORMAL case for the endpoint's own caller (core-provider asks before
	// the first /call), not an anomaly (#504).
	//
	// WHY A FIELD RATHER THAN AN EMPTY Namespace. `Namespace` is omitempty and
	// dedupeSortResources keys on it, so an unknown namespace rendered as "" is
	// byte-identical to a GENUINELY cluster-scoped row and the two MERGE —
	// after which nothing downstream can tell "namespaced, scope unknown" from
	// "cluster-scoped". That distinction is load-bearing for the consumer:
	// core-provider's live generator (GenerateClusterScoped) ignores per-row
	// namespace today and grants cluster-wide either way, but its documented
	// Phase 3 move to Generate maps Namespace=="" to a ClusterRole — so without
	// this flag the widening would arrive silently, inherited rather than
	// decided.
	//
	// omitempty: a row with a known namespace, and every cluster-scoped row,
	// omits it — so existing responses stay byte-identical.
	NamespaceUnknown bool `json:"namespaceUnknown,omitempty"`
}

// Unresolved names a stage the inspect pass could not enumerate from the
// empty (extras-only) dict. Any non-empty Unresolved slice makes the handler
// answer 422 (never 200) — under-enumerating the read-set would silently
// under-grant RBAC at the first /call.
//
// Reason is one of the stable tokens (UnresolvedReasons): what a client
// switches on. Message is the prose for a person; it can change and is never
// parsed (#1619).
type Unresolved struct {
	Stage   string `json:"stage"`
	Reason  string `json:"reason" enums:"stageDataInResourcesFrom,resourceNotServed,discoveryFailed,noRequestPath,unrenderedTemplate,pathNotAsServed,pathValueRefused,jqPathError,jqPayloadError,jqHeaderError,templatedResource,noStaticResource,notEnumerablePath,unknownDependency,cyclicDependency"`
	Message string `json:"message"`
}

// saRESTConfigForInspectFn is the package-private seam over the SA
// *rest.Config source the inspect pass uses for discovery-validation. Mirrors
// saRESTConfigForDiscoveryFn (discovery_dispatch.go:106): production wires
// dynamic.ServiceAccountRESTConfig (the CA-bearing in-cluster singleton — NOT
// a per-caller token client, which would re-introduce the #43 x509); the
// falsifier swaps in a builder pointed at an httptest TLS server with a
// synthetic CA.
var saRESTConfigForInspectFn = dynamic.ServiceAccountRESTConfig

// SetServiceAccountRESTConfigForInspectForTest swaps saRESTConfigForInspectFn
// and returns a restore func, so a handler-level test can drive the REAL
// InspectReadSet (e.g. GET /rbac's #1116 arm). TEST-ONLY: production code
// MUST NOT call it.
func SetServiceAccountRESTConfigForInspectForTest(fn func() (*rest.Config, error)) func() {
	prev := saRESTConfigForInspectFn
	saRESTConfigForInspectFn = fn
	return func() { saRESTConfigForInspectFn = prev }
}

// InspectReadSet walks `in.Spec.API` in topologicalSort order and returns the
// in-cluster (group, version, resource, verb) read-set that resolving `in`
// would touch, plus any stages that could not be enumerated from the
// extras-only dict. It dispatches NOTHING: paths are jq-evaluated against the
// empty dict (createRequestOptions), classified (ParseAPIServerPathToDep for
// resource paths, ParseAPIServerDiscoveryPath for bare discovery paths),
// discovery-validated under the SA *rest.Config, and emitted. UAF stages emit
// their own verb verbatim, fanned out one row per resolved plural.
//
// The returned []Resource is deduped over the full tuple and lexicographically
// sorted, so an unchanged RA yields a byte-identical response.
func InspectReadSet(ctx context.Context, in *templates.RESTAction, extras map[string]any) ([]Resource, []Unresolved, error) {
	log := xcontext.Logger(ctx)

	if in == nil {
		return nil, nil, fmt.Errorf("inspect: nil RESTAction")
	}

	stages := in.Spec.API
	// #1116 — the same rule the resolver holds (reserved_extras.go): extras
	// that name a stage, an errorKey or slice would stand in for the stage's
	// output here exactly as they would in ResolveWithFailure, and the read-set
	// would be enumerated from a forged value for a /call that is always
	// refused. The refusal is returned as the *ReservedExtrasError; GET /rbac
	// answers the same 400 /call does.
	if err := RefuseReservedExtras(ctx, stages, extras, in.GetNamespace(), in.GetName()); err != nil {
		return nil, nil, err
	}
	// The inspect dict holds ONLY extras — the seed the dispatcher would
	// start the first stage with. Upstream stage outputs are deliberately
	// absent: a stage that needs them is UNRESOLVABLE (reported, not guessed).
	//
	// #512 — SHAPE PARITY WITH THE DISPATCHER IS THE POINT. The dispatcher does
	// `dict = maps.DeepCopyJSON(opts.Extras)` (resolve.go), putting extras at the
	// TOP LEVEL. This used to do `dict["extras"] = extras`, one level down, so a
	// template reading `.nsName` saw null here and the caller's value there — the
	// enumeration was computed against a path the dispatcher would never request.
	// Same copy helper as the dispatcher, so an extras value cannot be mutated
	// through the caller's map either.
	//
	// NOT seeded, deliberately: the dispatcher's `dict["slice"]` paging block.
	// /rbac takes no paging parameters, and a read-set is per-RESOURCE, not
	// per-page — a stage templating off `.slice.*` is therefore UNRESOLVABLE here
	// rather than silently enumerated against a guessed page.
	dict := map[string]any{}
	if extras != nil {
		dict = maps.DeepCopyJSON(extras)
	}

	// Index stages by name so we can walk them in dependency order.
	byName := make(map[string]*templates.API, len(stages))
	for _, s := range stages {
		byName[s.Name] = s
	}

	var (
		out        []Resource
		unresolved []Unresolved
	)

	// #1619 — a stage the dependsOn graph cannot order is UNRESOLVED, by cause,
	// and the other stages are still enumerated. Two causes, which used to be one
	// "cyclic dependency detected" and a 500:
	//   - a dependsOn naming a stage the RESTAction does not declare: the
	//     RESTAction is invalid, not the request and not the server. Its edge is
	//     dropped for the ordering so it cannot hide a real cycle behind it;
	//   - a real cycle, or a stage downstream of one.
	// Neither is an error of the inspect pass: the read-set of every stage that
	// can be enumerated is still correct, and a 422 body carries it.
	var (
		sortable   = make([]*templates.API, 0, len(stages))
		unknownDep = map[string]bool{}
	)
	for _, s := range stages {
		if s.DependsOn != nil && s.DependsOn.Name != "" && byName[s.DependsOn.Name] == nil {
			unresolved = append(unresolved, Unresolved{Stage: s.Name, Reason: ReasonUnknownDependency,
				Message: fmt.Sprintf("dependsOn names stage %q, which this RESTAction does not declare", s.DependsOn.Name)})
			unknownDep[s.Name] = true
			cp := *s
			cp.DependsOn = nil
			s = &cp
		}
		sortable = append(sortable, s)
	}
	order, stuck := stageOrder(sortable)
	for _, name := range stuck {
		unresolved = append(unresolved, Unresolved{Stage: name, Reason: ReasonCyclicDependency,
			Message: "the stage is on a dependsOn cycle, or depends on a stage that is"})
	}

	// discoveryClientFor is keyed on the SA *rest.Config pointer; acquire the
	// rc once. A build failure is fatal (we cannot validate any GVR).
	rc, rcErr := saRESTConfigForInspectFn()
	if rcErr != nil {
		return nil, nil, fmt.Errorf("inspect: ServiceAccount rest.Config: %w", rcErr)
	}

	for _, name := range order {
		stage := byName[name]
		if stage == nil || unknownDep[name] {
			continue // an invalid stage is reported above, not enumerated
		}

		// (1) UAF stages — classified FIRST, mirroring the dispatcher's
		// precedence (resolveStageEndpoint resolve.go:370-392 checks uafActive
		// BEFORE the EndpointRef branch). A UAF stage dispatches via the SA
		// (cluster-wide read) and refilters each returned object through
		// EvaluateRBAC(Verb: uaf.Verb, Group: uaf.Group, Resource: r) per
		// resolved plural r (refilter.go:254-285) — REGARDLESS of whether the
		// stage ALSO carries an endpointRef. So a UAF stage MUST emit its
		// read-set even when endpointRef is set; classifying EndpointRef first
		// would silently OMIT the UAF read-set (DEFECT 1: silent under-grant).
		// Emit exactly the refilter triple — one row per plural, uaf.Verb verbatim.
		if uaf := stage.UserAccessFilter; uaf != nil {
			resources, ok := resolveUAFResources(ctx, log, uaf, dict)
			if !ok {
				// resourcesFrom referenced upstream stage data not present in
				// the empty dict (or otherwise failed closed) — UNRESOLVABLE.
				unresolved = append(unresolved, Unresolved{
					Stage:   name,
					Reason:  ReasonStageDataInResourcesFrom,
					Message: "userAccessFilter.resourcesFrom not materializable from empty dict (references upstream stage data)",
				})
				continue
			}
			rows, sErr := inspectUAFStage(ctx, rc, uaf, resources)
			if sErr != nil {
				unresolved = append(unresolved, unresolvedOf(name, sErr))
				continue
			}
			out = append(out, rows...)
			continue
		}

		// (2) Non-UAF EndpointRef stages are EXTERNAL — they dispatch through a
		// named Endpoint, not the in-cluster apiserver. They contribute no
		// in-cluster read-set row. Omitted (absent), NOT an error (design §7).
		// Checked AFTER UAF so a UAF+endpointRef stage is never omitted.
		if stage.EndpointRef != nil {
			continue
		}

		// (3) In-cluster GET stage. Evaluate the path against the empty dict
		// WITHOUT dispatching, then classify the concrete URI.
		rows, sErr := inspectInClusterStage(ctx, rc, stage, dict, log)
		if sErr != nil {
			unresolved = append(unresolved, unresolvedOf(name, sErr))
			continue
		}
		out = append(out, rows...)
	}

	out = dedupeSortResources(out)
	return out, unresolved, nil
}

// inspectInClusterStage materializes a non-UAF stage's concrete path(s) from
// the (extras-only) dict and classifies EACH one. A `dependsOn.iterator` stage
// expands to ONE RequestOptions per iterator element (createRequestOptions /
// jqutil.ForEach, setup.go:49) — at inspect time the iterator can be driven by
// `extras` — so we must classify EVERY opt, not just opts[0] (DEFECT 2: taking
// only the first opt under-enumerated an extras-driven per-namespace iterator).
// Per opt:
//   - resource path → one `get` row (core.go:30 bounds the HTTP-stage verb to
//     GET/HEAD; HEAD requires the same `get` RBAC verb, so `get` is exact).
//   - bare group-discovery path (/apis/<g>/<v>, /api/<v>) → ZERO rows
//     (resolvable, anonymous-readable catalogue, no per-resource RBAC).
//   - anything else (residual ${...}, upstream-dependent, non-kube) →
//     UNRESOLVABLE: the WHOLE stage fails loud (a partial read-set would
//     under-grant).
//
// The rows are deduped by the caller's dedupeSortResources, so the common
// constant-GVR iterator (every opt the same GVR, differing only by name)
// collapses to one row.
// #504 — SKIPPED OPTIONS ARE NOT ABSENT OPTIONS. The #288 dial guard refuses a
// path whose interpolated namespace/name collapsed to empty, and it is right to:
// dialing /apis/apps/v1/namespaces//deployments is a malformed request. But
// inspect shares the plan builder with dispatch, so a refused option used to
// vanish and the stage reported "produced no request path" — which made GET
// /rbac answer 422 for EVERY CompositionDefinition carrying spec.apiRef, because
// core-provider asks before any composition instance exists and therefore every
// status-projection stage renders with a collapsed namespace. A dial verdict was
// being consumed as an enumeration verdict.
//
// So a skip is classified rather than dropped, by its REASON CLASS:
//   - reasonEmptyInterp      — a segment interpolated to empty. The GVR is still
//     determined by the TEMPLATE, so enumerate from the
//     skeleton (cache.ReadSetSkeleton) and mark what is
//     genuinely unknown.
//   - reasonUnrenderedTemplate (#293) and anything else — a surviving ${...}
//     means the coordinate is NOT determinable; stays
//     UNRESOLVABLE and fails loud, because a partial
//     read-set under-grants.
//
// The skeleton is read from the stage's TEMPLATE, never from the collapsed
// render: rendering destroys which segments were interpolated, and that is how a
// template whose RESOURCE collapsed (/apis/apps/v1/ from
// `${ "/apis/apps/v1/" + .kind }`) comes back looking like a legitimate bare
// discovery path. Same reason the two in-tree skeleton analysers exist.
func inspectInClusterStage(ctx context.Context, rc *rest.Config, stage *templates.API, dict map[string]any, log *slog.Logger) ([]Resource, error) {
	// The iterator error (#638) is not consumed here: inspect is a
	// dispatch-free read-set enumeration, unchanged — an errored iterator
	// enumerates what it enumerated, exactly as before.
	opts, skips, _ := createRequestOptionsWithSkips(pagebudget.Detach(ctx), log, stage, dict, true) // an in-cluster stage
	if len(opts) == 0 && len(skips) == 0 {
		return nil, unresolvedf(ReasonNoRequestPath, "stage produced no request path")
	}

	var rows []Resource

	for _, sk := range skips {
		if sk.reason.class != reasonEmptyInterp {
			// #515 gate F2 — DO NOT DISCARD THE OPTIONS THAT DID ENUMERATE.
			// An iterator stage expands to one option per element, and one
			// element's path can fail to render (a jq error, or a surviving
			// ${...}) while the others render fine. Failing the whole stage then
			// threw away rows that had enumerated correctly: 2 rows + 200 became
			// 0 rows + 422 — #504's own symptom on a different shape, and NOT one
			// of the three rulings.
			//
			// Whether a PARTIALLY skipped stage should fail loud (a partial
			// read-set under-grants) or enumerate what it can is a real question,
			// but it is a fourth ruling nobody has made. Until then this preserves
			// pre-#504 behaviour: raise only when nothing enumerated at all.
			if len(opts) > 0 {
				continue
			}
			return nil, unresolvedf(skipToken(sk.reason.class), "stage path is not enumerable: %s", sk.reason.detail)
		}
		co := cache.ReadSetFromCollapsed(stage.Path, sk.reason.namespace)
		if !co.OK {
			if co.ResourceTemplated {
				return nil, unresolvedf(ReasonTemplatedResource, "the stage's RESOURCE segment is templated and collapsed — the read coordinate is undetermined (#504): %s", sk.reason.detail)
			}
			return nil, unresolvedf(ReasonNoStaticResource, "stage path has no static (group, version, resource) to enumerate: %s", sk.reason.detail)
		}
		if err := validateGVR(ctx, rc, co.GVR); err != nil {
			return nil, fmt.Errorf("discovery validation failed for %s: %w", co.GVR.String(), err)
		}
		// #504 ruling 2 — the verb comes from the three-state NAME, not from the
		// rendered path. A by-name read whose name interpolated to empty is still
		// a by-name read: rendering it yields name=="" and the verb would come
		// out `list`, which does NOT authorize a by-name GET. That is 200, a
		// minted Role, and a 403 at the first /call — an under-grant, worse than
		// the 422 it replaced because it fails at a different layer on a
		// different day.
		verb := "list"
		if co.Name.IsSingleObject() {
			verb = "get"
		}
		rows = append(rows, Resource{
			Group:            co.GVR.Group,
			Version:          co.GVR.Version,
			Resource:         co.GVR.Resource,
			Namespace:        co.Namespace,
			NamespaceUnknown: co.NamespaceUnknown,
			Verb:             verb,
		})
	}
	for _, opt := range opts {
		path := opt.Path

		// Resource path → GVR (the dominant case).
		if gvr, ns, name, ok := cache.ParseAPIServerPathToDep(path); ok {
			if err := validateGVR(ctx, rc, gvr); err != nil {
				return nil, fmt.Errorf("discovery validation failed for %s: %w", gvr.String(), err)
			}
			// The RBAC verb is determined by the path SHAPE, not a constant:
			// a COLLECTION read (`.../resource`, no object name) is authorized
			// as `list`; a BY-NAME read (`.../resource/<name>`) as `get`. The
			// HTTP-stage method is CEL-bound to GET/HEAD (core.go:30), but the
			// apiserver authorizes a collection GET under the `list` verb — so
			// the prior constant `get` UNDER-GRANTED every collection stage and
			// 403'd the real LIST at /call (#44 verb bug, design §4). Resource
			// granularity is unchanged (Name stays "" — a resource-level grant,
			// per design §3.2); only the verb reflects the read shape.
			verb := "list"
			if name != "" {
				verb = "get"
			}
			rows = append(rows, Resource{
				Group:     gvr.Group,
				Version:   gvr.Version,
				Resource:  gvr.Resource,
				Namespace: ns,
				Verb:      verb,
				// #179 (arch nit): the in-cluster verb is get/list by
				// construction, so this is ALWAYS false today (byte-identical
				// wire, omitempty) — but computing it at EVERY emit site makes
				// the invariant NonReadVerb == !uafVerbIsRead(Verb) hold
				// structurally, so a future change that emits a non-read verb
				// here cannot ship unflagged.
				NonReadVerb: !uafVerbIsRead(verb),
			})
			continue
		}

		// Bare group-discovery path: resolvable, anonymous-readable catalogue;
		// contributes no read-set row but is NOT unresolvable.
		//
		// #504 ruling 3 — BUT ONLY IF THE TEMPLATE WAS DISCOVERY-SHAPED TOO.
		// `${ "/apis/apps/v1/" + (.kind // "") }` renders to "/apis/apps/v1/",
		// which is byte-identical to a genuine bare-discovery path, so this
		// branch used to swallow it: zero rows, stage counted RESOLVABLE, 200 —
		// and then a 403 at the first /call when the dispatcher requested the
		// real resource. That is the silent under-grant this file forbids
		// elsewhere, arriving through the one branch that returns no rows.
		//
		// The render cannot distinguish the two, and NEITHER CAN THE SKELETON
		// (#515 gate F1): a literal trailing slash skeletonizes identically to a
		// collapsed interpolation. ResourceTemplated therefore requires that the
		// author actually wrote a template — see ReadSetSkeleton. A literal
		// /apis/apps/v1/ stays a legitimate discovery path, as it is today.
		if _, ok := cache.ParseAPIServerDiscoveryPath(path); ok {
			if co := cache.ReadSetSkeleton(stage.Path); co.ResourceTemplated {
				return nil, unresolvedf(ReasonTemplatedResource, "path %q renders as bare discovery but the stage's RESOURCE segment is templated — "+
					"the read coordinate is undetermined (#504)", redact.Path(path))
			}
			continue
		}

		// Anything else: residual ${...}, upstream-dependent, or non-kube →
		// the whole stage is UNRESOLVABLE.
		return nil, unresolvedf(ReasonNotEnumerablePath, "path %q is not an enumerable in-cluster apiserver path (residual template, upstream-dependent, or non-kube)", redact.Path(path))
	}

	return rows, nil
}

// inspectUAFStage emits the read-set rows for a UAF stage. The refilter calls
// EvaluateRBAC(Verb: uaf.Verb, Group: uaf.Group, Resource: r) verbatim for
// each resolved plural r (refilter.go:254-285) — and the SubjectAccessReview
// it builds is VERSION-LESS (ResourceAttributes takes group/resource/verb, no
// version). So a UAF row emits group+resource+verb and an EMPTY version
// (json omitempty): there is no single "correct" version to attach — a
// multi-version group has several, and picking one (e.g. preferred) is
// non-deterministic across discovery refreshes, which would break the
// byte-identical-response invariant (design §4). The plural is still
// discovery-VALIDATED for EXISTENCE (does the group serve it under ANY served
// version?); a bogus plural the apiserver serves nowhere → error → the stage
// is UNRESOLVABLE/fail-loud, never silently emitted.
func inspectUAFStage(ctx context.Context, rc *rest.Config, uaf *templates.UserAccessFilterSpec, resources []string) ([]Resource, error) {
	for _, plural := range resources {
		if plural == "" {
			continue // resolveUAFResources already skips these; defensive.
		}
		exists, err := pluralExistsInGroup(ctx, rc, uaf.Group, plural)
		if err != nil {
			return nil, fmt.Errorf("userAccessFilter resource %q (group %q): %w", plural, uaf.Group, discoveryErr(err))
		}
		if !exists {
			return nil, unresolvedf(ReasonResourceNotServed, "userAccessFilter resource %q served by no version of group %q", plural, uaf.Group)
		}
	}
	out := make([]Resource, 0, len(resources))
	for _, plural := range resources {
		if plural == "" {
			continue
		}
		out = append(out, Resource{
			Group:    uaf.Group,
			Version:  "", // version-less: the SAR check is version-less; see doc above.
			Resource: plural,
			Verb:     uaf.Verb,
			// #179: flag (do not bound) a non-read verb, using the same
			// single-source predicate the refilter warn uses (refilter.go).
			NonReadVerb: !uafVerbIsRead(uaf.Verb),
		})
	}
	return out, nil
}

// validateGVR confirms the apiserver serves gvr.Resource under gvr.Group /
// gvr.Version via discovery. A discovery miss (group/version not served, or the
// plural absent from the GroupVersion's resource list) is an error — the stage
// would 404 at /call, so emitting it as a granted resource would be wrong.
func validateGVR(ctx context.Context, rc *rest.Config, gvr schema.GroupVersionResource) error {
	cli, err := discoveryClientFor(rc)
	if err != nil {
		return discoveryErr(err)
	}
	gv := schema.GroupVersion{Group: gvr.Group, Version: gvr.Version}.String()
	list, err := serverResourcesForGroupVersion(ctx, cli, gv) // #1115 N1: on the request ctx
	if err != nil {
		return fmt.Errorf("discovery for %s: %w", gv, discoveryErr(err))
	}
	if !pluralServed(list, gvr.Resource) {
		return unresolvedf(ReasonResourceNotServed, "resource %q not served under %s", gvr.Resource, gv)
	}
	return nil
}

// pluralExistsInGroup reports whether `group` serves `plural` under ANY of its
// served versions — a deterministic EXISTENCE check (no version is chosen or
// returned, so it cannot vary across discovery refreshes). Used to fail-loud on
// a bogus UAF plural without attaching a non-deterministic version to the row
// (Q1 ruling). A group the apiserver does not serve at all → (false, nil),
// which the caller turns into UNRESOLVABLE.
func pluralExistsInGroup(ctx context.Context, rc *rest.Config, group, plural string) (bool, error) {
	cli, err := discoveryClientFor(rc)
	if err != nil {
		return false, err
	}

	// #1115 N1 — client-go's ServerGroups, transcribed exactly but sent on the
	// request's ctx (serverGroups; client-go's own sends on context.TODO()).
	groups, err := serverGroups(ctx, cli)
	if err != nil {
		return false, fmt.Errorf("discovery ServerGroups: %w", err)
	}

	var versions []string
	for _, g := range groups.Groups {
		if g.Name != group {
			continue
		}
		for _, v := range g.Versions {
			versions = append(versions, v.Version)
		}
		break
	}
	if len(versions) == 0 {
		return false, nil // group not served — caller fails loud.
	}

	for _, v := range versions {
		gv := schema.GroupVersion{Group: group, Version: v}.String()
		list, lerr := serverResourcesForGroupVersion(ctx, cli, gv) // #1115 N1
		if lerr != nil {
			continue
		}
		if pluralServed(list, plural) {
			return true, nil
		}
	}
	return false, nil
}

// pluralServed reports whether list contains a resource whose plural Name
// matches plural (subresources like "pods/status" carry a "/" and never match
// a bare plural).
func pluralServed(list *metav1.APIResourceList, plural string) bool {
	if list == nil {
		return false
	}
	for _, r := range list.APIResources {
		if r.Name == plural {
			return true
		}
	}
	return false
}

// dedupeSortResources collapses duplicate rows over the full
// (group, version, resource, namespace, namespaceUnknown, verb) tuple and sorts
// the result lexicographically — so an unchanged RA yields a byte-identical
// response (design §4). name is always "" and is not part of the key.
//
// #504: NamespaceUnknown IS part of the key, and must be. It is NOT a function
// of the other fields — {apps/v1 deployments, ns:"", unknown:true} and a
// genuinely cluster-scoped {apps/v1 deployments, ns:""} are different claims
// about what will be read, and collapsing them loses the one bit the consumer
// needs to decide a scope. Unlike NonReadVerb (a pure function of Verb, carried
// only so the rebuild does not drop it), this flag can legitimately SPLIT a
// tuple into two rows.
func dedupeSortResources(in []Resource) []Resource {
	seen := make(map[Resource]struct{}, len(in))
	out := make([]Resource, 0, len(in))
	for _, r := range in {
		key := Resource{
			Group: r.Group, Version: r.Version, Resource: r.Resource,
			Namespace: r.Namespace, NamespaceUnknown: r.NamespaceUnknown, Verb: r.Verb,
			// #179: NonReadVerb is a pure function of Verb, so it never splits a
			// tuple into two rows; carry it here so dedupe (which rebuilds the
			// row from this literal) does not drop the flag.
			NonReadVerb: r.NonReadVerb,
		}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.Group != b.Group {
			return a.Group < b.Group
		}
		if a.Version != b.Version {
			return a.Version < b.Version
		}
		if a.Resource != b.Resource {
			return a.Resource < b.Resource
		}
		if a.Namespace != b.Namespace {
			return a.Namespace < b.Namespace
		}
		// #504 — the sort must be TOTAL over the dedupe key, or two rows that
		// differ only in NamespaceUnknown order unstably and the
		// byte-identical-response guarantee (design §4) breaks. known-namespace
		// (false) sorts before unknown (true).
		if a.NamespaceUnknown != b.NamespaceUnknown {
			return !a.NamespaceUnknown
		}
		return a.Verb < b.Verb
	})
	return out
}
