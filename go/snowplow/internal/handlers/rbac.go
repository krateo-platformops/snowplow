// rbac.go — GET /rbac: the dispatch-free RESTAction read-set enumeration
// endpoint (design docs/restaction-rbac-endpoint-design.md). core-provider
// calls it to learn the (group, version, resource, verb) tuples resolving a
// RESTAction WILL read, so it can pre-generate the user's RBAC BEFORE the first
// /call.
//
// This handler is THIN: it parses the query (the referenced RA's name/namespace
// + optional extras), loads the RA CR from the informer/apiserver via
// objects.Get, runs the dispatch-free inspect pass (api.InspectReadSet — the
// orchestrator over the existing snowplow primitives), and marshals the result.
// It NEVER dispatches and modifies NONE of the /call dispatch path.
//
// AUTH (design §5): mounted on the SAME middleware.UserConfig as /call — the
// JWT authenticates the caller; the loaded <user>-clientconfig is harmless and
// UNUSED (the enumeration runs under the SA, not the caller's perms). The
// caller needs NONE of the enumerated RBAC perms — that is the whole point
// (the read-set is generated before any binding exists). /rbac is DELIBERATELY
// NOT cache.RegisterScopedRoute'd: it issues zero per-user apiserver reads
// (mirrors /refreshes), so it sits outside the read-path-scoped invariant.

package handlers

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/apipath"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/runtime"
)

// rbacResponse is the GET /rbac body (design §4), on 200 and on 422 alike, so
// one decoder reads both: the RESTAction identity plus readSet — the canonical,
// deduped, sorted (group, version, resource, namespace, verb) list.
//
// A 200 carries no "unresolved" key (every stage was enumerated). A 422
// (#1619) carries the rows of the stages that WERE enumerated and, in
// unresolved, one entry per stage that was not: a stable reason token to switch
// on and a prose message. The status is what says the read-set is incomplete: a
// partial read-set is never returned as a success, and a consumer must not
// grant from a 422's readSet as though it were whole.
type rbacResponse struct {
	RESTAction restActionRef    `json:"restaction"`
	ReadSet    []api.Resource   `json:"readSet"`
	Unresolved []api.Unresolved `json:"unresolved,omitempty"`
}

// stageReason is an unresolved stage on the log line. The entry's message is for
// the caller only: it can quote the API server's answer to a discovery read, or
// the data a jq filter read (#1684).
type stageReason struct {
	Stage  string `json:"stage"`
	Reason string `json:"reason"`
}

func stageReasons(unresolved []api.Unresolved) []stageReason {
	out := make([]stageReason, len(unresolved))
	for i, u := range unresolved {
		out[i] = stageReason{Stage: u.Stage, Reason: u.Reason}
	}
	return out
}

type restActionRef struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}

// rbacGetObjectFn and rbacInspectReadSetFn are package-private test seams over
// the handler's two external dependencies — the RA loader (objects.Get) and the
// dispatch-free inspect pass (api.InspectReadSet). Production wires the real
// functions (assigned below); the hermetic falsifier (rbac_handler_body_test.go,
// H5) swaps them so the handler's body/status logic — 422 naming an unresolvable
// stage, empty-readSet-as-[] not null, deduped-sorted 200 — is exercised without
// an apiserver or informer. Mirrors the saRESTConfigForInspectFn seam pattern in
// internal/resolvers/restactions/api/inspect.go. Behaviour is identical to a
// direct call: the defaults ARE the real functions.
var (
	rbacGetObjectFn      = objects.Get
	rbacInspectReadSetFn = api.InspectReadSet
)

// RBAC returns the GET /rbac handler. It is constructed once at mount and is
// stateless — every request reads the RA fresh from objects.Get (informer cache
// or apiserver), so a CR edit is reflected on the next call.
//
// @Summary RESTAction read-set
// @Description Enumerates the (group, version, resource, namespace, verb) read-set a RESTAction would perform, without dispatching.
// @Description 200: every stage was enumerated; body {restaction, readSet}.
// @Description 422: at least one stage was not; same body plus "unresolved": [{stage, reason, message}], and readSet holds the rows of the stages that were enumerated. It is incomplete: do not grant from it as if whole.
// @Description reason is a stable token, never parsed from message (canonical list with meanings: api/rbac/unresolved-reasons.json, pinned by snowplow tag): stageDataInResourcesFrom, resourceNotServed, discoveryFailed, noRequestPath, unrenderedTemplate, pathNotAsServed, pathValueRefused, jqPathError, jqPayloadError, jqHeaderError, templatedResource, noStaticResource, notEnumerablePath, unknownDependency, cyclicDependency.
// @ID rbac
// @Param  apiRefName       query   string  true  "RESTAction name"
// @Param  apiRefNamespace  query   string  true  "RESTAction namespace"
// @Param  extras           query   string  false "JSON encoded map of extras seeding the enumeration"
// @Produce  json
// @Success 200 {object} rbacResponse
// @Failure 400 {object} response.Status "a missing or wrong parameter, e.g. a name with a / or a %"
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status "the RESTAction may not be read"
// @Failure 404 {object} response.Status "there is no such RESTAction"
// @Failure 422 {object} rbacResponse
// @Failure 424 {object} response.Status "the RESTAction type is not installed"
// @Failure 500 {object} response.Status
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Description Needs a token, and never serves the public identity: the enumeration runs as snowplow's ServiceAccount, not as the caller.
// @Tags rbac
// @Security Bearer
// @Router /rbac [get]
func RBAC() http.Handler {
	return http.HandlerFunc(func(wri http.ResponseWriter, req *http.Request) {
		log := xcontext.Logger(req.Context())

		// The referenced RESTAction's identity. The RA GVR is fixed
		// (templates.krateo.io/v1, restactions); only name/namespace vary.
		name := req.URL.Query().Get("apiRefName")
		if name == "" {
			response.BadRequest(wri, fmt.Errorf("missing 'apiRefName' query parameter"))
			return
		}
		namespace := req.URL.Query().Get("apiRefNamespace")
		if namespace == "" {
			response.BadRequest(wri, fmt.Errorf("missing 'apiRefNamespace' query parameter"))
			return
		}
		if err := apipath.Segment(apipath.Query("apiRefName"), name); err != nil {
			response.BadRequest(wri, err)
			return
		}
		if err := apipath.Segment(apipath.Query("apiRefNamespace"), namespace); err != nil {
			response.BadRequest(wri, err)
			return
		}

		extras, err := util.ParseExtras(req)
		if err != nil {
			response.BadRequest(wri, err)
			return
		}

		// Load the referenced RESTAction CR. objects.Get serves from the
		// informer cache when possible and falls back to a direct apiserver GET
		// — the SAME loader /call's fetchObject uses.
		got := rbacGetObjectFn(req.Context(), templatesv1.ObjectReference{
			Reference:  templatesv1.Reference{Name: name, Namespace: namespace},
			APIVersion: templatesv1.SchemeGroupVersion.String(),
			Resource:   "restactions",
		})
		if got.Err != nil {
			response.Encode(wri, got.Err)
			return
		}

		var cr templatesv1.RESTAction
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(got.Unstructured.Object, &cr); err != nil {
			log.ErrorContext(req.Context(), "rbac: unable to convert unstructured to typed RESTAction",
				slog.String("name", name),
				slog.String("namespace", namespace),
				redact.UpstreamErr(err))
			response.InternalError(wri, err)
			return
		}

		readSet, unresolved, err := rbacInspectReadSetFn(req.Context(), &cr, extras)
		// #1116 — extras that name a key the resolver writes: the same 400 a
		// /call of this RESTAction answers, naming the keys. InspectReadSet
		// refused before it enumerated anything (and logged it once).
		if dispatchers.WriteReservedExtrasRefusal(wri, err) {
			return
		}
		if err != nil {
			// A structural failure (cyclic api[], SA rest.Config unavailable):
			// the read-set cannot be trusted — fail loud.
			log.ErrorContext(req.Context(), "rbac: inspect pass failed",
				slog.String("name", name),
				slog.String("namespace", namespace),
				redact.UpstreamErr(err))
			response.InternalError(wri, err)
			return
		}
		status := http.StatusOK
		if len(unresolved) > 0 {
			// At least one stage could not be enumerated from the empty dict.
			// The status stays 422 so a partial read-set is never taken for a
			// whole one, and under-granting RBAC at the first /call stays
			// impossible by accident (#1619): the body now says WHICH stages and
			// WHY (stable tokens), and carries the rows that did enumerate.
			status = http.StatusUnprocessableEntity
			log.WarnContext(req.Context(), "rbac: RESTAction has unresolvable stage(s); answering 422 with the partial read-set",
				slog.String("name", name),
				slog.String("namespace", namespace),
				slog.Any("unresolved", stageReasons(unresolved)))
		}

		if readSet == nil {
			// Marshal an empty read-set as [] rather than null (a RESTAction
			// whose every stage is external/discovery legitimately reads no
			// in-cluster resource).
			readSet = []api.Resource{}
		}
		body := rbacResponse{
			RESTAction: restActionRef{Name: name, Namespace: namespace},
			ReadSet:    readSet,
			Unresolved: unresolved,
		}

		if status == http.StatusOK {
			log.Info("rbac read-set enumerated",
				slog.String("name", name),
				slog.String("namespace", namespace),
				slog.Int("read_set_rows", len(readSet)))
		}

		wri.Header().Set("Content-Type", "application/json")
		wri.WriteHeader(status)
		enc := json.NewEncoder(wri)
		enc.SetIndent("", "  ")
		_ = enc.Encode(body)
	})
}
