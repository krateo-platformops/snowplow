// Package handlers holds snowplow's top-level HTTP handlers. It exposes the
// primary /call endpoint (which dispatches resource requests to the
// per-GVR resolvers via the dispatchers proxy), the /health and /readyz
// probes, and supporting endpoints for listing, jq evaluation, conversion,
// and plural lookups.
package handlers

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/apipath"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// Call is the /call handler: the terminal of GET /call (after the
// restactions / widgets dispatcher) and of the write verbs.
//
// @Summary Read an object, or resolve a RESTAction or a Widget
// @Description Reads the object addressed by apiVersion, resource, namespace and name, as the caller. Two forms are resolved instead of read; every other apiVersion and resource is a plain read through the Kubernetes API, answered with the apiserver's object.
// @Description **RESTAction form**: apiVersion=templates.krateo.io/v1, resource=restactions. snowplow runs the RESTAction's spec.api stages, in their dependency order, with the caller's credentials, and answers the RESTAction object with `status` set to the resolved output (spec.filter applied). Schema: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/crds/templates.krateo.io_restactions.yaml. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/howto/restactions.md. The stages that did not succeed are listed in the X-Snowplow-Stage-Outcomes header ([] when every stage did); the HTTP status alone does not say it.
// @Description **Widget form**: apiVersion=widgets.templates.krateo.io/<version>, resource=<the widget kind's plural>, e.g. widgets.templates.krateo.io/v1beta1 and buttons. snowplow resolves the widget's apiRef, widgetDataTemplate and resourcesRefs, and answers the Widget object with `status` = {widgetData, resourcesRefs: {items, slice}, error}, validated against the widget's own CRD schema. The Widget CRDs ship with the Krateo frontend: https://github.com/krateo-platformops/frontend/tree/main/helm/frontend-crds/templates. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/howto/widgets.md.
// @Description Both forms: `extras` seeds the resolve (a JSON object, URL-encoded; too large for a URL, use POST /call/read); `page` and `perPage` paginate it. A Widget sees only the request extras it declares in spec.keyExtras, every other one is dropped; the values of spec.identityContext come from the token. A Widget with an apiRef carries the same X-Snowplow-Stage-Outcomes header for its RESTAction's stages. raw=true skips the resolver and returns the stored object (X-Snowplow-Raw: true). The answer may carry X-Snowplow-Refresh-Key and X-Snowplow-Refresh-Class, which arm live refresh (/refreshes), and X-Snowplow-Serve-Outcome (fresh, stale or cold; X-Snowplow-Serve-Cause says why it was cold).
// @Tags call
// @ID callRead
// @Security Bearer
// @Param  apiVersion       query   string  true  "API group and version: templates.krateo.io/v1 (RESTAction form), widgets.templates.krateo.io/<version> (Widget form) or any other"
// @Param  resource         query   string  true  "Resource plural: restactions (RESTAction form), the widget kind's plural (Widget form) or any other"
// @Param  name             query   string  true  "Object name"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  extras           query   string  false "RESTAction and Widget forms: a URL-encoded JSON object of extra inputs the resolve reads"
// @Param  page             query   int     false "RESTAction and Widget forms: the page to resolve (with perPage)"
// @Param  perPage          query   int     false "RESTAction and Widget forms: items per page (with page)"
// @Param  raw              query   string  false "RESTAction and Widget forms: return the stored object without resolving it"  Enums(true)
// @Param  subresource      query   string  false "A subresource of the named object, e.g. status; read straight from the apiserver, never resolved"
// @Produce json
// @Success 200 {object} map[string]any "RESTAction form: the RESTAction with its resolved status. Widget form: the Widget with its resolved status. Otherwise: the apiserver's object"
// @Header  200 {string} X-Snowplow-Stage-Outcomes "RESTAction form, and a Widget with an apiRef: a JSON array of the stages that did not succeed ([] when all did), or {\"truncated\":true,\"failed\":N}"
// @Header  200 {string} X-Snowplow-Raw "true when raw=true returned the stored object"
// @Header  200 {string} X-Snowplow-Refresh-Key "The live-refresh key of the resolved answer (see /refreshes)"
// @Header  200 {string} X-Snowplow-Refresh-Class "The live-refresh class of the resolved answer (see /refreshes)"
// @Header  200 {string} X-Snowplow-Refresh-Digest "The digest of the resolved answer: the `held` value of a /refreshes coordinate"
// @Header  200 {string} X-Snowplow-Serve-Outcome "fresh, stale or cold"
// @Header  200 {string} X-Snowplow-Serve-Cause "Only when cold: why, as one token (never_stored, evicted, expired_ttl, ...)"
// @Failure 400 {object} response.Status
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched, or the public identity cannot be served"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call [get]
func Call() http.Handler {
	return &callHandler{
		authnNS: env.String("AUTHN_NAMESPACE", ""),
		verbose: env.True("DEBUG"),
		// Issue #156: scope resolution is consulted ONLY when a /call
		// request omits `namespace` (a 400 today). The default backs the
		// resolver with the process-wide SA discovery singleton
		// (dynamic.SharedSAScopeForGVR) — no rc threading through main.go's
		// ~6 Call() mounts. Tests inject a fake via CallWithScopeResolver /
		// the export_test seam so hermetic cases never touch a real mapper.
		// The SA mapper is warmed at boot (Phase 1) and memoized, so a
		// cluster-scoped /call inherits that warmup; only a boot-window first
		// namespace-absent call can pay discovery synchronously, and it is
		// self-healing (CRD add/update/delete invalidates via mapper.Reset()).
		scopeResolver: dynamic.SharedSAScopeForGVR,
	}
}

// CallRead is the read-only /call handler for the POST /call/read
// body-carrying read route (#186). It is the ReadDispatcher's terminal
// fallthrough: a POST /call/read addressing a GVR that has no resolve handler
// lands here. Being read-only, it FORCES the apiserver verb to GET and NEVER
// forwards the request body as an object payload — so the body-carrying read
// route can never create or mutate a resource, even on a dispatch miss. Every
// other field (auth, scope, addressing) is identical to Call().
//
// @Summary Read or resolve, with the extras in the body
// @Description GET /call with its `extras` in the request body instead of the URL, for extras too large for a URL (a gateway answers 431 to a long query). Every other parameter stays in the query, and the two forms (RESTAction, Widget) and their answers are GET /call's. It is a read: a resource that is neither form is read with GET, and the body is never sent as an object.
// @Description With body {"extras":{...},"object":{<RESTAction>}} on the RESTAction form (capability call.read.inline), snowplow resolves the RESTAction in the body instead of the stored one, as the caller, sends none of its write stages, persists nothing, and echoes X-Snowplow-Dry-Run: All and X-Snowplow-Resolve-Source: request-body. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-dryrun-raw.md.
// @Tags call
// @ID callReadBody
// @Security Bearer
// @Accept json
// @Param  apiVersion       query   string  true  "API group and version, as GET /call"
// @Param  resource         query   string  true  "Resource plural, as GET /call"
// @Param  name             query   string  true  "Object name"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  page             query   int     false "The page to resolve (with perPage)"
// @Param  perPage          query   int     false "Items per page (with page)"
// @Param  raw              query   string  false "Return the stored object without resolving it (the body is then ignored)"  Enums(true)
// @Param  body             body    object  false "{\"extras\":{...}}, or {\"extras\":{...},\"object\":{<RESTAction>}} for an inline resolve"
// @Produce json
// @Success 200 {object} map[string]any "As GET /call"
// @Header  200 {string} X-Snowplow-Stage-Outcomes "RESTAction form, and a Widget with an apiRef: a JSON array of the stages that did not succeed ([] when all did), or {\"truncated\":true,\"failed\":N}"
// @Header  200 {string} X-Snowplow-Dry-Run "All on an inline resolve"
// @Header  200 {string} X-Snowplow-Resolve-Source "request-body on an inline resolve"
// @Failure 400 {object} response.Status
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched, or the public identity cannot be served"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call/read [post]
func CallRead() http.Handler {
	return &callHandler{
		authnNS:       env.String("AUTHN_NAMESPACE", ""),
		verbose:       env.True("DEBUG"),
		scopeResolver: dynamic.SharedSAScopeForGVR,
		readOnly:      true,
	}
}

// CallDryRun is the /call/dry-run write handler (#443): the twin of CallRead.
// It is mounted ONLY on POST|PUT|PATCH /call/dry-run, behind the same
// middleware chain as the write-verb /call routes, and it always sends the
// apiserver dryRun=All, so the apiserver validates and admits the request and
// persists nothing. It has no dispatcher in front of it, so it never touches
// the L1 cache, the informers or the refresher.
//
// The route is separate from /call on purpose. A pre-#443 snowplow forwards
// only page/perPage, so it would treat POST /call?dryRun=All as a REAL
// create. It has no /call/dry-run pattern, so during a rolling deploy an old
// pod answers a dry-run with 404 and writes nothing.
//
// @Summary Dry-run a write as the caller
// @Description The POST, PUT and PATCH of /call with dryRun=All sent to the apiserver: it validates and admits the request and persists nothing. Query parameters, body and answer are the matching /call write's; the answer is the object as it would be. A missing X-Snowplow-Dry-Run echo means the write was not a dry run. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-dryrun-raw.md.
// @Tags call
// @ID callDryRun
// @Security Bearer
// @Accept json
// @Param  apiVersion       query   string  true  "API group and version of the object"
// @Param  resource         query   string  true  "Resource plural"
// @Param  name             query   string  false "Object name: required, except on a POST of a cluster-scoped object"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  subresource      query   string  false "A subresource of the named object (PUT, PATCH only)"
// @Param  fieldValidation  query   string  false "Forwarded to the apiserver; echoed in X-Snowplow-Field-Validation"  Enums(Ignore, Strict)
// @Param  data             body    object  true  "The object (POST, PUT) or the patch (PATCH)"
// @Produce json
// @Success 200 {object} map[string]any "The object as the apiserver would store it"
// @Header  200 {string} X-Snowplow-Dry-Run "All"
// @Header  200 {string} X-Snowplow-Field-Validation "The fieldValidation value the apiserver call carried"
// @Failure 400 {object} response.Status
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 409 {object} response.Status
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched, or the public identity cannot be served"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call/dry-run [post]
// @Router /call/dry-run [put]
// @Router /call/dry-run [patch]
func CallDryRun() http.Handler {
	return &callHandler{
		authnNS:       env.String("AUTHN_NAMESPACE", ""),
		verbose:       env.True("DEBUG"),
		scopeResolver: dynamic.SharedSAScopeForGVR,
		dryRun:        true,
	}
}

var _ http.Handler = (*callHandler)(nil)

// scopeResolverFn resolves whether a GVR is namespace-scoped. It returns
// namespaced=true for a namespaced resource, false for a cluster-scoped
// one, and a non-nil error when scope cannot be determined (unknown GVR,
// mapper not synced). The /call handler FAILS-CLOSED (400) on error — it
// NEVER guesses a scope on a write path.
type scopeResolverFn func(gvr schema.GroupVersionResource) (namespaced bool, err error)

type callHandler struct {
	authnNS string
	verbose bool
	// scopeResolver is consulted ONLY on the namespace-absent branch of
	// validateRequest (Issue #156). The namespace-present path is
	// byte-identical to pre-#156 behaviour and NEVER calls this — so a
	// cold/erroring resolver can never regress a currently-working
	// namespaced request.
	scopeResolver scopeResolverFn
	// readOnly marks the POST /call/read handler (#186 — handlers.CallRead).
	// When set, validateRequest FORCES opts.verb to GET and SKIPS reading the
	// request body into opts.dat, so ServeHTTP never sets callOpts.Payload and
	// the apiserver call is an unconditional read — the body-carrying read
	// route cannot create/mutate a resource. Zero value (false) is the
	// historical Call() write-capable behaviour, byte-identical.
	readOnly bool
	// dryRun marks the /call/dry-run handler (#443 — handlers.CallDryRun).
	// When set, the outbound apiserver request always carries dryRun=All and
	// only the write verbs POST/PUT/PATCH are accepted. Zero value (false) is
	// the plain /call, where an inbound dryRun is a 400.
	dryRun bool
}

// The write verbs of /call (the OpenAPI operation; GET /call is documented on
// Call, the dry-run twins on CallDryRun).
//
// @Summary Write an object as the caller
// @Description Sends the request body to the Kubernetes API as a create (POST), replace (PUT), patch (PATCH) or delete (DELETE) of the object addressed by the query, with the caller's credentials. Nothing is resolved: a RESTAction or Widget is written as the object it is. The answer is the apiserver's, status code included (a 403 stays a 403). When snowplow has no usable answer from it, the code is snowplow's own: 406 (a success that is not JSON), 500, 502 or 504; the write may then have happened.
// @Description `dryRun` is refused here (400): a dry run goes to /call/dry-run. A misspelled dryRun or fieldValidation key is a 400 naming the right one. The `X-Krateo-Provenance` header is read into the write's audit record (https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-provenance.md).
// @Tags call
// @ID callWrite
// @Security Bearer
// @Accept json
// @Param  apiVersion       query   string  true  "API group and version of the object, e.g. v1 or templates.krateo.io/v1"
// @Param  resource         query   string  true  "Resource plural, e.g. configmaps"
// @Param  name             query   string  false "Object name: required, except on a POST of a cluster-scoped object (the apiserver takes metadata.name from the body)"
// @Param  namespace        query   string  false "Object namespace: required for a namespaced resource; omit it for a cluster-scoped one"
// @Param  subresource      query   string  false "A subresource of the named object, e.g. status or scale (PUT, PATCH, DELETE only)"
// @Param  fieldValidation  query   string  false "Forwarded to the apiserver (POST, PUT, PATCH only); echoed in X-Snowplow-Field-Validation"  Enums(Ignore, Strict)
// @Param  data             body    object  false "The object (POST, PUT) or the patch (PATCH), as Content-Type says (default application/json); a DELETE sends none"
// @Produce json
// @Success 200 {object} map[string]any "The object the apiserver returned (snowplow answers 200 for any apiserver success)"
// @Header  200 {string} X-Snowplow-Field-Validation "The fieldValidation value the apiserver call carried"
// @Failure 400 {object} response.Status
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status
// @Failure 404 {object} response.Status
// @Failure 409 {object} response.Status
// @Failure 422 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 502 {object} response.Status "a destination or a redirect snowplow refuses"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched, or the public identity cannot be served"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Router /call [post]
// @Router /call [put]
// @Router /call [patch]
// @Router /call [delete]
func (r *callHandler) ServeHTTP(wri http.ResponseWriter, req *http.Request) {
	opts, err := r.validateRequest(req)
	if err != nil {
		response.BadRequest(wri, err)
		return
	}

	uri, dialled, asked, err := dialledTarget(opts)
	if err != nil {
		// #1257 — a value that is not one path segment is the caller's
		// error: refused before anything is dialled, as validateRequest's
		// refusals are.
		response.BadRequest(wri, err)
		return
	}
	if callAudited(opts.verb) && !asked {
		// F3 (#1379 review) — the apiserver would act on another object than
		// the one the request names, so its record could not describe both:
		// refused before the dial.
		response.BadRequest(wri, errDialNotAsked)
		return
	}
	if callAudited(opts.verb) {
		// The handler's one descriptor of what this request asks for: the
		// route's record of any later exit is built from it (#1379 review
		// LOW a), never by parsing the request again.
		audit.SetAsked(req.Context(), callAuditEvent(req, opts, uri, dialled, "", nil))
	}

	log := xcontext.Logger(req.Context())

	start := time.Now()

	ep, err := xcontext.UserConfig(req.Context())
	if err != nil {
		log.ErrorContext(req.Context(), "unable to get user endpoint", redact.UpstreamErr(err))
		response.Unauthorized(wri, err)
		return
	}
	ep.Debug = r.verbose

	log.Debug("user config succesfully loaded", endpointLogAttr(&ep)) // #453: never the struct

	// #443 — the echo headers say what the apiserver call actually carried.
	// They are read back from the BUILT outbound URI (not from the inbound
	// query), and set before the first byte of any response is written, so
	// they ride both a 2xx and an apiserver failure. A validation 400 returns
	// above, before this point, and carries none of them.
	setCallEchoHeaders(wri.Header(), uri, opts)

	dict := map[string]any{}
	// answer is the apiserver's 2xx response body, kept for the audit record
	// (#957): a write records the identity of the object the apiserver
	// returned, never of the object the caller sent.
	var answer []byte
	callOpts := request.RequestOptions{
		RequestInfo: request.RequestInfo{
			Path: uri,
			Verb: ptr.To(strings.ToUpper(opts.verb)),
			Headers: []string{
				"Accept: application/json",
			},
		},
		Endpoint:        &ep,
		ResponseHandler: callResponseHandler(dict, &answer),
	}
	if opts.dat != nil && has([]string{http.MethodPost, http.MethodPut, http.MethodPatch}, opts.verb) {
		callOpts.Headers = append(callOpts.Headers,
			fmt.Sprintf("Content-Type: %s", opts.contentType),
		)
		callOpts.Payload = ptr.To(string(opts.dat))
	}

	// Ship D (0.30.141) — F-1: handlers.Call() is the dispatcher's
	// fallthrough lane for GVR groups not in the
	// dispatchers.All() map (every "raw apiserver passthrough" /call).
	// Record BEFORE the dial so a panicking plumbing call still
	// counts (AC-D.3 ordering).
	//
	// #443 — a raw read (raw=true) of a restactions / widgets object is a
	// deliberate skip of the resolver, so it is recorded under its own reason
	// and is never confused with an unhandled-GVR passthrough.
	reason := cache.ReasonClientBuild
	if opts.raw {
		reason = cache.ReasonRawRead
	}
	// #988 — the dial is sent with the returned ctx, so a passthrough LIST is
	// labelled with this reason on snowplow_resolve_collection_lists.
	dctx := cache.RecordApiserverFallthrough(req.Context(), reason, "")
	// #726 — the dial presents the CALLER's clientconfig credential, which
	// snowplow holds on their behalf: credhttp.Do is request.Do with a client
	// that never follows a redirect (a token-auth clientconfig's bearer is
	// re-added on every hop), and a refused 3xx is surfaced with its own code.
	// #1054 — the passthrough fetch is one dial: its attempts (the retry
	// client's network-error, 5xx and 429 retries) are recorded on it.
	dctx, dial := slowcall.StartDial(dctx, slowcall.BranchPassthrough, strings.ToUpper(opts.verb), opts.gvr.String())
	// #1298 — what the apiserver answered, observed at the dial for the audit
	// record below (credhttp/answer.go): rt's code is often snowplow's own.
	dctx, answered := credhttp.WithAnswer(dctx)
	// #1334 — a caller with no clientconfig of its own (the public identity)
	// is dialled with the impersonating config its context carries, so the
	// apiserver decides this read or write for that identity, exactly. Its
	// UserConfig endpoint is empty, so it can never be dialled as anyone.
	var rt *response.Status
	if rc, ok := cache.ImpersonatingConfigFor(dctx); ok {
		rt = credhttp.DoAs(dctx, callOpts, rc)
	} else {
		rt = credhttp.Do(dctx, callOpts)
	}
	if rt != nil && rt.Status == response.StatusFailure {
		dial.EndRelease(slowcall.ReleaseFailed)
	} else {
		dial.End()
	}

	// Audit correlation: every WRITE through /call emits a
	// normalized AuditEvent carrying the request correlation id (see
	// internal/support/audit) so a portal action is linkable to the
	// object it mutated. Reads are not audited: AUDIT-4 (installer#410) covers
	// mutations. The request log and trace id once named as their cover do not
	// cover them (measured on 057: no outcome/resource/session in the gateway
	// log; the trace is sampled) — docs/architecture/audit-coverage.md.
	if callAudited(opts.verb) {
		// #1298 — a failed /call is recorded from what was observed at the
		// dial (credhttp.Answer.Outcome, the stage records' closed set), never
		// from rt: rt.Message is the apiserver's Status.message, which names
		// the user, or the raw upstream body when it is not a Status, and
		// rt.Code is often snowplow's own (500 for a connection refused, 502
		// for a refused destination or redirect, 504 for the page budget, 406
		// for a non-JSON 2xx). So a dial nothing answered carries no status
		// code and says what happened instead, and a 2xx whose body snowplow
		// would not use is the accepted write it was. A success keeps its
		// record unchanged. The caller's response below still carries rt.
		// A dial the destination policy refused is denied, with reason
		// destination_refused (audit v0.12.0).
		outcome, code, msg, reason := audit.OutcomeSuccess, http.StatusOK, "", ""
		if rt.Status == response.StatusFailure {
			outcome, code, msg, reason = answered.OutcomeWithReason()
		}
		ev := callAuditEvent(req, opts, uri, dialled, outcome, answer)
		ev.StatusCode, ev.Message, ev.DenialReason = code, msg, reason
		// #957 — the written object's uid/generation/resourceVersion, from the
		// apiserver's answer (none on a failure or a dry run).
		audit.RecordWrittenObject(&ev, answer)
		audit.EmitRoute(req.Context(), ev)
	}

	if rt.Status == response.StatusFailure {
		log.ErrorContext(dctx, "unable to call endpoint",
			slog.String("verb", strings.ToUpper(opts.verb)),
			slog.String("uri", uri),
			// #1682: never the upstream's text (it can name the requesting user
			// in a shape no pattern lists). The caller's response below carries
			// the message verbatim; err.msg_sha256 correlates this line to it.
			redact.UpstreamStatus(rt.Code, string(rt.Reason), rt.Message))
		response.Encode(wri, rt)
		return
	}

	log.Info("endpoint call done",
		slog.String("verb", strings.ToUpper(opts.verb)),
		slog.String("uri", uri),
		slog.String("duration", util.ETA(start)),
	)

	wri.Header().Set("Content-Type", "application/json")
	wri.WriteHeader(http.StatusOK)

	enc := json.NewEncoder(wri)
	enc.SetIndent("", "  ")
	if err := enc.Encode(dict); err != nil {
		log.ErrorContext(dctx, "unable to serve api call response", redact.UpstreamErr(err))
	}
}

func (r *callHandler) validateRequest(req *http.Request) (opts callOptions, err error) {
	if opts, err = r.parseRequest(req); err != nil {
		return
	}
	// #186 — a read-only handler NEVER reads the body into opts.dat, so
	// callOpts.Payload can never be set (ServeHTTP gates Payload on
	// opts.dat != nil AND a write verb). On POST /call/read the body has
	// already been consumed by the BodyExtrasDecode middleware anyway.
	if req.Body != nil && !r.readOnly {
		opts.dat, err = io.ReadAll(io.LimitReader(req.Body, 1048576))
	}
	return
}

// parseRequest is validateRequest without the body: the request's method,
// path and query, checked. The route's audit descriptor (asked) reads it for
// an exit before the handler ran, so no body is ever read twice.
func (r *callHandler) parseRequest(req *http.Request) (opts callOptions, err error) {
	// #443 part 2 — an inline object is resolved only by the RESTAction
	// handler. BodyExtrasDecode already refuses one for any other GVR; this is
	// the backstop for one that still reaches the passthrough (e.g. with
	// raw=true), so a stored object is never read in place of a draft.
	if _, inline := util.InlineObject(req.Context()); inline {
		err = fmt.Errorf("an inline object is resolved only for resource=restactions, without raw")
		return
	}
	opts.verb = req.Method
	// #186 — the read-only /call/read handler forces GET regardless of the
	// inbound method (always POST on that route) so a body-carrying READ can
	// never turn into an apiserver create/update. The body is deliberately NOT
	// read into opts.dat below (see the readOnly guard on the body read), so
	// callOpts.Payload stays nil in ServeHTTP and no audit WRITE is emitted.
	if r.readOnly {
		opts.verb = http.MethodGet
	}
	if has([]string{http.MethodPost, http.MethodPut, http.MethodPatch}, opts.verb) {
		opts.contentType = req.Header.Get("Content-type")
		if opts.contentType == "" {
			opts.contentType = "application/json"
		}
	}

	opts.gvr, err = util.ParseGVR(req)
	if err != nil {
		return
	}

	// Issue #156 — scope-aware validation. We must NOT call the shared
	// util.ParseNamespacedName here: it hard-rejects an empty `namespace`
	// before scope is known (nsn.go:18), which is exactly the
	// cluster-scoped write we now want to serve. Read name/namespace
	// directly and apply the /call-LOCAL rule below. (util.ParseNamespacedName
	// stays byte-unchanged for its other prod caller, dispatchers/helpers.go:38.)
	name := req.URL.Query().Get("name")
	namespace := req.URL.Query().Get("namespace")

	if namespace != "" {
		// namespace PRESENT → today's namespaced path, BYTE-IDENTICAL, and
		// we deliberately do NOT consult the scope mapper: a namespaced
		// write must not gain a boot-window / discovery-lag failure mode.
		// Preserve the exact pre-#156 name-required check (nsn.go:12-14):
		// util.ParseNamespacedName required a non-empty name for EVERY
		// verb, so keep that (POST-without-name 400s today → still 400s).
		if name == "" {
			err = fmt.Errorf("missing 'name' query parameter")
			return
		}
		opts.namespaced = true
		opts.nsn = types.NamespacedName{Name: name, Namespace: namespace}
	} else {
		// namespace ABSENT → this 400s today (util.ParseNamespacedName
		// rejects the empty namespace). NOW resolve scope: only take the
		// new cluster-scoped path on a POSITIVE cluster-scope. Everything
		// else (namespaced GVR, mapper miss/error/unknown) FAILS-CLOSED
		// with a 400 — exactly as /call returns today — never a silent
		// namespaced fallback and never a panic.
		var namespaced bool
		namespaced, err = r.resolveScope(opts.gvr)
		if err != nil {
			// Scope unknown (CRD not yet discovered, mapper not synced,
			// ambiguous resource). Fail-closed: 400, same family as today's
			// missing-namespace 400. Forces a retry once discovery settles.
			err = fmt.Errorf("unable to resolve scope for resource %q (namespace omitted): %w", opts.gvr.Resource, err)
			return
		}
		if namespaced {
			// Genuinely namespaced GVR but no namespace supplied →
			// backward-compatible 400 (byte-identical intent to today's
			// missing-'namespace' rejection).
			err = fmt.Errorf("missing 'namespace' query parameter")
			return
		}
		// cluster-scoped GVR → the new capability. name is required for
		// by-name verbs (GET/PUT/PATCH/DELETE); POST create may omit it
		// (apiserver assigns / uses metadata.name in the body). buildURIPath
		// omits the namespaces/<ns> segment when namespaced==false.
		if name == "" && has([]string{http.MethodGet, http.MethodPut, http.MethodPatch, http.MethodDelete}, opts.verb) {
			err = fmt.Errorf("missing 'name' query parameter")
			return
		}
		opts.namespaced = false
		opts.nsn = types.NamespacedName{Name: name} // Namespace deliberately empty
	}

	// #282 — a subresource (e.g. "status", "scale") addresses
	// .../{name}/<subresource>. A subresource lives on a NAMED object, so it
	// requires a by-name verb (GET/PUT/PATCH/DELETE); a POST (collection
	// create) has no subresource target and is rejected. The by-name verbs
	// already require a non-empty name in both branches above, so a valid
	// subresource request always has a name to hang it on. RBAC is unchanged:
	// the request carries the USER's credentials to the dial, so the
	// apiserver enforces the DISTINCT subresource RBAC verb natively (a plain
	// grant on the resource does NOT authorize its <subresource>).
	//
	// Scope note (reviewers): for #282 — a CR status is GET/PUT/PATCH/DELETE —
	// the by-name-verb rule is exact and fails CLOSED (a nameless GET carrying a
	// subresource is already a 400 via the name-required checks in both branches
	// above, so a malformed .../<subresource> path is never built). A FUTURE
	// by-name POST subresource (e.g. pods/eviction, serviceaccounts/token,
	// pods/binding) would relax this to "requires a non-empty name", not
	// "rejects POST" — those are by-name POSTs. Out of scope here.
	opts.subresource = req.URL.Query().Get("subresource")
	if opts.subresource != "" && !has([]string{http.MethodGet, http.MethodPut, http.MethodPatch, http.MethodDelete}, opts.verb) {
		err = fmt.Errorf("subresource %q requires a by-name verb (GET/PUT/PATCH/DELETE); it cannot be used with %s", opts.subresource, opts.verb)
		return
	}

	// #443 — dryRun, fieldValidation and raw. Every check runs before the
	// body is read and before any apiserver call, so a rejected request
	// issues zero outbound requests.
	if err = r.validate443(req.URL.Query(), &opts); err != nil {
		return
	}

	if val := req.URL.Query().Get("perPage"); val != "" {
		opts.perPage, err = strconv.Atoi(val)
		if err != nil {
			return
		}
	}

	if val := req.URL.Query().Get("page"); val != "" {
		opts.page, err = strconv.Atoi(val)
		if err != nil {
			return
		}
	}

	return
}

// strictParams are the #443 query keys whose exact spelling is load-bearing.
var strictParams = []string{"dryRun", "fieldValidation"}

// paramKeySeparators drops '_' and '-'. One Replacer for the process: it is
// safe for concurrent use, and building one per call was 1.65% of all CPU and
// 4.2% of allocated bytes on run 23's customer path (every dispatched request
// normalizes every query key).
var paramKeySeparators = strings.NewReplacer("_", "", "-", "")

// normalizeParamKey folds case and drops '_' and '-', so "dry_run", "DryRun"
// and "dry-run" all compare equal to "dryRun".
func normalizeParamKey(k string) string {
	return strings.ToLower(paramKeySeparators.Replace(k))
}

// nearMissParam returns the exact spelling a query key nearly matches ("" when
// the key is exact or unrelated).
func nearMissParam(key string) string {
	n := normalizeParamKey(key)
	for _, p := range strictParams {
		if key != p && n == normalizeParamKey(p) {
			return p
		}
	}
	return ""
}

// nearMissParamError reports the first query key (in sorted order, so the
// message is deterministic) that is a misspelling of a strict parameter.
func nearMissParamError(q url.Values) error {
	keys := make([]string, 0, len(q))
	for k := range q {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if want := nearMissParam(k); want != "" {
			hint := ""
			if want == "dryRun" {
				hint = " (dry-run writes use /call/dry-run, which always sends dryRun=All)"
			}
			return fmt.Errorf("unknown query parameter %q: the parameter is spelled %q%s", k, want, hint)
		}
	}
	return nil
}

// writeVerbs are the verbs that send an object to the apiserver: the only
// verbs dryRun and fieldValidation apply to.
var writeVerbs = []string{http.MethodPost, http.MethodPut, http.MethodPatch}

// validate443 applies the #443 query rules on top of the addressing checks.
// Values are case-sensitive and single-valued, and any value outside the
// accepted set is a 400, never silently dropped:
//
//   - dryRun: only on the /call/dry-run handler, and only exactly "All". On
//     plain /call it is always a 400 ("dry-run writes use /call/dry-run"),
//     because forwarding it there would make the route choice meaningless and
//     dropping it would turn a dry run into a real write.
//   - The /call/dry-run handler serves only POST/PUT/PATCH.
//   - fieldValidation: only on POST/PUT/PATCH, and only Ignore or Strict.
//     Warn is a 400 until apiserver Warning headers can be passed through.
//   - raw: only exactly "true", and only on a read (GET /call or the
//     read-only POST /call/read). It is set by a client that wants the stored
//     object rather than the resolved one; the dispatcher has already fallen
//     through to this handler when it saw the parameter.
func (r *callHandler) validate443(q url.Values, opts *callOptions) error {
	// reviewer-415 H1 — a misspelled dryRun / fieldValidation key (dryrun,
	// DryRun, dry_run, FieldValidation, field_validation, …) is a 400 naming
	// the correct spelling. Dropping it silently would turn
	// POST /call?dryrun=All into a REAL write with no echo, which is the very
	// hazard the /call/dry-run route split exists to prevent.
	if err := nearMissParamError(q); err != nil {
		return err
	}
	if vals, present := q["dryRun"]; present {
		if !r.dryRun {
			return fmt.Errorf("dry-run writes use /call/dry-run")
		}
		if len(vals) != 1 || vals[0] != "All" {
			return fmt.Errorf("invalid 'dryRun' value %q: the only accepted value is \"All\"", strings.Join(vals, ","))
		}
	}
	if r.dryRun {
		if !has(writeVerbs, opts.verb) {
			return fmt.Errorf("/call/dry-run accepts only POST, PUT and PATCH, not %s", opts.verb)
		}
		opts.dryRun = true
	}

	if vals, present := q["fieldValidation"]; present {
		if !has(writeVerbs, opts.verb) {
			return fmt.Errorf("'fieldValidation' applies only to POST, PUT and PATCH, not %s", opts.verb)
		}
		if len(vals) != 1 {
			return fmt.Errorf("'fieldValidation' must be given once")
		}
		switch vals[0] {
		case "Ignore", "Strict":
			opts.fieldValidation = vals[0]
		case "Warn":
			return fmt.Errorf("'fieldValidation=Warn' is not supported yet: apiserver warnings are not passed through; use Ignore or Strict")
		default:
			return fmt.Errorf("invalid 'fieldValidation' value %q: accepted values are \"Ignore\" and \"Strict\"", vals[0])
		}
	}

	if vals, present := q["raw"]; present {
		if opts.verb != http.MethodGet {
			return fmt.Errorf("'raw' applies only to reads, not %s", opts.verb)
		}
		if len(vals) != 1 || vals[0] != "true" {
			return fmt.Errorf("invalid 'raw' value %q: the only accepted value is \"true\"", strings.Join(vals, ","))
		}
		opts.raw = true
	}
	return nil
}

// Echo response headers (#443). A client that relies on one of these
// behaviours must treat a missing echo as a failure: an older snowplow sends
// none of them.
const (
	// HeaderDryRun is "All" when the apiserver call carried dryRun=All.
	HeaderDryRun = util.HeaderDryRun
	// HeaderFieldValidation is the fieldValidation value the apiserver call
	// carried.
	HeaderFieldValidation = util.HeaderFieldValidation
	// HeaderRaw is "true" when the stored object was read without resolving.
	HeaderRaw = util.HeaderRaw
	// HeaderResolveSource is "request-body" on an inline dry-run resolve (#443
	// part 2, set by the dispatchers package). Re-exported here so the CORS
	// exposure and the header name have one source.
	HeaderResolveSource = util.HeaderResolveSource
	// HeaderStageOutcomes is the inline resolve's per-stage outcome header
	// (#443 part 2, set by the dispatchers package).
	HeaderStageOutcomes = util.HeaderStageOutcomes
)

// setCallEchoHeaders sets the #443 echo headers from the BUILT outbound URI,
// so an echo can only appear when the parameter really goes to the apiserver.
// raw has no apiserver parameter: it is echoed from the validated options,
// because reaching this handler with raw set is what skips the resolver.
func setCallEchoHeaders(h http.Header, uri string, opts callOptions) {
	if u, err := url.Parse(uri); err == nil {
		q := u.Query()
		if v := q.Get("dryRun"); v != "" {
			h.Set(HeaderDryRun, v)
		}
		if v := q.Get("fieldValidation"); v != "" {
			h.Set(HeaderFieldValidation, v)
		}
	}
	if opts.raw {
		h.Set(HeaderRaw, "true")
	}
}

// resolveScope reports whether opts.gvr is namespace-scoped. It is called
// ONLY on the namespace-absent branch of validateRequest (Issue #156). A
// nil scopeResolver (a mis-constructed handler) is treated as scope-unknown
// and fails-closed, never as "cluster" — so a wiring bug cannot silently
// widen the URI.
func (r *callHandler) resolveScope(gvr schema.GroupVersionResource) (namespaced bool, err error) {
	if r.scopeResolver == nil {
		return false, fmt.Errorf("scope resolver not configured")
	}
	return r.scopeResolver(gvr)
}

type callOptions struct {
	gvr         schema.GroupVersionResource
	nsn         types.NamespacedName
	verb        string
	contentType string
	perPage     int
	page        int
	dat         []byte
	// namespaced records the resolved cluster scope of gvr (Issue #156).
	// true  → emit the namespaces/<ns> URI segment (byte-identical to
	//         pre-#156 behaviour; always the case when a namespace was
	//         supplied).
	// false → cluster-scoped: OMIT the namespaces/<ns> segment.
	namespaced bool
	// subresource is the optional subresource segment (#282), e.g. "status"
	// or "scale", appended as .../{name}/<subresource>. Empty for the
	// historical whole-object addressing (byte-identical path). validateRequest
	// enforces that it only rides a by-name verb.
	subresource string
	// dryRun (#443) adds dryRun=All to the outbound URI. Set only by the
	// /call/dry-run handler.
	dryRun bool
	// fieldValidation (#443) is "", "Ignore" or "Strict"; when set it is
	// forwarded as the fieldValidation query parameter.
	fieldValidation string
	// raw (#443) records a validated raw=true read. It changes no outbound
	// parameter; it selects the fallthrough reason and the X-Snowplow-Raw echo.
	raw bool
}

// buildURIPath is the apiserver path and query /call dials for opts. It is the
// one place that path is built: /call, /call/dry-run and /call/read dial it,
// and an export's record reads its verb from it (auditTarget.dialledVerb).
//
// #1257 — every value that becomes a path segment (the API group and version,
// the resource, the namespace, the name and the subresource) is exactly one
// segment of the path, or the request is refused (apipath.BadSegmentError, a 400)
// before anything is dialled. A value is a segment only when the apiserver
// accepts it as one (apipath.Segment: never "." or "..", never a "/"
// or a "%", which the apiserver decodes back into a "/"), and it is sent
// escaped (url.PathEscape), so a "?" or a "#" in a name stays in the name
// instead of starting a query or a fragment. So the object the apiserver
// resolves from the dialled path is, by construction, the object opts names,
// which is the object the audit record names. Before, path.Join turned
// name=cm-x/status into the status subresource of cm-x, and name=../secrets/s1
// into another resource, while the record named the query's values.
//
// An empty group is the core group (/api), and an empty name a collection, as
// before; an empty version, resource, or namespace on a namespaced path is
// refused (path.Join used to drop it, which dials a different path).
func buildURIPath(opts callOptions) (string, error) {
	var parts []string
	add := func(param, v string) error {
		if err := apipath.Segment(apipath.Query(param), v); err != nil {
			return err
		}
		parts = append(parts, url.PathEscape(v))
		return nil
	}

	if len(opts.gvr.Group) == 0 {
		parts = append(parts, "api")
	} else {
		parts = append(parts, "apis")
		if err := add("apiVersion", opts.gvr.Group); err != nil {
			return "", err
		}
	}
	if err := add("apiVersion", opts.gvr.Version); err != nil {
		return "", err
	}

	// Issue #156 — the ONLY scope-dependent difference is the
	// namespaces/<ns> segment: namespaced==true emits it, namespaced==false (a
	// POSITIVE cluster scope resolved upstream) omits it → base/resource.
	// namespaces is itself cluster-scoped, so it never takes the segment
	// (kept explicit for backward compatibility).
	if opts.namespaced && !strings.EqualFold("namespaces", opts.gvr.Resource) {
		parts = append(parts, "namespaces")
		if err := add("namespace", opts.nsn.Namespace); err != nil {
			return "", err
		}
	}
	if err := add("resource", opts.gvr.Resource); err != nil {
		return "", err
	}

	if opts.nsn.Name != "" && nameInPath(opts.verb) {
		if err := add("name", opts.nsn.Name); err != nil {
			return "", err
		}
	}

	// #282 — append the subresource segment (.../{name}/<subresource>, e.g.
	// /status). validateRequest guarantees a subresource only rides a by-name
	// verb, so the name was just appended above; hang the subresource off it.
	// Empty subresource → byte-identical to the pre-#282 whole-object path.
	if opts.subresource != "" {
		if err := add("subresource", opts.subresource); err != nil {
			return "", err
		}
	}
	uriPath := "/" + strings.Join(parts, "/")

	// Aggiunta dei query parametri, se necessario
	query := url.Values{}
	if opts.perPage > 0 {
		query.Set("perPage", strconv.Itoa(opts.perPage))
	}
	if opts.page > 0 {
		query.Set("page", strconv.Itoa(opts.page))
	}
	// #443 — the apiserver's own dry-run and field validation, carried on the
	// caller's request. These are what the echo headers are read back from.
	if opts.dryRun {
		query.Set("dryRun", "All")
	}
	if opts.fieldValidation != "" {
		query.Set("fieldValidation", opts.fieldValidation)
	}

	if len(query) > 0 {
		uriPath += "?" + query.Encode()
	}

	return uriPath, nil
}

// errDialNotAsked is the refusal of a /call write whose dial the apiserver
// would resolve to another object than the one the request names.
var errDialNotAsked = errors.New("the request names an object the apiserver would not act on: the path it builds resolves to another one")

// callAudited reports whether a /call request with verb is audited: every
// write. Reads are not (AUDIT-4 covers mutations).
func callAudited(verb string) bool {
	return has([]string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete}, verb)
}

// callAuditEvent is a /call write's record before what the authority answered
// is added: the one builder of it, for the handler and for the route's audit
// descriptor (CallRoute).
//
//   - A dry run (#443, /call/dry-run: the apiserver is always sent
//     dryRun=All, and a plain /call refuses an inbound dryRun) is recorded as
//     krateo.action=call.dryRun, krateo.audit.dry_run=true and with no written
//     object (#957). The verb is the apiserver's for the URI that is dialled
//     (#1291), and the method the one sent, which is that verb's.
//   - F3 (#1379 review) — the target is the apiserver's classification of the
//     dial (dialledTarget), so it describes the dial by construction; #1378 —
//     a create's name is the object the apiserver wrote (dialledObjectName).
//   - #1333 — the client's provenance (X-Krateo-Provenance), validated
//     against its closed schema: the asserted krateo.audit.client.* keys, or
//     krateo.audit.client.rejected alone. It is the client's word and sets
//     nothing else on the record.
func callAuditEvent(req *http.Request, opts callOptions, uri string, dialled auditTarget, outcome string, answer []byte) audit.Event {
	target := dialled
	target.nsn.Name = dialledObjectName(opts, dialled, outcome, answer)
	ev := requestAuditEvent("call", opts.verb, audit.KubernetesVerb(opts.verb, uri), target, outcome, 0)
	ev.DryRun = opts.dryRun
	ev.Client = audit.ProvenanceOf(req.Header)
	return ev
}

// CallRoute is the audit descriptor of the write /call routes (POST, PUT,
// PATCH, DELETE /call); CallDryRunRoute of /call/dry-run. Each asks the
// route's own handler what a request asked for.
func CallRoute() audit.Route { return audit.Route{Asked: Call().(*callHandler).asked} }

// CallDryRunRoute is the audit descriptor of /call/dry-run (see CallRoute).
func CallDryRunRoute() audit.Route { return audit.Route{Asked: CallDryRun().(*callHandler).asked} }

// asked is the record of what req asks the handler to write, from its
// method, path and query alone (parseRequest: the body is never read here),
// by the rules its dial is built with: the object the apiserver would act on,
// when the query names one the handler would dial; otherwise the action and
// the method alone (the method is the one /call sends, the verb that
// method's lowercase, the apiserver's non-resource rule), and the shared
// writer marks the target. It describes an exit before the handler parsed
// the request; after that the handler's own descriptor (audit.SetAsked) is
// used.
func (r *callHandler) asked(req *http.Request) audit.Event {
	unresolved := audit.Event{Action: "call", HTTPMethod: req.Method, Verb: audit.MethodVerb(req.Method), DryRun: r.dryRun}
	opts, err := r.parseRequest(req)
	if err != nil {
		return unresolved
	}
	uri, dialled, asked, err := dialledTarget(opts)
	if err != nil || !asked {
		return unresolved
	}
	return callAuditEvent(req, opts, uri, dialled, "", nil)
}

// nameInPath reports whether buildURIPath puts the object's name in the path
// for verb: a by-name verb does; a POST is a create, sent to the collection,
// and the apiserver takes the new object's name from the body (#1378).
func nameInPath(verb string) bool {
	return has([]string{http.MethodDelete, http.MethodGet, http.MethodPut, http.MethodPatch}, verb)
}

func has(s []string, e string) bool {
	for _, a := range s {
		if strings.EqualFold(a, e) {
			return true
		}
	}

	return false
}

// callResponseHandler decodes the apiserver's 2xx answer into out and keeps
// its bytes in body, for the audit record of a write (#957).
func callResponseHandler(out map[string]any, body *[]byte) func(io.ReadCloser) error {
	return func(in io.ReadCloser) error {
		dat, err := io.ReadAll(in)
		if err != nil {
			return err
		}
		*body = dat

		x := bytes.TrimSpace(dat)
		isArray := len(x) > 0 && x[0] == '['

		if isArray {
			v := []any{}
			err := json.Unmarshal(dat, &v)
			if err != nil {
				return err
			}
			out["items"] = v
			return nil
		}

		return json.Unmarshal(dat, &out)
	}
}
