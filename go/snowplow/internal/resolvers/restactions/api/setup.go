package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/jqutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/pathtemplate"
	"github.com/krateo-platformops/snowplow/internal/redact"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Ship 0.30.127: phase1IteratorCap (added 0.30.111) was DELETED. The cap
// truncated a `dependsOn.iterator` stage to its first 3 elements under a
// Phase-1 context — and that silently broke the Phase-1 navigation walk:
// the sidebar-nav-menu's apiRef RESTAction iterates a per-namespace
// navmenuitems LIST, and at bench scale the first 3 namespaces
// (bench-ns-01/02/03) hold ZERO navmenuitems — the real nav-menu-item-*
// CRs live in krateo-system, past the cap. The navmenu's
// resourcesRefsTemplate then expanded to zero children and the walk
// descended nothing past the roots (F2's warmed=2 defect, and a latent
// regression of #83). Iterator stages now expand FULLY; the storm guard
// for the expansion is the existing bounded errgroup
// (g.SetLimit(iterParallelism(ctx)), resolve.go) — no new mechanism.

// skippedOption is one request option the #288 dial guard refused, carried with
// the verdict that refused it. The DISPATCH path throws these away — not dialing
// is the whole point. The dispatch-free read-set enumeration must see them,
// because "do not dial this" and "cannot enumerate this" are different
// questions with different right answers (#504).
type skippedOption struct {
	path   string
	reason skipReason
}

// createRequestOptions returns the valid options of a stage that dials this
// cluster's apiserver (the #288 shape guard applies) and drops the refused ones
// into recordMalformedDialSkip. Tests use it; the resolve stage loop calls
// createRequestOptionsWithSkips with the stage's own target, and the inspect
// pass (#504) with apiserver=true.
func createRequestOptions(ctx context.Context, log *slog.Logger, in *templates.API, dict map[string]any) (all []httpcall.RequestOptions) {
	all, _, _ = createRequestOptionsWithSkips(ctx, log, in, dict, true)
	return all
}

// createRequestOptionsChecked is createRequestOptions plus the iterator's
// compile/eval error (#638): a non-benign iterator error is a STAGE error
// (stage-error sink bumped so no L1 Put accepts the partial/empty plan, outcome
// Error, dict[errorKey] written), never a log line the stage silently continues
// past.
func createRequestOptionsChecked(ctx context.Context, log *slog.Logger, in *templates.API, dict map[string]any) ([]httpcall.RequestOptions, error) {
	all, _, iterErr := createRequestOptionsWithSkips(ctx, log, in, dict, true)
	return all, iterErr
}

// createRequestOptionsWithSkips is createRequestOptions plus the refused
// options and their verdicts, and the stage's target. The resolve stage loop
// reads the skips of a write stage (#1112 D2: each is a stage failure with its
// reason, never a silent success), and the inspect pass classifies them (#504).
// The metrics/log side effect (recordMalformedDialSkip) happens here, exactly
// once per skip, so the #288/#293 counters read the same from every caller.
//
// apiserver (#1112 D2) is true when the stage dials this cluster's apiserver
// (targetsOwnCluster: the ServiceAccount or the requester's own clientconfig):
// only then does the #288 SHAPE guard judge the rendered path, because only
// then is it known to be a Kubernetes object path. A named endpointRef names
// another endpoint, whose paths may parse as apiserver paths without being one
// (`/api/v2/tickets/<id>` on a ticketing API, with ids that are not DNS-1123
// names). The template checks (an unrendered ${...}, a jq error in the path,
// payload or header) apply to every stage, whatever it dials.
//
// iterErr (#638) is the iterator's compile/eval error: nil for a non-iterator
// stage and for a benign nil-upstream iteration (IsBenignNilIteration).
func createRequestOptionsWithSkips(ctx context.Context, log *slog.Logger, in *templates.API, dict map[string]any, apiserver bool) (all []httpcall.RequestOptions, skips []skippedOption, iterErr error) {
	elems, iterErr := stagePlanElements(ctx, log, in, dict)
	all, skips = renderRequestOptions(log, in, elems, apiserver)
	return all, skips, iterErr
}

// stagePlanElements is the first half of a stage's plan (#1477): the per-call
// data each of its requests renders from, one element per request. A stage
// without an iterator plans exactly one request, rendered from dict itself. An
// iterator stage plans one per element of its iterator. It reads nothing but
// the stage and dict, so the stage loop runs it BEFORE resolving the stage's
// endpoint and resolves the endpoint only when there is an element: a stage
// whose iterator yields nothing reads no endpointRef Secret.
//
// iterErr (#638) is the iterator's compile/eval error, with no elements: nil
// for a non-iterator stage and for a benign nil-upstream iteration
// (IsBenignNilIteration), which, like a null or no value, plans nothing.
func stagePlanElements(ctx context.Context, log *slog.Logger, in *templates.API, dict map[string]any) (elems []any, iterErr error) {
	it := ""
	if in.DependsOn != nil {
		it = ptr.Deref(in.DependsOn.Iterator, "")
	}
	if len(it) == 0 {
		return []any{dict}, nil
	}

	// #638 — the iterator is evaluated by jqsupport.IterateValues: EXACTLY the
	// pre-#638 jqutil.ForEach element semantics (one array → its elements; a
	// single null or no value → the C-3 empty plan), with runtime errors
	// returned with the value preview REMOVED. Anything else (a non-array, or
	// jq's stream form) is an error the stage now FAILS with; pre-#638 it was
	// logged and the stage silently dispatched nothing.
	elems, err := jqsupport.IterateValues(ctx, it, dict, nil)
	if err != nil {
		if ClientCanceled(ctx, err) {
			// #1705 — the client left: not an iterator failure. One DEBUG line;
			// the caller records no stage failure for it (planStage).
			LogClientCanceled(ctx, log, "iterator")
			return nil, err
		}
		if errors.Is(err, jqsupport.ErrIteratorNoValue) {
			// The iterator read a null or no value: the upstream produced
			// nothing. Same empty plan as pre-#638 (which logged it at ERROR
			// as "must return a JSON array"); benign — DEBUG.
			log.Debug("iterator yielded no items (null or no value)", slog.String("query", it))
		} else if jqsupport.IsBenignNilIteration(err) {
			// Iterator walked a null/absent upstream value → zero request
			// options; the stage continues exactly as the empty-iterator case
			// (C-3). Data-dependent and benign — DEBUG, not the ERROR that would
			// flood the WARN-floor firehose on a healthy cluster.
			log.Debug("iterator yielded no items (nil upstream)", slog.String("query", it), redact.UpstreamErr(err))
		} else {
			// err is query-derived (parse/compile) or a sanitized runtime
			// error: no response bytes reach the log or the stage error.
			log.Log(ctx, FailureLevelOf(ctx, slog.LevelError, stageIteratorTarget(in), err),
				"unable to execute iterator", slog.String("query", it), redact.UpstreamErr(err))
			iterErr = fmt.Errorf("iterator %q failed: %w", it, err)
		}
		return nil, iterErr
	}
	return elems, nil
}

// renderRequestOptions is the second half of a stage's plan: one request
// option per element (stagePlanElements), the valid ones in all and the
// refused ones in skips (each counted and logged once by
// recordMalformedDialSkip). apiserver is as createRequestOptionsWithSkips
// documents. all is never nil.
func renderRequestOptions(log *slog.Logger, in *templates.API, elems []any, apiserver bool) (all []httpcall.RequestOptions, skips []skippedOption) {
	all = make([]httpcall.RequestOptions, 0, len(elems))
	if len(elems) == 0 {
		return all, nil
	}
	// #1123 — the path is compiled once per stage and rendered per call.
	pt := pathtemplate.Compile(in.Path)
	for _, ds := range elems {
		el, ok, sr := createRequestOptionWith(in, pt, ds, apiserver)
		if !ok {
			recordMalformedDialSkip(log, in.Name, el.Path, sr)
			skips = append(skips, skippedOption{path: el.Path, reason: sr})
			continue
		}
		all = append(all, el)
	}
	return all, skips
}

// recordMalformedDialSkip is the SINGLE shared skip path for the #288 guard,
// called at BOTH plan-append sites (the non-iterator single call and the
// iterator ForEach action). It COUNTS the skip (pm-1218 gate C1 — observable via
// snowplow_malformed_dial_skipped_total in /debug/vars, so an empty-interp spike
// can't hide as an invisible skip storm) and emits the per-event DEBUG for
// coordinate-shape triage, mirroring the C-3 empty-iterator precedent (a
// "nothing sensible to call" continue is benign + data-dependent — DEBUG, never
// the WARN-floor firehose).
func recordMalformedDialSkip(log *slog.Logger, name, path string, sr skipReason) {
	// Two-tier (pm-1217): the bounded CLASS key drives the per-reason metric (what
	// a spike alert needs — 3 fixed compile-time keys, no per-path cardinality); the
	// finer sub-reason DETAIL rides the DEBUG line for coordinate-shape triage.
	bumpMalformedDialSkipped(sr.class)
	attrs := []slog.Attr{
		slog.String("name", name),
		// #1138 — the rendered path can hold caller input or an author-templated
		// query value: logged as every logged URL is, its query values replaced.
		// A path refused for what a value holds never gets here (#1185 item C):
		// the option carries the rule instead (createRequestOptionWith).
		slog.String("path", redact.Path(path)),
		slog.String("reason_class", sr.class),
		slog.String("reason", sr.logText()),
	}
	if sr.jq != (jqFault{}) {
		// #1692 — a jq skip is logged by what is known of the failed filter, never
		// by the error's text: a runtime error quotes the data it evaluated, which
		// can hold an identity. The stage name and the path are above.
		attrs = append(attrs,
			slog.String("jq_phase", sr.jq.phase),
			slog.String("jq_class", sr.jq.class),
			slog.String("filter_sha256", sr.jq.filterDigest))
	}
	log.LogAttrs(context.Background(), slog.LevelDebug, "skipping api call: "+sr.logText()+" — not dialing", attrs...)
}

// createRequestOption renders one api-call RequestOptions from the stage `in`
// and the per-call data `ds`. The second return is the VALIDITY verdict: false
// means the call must NOT be appended or dialled — a template failed (#293
// unrendered ${...}, #302 a jq error in the path, payload or header), the
// path template refused a value (#1123, #1185) or rendered no path (#1123), or,
// on an apiserver stage (apiserver=true), the rendered path is a malformed
// single-object apiserver path (#288: an empty segment an author wrote, or a
// name/namespace that is DNS-1123-invalid — e.g. a trailing '-').
// valid=true for well-formed paths AND for out-of-scope paths (external URLs,
// LIST paths).
func createRequestOption(in *templates.API, ds any, apiserver bool) (out httpcall.RequestOptions, valid bool, sr skipReason) {
	return createRequestOptionWith(in, pathtemplate.Compile(in.Path), ds, apiserver)
}

// createRequestOptionWith is createRequestOption with the stage path already
// compiled (pt = pathtemplate.Compile(in.Path)), so an iterator stage compiles
// it once rather than once per element.
func createRequestOptionWith(in *templates.API, pt *pathtemplate.Template, ds any, apiserver bool) (out httpcall.RequestOptions, valid bool, sr skipReason) {
	out.ContinueOnError = ptr.Deref(in.ContinueOnError, false)
	out.ErrorKey = ptr.Deref(in.ErrorKey, "error")

	// #1123 — the path is a TEMPLATE: the author's literals as written, every
	// value spliced into it escaped as one segment (or one query value), and a
	// value that cannot be one refused (pathtemplate). Payload and headers are
	// not URIs and keep the plain render below.
	// Not cancellable, as on context.TODO() before; Background is the context
	// the gojq fork does not poll per opcode (execute.go:24) — run 23.
	path, pathErr := pt.Render(context.Background(), ds)
	out.Path = path
	out.Verb = ptr.To(ptr.Deref(in.Verb, http.MethodGet))

	// #302 — payload/header render through evalJQE too, so a jq eval error is
	// SURFACED (not swallowed into the value by evalJQ). A swallowed error would
	// be dialed as a garbage request BODY, or a garbage HEADER value (e.g.
	// Authorization); on error we SKIP the dial below, mirroring the path limb.
	// out.Payload / out.Headers hold the evalJQE result ("" on error) — never the
	// error text — and are not dialed at all on the skip path.
	var payloadErr, headerErr error
	var headerFilter string // the header whose error is headerErr
	if in.Payload != nil {
		var pv string
		pv, payloadErr = evalJQE(*in.Payload, ds)
		out.Payload = ptr.To(pv)
	}

	if in.Headers != nil {
		out.Headers = make([]string, 0, len(in.Headers))
		for _, h := range in.Headers {
			hv, herr := evalJQE(h, ds)
			if herr != nil && headerErr == nil {
				headerErr, headerFilter = herr, h // first erroring header wins the skip reason
			}
			out.Headers = append(out.Headers, hv)
		}
	}

	if pathtemplate.IsEmptySegment(pathErr) {
		// #1185 — an expression left a path segment empty: dialled, the path
		// would name something wider than the template meant (`DELETE /v2/tickets/`
		// from `"/v2/tickets/" + .id`). Refused on every verb, whatever the stage
		// dials. It is the #288 collapse, read from the template's pieces, so it
		// is that class: inspect enumerates it from the skeleton (#504).
		out.Path = pathErr.Error()
		rendered, _ := pathtemplate.RenderedOfEmptySegment(pathErr)
		return out, false, skipReason{class: reasonEmptyInterp, detail: pathErr.Error(), collapsed: true, namespace: cache.RenderedNamespace(rendered.Value())}
	}
	if pathErr != nil && pathtemplate.IsRefused(pathErr) {
		// #1123 — a value tried to be more than one segment, or a '.'/'..'
		// segment. Never dialed. The refusal names the rule, never the value.
		out.Path = pathErr.Error()
		return out, false, skipReason{class: reasonPathValueRefused, detail: pathErr.Error()}
	}
	if pathErr != nil {
		// #293 sub-case 2: the path jq expression ERRORED. evalJQE surfaces the
		// error (evalJQ would have masqueraded it as the path string and dialed it
		// as a garbage apiserver path → 404). Mark invalid so the caller SKIPS the
		// dial; the error text is surfaced in out.Path for the skip DEBUG only,
		// never dialed.
		out.Path = ""
		return out, false, jqSkip(reasonJQPathError, "path jq expression", in.Path, pathErr)
	}
	// #1123 — a template that rendered no path names nothing to call: it produced
	// no output (`${ empty }`); an expression that rendered empty is refused above
	// (#1185). Dialled, it would read the endpoint's root with the stage's
	// credential. It is the #288 collapse at its limit, whatever the stage dials. A
	// stage with no template (in.Path == "") has no value to lose and keeps its
	// meaning.
	if path == "" && in.Path != "" {
		return out, false, skipReason{class: reasonEmptyInterp, detail: "the path template rendered no path (#1123)", collapsed: true}
	}
	// #302 — a payload or header jq error must NEVER be dialed (a garbage request
	// body, or a garbage Authorization/header value). Skip the dial, mirroring the
	// path limb; the error text rides skipReason.detail (the DEBUG), never the
	// wire. Precedence: path first (it decides dialability), then payload, then
	// header.
	if payloadErr != nil {
		return out, false, jqSkip(reasonJQPayloadError, "payload jq expression", *in.Payload, payloadErr)
	}
	if headerErr != nil {
		return out, false, jqSkip(reasonJQHeaderError, "header jq expression", headerFilter, headerErr)
	}
	if !apiserver {
		// #1112 D2 — a named endpoint: the collapse refusal applies (a missing
		// segment is malformed for any REST endpoint, and on a spoke apiserver
		// reached through a named ref an empty namespace would widen the read),
		// but not the Kubernetes name-validity check (another API's ids are not
		// DNS-1123 names).
		valid, sr = collapsedPath(out.Path, ptr.Deref(out.Verb, http.MethodGet))
		return
	}
	valid, sr = validInterpolatedPath(out.Path, ptr.Deref(out.Verb, http.MethodGet))
	if !valid && sr.class == reasonEmptyInterp {
		sr.namespace = cache.RenderedNamespace(out.Path)
	}
	if !valid && sr.refusesAValue() {
		// #1185 item C — the path was refused for what a value put in it, so the
		// rendered path is that value, escaped or not: `%3F` hides it from a
		// search for the value, not from a reader. It carries the rule instead,
		// like a refusal from the template above.
		out.Path = sr.detail
	}
	return
}

// refusesAValue reports whether the verdict is about what a value holds, as
// opposed to a segment that is missing or a template left unrendered: a
// percent-escape, a path the apiserver would read differently, a name or
// namespace that is not DNS-1123-valid. Only this cluster's guard says these.
func (sr skipReason) refusesAValue() bool {
	switch sr.class {
	case reasonPathValueRefused, reasonPathNotAsServed:
		return true
	case reasonEmptyInterp:
		return !sr.collapsed
	}
	return false
}

// unrenderedTemplate reports whether a rendered path still carries a "${"
// template (#293 sub-case 1: jqutil.MaybeQuery leaves it literal on unbalanced
// braces). Never a dialable path, whatever the endpoint: a genuine URL never
// carries "${".
func unrenderedTemplate(path string) bool { return strings.Contains(path, "${") }

// unrenderedTemplateSkip is the verdict on an unrendered template.
var unrenderedTemplateSkip = skipReason{class: reasonUnrenderedTemplate, detail: "unrendered ${...} template (#293)"}

// collapsedPath reports whether a rendered api-call path still has every
// segment its template meant to fill: the refusal that applies to EVERY dial,
// this cluster's apiserver and a named endpoint alike (#288, split by #1112 D2).
// A missing segment is malformed for any REST endpoint, and the shapes refused
// here are the ones whose dial would silently mean something wider. A segment an
// EXPRESSION left empty does not get here: the template refuses it first, wherever
// the segment is and on every verb (#1185). What gets here is text with no
// expression behind it: an author's literal, or a path with no template.
//   - an UNRENDERED "${" template (#293 sub-case 1; a genuine URL never carries
//     "${");
//   - a COLLAPSED empty namespace segment (`/api/v1/namespaces//configmaps/...`),
//     keyed on the literal "/namespaces//" (the DOUBLE slash), NOT merely ns==""
//     (which is ALSO true for a legit cluster-scoped namespace-by-name GET like
//     /api/v1/namespaces/kube-system) and NOT the general "//": this check also
//     judges a named endpoint's path, which is another API's and may hold a
//     "//" it needs. On a spoke apiserver reached through a named ref
//     (cluster-compositions' `<name>-endpoint`) it would otherwise read every
//     namespace. On THIS cluster's apiserver every empty segment is refused
//     anyway, by servedAsWritten (#1137): validInterpolatedPath runs both. That
//     includes a proxy subresource carrying a URL
//     (`.../services/svc/proxy/http://h/x`), which is refused there;
//   - a trailing "/" on a mutating verb: an apiserver-shaped path whose last
//     segment is empty (`DELETE .../rolebindings/`): dialled, it is a COLLECTION
//     delete (blast radius). The check reads the RAW rendered path
//     (query-stripped) BEFORE ParseAPIServerPathToDep's internal TrimRight erases
//     the slash.
//
// Two residuals, both fail SAFE (reject rather than over-dial):
//   - a collection write deliberately written WITH a trailing slash
//     (`.../configmaps/`, no interpolation) is false-rejected; RAs write the
//     collection path without the trailing slash, so this is rare;
//   - a mid-path "//" in an author's text (`.../resource//subresource`) is NOT
//     caught HERE: the targeted "/namespaces//" key avoids the general "//" for a
//     named endpoint's sake (above). On this cluster's apiserver, servedAsWritten
//     (#1137) refuses it as an empty segment.
func collapsedPath(path, verb string) (bool, skipReason) {
	if unrenderedTemplate(path) {
		return false, unrenderedTemplateSkip
	}
	p := rawPath(path)
	if strings.Contains(p, "/namespaces//") {
		return false, skipReason{class: reasonEmptyInterp, detail: "collapsed empty namespace segment (#288)", collapsed: true}
	}
	switch verb {
	case http.MethodPut, http.MethodPatch, http.MethodDelete:
		if _, _, name, ok := cache.ParseAPIServerPathToDep(path); ok && name == "" && strings.HasSuffix(p, "/") {
			return false, skipReason{class: reasonEmptyInterp, detail: "collapsed empty name on a mutating verb (empty last segment, trailing slash) (#288)", collapsed: true}
		}
	}
	return true, skipReason{}
}

// rawPath is path without its query and fragment (#1073 F1: splitPathQuery,
// the parser's own split), but NOT trailing-slash-trimmed, which would erase
// the collapse discriminators.
func rawPath(path string) string {
	p, _, _ := splitPathQuery(path)
	return p
}

// validInterpolatedPath reports whether a rendered api-call path is safe to dial
// on THIS cluster's apiserver (#288): collapsedPath, plus the checks that hold
// only for a Kubernetes object path, so only for an own-cluster dial (#1112 D2:
// on a named endpoint they refused another API's ids, `/api/v2/tickets/Ab_12`):
//   - a path the apiserver would read as a different path (#1137,
//     servedAsWritten): every reader of a planned call reads its path as
//     written, so the plan holds only a path the apiserver serves as written;
//   - a name/namespace segment that is present but DNS-1123-invalid (e.g. a
//     trailing '-'), via IsDNS1123Subdomain / IsDNS1123Label (VALIDATE, not
//     sanitize — sanitizing would dial a wrong-but-valid name and defeat #288);
//   - PUT/PATCH with name=="" even without a trailing slash: the apiserver has
//     no nameless update (it 405s a collection PUT/PATCH), so an empty name is
//     always a collapse.
//
// The audit trail relies on this too (#1304): audit.NothingStored leaves a create
// out of the trail on the strength of the apiserver's answer, so the path must
// name what the apiserver acts on. Sent as written, ".../services/s%2Fproxy"
// would be answered by the service itself, which could forge that answer.
// TestStageAudit1304_APathReadDifferentlyIsNeverSent pins it.
//
// Untouched: non-apiserver paths (parseOK=false), nameless LIST (GET,
// name=="") and nameless create (POST, name==""), and every well-formed
// single-object path.
func validInterpolatedPath(path, verb string) (bool, skipReason) {
	if ok, sr := collapsedPath(path, verb); !ok {
		return false, sr
	}
	_, ns, name, ok := cache.ParseAPIServerPathToDep(path)
	// #1123 — no percent-escape in an apiserver path. The apiserver decodes the
	// path before it reads namespace, resource and name; snowplow's parsers
	// (this guard, the cache key, the dependency edge, the in-process RBAC
	// decision) read it as sent (#1118). No valid apiserver path needs an
	// escape — no group, version, resource, namespace or name may contain '%' —
	// so a path that carries one is refused, and the path snowplow checks is
	// the path the apiserver serves. An escaped value lands here: a value with
	// '?' or '#' escapes into the segment it was spliced into.
	//
	// Before servedAsWritten, which refuses these paths too (#1137): this is the
	// finer verdict, the one that says a value is the likely cause. In the other
	// order it could never fire.
	if ok && strings.Contains(rawPath(path), "%") {
		return false, skipReason{class: reasonPathValueRefused, detail: "percent-escape in an apiserver path (#1123)"}
	}
	if !servedAsWritten(path) {
		return false, skipReason{class: reasonPathNotAsServed, detail: "the apiserver would read this path as a different path (#1137)"}
	}
	if !ok {
		// Not a single-object/list apiserver path we guard (external URL,
		// unresolved template, or a shape ParseAPIServerPathToDep rejects).
		return true, skipReason{}
	}
	if ns != "" && len(validation.IsDNS1123Label(ns)) > 0 {
		return false, skipReason{class: reasonEmptyInterp, detail: "DNS-1123-invalid namespace segment (#288)"}
	}
	if name != "" && len(validation.IsDNS1123Subdomain(name)) > 0 {
		return false, skipReason{class: reasonEmptyInterp, detail: "DNS-1123-invalid name segment (#288)"}
	}
	if name == "" && (verb == http.MethodPut || verb == http.MethodPatch) {
		return false, skipReason{class: reasonEmptyInterp, detail: "collapsed empty name on a mutating verb (#288)"}
	}
	return true, skipReason{}
}

// servedAsWritten reports whether this cluster's apiserver reads path exactly
// as it is written (#1137), on every branch that can dial it.
//
// Every reader of a planned call reads its path as written:
// ParseAPIServerPathToDep for the userAccessFilter's own resource (#1124), the
// cache key and the dependency edge, the informer and content-cell dispatch,
// the sensitive-resource mark (#398), and this guard's own namespace and name
// checks. The request the apiserver serves is built two ways, each of which
// normalises the path, and the apiserver then reads one more thing out of it:
//   - the HTTP dials (credhttp.Do, the resolver's fetch) send
//     credhttp.RequestURL(server, path), which puts a "/" before a path written
//     without one, and the apiserver percent-decodes the request path before it
//     reads namespace, resource and name (k8s.io/apiserver: the handler
//     director and RequestInfoFactory both read req.URL.Path);
//   - the internal-rest-config branch (the refresher's dial) asks client-go for
//     the parsed coordinates, and client-go joins them with path.Join, which
//     drops an empty or "." segment and resolves "..";
//   - the apiserver reads a verb from the first segment after the version and
//     strips it (k8s.io/apiserver RequestInfoFactory, specialVerbs).
//
// Where the written path and the served one differ, every reader decides about
// a request that is not the one served: `apis/g/v/p2s` parses as nothing and
// is served as p2s; `/apis/g/v/namespaces%2Fns-a%2Fp2s` parses as one resource
// named with escapes and is served as p2s in ns-a; `/apis/g/v/namespaces/ns-a/
// ./p2s` parses as resource "." and the refresher LISTs p2s in ns-a;
// `//api/v1/namespaces/ns-a/secrets` parses as nothing, so #398 does not mark
// it, while the apiserver authorizes it as secrets; `/apis/g/v/watch/namespaces/
// ns-a/p2s` parses as resource "watch" and is served as a watch of p2s in ns-a.
//
// So the plan holds only a path that none of them changes:
//   - decoding: the path the server decodes from the URL the dial builds
//     equals the written path, before its query and fragment (which the
//     apiserver does not read as coordinates; splitPathQuery is the parsers'
//     own split). The query is not judged: a selector value may be escaped.
//   - cleaning: no segment is empty, "." or "..". Trailing "/"s are not
//     segments: every reader, path cleaning and the apiserver read the path
//     without them (a mutating verb's trailing "/" is collapsedPath's refusal);
//   - the verb: the first segment after the version is not one the apiserver
//     strips (verbInPath).
//
// One rule, not a list of shapes: no own-cluster path needs a missing leading
// "/", a percent-escape, an empty segment, a dot segment or a verb in the path
// (no group, version, resource, namespace or name is empty, "." or "..", or
// contains '%' or '/'; a watch is asked for in the query, `?watch=true`).
func servedAsWritten(path string) bool {
	p, _, _ := splitPathQuery(path)
	// The base carries no path of its own, so u.Path is the request path the
	// server receives, decoded exactly as net/http decodes it for the apiserver.
	u, err := url.Parse(credhttp.RequestURL("http://apiserver.invalid", path))
	if err != nil || u.Path != p {
		return false
	}
	return cleanAsWritten(p) && !verbInPath(p)
}

// cleanAsWritten reports whether path cleaning leaves p's segments as they
// are: every segment between the leading "/" and any trailing "/"s is
// non-empty and neither "." nor "..". The server root ("", sent as the server
// URL itself, or "/") has no segment to clean.
func cleanAsWritten(p string) bool {
	p = strings.TrimRight(p, "/")
	if p == "" {
		return true
	}
	for _, seg := range strings.Split(strings.TrimPrefix(p, "/"), "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// apiserverPathVerbs is RequestInfoFactory's specialVerbs (k8s.io/apiserver
// pkg/endpoints/request/requestinfo.go): the words it strips from the first
// segment after the version and reads as the verb. `watch/` is routed (the
// deprecated verb-via-path form); `proxy/` has no route left, and is here
// because the reading is the same.
var apiserverPathVerbs = map[string]bool{"watch": true, "proxy": true}

// verbInPath reports whether the apiserver reads a verb out of p: the first
// segment after the version of /api/<version>/ or /apis/<group>/<version>/. Only
// there: a subresource (`nodes/n/proxy/metrics`), a namespace or a name may be
// spelled like a verb, and the apiserver reads those as written.
func verbInPath(p string) bool {
	segs := strings.Split(strings.Trim(p, "/"), "/")
	first := 0 // the index of the segment after the version
	switch segs[0] {
	case "api":
		first = 2
	case "apis":
		first = 3
	}
	return first > 0 && len(segs) > first && apiserverPathVerbs[segs[first]]
}

// evalJQE evaluates a jq template and SURFACES the Eval error instead of
// swallowing it into the output string, so a failed jq expression is never
// dialed (#293 sub-case 2, #302). The api-call payload and headers render
// through it; the PATH renders through pathtemplate.Render (#1123), which
// surfaces errors the same way. A non-template string (MaybeQuery !ok) returns unchanged with a
// nil error.
func evalJQE(q string, ds any) (string, error) {
	q, ok := jqutil.MaybeQuery(q)
	if !ok {
		return q, nil
	}

	// Not cancellable, as on context.TODO() before; Background is the context
	// the gojq fork does not poll per opcode (execute.go:24) — run 23.
	out, err := jqsupport.Eval(context.Background(),
		jqsupport.EvalOptions{
			Query:        q,
			Unquote:      true,
			Data:         ds,
			ModuleLoader: jqsupport.ModuleLoader(),
		})
	if err != nil {
		// #638 — a runtime error carries a preview of the evaluated value (the
		// upstream response); the skip reasons and stage errors built from it
		// are logged. Sanitize: query-derived errors pass, runtime errors keep
		// only their class.
		return "", jqsupport.SanitizeError(err)
	}
	return out, nil
}

// evalJQ is the pre-#293 jq render that SWALLOWS an Eval error into the returned
// string (err.Error()). As of #302 (payload/header → evalJQE) and #341
// (cluster_list GVR-probe + endpointRef.name → evalJQE) it has ZERO PRODUCTION
// callers — every prod render now uses evalJQE and SURFACES the error. It is
// retained TEST-ONLY as three fixtures: the #293 swallow-contract oracle
// (TestFalsifier293_EvalJQErrorContract), the #341 byte-parity oracle
// (TestFalsifier341_EndpointRefName_JQError_Surfaced), and the empty-interp
// render helper (setup_empty_interp_guard_test). DO NOT add a production caller:
// routing a new render through this reintroduces the exact swallow #302/#341
// removed — use evalJQE and surface the error.
func evalJQ(q string, ds any) string {
	out, err := evalJQE(q, ds)
	if err != nil {
		return err.Error()
	}
	return out
}
