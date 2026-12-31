package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	xcontext "github.com/krateo-platformops/plumbing/context"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"github.com/krateo-platformops/snowplow/internal/tracing"
	yamlv2 "go.yaml.in/yaml/v2"
	"sigs.k8s.io/yaml"
)

// maxUnstructuredResponseTextBytes mirrors plumbing v0.9.3
// http/request/request.go:19 — the 2048-byte cap on the non-2xx body
// snippet folded into the error envelope. Kept verbatim so the
// truncation (falsifier (j)) is byte-identical.
const maxUnstructuredResponseTextBytes = 2048

// httpFetchAllowingNonJSON is the snowplow-owned external-GET fetch for
// the EXTERNAL api-step branch (resolve.go:822). It is a FAITHFUL
// transcription of plumbing v0.9.3 http/request/request.go:35-130
// (`request.Do`) MINUS the 406 JSON content-type gate at :118-120, with
// two deliberate deltas:
//
//  1. It does NOT invoke opts.ResponseHandler. Instead it reads the 2xx
//     body, detects JSON-vs-YAML, converts YAML→JSON (a no-op for JSON,
//     since sigs.k8s.io/yaml.YAMLToJSON round-trips valid JSON
//     losslessly), and RETURNS the JSON bytes. The caller feeds those
//     bytes into the EXISTING unchanged handler chain (feedBytes →
//     jsonHandlerBytes → jsonHandlerCore), so the JSON-passthrough,
//     internal-rest-config, and in-process-nested-call paths are
//     untouched by construction (AC3/AC4).
//
//  2. The non-2xx body is shaped into a *response.Status envelope
//     BYTE-IDENTICALLY to request.go:102-116 (LimitReader(2048) →
//     json.Unmarshal into Status, else raw-string response.New) and
//     returned so the caller's existing StatusFailure path
//     (resolve.go:823-856 → recordItemError) honours
//     ContinueOnError/ErrorKey identically (AC5).
//
// The TLS/CA/client-cert/proxy/timeout/auth apparatus
// (HTTPClientForEndpoint, the bearer/basic/AWS roundtrippers,
// ComputeAwsHeaders) is REUSED verbatim from
// plumbing — the only hand-written part is the request assembly and the
// 2xx body conversion (AC7; falsifier (k) asserts the auth header on the
// wire).
//
// Return contract:
//   - On transport / request-build failure: (StatusFailure envelope,
//     nil, "", goErr) — the goErr mirrors request.go's
//     response.New(500, err) cases; the caller treats a non-nil err as a
//     hard fault exactly as before.
//   - On a non-2xx response: (StatusFailure envelope, nil, contentType,
//     nil) — surfaced through recordItemError like an httpcall.Do
//     failure; no go error so the resolve is not truncated.
//   - On a 2xx response that does NOT convert (malformed YAML / HTML
//     garbage): (StatusFailure envelope, nil, contentType, nil) — same
//     recordItemError path, no panic, no creds leak (the envelope
//     message is the conversion error, never the endpoint auth) (AC6;
//     falsifiers (e),(g)).
//   - On a 2xx response that converts: (Success envelope, jsonBytes,
//     contentType, nil).
//
// #523 — THE ERROR-TEXT LEAK, AND THE RULE THIS FUNCTION NOW FOLLOWS.
// The URL below is built straight off opts.Endpoint.ServerURL, which carries a
// tenant's credentials in its userinfo and its query. url.Parse,
// http.NewRequestWithContext and Client.Do all report failure as a
// *net/url.Error that renders that URI inside its TEXT — so #503's fix (route
// every ServerURL FIELD read through redact.URL) does not reach it, and the
// envelope Message built from it is logged at Error (resolve.go:1333), handed to
// recordItemError as the ErrorKey VALUE, and wrapped into the item error. Three
// consumers, one credential; redacting at the log site alone would have left the
// other two.
//
// So the redaction happens HERE, where the error is still a *url.Error and the
// fix can be structural rather than a pattern over prose. THE RULE: every error
// this function did NOT compose itself from the upstream RESPONSE BODY goes
// through redact.ErrorURL before it reaches the envelope or the caller. The two
// that are left bare are the two body-derived ones — the non-2xx body snippet
// and toJSONBytes' conversion failure — whose text is composed from the body and
// the content-type and never from the URI. redact.ErrorURL returns an err with
// no *url.Error in its chain unchanged, so following the rule costs nothing on
// the paths where there is nothing to redact.
//
// An unusable proxy-url is refused by credhttp.EndpointProxy with a fixed text,
// before plumbing reads it.
func httpFetchAllowingNonJSON(ctx context.Context, opts httpcall.RequestOptions) (*response.Status, []byte, string, error) {
	return httpFetchConverting(ctx, opts, toJSONBytes, nil)
}

// httpFetchConverting is httpFetchAllowingNonJSON with the 2xx body conversion
// as a parameter: toJSONBytes, or the content-addressed memo of it
// (external_fetch_cache.go), which returns exactly what toJSONBytes returns for
// the same bytes. The request, the response handling and every error path are
// the same for both.
//
// share, when set, wraps the finished transport chain (#1320,
// external_fetch_flight.go): it is the outermost layer on the client, directly
// under credhttp.Send, so the send policy above it is this caller's own and
// everything below it — the credential, the Impersonate-* headers, the host
// pin, the tracing headers — is on the one request that reaches the wire.
func httpFetchConverting(ctx context.Context, opts httpcall.RequestOptions, convert func(string, []byte) ([]byte, error), share func(http.RoundTripper, *http.Request) http.RoundTripper) (*response.Status, []byte, string, error) {
	// --- request assembly (transcribed from request.go:36-95) ---
	// #1137 — the URL is built by the one builder the plan's check reads
	// (credhttp.RequestURL), so the path checked is the path sent.
	// EndpointURL first refuses an unusable server-url, with a fixed text.
	u, err := credhttp.EndpointURL(opts.Endpoint.ServerURL, opts.Path)
	if err != nil {
		// #523: a path that does not parse is a url.Error, which renders the
		// whole URL — the ServerURL included — VERBATIM.
		// A fresh name rather than a reassignment of err: the #503 structural
		// guard's taint is flow-INSENSITIVE, so an object tainted once stays
		// tainted and `err = redact.ErrorURL(err)` would read as dirty forever.
		redErr := redact.ErrorURL(err)
		return response.New(http.StatusInternalServerError, redErr), nil, "", redErr
	}

	verb := ptr.Deref(opts.Verb, http.MethodGet)

	// snowplow#232: on the AWS-auth branch, opts.RequestInfo is handed to
	// plumbing's SigV4 signer BOTH via ComputeAwsHeaders below AND via the
	// client builder (httpClientForEndpoint → HTTPClientForEndpoint →
	// ComputeAwsSignature), which dereference RequestInfo.Verb UNGUARDED
	// (http/request/util.go:134 — `method := *ex.Verb`; only the struct
	// pointer is nil-checked, not the field). The line above already defaults
	// a nil Verb to GET for the request itself, but that default never
	// reaches RequestInfo, so an AWS endpoint dialed with a nil Verb panics
	// instead of signing a GET. Carry the same GET-default onto RequestInfo
	// so the signer sees the verb the request actually uses. This is the
	// established convention (setup.go:105, apistage.go:788) — the owned
	// builder cannot widen the unexported plumbing signer, so the guard lives
	// here at the delegation boundary.
	if opts.Verb == nil {
		opts.Verb = ptr.To(verb)
	}

	var body io.Reader
	if s := ptr.Deref(opts.Payload, ""); len(s) > 0 {
		body = strings.NewReader(s)
	}

	call, err := http.NewRequestWithContext(ctx, verb, u.String(), body)
	if err != nil {
		// #523: NewRequestWithContext returns url.Parse's *url.Error unwrapped
		// (net/http request.go), so the URI rides out in its text here too.
		redErr := redact.ErrorURL(err)
		return response.New(http.StatusInternalServerError, redErr), nil, "", redErr
	}

	// Additional headers for AWS Signature 4 algorithm — transcribed
	// verbatim from request.go:57-72 so AWS-signed external GETs keep
	// working through the owned fetch (AC7).
	if opts.Endpoint.HasAwsAuth() {
		headers, _, _, _, _, _ := httpcall.ComputeAwsHeaders(opts.Endpoint, &opts.RequestInfo)
		opts.Headers = append(opts.Headers, headers...)
		opts.Headers = append(opts.Headers, xcontext.LabelKrateoTraceId+":"+xcontext.TraceId(ctx, true))
		// D19a: the audit session correlation id is NO LONGER forwarded as a
		// bespoke X-Krateo-Correlation-Id header. It rides W3C baggage
		// (session.id) and is serialized into the outbound `baggage` header
		// by the global propagation.Baggage propagator on the otelhttp
		// transport, so a downstream adapter links its own AuditEvents to the
		// originating action via trace-context, not an ad-hoc header.
		// Set all headers to lower case for AWS signature
		for i := range opts.Headers {
			hParts := strings.Split(opts.Headers[i], ":")
			opts.Headers[i] = strings.ToLower(strings.Trim(hParts[0], " ")) + ":" + strings.Trim(hParts[1], " ")
		}
		sort.Strings(opts.Headers)
	} else {
		call.Header.Set(xcontext.LabelKrateoTraceId, xcontext.TraceId(ctx, true))
		// D19a: audit session id rides W3C baggage (session.id) and is
		// injected as the `baggage` header by the propagator on the otelhttp
		// transport — no bespoke X-Krateo-Correlation-Id header here.
	}

	// #615 / #725 — on a dial of snowplow's own ServiceAccount endpoint, only
	// snowplow decides who that credential acts as and what it is: a stage's
	// Impersonate-* and Authorization headers are dropped
	// (branche_impersonation.go). Other dials keep their headers.
	saDial := cache.ServiceAccountDialFromContext(ctx)
	if len(opts.Headers) > 0 {
		for _, el := range opts.Headers {
			idx := strings.Index(el, ":")
			if idx <= 0 {
				continue
			}
			key := el[:idx]
			if saDial && isSADialControlledHeader(key) {
				continue
			}
			val := strings.TrimSpace(el[idx+1:])
			call.Header.Set(key, val)
		}
	}

	// Builds the HTTP client (TLS/CA/client-certs/proxy/timeouts +
	// bearer/basic/AWS auth roundtrippers) from the Endpoint.
	//
	// snowplow#229 / audit A1: this was `httpcall.HTTPClientForEndpoint`
	// verbatim, which DROPS the CA bundle of a TOKEN-AUTH endpoint
	// (plumbing transport.go:37 returns before the CA install when
	// !HasCertAuth()). That is snowplow's own SA endpoint, which at #229
	// was the default for every api-step with no `endpointRef`, so every
	// non-GET such step failed TLS with x509-unknown-authority while GETs
	// escaped by being intercepted upstream. Since #268/#292 a customer
	// api-step with no `endpointRef` dials the caller's own clientconfig;
	// the SA endpoint is dialled by a userAccessFilter stage (GET/HEAD
	// only: #1281 refuses any other verb) and, through the ctx-carried
	// internal endpoint, by background resolves (the seed, the refresher,
	// prewarm). httpClientForEndpoint covers exactly
	// that shape and DELEGATES to plumbing verbatim for every other one,
	// so the live cert-auth population is byte-identical. See
	// endpoints_tls.go for the full trace.
	cli, err := httpClientForEndpoint(ctx, opts.Endpoint, &opts.RequestInfo)
	if err != nil {
		// #523: the client builder composes its errors inside plumbing, so what
		// arrives here is not ours to predict. ErrorURL cleans the chain when it
		// does hold a *url.Error and returns it untouched when it does not.
		werr := redact.ErrorURL(fmt.Errorf("unable to create HTTP Client for endpoint: %w", err))
		return response.New(http.StatusInternalServerError, werr), nil, "", werr
	}

	// OTel outbound instrumentation (ADDITIVE + default-OFF). When tracing
	// is enabled (OTEL_TRACING_ENABLED, defaulting to OTEL_ENABLED), wrap
	// the client transport so this
	// external GET to authn / api-steps emits a client span and injects a
	// W3C `traceparent` (the request already carries ctx via
	// NewRequestWithContext above, so the active server span is the
	// parent). When tracing is disabled WrapTransport returns the transport
	// unchanged, so this branch is a no-op and the outbound path stays
	// byte-identical. The existing shortid X-Krateo-TraceId header set
	// above is UNTOUCHED — both correlation ids ride the same request.
	if outsideReadFrom(ctx) != nil {
		cli.Transport = withoutWhoAsks{cli.Transport} // external_response_kept.go
	}
	// The span of a call to a named endpoint shows its origin only.
	if targetsOwnCluster(ctx) {
		cli.Transport = tracing.WrapTransport(cli.Transport)
	} else {
		cli.Transport = tracing.WrapEndpointTransport(cli.Transport)
	}
	// #1054 — every attempt the retry client below makes (a 429's 2 s sleep, a
	// 5xx backoff) is recorded on the request's dial.
	cli.Transport = slowcall.Transport(cli.Transport)
	// #615 — a non-UAF SA-endpoint dial under the impersonated-dial marker reads
	// as the cohort (branche_impersonation.go). No-op for every other dial.
	cli.Transport = impersonateEndpointTransport(ctx, cli.Transport)
	// #721 gate F1 — on an SA-endpoint dial every request, each redirect hop
	// included, must go to the first request's host: the pin is the OUTERMOST
	// layer, so a hop elsewhere is refused before the SA bearer or any
	// Impersonate-* header is added.
	if saDial {
		cli.Transport = pinSADialHost(u, cli.Transport)
	}
	noRedirects := refuseRedirects(ctx, cli)
	if share != nil {
		cli.Transport = share(cli.Transport, call)
	}

	// #1088 — the endpoint send policy: a write (any method but GET, HEAD,
	// OPTIONS, TRACE) is sent once and never re-sent once its bytes may have
	// reached the server; a safe request keeps plumbing's RetryClient, with every
	// retry counted and logged with its cause (credhttp/send.go).
	respo, err := credhttp.Send(credhttp.SendSiteStage, cli, call)
	if err != nil {
		// #523: net/http already wraps a transport failure in a *url.Error whose
		// URL went through its own stripPassword — which replaces the PASSWORD
		// and keeps the userinfo USERNAME and the entire query, so a ServerURL of
		// the "https://svc@host/base?token=…" shape still renders its token in
		// clear. redact.ErrorURL removes both, and the path.
		redErr := redact.ErrorURL(err)
		// #1115 — the request's page budget ended the exchange: 504 Timeout,
		// with the ExhaustedError's identity-free text (no URL in it).
		if st, ok := credhttp.BudgetStatus(err); ok {
			return st, nil, "", redErr
		}
		// #1131 — the destination policy refused the address: 502
		// DestinationRefused, with the refusal's own text (no URL in it).
		if st, ok := credhttp.DestinationStatus(err); ok {
			return st, nil, "", redErr
		}
		return response.New(http.StatusInternalServerError, redErr), nil, "", redErr
	}
	defer respo.Body.Close()

	ct := respo.Header.Get("Content-Type")
	// AUDIT-4 — what the authority answered, for the audit record only
	// (stage_audit.go): Send recorded the status line, or why there is none, on
	// the dial's Answer (credhttp/answer.go); a 2xx body not used is noted
	// below. The returned envelope is unchanged.
	answer := credhttp.AnswerFrom(ctx)

	// --- non-2xx shaping (transcribed BYTE-IDENTICALLY from
	// request.go:98-116) --- (AC5; falsifier (j)).
	statusOK := respo.StatusCode >= 200 && respo.StatusCode < 300
	if !statusOK {
		if noRedirects && respo.StatusCode >= 300 && respo.StatusCode < 400 {
			return failureStatus(respo.StatusCode, errors.New(redirectAnswer(respo.StatusCode))), nil, ct, nil // the body names an address
		}
		dat, rerr := io.ReadAll(io.LimitReader(respo.Body, maxUnstructuredResponseTextBytes))
		if rerr != nil {
			// #523: a body-read failure is a TRANSPORT error, not the body's own
			// text — http2 and the proxy path can surface it as a *url.Error.
			redErr := redact.ErrorURL(rerr)
			if st, ok := credhttp.BudgetStatus(rerr); ok {
				return st, nil, ct, redErr // the budget ended the read of the body
			}
			return response.New(http.StatusInternalServerError, redErr), nil, ct, redErr
		}

		return nonOKStatus(respo.StatusCode, dat), nil, ct, nil
	}

	// --- 2xx body: detect + convert (the new, snowplow-owned step;
	// request.go:118-120 406 gate DELETED) ---
	dat, rerr := io.ReadAll(boundedAnswer(respo.Body, answerBoundFrom(ctx)))
	if rerr != nil {
		if st, ok, err := refusedAnswer(rerr, ptr.Deref(opts.Verb, http.MethodGet)); ok {
			answer.Note(audit.NoteBodyUnread)
			return st, nil, ct, err // too large (answer_size.go)
		}
		// #523: same transport class as the non-2xx read above.
		answer.Note(audit.NoteBodyUnread)
		redErr := redact.ErrorURL(rerr)
		if st, ok := credhttp.BudgetStatus(rerr); ok {
			return st, nil, ct, redErr // the budget ended the read of the body
		}
		return response.New(http.StatusInternalServerError, redErr), nil, ct, redErr
	}

	// #709 — an empty 2xx body is "no content" (a 204, an accepted write):
	// the stage's value is JSON null, not a decode failure.
	if len(bytes.TrimSpace(dat)) == 0 {
		return response.New(http.StatusOK, nil), []byte("null"), ct, nil
	}

	jsonBytes, cerr := convert(ct, dat)
	if cerr != nil {
		if st, ok, err := refusedAnswer(cerr, ptr.Deref(opts.Verb, http.MethodGet)); ok {
			answer.Note(audit.NoteBodyUnread)
			return st, nil, ct, err // too large to convert, or with an alias (answer_size.go)
		}
		// Conversion failed (malformed YAML / HTML garbage). Surface as a
		// StatusFailure envelope so the caller's recordItemError honours
		// ContinueOnError/ErrorKey — NO go error (do not truncate the
		// resolve), NO panic. The envelope message is the conversion
		// error only; the endpoint auth never appears in it (AC6;
		// falsifiers (e),(g)).
		answer.Note(audit.NoteBodyUnconvertible)
		return response.New(http.StatusUnprocessableEntity, cerr), nil, ct, nil
	}

	return response.New(http.StatusOK, nil), jsonBytes, ct, nil
}

// nonOKStatus shapes a non-2xx response into the Failure envelope the
// caller records under the stage's errorKey.
//
// A body that decodes as a Status keeps its message — the apiserver's 404 names
// the missing object. Its code is always the HTTP status line's, and its reason
// survives only if it agrees with that code (#714, upstream_status.go). #709:
// two shapes used to lose the
// upstream answer, and both now keep the HTTP status code:
//   - an EMPTY body: the decode failed and the envelope message was "", so a
//     404 reported nothing about what was missing. It now says what the
//     upstream answered (code + status text; never the URL, which can carry
//     credentials — #523).
//   - a JSON body that is NOT a Status (an external API's {"message": …}):
//     it decoded "successfully" into a Status with no code and no "Failure",
//     so the caller took it for a SUCCESS and fed a nil body onward, which
//     failed as a JSON decode error. Code and Failure now come from the
//     response itself. The reason is left as the body gave it (none): a
//     reason is the upstream's claim, and a 403 without reason=Forbidden is
//     not the apiserver's per-identity denial (#681 F2, a rate limit).
func nonOKStatus(code int, dat []byte) *response.Status {
	if len(bytes.TrimSpace(dat)) == 0 {
		return failureStatus(code, fmt.Errorf("upstream answered %d %s with an empty body", code, http.StatusText(code)))
	}
	// #1429 — the upstream's envelope without its "details"
	// (credhttp.DecodeUpstreamStatus, the one decoder of an upstream body).
	res := credhttp.DecodeUpstreamStatus(dat)
	if res == nil {
		return failureStatus(code, fmt.Errorf("%s", string(dat)))
	}
	// #714 — the status line is the truth: a body cannot claim another code,
	// and a claimed reason survives only if it agrees with the code
	// (upstream_status.go).
	res.Code = code
	res.Reason = response.StatusReason(trustedReason(string(res.Reason), code))
	if res.Status != response.StatusFailure {
		res.Status = response.StatusFailure
	}
	if res.Kind == "" {
		res.Kind, res.APIVersion = "Status", "v1"
	}
	if res.Message == "" {
		res.Message = string(dat)
	}
	return res
}

// toJSONBytes returns JSON bytes for a 2xx external body, converting from
// YAML when the Content-Type (isYAMLContentType) says YAML, OR
// as a body-shape fallback when the sniff is inconclusive. YAMLToJSON
// round-trips valid JSON losslessly, so the JSON fast-path is safe and
// value-preserving (AC3; falsifier (d)).
//
// Detection order:
//  1. Explicit YAML content-type → YAMLToJSON.
//  2. Otherwise try the body as JSON first (the dominant, byte-identical
//     path). If it parses, return it unchanged.
//  3. JSON parse failed → last-resort YAMLToJSON (covers YAML served
//     under text/plain, the Helm index.yaml case (AC1; falsifier (a))).
//     If that also fails, return the error (malformed / non-structured
//     body → falsifiers (e),(g)).
//
// Either way a body is used whole or not at all: one that goes on after its
// first value is an error (yamlValueToJSON), as it is for JSON.
func toJSONBytes(contentType string, dat []byte) ([]byte, error) {
	if isYAMLContentType(contentType) {
		out, err := yamlValueToJSON(dat)
		if err != nil {
			return nil, conversionError(contentType, err)
		}
		// Architect note A — apply the structured-shape guard SYMMETRICALLY
		// with the last-resort path below. A bare top-level YAML scalar
		// (e.g. a body that is just `"v1.2.3"`) round-trips to a bare JSON
		// scalar, which is NOT a shape a stage filter consumes. Rejecting it
		// here too keeps the convert contract uniform regardless of whether
		// YAML was detected by content-type or by body-shape fallback — no
		// asymmetry where an explicit text/yaml scalar slips through but the
		// same scalar under text/plain is rejected. Strictly additive: such
		// a body was 406'd pre-ship, so "still fails, cleaner error" is no
		// regression.
		if !isJSONObjectOrArray(out) {
			return nil, fmt.Errorf("YAML response converted to a non-structured (scalar) value (content-type %q)", contentType)
		}
		return out, nil
	}

	// JSON fast-path: valid JSON passes through byte-identical in VALUE
	// (json.Valid avoids a full unmarshal; the bytes are returned as-is).
	if json.Valid(dat) {
		return dat, nil
	}

	// Inconclusive content-type and not valid JSON: last-resort YAML.
	// (Helm repos commonly serve index.yaml as text/plain.)
	out, err := yamlValueToJSON(dat)
	if err != nil {
		return nil, conversionError(contentType, err)
	}
	// YAMLToJSON happily turns a bare HTML/garbage scalar into a JSON
	// string ("<!DOCTYPE...>"), which is NOT a usable structured stage
	// result. Require the converted result to be a JSON object or array —
	// the only shapes a stage filter consumes — so HTML garbage surfaces
	// as a clean conversion failure (AC6; falsifier (g)) rather than a
	// silently-wrapped string.
	if !isJSONObjectOrArray(out) {
		return nil, fmt.Errorf("response body is neither JSON nor structured YAML (content-type %q)", contentType)
	}
	return out, nil
}

// conversionError says that a body of contentType could not be read as YAML.
func conversionError(contentType string, err error) error {
	if isYAMLContentType(contentType) {
		return fmt.Errorf("failed to convert YAML response to JSON: %w", err)
	}
	return fmt.Errorf("response body is neither JSON nor convertible YAML: %w", err)
}

// errMoreThanOneValue says that a body holds more than the one value a stage can
// take. It never quotes the body.
var errMoreThanOneValue = errors.New("the body goes on after its first value")

// yamlValueToJSON is yaml.YAMLToJSON for a body that must hold exactly one
// value. The library decodes the first document of its input and does not look
// at the rest. A body with one JSON object per line, a complete answer with an
// error text behind it, or several YAML documents would so become its first
// value, and the loss of the rest would look like a success.
//
// Comments, blank lines, "---" before the document, "..." after it and an empty
// document at the end hold no value, so nothing is lost with them. An empty
// document at the beginning is the one the library decodes: a value after it
// would be lost, so that is refused too.
func yamlValueToJSON(dat []byte) ([]byte, error) {
	out, err := yaml.YAMLToJSON(dat)
	if err != nil {
		return nil, err
	}
	dec := yamlv2.NewDecoder(bytes.NewReader(dat))
	for first := true; ; first = false {
		var doc yamlDocument
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil || (bool(doc) && !first) {
			return nil, errMoreThanOneValue
		}
	}
}

// yamlDocument is true when the document decoded into it holds a value: the
// library calls UnmarshalYAML for anything but null. The value is not built;
// only the body is parsed again.
type yamlDocument bool

func (d *yamlDocument) UnmarshalYAML(func(any) error) error {
	*d = true
	return nil
}

// isYAMLContentType: contentType is one of the explicit YAML media types.
func isYAMLContentType(contentType string) bool {
	return strings.Contains(contentType, "application/x-yaml") ||
		strings.Contains(contentType, "text/yaml")
}

// isJSONObjectOrArray reports whether b's first non-whitespace byte is
// '{' or '[' — i.e. a structured JSON value a stage filter can consume.
func isJSONObjectOrArray(b []byte) bool {
	s := strings.TrimLeft(string(b), " \t\r\n")
	return strings.HasPrefix(s, "{") || strings.HasPrefix(s, "[")
}

// failureStatus is the envelope of a non-2xx answer whose body is not a
// Status: always a Failure, so a refused redirect (#723/#724: the credentialed
// client hands back the 3xx itself) with an HTML or empty body is never taken
// for a success (plumbing before v1.84.0 marked every code it did not list as
// one). The code stays the status line's. #1481: the reason is the one derived
// from the code that agrees with it (credhttp.ReasonForCode): an upstream 502
// carries none, never plumbing's InternalError, the reason of a 500.
func failureStatus(code int, err error) *response.Status {
	return credhttp.FailureStatus(code, err)
}
