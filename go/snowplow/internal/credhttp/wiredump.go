package credhttp

// wiredump.go — #1112 D4: an endpoint dial's wire dump never holds a
// credential or a body.
//
// THE DEFECT. An endpoint Secret with `debug: "true"` (or RESOLVER_VERBOSE_WIRE_
// DUMP=true plus the RESTAction's krateo.io/verbose annotation, which sets the
// same Endpoint.Debug per call) made plumbing's debuggingRoundTripper log, at
// DEBUG, httputil.DumpRequestOut and DumpResponse of every request: the
// `Authorization: Bearer <endpoint token>` header (plumbing installs the dump
// INSIDE its auth wrapper), any cookie, and the full request and response
// bodies. A debug surface never dumps per-identity data
// (feedback: metadata and a digest only).
//
// THE RULE. No endpoint client snowplow builds carries plumbing's dump: every
// builder hands plumbing a copy with Debug cleared (WithoutPlumbingWireDump),
// and an endpoint that asks for the dump gets WireDump instead, outermost on its
// client. WireDump logs metadata only:
//   - the method and the URL through redact.URLOrigin (scheme, host and port);
//   - which headers are present, never a header VALUE: each header of
//     wireDumpNamedHeaders that is set is named (Authorization, Cookie,
//     Content-Type, Location, ...), and every other header is counted. No value
//     is logged, not even a descriptive one: the dump reads only presence, so
//     no value can flow into it whatever its name (an API-key header with an
//     innocuous name, a Location carrying a pre-signed query);
//   - the request body as its length and its keyed digest (redact.Digest: a
//     plain sha256 of a short body could be guessed), never its bytes; the response
//     body as its declared length only (it is never read here, so a large body
//     costs nothing, which was the R1 memory concern of the old dump).
//
// A client certificate never reaches a dump: it is TLS handshake material,
// below the HTTP layer either dump sees.
//
// #1481 — WHY THE RULE STAYS after plumbing v1.84.0. plumbing#160 made its
// debuggingRoundTripper metadata-only: one "http request" line (method, host,
// path, status, duration_ms) or "http request: failed" (error_type), never a
// header, query or body. That removes the defect above from plumbing itself,
// but the round tripper is still installed UNDER plumbing's credential round
// trippers, so every request it reads carries the endpoint's Authorization
// header (or Basic, or the AWS signature) and the response its Set-Cookie:
// that no credential reaches a log would rest on what code snowplow does not
// own chooses to read, at every future bump. WireDump is outermost on the
// client and owned here, and it already logs the same metadata (plus which
// headers are present and the request body's digest), so keeping plumbing's
// out costs only its duration_ms and error_type, and installing both would log
// every request twice. The canary arms (credhttp redact_canary_1481_test.go,
// restactions/api issue1481_redact_canary_test.go) fail if plumbing's line
// ever appears or a credential, a query value or a body reaches a log.

import (
	"io"
	"log/slog"
	"net/http"
	"strconv"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// wireDumpNamedHeaders are the headers the dump names when present (by this
// constant, never by the request's own key): the ones that say what kind of
// message it is and which credential or identity it carries. Any other header
// is counted, unnamed.
var wireDumpNamedHeaders = []string{
	"Accept", "Authorization", "Content-Encoding", "Content-Length", "Content-Type",
	"Cookie", "Impersonate-Group", "Impersonate-Uid", "Impersonate-User", "Location",
	"Proxy-Authorization", "Retry-After", "Set-Cookie", "Transfer-Encoding",
	"Www-Authenticate",
}

// WithoutPlumbingWireDump returns ep for a plumbing builder: ep itself when it
// does not ask for the dump, else a copy with Debug cleared, so plumbing never
// installs its debuggingRoundTripper. The caller installs WireDump when
// ep.Debug. ep is not modified.
func WithoutPlumbingWireDump(ep *endpoints.Endpoint) *endpoints.Endpoint {
	if ep == nil || !ep.Debug {
		return ep
	}
	cp := *ep
	cp.Debug = false
	return &cp
}

// WireDump wraps rt so every request it sends and every response it receives
// is logged at DEBUG as metadata only (see the file comment).
func WireDump(rt http.RoundTripper) http.RoundTripper {
	return &wireDump{next: rt}
}

type wireDump struct{ next http.RoundTripper }

// WrappedRoundTripper lets client-go/utilnet walk the chain.
func (t *wireDump) WrappedRoundTripper() http.RoundTripper { return t.next }

func (t *wireDump) RoundTrip(req *http.Request) (*http.Response, error) {
	next := t.next
	if next == nil {
		next = guardedTransport
	}
	log := xcontext.Logger(req.Context())
	log.Debug("request details",
		slog.String("method", req.Method),
		slog.String("url", redact.URLOrigin(req.URL.String())),
		slog.Any("headers", dumpHeaders(req.Header)),
		slog.String("body", requestBodySummary(req)))
	resp, err := next.RoundTrip(req)
	if err != nil {
		return resp, err
	}
	log.Debug("response details",
		slog.Int("status", resp.StatusCode),
		// #1708: a response read off the wire is an apiserver's or an upstream's.
		redact.StatusDenyBy(resp.StatusCode, redact.DenyByApiserver),
		slog.Any("headers", dumpHeaders(resp.Header)),
		slog.String("body", "declared length "+strconv.FormatInt(resp.ContentLength, 10)))
	return resp, nil
}

// dumpHeaders is h as the dump shows it: the wireDumpNamedHeaders that are
// present, then "+N other" for the rest. It reads presence only, never a value.
func dumpHeaders(h http.Header) []string {
	out := make([]string, 0, len(wireDumpNamedHeaders)+1)
	named := 0
	for _, name := range wireDumpNamedHeaders {
		if _, ok := h[name]; ok {
			out = append(out, name)
			named++
		}
	}
	if other := len(h) - named; other > 0 {
		out = append(out, "+"+strconv.Itoa(other)+" other")
	}
	return out
}

// requestBodySummary is the request body as its length and keyed digest, read
// from a fresh copy (GetBody), never from the body being sent.
func requestBodySummary(req *http.Request) string {
	if req.Body == nil || req.Body == http.NoBody {
		return "none"
	}
	if req.GetBody == nil {
		return "length " + strconv.FormatInt(req.ContentLength, 10) + ", not re-readable"
	}
	rc, err := req.GetBody()
	if err != nil {
		return "length " + strconv.FormatInt(req.ContentLength, 10) + ", not re-readable"
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		return "length " + strconv.FormatInt(req.ContentLength, 10) + ", not re-readable"
	}
	return "length " + strconv.Itoa(len(b)) + ", digest " + redact.Digest(string(b))
}
