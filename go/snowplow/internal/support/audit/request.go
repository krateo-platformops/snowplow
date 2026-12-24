// request.go — AUDIT-3 (#1251): what snowplow RECEIVED, on every record.
//
// A record says who did what to which target (audit.go). These attributes say
// where the request came from and how it was sent, with the semantics of the
// Kubernetes apiserver's audit Event (sourceIPs, userAgent, requestURI;
// k8s.io/apiserver pkg/audit/request.go LogRequestMetadata):
//
//   - krateo.request.source_ips: k8s.io/apimachinery utilnet.SourceIPs, the
//     function the apiserver's own audit calls. In order: each entry of the
//     first X-Forwarded-For header line, trimmed, dropped when it is not an IP
//     (repeated entries are KEPT); then X-Real-Ip, when it is an IP not already
//     in that list; then the address of the TCP peer, unless it equals the last
//     entry so far. At most the last maxSourceIPs are recorded: the end of the
//     list is the part closest to snowplow, and its last entry the only one
//     snowplow establishes. The record's body then says how many there were
//     (value_length.go).
//   - user_agent.original: the User-Agent header as received. The shared
//     emitter (github.com/krateo-platformops/audit, Event.UserAgent) truncates
//     it as the apiserver truncates it (maybeTruncateUserAgent: beyond 1024
//     bytes it is cut and "...TRUNCATED" is appended), never splitting a
//     character.
//
// Every string on a record, these included, is made valid UTF-8 by the shared
// emitter (audit.Sanitize): a raw 0xFF in a header or the query would
// otherwise make the OTLP exporter refuse the whole batch.
//   - krateo.request.uri: req.URL.RequestURI(), as the apiserver records it:
//     the path and query snowplow received, never a scheme or host, even when
//     the request target is in absolute form. The apiserver does not bound it;
//     net/http bounds the request line together with the headers
//     (http.Server.MaxHeaderBytes, unset in main.go, so
//     http.DefaultMaxHeaderBytes, 1 MiB) and answers 431 beyond that. The
//     record keeps its first MaxValueBytes bytes (value_length.go).
//
// THE TRUST MODEL OF source_ips. Only the LAST entry is established by snowplow:
// it is the address of the TCP peer that sent the request (on krateo-057, the
// agentgateway hop). Every earlier entry was written into a header by a client
// or a proxy, and snowplow cannot tell a true one from a forged one. There is
// no trusted-proxy list and no special case for the gateway: a reader of the
// trail decides which hops to believe, knowing the topology at the time. The
// peer is not repeated when it equals the last forwarded entry, so the last
// entry is the peer's either way.
//
// WHERE IT IS READ. Middleware captures the request's raw values once, at the
// edge of the chain, before any handler can rewrite the request: the header
// strings (immutable once read), the peer address and a copy of the URL. It
// carries them on the request context next to the session id. Nothing is
// parsed there, so a request that never emits a record (most are reads) pays
// only the capture. Emit derives the attributes from the captured values on
// every record made on that context, so every emit site — the /call write, the
// export, a RESTAction stage write — carries the same facts of the same
// request, and no site can supply them from anything else, such as a body
// field a client asserts. A record made on a context with no request (none
// today) carries none of them, which is the correct record, not a gap.
//
// IDENTITY. The request URI can carry identity in its query. The audit trail
// holds identity on purpose; the log lines must not (#1192). These values live
// only on the context under an unexported key and are written only by Emit to
// the audit LoggerProvider, never to slog.
package audit

import (
	"context"
	"net/http"
	"net/url"
	"slices"
	"strings"

	krateoaudit "github.com/krateo-platformops/audit"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	netutils "k8s.io/utils/net"
)

// The attribute keys of the request facts: the shared schema's.
const (
	AttrSourceIPs  = krateoaudit.KeySourceIPs
	AttrUserAgent  = krateoaudit.KeyUserAgent
	AttrRequestURI = krateoaudit.KeyRequestURI
)

// The header names utilnet.SourceIPs reads, in canonical form.
const (
	headerForwardedFor = "X-Forwarded-For"
	headerRealIP       = "X-Real-Ip"
)

// receivedRequest is what one request was received with, captured raw at the
// edge (Middleware) and turned into attributes only by Emit.
type receivedRequest struct {
	remoteAddr   string
	forwardedFor string // the first X-Forwarded-For line, as utilnet.SourceIPs reads it
	realIP       string
	userAgent    string
	url          url.URL // a copy: a later handler's change to req.URL does not reach it
	hasURL       bool
}

type receivedRequestKey struct{}

// withReceivedRequest returns ctx carrying the raw values req was received with.
func withReceivedRequest(ctx context.Context, req *http.Request) context.Context {
	r := &receivedRequest{
		remoteAddr:   req.RemoteAddr,
		forwardedFor: req.Header.Get(headerForwardedFor),
		realIP:       req.Header.Get(headerRealIP),
		userAgent:    req.Header.Get("User-Agent"),
	}
	if req.URL != nil {
		r.url, r.hasURL = *req.URL, true
	}
	return context.WithValue(ctx, receivedRequestKey{}, r)
}

// requestFacts are the attribute values of one received request.
type requestFacts struct {
	sourceIPs     []string
	sourceIPsSent int // the entries there were when sourceIPs has only the last ones, else 0
	userAgent     string
	requestURI    string
}

// sourceIPsSentKey carries requestFacts.sourceIPsSent to the record's body.
type sourceIPsSentKey struct{}

// maxSourceIPs is the most addresses krateo.request.source_ips holds. An address is
// at most 39 bytes, so the list is always below the 2048 bytes agreed for it.
const maxSourceIPs = 32

// lastForwarded is the last maxSourceIPs addresses of an X-Forwarded-For line, in
// its order, and whether another one comes before them. It reads the line from its
// end, by the rules of utilnet.SourceIPs, and stops there.
func lastForwarded(line string) (last []string, more bool) {
	for i := len(line); i >= 0; {
		start := strings.LastIndexByte(line[:i], ',') + 1
		part := strings.TrimSpace(line[start:i])
		i = start - 1
		if netutils.ParseIPSloppy(part) == nil {
			continue
		}
		if len(last) == maxSourceIPs {
			more = true
			break
		}
		last = append(last, part)
	}
	slices.Reverse(last)
	return last, more
}

// requestFactsFrom derives the request facts from the values captured on ctx,
// if any.
func requestFactsFrom(ctx context.Context) (requestFacts, bool) {
	r, ok := ctx.Value(receivedRequestKey{}).(*receivedRequest)
	if !ok || r == nil {
		return requestFacts{}, false
	}
	return r.facts(), true
}

// facts applies the apiserver's audit semantics to the captured values.
func (r *receivedRequest) facts() requestFacts {
	// utilnet.SourceIPs reads only these two headers and RemoteAddr: give it what
	// was captured, of a long X-Forwarded-For its end.
	forwarded, cut := lastForwarded(r.forwardedFor)
	h := http.Header{}
	if len(forwarded) > 0 {
		h[headerForwardedFor] = []string{strings.Join(forwarded, ",")}
	}
	if r.realIP != "" {
		h[headerRealIP] = []string{r.realIP}
	}
	ips := utilnet.SourceIPs(&http.Request{Header: h, RemoteAddr: r.remoteAddr})
	f := requestFacts{userAgent: r.userAgent}
	if cut || len(ips) > maxSourceIPs {
		// The line's entries as sent, and what X-Real-Ip and the peer added.
		f.sourceIPsSent = strings.Count(r.forwardedFor, ",") + 1 + len(ips) - len(forwarded)
		ips = ips[max(0, len(ips)-maxSourceIPs):]
	}
	f.sourceIPs = make([]string, len(ips))
	for i, ip := range ips {
		f.sourceIPs[i] = ip.String()
	}
	if r.hasURL {
		f.requestURI = r.url.RequestURI()
	}
	return f
}
