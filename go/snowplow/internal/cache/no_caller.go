// no_caller.go — #1870: work that has no caller.
//
// A RESTAction stage may forward the token of the person who asked (exportJwt).
// Background work was asked by nobody, so there is no such token. Snowplow has a
// token of its own, which it presents on its calls to itself: the HTTP
// self-loopback of a prewarm resolve.
//
// NoCallerHeader is how that hop knows. The request arrives at /call with a
// token like any other, and without the header the hop would take snowplow's
// token for a person's and forward it. A stage that calls snowplow with
// snowplow's own token adds the header; the ingest
// (dispatchers.reseedNoCallerFromHeaders) puts the mark on the hop's context,
// and the hop's own self-loopbacks send it on.
//
// THE MARK ONLY RESTRICTS, like the background hop's (background_writes.go):
// with it, a stage that forwards the caller's token to another server is not
// sent. It changes nothing else.
// So it is honoured on any request with a validated identity: whoever forges it
// only withholds their own token.
package cache

import "context"

// NoCallerHeader marks an HTTP self-loopback that presents snowplow's own token.
// Added to snowplow's calls to itself; honoured only as a restriction.
const NoCallerHeader = "X-Snowplow-No-Caller"

type noCallerHopCtxKey struct{}

// WithNoCallerHop marks ctx as a request whose token is snowplow's own.
func WithNoCallerHop(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	return context.WithValue(ctx, noCallerHopCtxKey{}, true)
}

// NoCallerHop reports WithNoCallerHop.
func NoCallerHop(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(noCallerHopCtxKey{}).(bool)
	return v
}
