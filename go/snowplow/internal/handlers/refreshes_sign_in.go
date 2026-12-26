// refreshes_sign_in.go — #1934 (authn#260): an open /refreshes stream is closed
// when its person's sign-in is ended, and at the latest when its token expires.
//
// middleware.RefreshAuth checks the token once, when the stream is opened. The
// stream then waits on cache.SignInEndsMoved and asks the same question again
// (api.CheckRequestSignIn) each time the Secrets snapshot brings an end nobody had
// seen: no timer, and nothing to do while nobody's sign-in is ended. The stream
// just ends; the client treats that as a lost connection, connects again and
// gets the 401 SessionEnded that says why.
//
// How soon: when the watch on the Secrets has delivered the change, normally
// well under a second. There is no guaranteed maximum while that watch is
// broken. Such a stream still carries only cache keys, never content: every
// answer the client then asks for is checked by middleware.UserConfig, against
// the apiserver once snowplow has noticed the break.
//
// THE TOKEN'S EXPIRY needs no signal: it is known when the stream opens
// (middleware.AcceptedUntil), so it is the deadline of the stream's own context
// (untilTokenExpires). The reconnect with the same token is then the ordinary 401
// TokenExpired; a client that has renewed its token in the meantime just goes on.
// It also bounds what the signal does not cover: a credential that disappears
// without a valid-after, or an end written while the watch is broken.
//
// THE SIGN-IN CHECK (#1970) is a promise to other services, described in
// docs/howto-frontend-live-refresh-sse.md §12: GET /refreshes with a token and
// no query at all asks whether the token still counts. middleware.RefreshAuth
// answers 401 with its cause BEFORE the subscription is read; only a token that
// passed it gets the 400 with CauseSubscriptionMissing, and nothing is
// subscribed. While nobody can tell whether the sign-in still stands the answer is
// 503, before the subscription as well. Turning that order around would tell the
// caller that an ended sign-in still stands (TestIssue1970_*).
package handlers

import (
	"context"
	"errors"
	"expvar"
	"log/slog"
	"net/http"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// RefreshesCauseHeader carries the cause of a /refreshes 400 for a program to
// compare. The body stays the plain text it always was. Not in the CORS
// ExposedHeaders: a browser has no use for it.
const RefreshesCauseHeader = "X-Snowplow-Refreshes-Cause"

// CauseSubscriptionMissing: the request carried no subscription. RefreshAuth had
// accepted the token by then.
const CauseSubscriptionMissing = "SubscriptionMissing"

// errSubscriptionMissing is the refusal of a GET without a subscription. Its text
// is the answer's body, which sse-proxy 1.11.0 compares: do not change it.
var errSubscriptionMissing = errors.New("missing 'sub' query parameter")

// isSignInCheck reports whether req asks about the sign-in only: no query at all.
// A `sub` that is empty or cannot be read is a client that tried to subscribe.
func isSignInCheck(req *http.Request) bool {
	return req.Method == http.MethodGet && req.URL.RawQuery == ""
}

// refreshStreamsEnded counts the open streams closed because the person's
// sign-in was ended.
var refreshStreamsEnded = expvar.NewInt("snowplow_refresh_streams_ended_sign_in")

// deadlineFunc is context.WithDeadline, or a test's.
type deadlineFunc func(context.Context, time.Time) (context.Context, context.CancelFunc)

// untilTokenExpires is ctx, done when the token RefreshAuth validated for it stops
// being accepted: not earlier, so a reconnect cannot be let in again with the same
// token. The caller releases it when the stream ends, and its timer with it.
func untilTokenExpires(ctx context.Context, deadline deadlineFunc) (context.Context, context.CancelFunc) {
	if until, ok := middleware.AcceptedUntil(ctx); ok {
		return deadline(ctx, until)
	}
	return context.WithCancel(ctx) // not behind RefreshAuth: a test's own context
}

// signInWatch is one stream's watch on the end of its person's sign-in.
type signInWatch struct {
	// moved is closed when the sign-in must be checked again. ended replaces
	// it; it is nil, and never fires, until the first ended.
	moved <-chan struct{}
}

// ended reports whether the sign-in on ctx (RefreshAuth's) was ended after the
// token was issued. It takes the next signal before it looks, so an end that
// lands in between is either seen here or closes the new channel.
func (w *signInWatch) ended(ctx context.Context) bool {
	w.moved = cache.SignInEndsMoved()
	if api.CheckRequestSignIn(ctx) == nil {
		return false
	}
	refreshStreamsEnded.Add(1)
	xcontext.Logger(ctx).Info("refreshes: stream closed: the sign-in was ended",
		slog.String("subsystem", "cache"))
	return true
}
