// refreshes_sign_in.go — #1934 (authn#260): an open /refreshes stream is closed
// when its person's sign-in is ended.
//
// middleware.RefreshAuth checks the token once, when the stream is opened. The
// stream then waits on cache.SignInEndsMoved and asks the same question again
// (api.CheckSignIn) each time the Secrets snapshot brings an end nobody had
// seen: no timer, and nothing to do while nobody's sign-in is ended. The stream
// just ends; the client treats that as a lost connection, connects again and
// gets the 401 SessionEnded that says why.
//
// How soon: when the watch on the Secrets has delivered the change, normally
// well under a second. There is no guaranteed maximum while that watch is
// broken. Such a stream still carries only cache keys, never content: every
// answer the client then asks for is checked by middleware.UserConfig, against
// the apiserver when the watch is broken.
package handlers

import (
	"context"
	"expvar"
	"log/slog"

	xcontext "github.com/krateo-platformops/plumbing/context"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// refreshStreamsEnded counts the open streams closed because the person's
// sign-in was ended.
var refreshStreamsEnded = expvar.NewInt("snowplow_refresh_streams_ended_sign_in")

// signInWatch is one stream's watch on the end of its person's sign-in.
type signInWatch struct {
	cred credsecret.Credential
	// moved is closed when the credential must be checked again. ended
	// replaces it; it is nil, and never fires, until the first ended.
	moved <-chan struct{}
}

// watchSignIn is the watch for the token RefreshAuth put on ctx.
func watchSignIn(ctx context.Context) *signInWatch {
	ui, _ := xcontext.UserInfo(ctx) // no identity: no Secret is theirs, never ended
	return &signInWatch{cred: credsecret.Select(ui, credsecret.IssuedAt(ctx))}
}

// ended reports whether the sign-in was ended after the token was issued. It
// takes the next signal before it looks, so an end that lands in between is
// either seen here or closes the new channel.
func (w *signInWatch) ended(ctx context.Context) bool {
	w.moved = cache.SignInEndsMoved()
	if api.CheckSignIn(cache.SecretsCacheNamespace(), w.cred) == nil {
		return false
	}
	refreshStreamsEnded.Add(1)
	xcontext.Logger(ctx).Info("refreshes: stream closed: the sign-in was ended",
		slog.String("subsystem", "cache"))
	return true
}
