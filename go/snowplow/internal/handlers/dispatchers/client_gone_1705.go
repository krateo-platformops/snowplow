package dispatchers

// client_gone_1705.go — #1705: a /call whose client went away. #2024: its answer
// is still stored when every read of it had ended before the client left.

import (
	"context"
	"net/http"

	xcontext "github.com/krateo-platformops/plumbing/context"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// statusClientClosedRequest is the status recorded for a request whose client
// closed the connection before the answer (nginx's 499). It is a 4xx: the
// server span keeps status Unset and the SLO's error flag (>= 500) stays false.
const statusClientClosedRequest = 499

// answerClientGone ends a /call whose REQUEST context was cancelled: net/http
// cancels it with context.Canceled when the client's connection goes away.
// It writes the 499 status line and nothing else, logs one DEBUG line, takes the
// call out of the serve counts (nobody was served), and reports true. The caller
// writes nothing more, and returns unless the answer is complete and can be
// stored without another read (storableAfterClientLeft).
//
// Snowplow's own deadline is a different thing and is not matched: the page
// budget ends an exchange with *pagebudget.ExhaustedError, which keeps its 504
// path, and the request context carries no deadline of its own (a deadline's
// ctx.Err() is DeadlineExceeded, never Canceled).
func answerClientGone(ctx context.Context, req *http.Request, wri http.ResponseWriter, serve *customerServe) bool {
	if !api.RequestCanceled(req.Context()) {
		return false
	}
	api.LogClientCanceled(ctx, xcontext.Logger(ctx), "call")
	serve.clientLeft()
	wri.WriteHeader(statusClientClosedRequest)
	return true
}

// storableAfterClientLeft reports whether the finished answer of a client that
// left may go on to the store's rules (#2024): every read of it had ended while
// the client was there (restactions.ResolveOptions.ReadsComplete), and storing
// it reads nothing. The one step of the store chain that can go to the network
// is the registration of the informer that keeps the cell fresh; where that
// informer does not run yet, nothing is stored and the next call starts it.
func storableAfterClientLeft(readsComplete bool, gvr schema.GroupVersionResource) bool {
	rw := cache.Global()
	return readsComplete && (rw == nil || rw.IsRegistered(gvr))
}
