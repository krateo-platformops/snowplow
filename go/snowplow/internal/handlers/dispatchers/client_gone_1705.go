package dispatchers

// client_gone_1705.go — #1705: a /call whose client went away.

import (
	"context"
	"net/http"

	xcontext "github.com/krateo-platformops/plumbing/context"

	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// statusClientClosedRequest is the status recorded for a request whose client
// closed the connection before the answer (nginx's 499). It is a 4xx: the
// server span keeps status Unset and the SLO's error flag (>= 500) stays false.
const statusClientClosedRequest = 499

// answerClientGone ends a /call whose REQUEST context was cancelled: net/http
// cancels it with context.Canceled when the client's connection goes away.
// It writes the 499 status line and nothing else, logs one DEBUG line, and
// reports true; the caller returns, so nothing is logged as a failure, no
// 500 is written and nothing reaches a cache Put.
//
// Snowplow's own deadline is a different thing and is not matched: the page
// budget ends an exchange with *pagebudget.ExhaustedError, which keeps its 504
// path, and the request context carries no deadline of its own (a deadline's
// ctx.Err() is DeadlineExceeded, never Canceled).
func answerClientGone(ctx context.Context, req *http.Request, wri http.ResponseWriter) bool {
	if !api.RequestCanceled(req.Context()) {
		return false
	}
	api.LogClientCanceled(ctx, xcontext.Logger(ctx), "call")
	wri.WriteHeader(statusClientClosedRequest)
	return true
}
