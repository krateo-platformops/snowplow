package api

// client_canceled.go — #1705: a client that goes away mid-request is not a
// failure of the request's resolve.
//
// net/http cancels a request's context with context.Canceled when the client's
// connection closes (a reload, a navigation, a closed tab), and the krateo gojq
// fork returns that context's error from a running query (execute.go:30-34).
// What reaches a failure site is then the request's own cancellation, not a jq
// fault, a denial or an upstream error.
//
// Snowplow's OWN deadline is told apart by type: the page budget ends an
// exchange with *pagebudget.ExhaustedError (it matches context.DeadlineExceeded,
// never context.Canceled) and the request context carries no deadline of its
// own, so a context.Canceled under a cancelled ctx is the client's.

import (
	"context"
	"errors"
	"log/slog"

	"github.com/krateo-platformops/snowplow/internal/pagebudget"
)

// ClientCanceledReason is the reason attribute of the one DEBUG line a cancelled
// request logs in place of a failure line.
const ClientCanceledReason = "client_canceled"

// RequestCanceled reports that ctx was cancelled (context.Canceled): under a
// request's context, that its client went away. A deadline is not a
// cancellation.
func RequestCanceled(ctx context.Context) bool {
	return ctx != nil && errors.Is(ctx.Err(), context.Canceled)
}

// ClientCanceled reports that err is ctx's cancellation: a context.Canceled in
// err's chain, under a ctx that is cancelled. Snowplow's own page-budget
// exhaustion is never one.
func ClientCanceled(ctx context.Context, err error) bool {
	if err == nil || !RequestCanceled(ctx) || !errors.Is(err, context.Canceled) {
		return false
	}
	var be *pagebudget.ExhaustedError
	return !errors.As(err, &be)
}

// LogClientCanceled is the one DEBUG line a failure site logs for a cancelled
// request instead of its failure line. site names the place (a closed set of
// literals at the call sites); it never carries a request value.
func LogClientCanceled(ctx context.Context, log *slog.Logger, site string) {
	if log == nil {
		log = slog.Default()
	}
	log.DebugContext(ctx, "request canceled by the client; not a failure",
		slog.String("reason", ClientCanceledReason),
		slog.String("site", site),
	)
}
