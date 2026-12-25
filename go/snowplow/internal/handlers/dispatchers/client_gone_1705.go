package dispatchers

// client_gone_1705.go — #1705: a /call whose client went away. #2024: its answer
// is still stored when nothing in it can have been cut by the leaving.

import (
	"context"
	"net/http"
	"slices"

	xcontext "github.com/krateo-platformops/plumbing/context"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// statusClientClosedRequest is the status recorded for a request whose client
// closed the connection before the answer (nginx's 499). It is a 4xx: the
// server span keeps status Unset and the SLO's error flag (>= 500) stays false.
const statusClientClosedRequest = 499

// clientLeftStoreLine is the one line about the answer of a client that left and
// that went through the store's rules (#2024).
const clientLeftStoreLine = "the client left after the last read; its answer went through the store rules"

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
// left may go on to the store's rules (#2024): nothing in it can have been cut by
// the leaving (ReadsComplete of restactions.ResolveOptions and
// widgets.ResolveOptions), and storing it reads nothing. The one step of the store
// chain that can go to the network is the registration of the informers that keep
// the cell fresh, those of gvrs; where one does not run yet, nothing is stored and
// the next call starts it.
func storableAfterClientLeft(readsComplete bool, gvrs ...schema.GroupVersionResource) bool {
	if !readsComplete {
		return false
	}
	rw := cache.Global()
	return rw == nil || !slices.ContainsFunc(gvrs, func(g schema.GroupVersionResource) bool { return !rw.IsRegistered(g) })
}

// widgetInformers are the types whose informers keep the cell of the resolved
// widget w fresh: those recordWidgetDeps registers.
func widgetInformers(gvr schema.GroupVersionResource, w *unstructured.Unstructured) []schema.GroupVersionResource {
	var out []schema.GroupVersionResource
	for _, e := range widgetDepEdges(gvr, w) {
		out = append(out, e.gvr)
	}
	return out
}
