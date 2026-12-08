package api

// servable_remark.go — #1787: the decline site of the servable-transition
// refresh (cache/servable_remark.go).

import (
	"context"
	"net/http"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

// noteNotServableNotFound — #1787: a named GET answered NotFound that is NOT a
// definite answer is, when the GVR's informer is not servable, a decline the
// cell is owed a refresh for once the informer is. It records (GVR, the
// resolve's L1 key) on the servable-transition set (cache.RecordNotServableDecline,
// which keeps only a resident cell and only an unservable GVR). Called at the
// two stage-error sites after classification, for every NotFound that did not
// classify as definite, whatever the stage's continueOnError.
func noteNotServableNotFound(ctx context.Context, call httpcall.RequestOptions) {
	if !isPlainGet(call.Verb) || hasSubresourceSuffix(call.Path) {
		return
	}
	gvr, _, name, ok := cache.ParseAPIServerPathToDep(call.Path)
	if !ok || name == "" {
		return
	}
	cache.RecordNotServableDecline(ctx, gvr)
}

// noteNotServableOwnDial is noteNotServableNotFound for the requester's own
// dial: the apiserver's typed 404 NotFound (the provenance conditions of
// classifyOwnDialNotFound: no endpointRef, not an SA dial) that did not
// classify as definite.
func noteNotServableOwnDial(gctx context.Context, apiCall *templates.API, call httpcall.RequestOptions, res *response.Status, definite bool) {
	if definite || res == nil || res.Code != http.StatusNotFound || res.Reason != response.StatusReasonNotFound {
		return
	}
	if apiCall == nil || apiCall.EndpointRef != nil || cache.ServiceAccountDialFromContext(gctx) {
		return
	}
	noteNotServableNotFound(gctx, call)
}
