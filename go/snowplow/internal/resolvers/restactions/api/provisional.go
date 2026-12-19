package api

// provisional.go — #1787: the stage resolver's side of the PROVISIONAL read
// (cache/provisional.go). The informer pivot declines a read whose type's
// informer is registered and not servable yet, and the read is dialled. That
// dial stands in for the informer: once the informer is servable it answers
// this very read. The resolver records the dial exactly as before and only
// COUNTS it apart on the per-identity sink, so that the Put gate never stores
// the resolve as an ordinary cell, whoever resolves it and whatever the dial
// answers: it is stored as a provisional cell, made ordinary by the re-resolve
// at the type's transition. It also records, where the pivot falls through and
// before the dial, that the resolve's key read the type (noteAwaitedRead).

import (
	"context"
	"net/http"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// awaitedRead is the informer pivot's account of a read it did not serve: ok
// when it declined ONLY because the type's informer is registered and not
// servable yet (cache.AwaitsServable). Every other pivot gate then held (a
// plain GET of a parseable apiserver path of this cluster, no subresource, the
// default representation, a query the informer reproduces). The zero value is
// a read that is not awaited.
type awaitedRead struct {
	gvr   schema.GroupVersionResource
	named bool // a GET of one named object, not of a collection
	ok    bool
}

// pivotAwaits reads the pivot's account of call, right where the pivot fell
// through and before any dial. gctx is the ctx the pivot was given and fallCtx
// the one it returned: the pivot stamps its fall-through reason on a ctx of its
// own (cache.RecordApiserverFallthrough), so a ctx it returned unchanged
// carries no decision about THIS call. Whatever reason such a ctx shows was
// left on it by an enclosing resolve's dial (a nested in-process resolve runs
// on its outer stage's ctx), and is not read. The query is not read either:
// the pivot classified it (Gate 5c) before it reached the servability gate,
// and nothing is served or keyed from this.
func pivotAwaits(gctx, fallCtx context.Context, call httpcall.RequestOptions) awaitedRead {
	if fallCtx == gctx {
		return awaitedRead{}
	}
	gvr, _, name, ok := cache.ParseAPIServerPathToDep(call.Path)
	if !ok || !cache.AwaitsServable(fallCtx, gvr) {
		return awaitedRead{}
	}
	return awaitedRead{gvr: gvr, named: name != "", ok: true}
}

// provisionalNotFound reports whether a NotFound of this read that did not
// classify as definite (#1080) is PROVISIONAL: the conditions N1 and N2 put on
// the call hold (the stage declares continueOnError, the GET names an object)
// and the only one missing is the watcher's authority, which the pivot said it
// is waiting for.
func (a awaitedRead) provisionalNotFound(call httpcall.RequestOptions) bool {
	return a.ok && a.named && call.ContinueOnError
}

// requesterOwnDial holds the provenance conditions of F2 and N1
// (classifyOwnDialForbidden, classifyOwnDialNotFound): the dial carried the
// requester's own credential (no endpointRef, not an SA dial).
func requesterOwnDial(gctx context.Context, apiCall *templates.API) bool {
	return apiCall != nil && apiCall.EndpointRef == nil && !cache.ServiceAccountDialFromContext(gctx)
}

// typedNotFound reports whether res is the apiserver's typed 404 NotFound.
func typedNotFound(res *response.Status) bool {
	return res != nil && res.Code == http.StatusNotFound && res.Reason == response.StatusReasonNotFound
}

// noteAwaitedRead records, for a read the pivot awaits (a.ok), that the
// resolve's key read a.gvr before that type was servable
// (cache.RecordAwaitedRead: a resident cell of the key is refreshed when the
// type becomes servable). Called where the pivot falls through, before the
// dial: the decision does not depend on what the dial answers or on when the
// type turns servable.
func noteAwaitedRead(ctx context.Context, a awaitedRead) {
	if a.ok {
		cache.RecordAwaitedRead(ctx, a.gvr)
	}
}

// noteProvisionalRead counts one provisional read on the resolve's
// per-identity sink (cache.PerIdentityForbiddenSink.BumpProvisional), at the
// site and for the item whose stage error or external touch was just recorded.
func noteProvisionalRead(ctx context.Context, a awaitedRead, stageError, external bool) {
	cache.PerIdentityForbiddenSinkFromContext(ctx).BumpProvisional(a.gvr, stageError, external)
}
