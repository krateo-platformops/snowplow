package api

// absence_answer.go — #1668: the RESTAction stage resolver's read site of the
// shared absence decision (internal/absence). A named GET the informer pivot
// could not serve because its servable informer does not hold the object (the
// get-miss fall-through, ReasonGetMissLetApiserver404) used to be dialled; the
// decision (authorize first, then 404 or 403, with every fall-through) is
// absence.Decide's, shared with objects.Get. This file only adapts the answer to
// what the stage records today for the apiserver's 403 and 404: the canonical
// per-identity bodies, the item error, the stage outcome and the per-identity
// sink. The dependency edge on the exact coordinate is recorded from the stage
// path BEFORE this point (as before any dial), so a later CREATE of the object
// still marks the cell.

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/absence"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// answerAbsenceFromInformer reports whether this item's GET was answered by the
// informer's absence (recorded; the caller returns) or must be dialled as
// before. It acts only on the informer pivot's own get-miss fall-through, so
// every pivot gate (plain GET, parseable apiserver path, no subresource, own
// cluster, cache on) has already held.
func (r *resolveRun) answerAbsenceFromInformer(ctx context.Context, dictMu *sync.Mutex, itemErrs []error, id string, i int, call httpcall.RequestOptions) bool {
	if cache.FallthroughReasonOf(ctx) != cache.ReasonGetMissLetApiserver404 {
		return false
	}
	gvr, namespace, name, ok := cache.ParseAPIServerPathToDep(call.Path)
	if !ok || name == "" {
		return false
	}
	// The pivot classified this call's query string before it missed (Gate 5c,
	// #618); a query it could not serve is the apiserver's, as it was then.
	if q := planListQuery(call.Path, false, namespace != ""); !q.applicable {
		return false
	}
	d := absence.Decide(ctx, gvr, namespace, name)
	switch d.Verdict {
	case absence.Forbidden:
		// The same recording as the apiserver's 403 on the requester's own dial
		// (#681 F2) and as a served LIST's deny (#961): the one identity-free
		// canonical body, the same item error, a bump of the per-identity sink.
		r.recordServedListDeny(dictMu, itemErrs, id, i, call, newRegateForbiddenVerb(gvr, namespace, name, "get"), "informer-absence")
		return true
	case absence.NotFound:
		if msg, definite := definiteNotFoundMessage(call); definite {
			// #1080 N1: the continueOnError stage's definite NotFound for this
			// identity, with its canonical body and its own closed reason.
			r.log.Debug("api call response failure", slog.String("name", id),
				slog.String("restaction_namespace", r.opts.RESTActionNamespace),
				slog.String("restaction_name", r.opts.RESTActionName),
				redact.PathAttr("path", call.Path),
				slog.String("dispatch", "informer-absence"))
			r.recordDefiniteNotFound(dictMu, itemErrs, id, i, call, msg)
			return true
		}
		// Any other 404: the apiserver's Status as the dial's failure shaping
		// records it (branch E), without the dial.
		res := response.New(http.StatusNotFound, d.NotFoundError())
		r.log.Log(ctx, FailureLogLevel(r.ctx, slog.LevelError, stageFailureTarget(id, call.Path), externalFailureClass(res, nil, http.StatusNotFound)),
			"api call response failure", slog.String("name", id),
			slog.String("restaction_namespace", r.opts.RESTActionNamespace),
			slog.String("restaction_name", r.opts.RESTActionName),
			redact.PathAttr("path", call.Path),
			slog.String("dispatch", "informer-absence"),
			slog.String("error", res.Message))
		var accumVal any = res.Message
		if m, err := response.AsMap(res); err == nil && len(m) > 0 {
			accumVal = m
		}
		var itemErr error
		if !call.ContinueOnError {
			itemErr = fmt.Errorf("api %s item %d failed: %s", id, i, res.Message)
		}
		r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, accumVal, res.Message, itemErr)
		return true
	}
	return false
}
