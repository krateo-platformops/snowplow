// not_known_now.go: a renewal that needs to know what is installed, at a moment when
// snowplow can't say it, fails like any other renewal: the stored answer stays.
//
// A page that reads /apis/<group> or a group's OpenAPI document is made from the CRDs and
// the APIServices snowplow watches. While one of the two watches is broken the request goes
// out as the requester, which is right for a person who waits for the answer. A renewal has a
// good answer already, the stored one, and keeps it.
//
// So a renewal records a failed stage and sends nothing (cache.PutGateVerdict: a stage
// error, and no touch of anything outside). Everything after that is there already: the
// answer stays, it is tried again while a page shows it, and it says that it may be old
// once the refresher and a person have tried in vain (cache/failed_renewal.go).
//
// A RENEWAL is a resolve whose only end is the stored answer: the refresher's, and the one
// that a person's read of an answer known to be stale starts after that person has been
// served. A person's live read is none, and neither is a seed.
//
// ONLY AN INTERRUPTION (cache.InstallsInterrupted): before the two types are listed, for an
// extension API server, and for a CRD that no document can be built from, the request is sent.

package api

import (
	"context"
	"fmt"
	"log/slog"
	"sync"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// notKnownNowText is what the stage leaves under its errorKey. Nobody is served it.
const notKnownNowText = "not known at the moment: the watch of the cluster's types is interrupted"

// isRenewal reports a resolve that nobody waits for and that only renews a stored answer.
func isRenewal(ctx context.Context) bool {
	if _, person := cache.DemandRevalidationFromContext(ctx); person {
		return true
	}
	origin, _ := cache.BackgroundResolveOriginFromContext(ctx)
	return origin == cache.BackgroundOriginRefresher
}

// renewalMustWait reports a renewal that came when what is installed could not be told.
// interrupted is what cache.InstallsInterrupted said before the question was asked: a watch
// that came back in between has not answered it either.
func renewalMustWait(ctx context.Context, interrupted bool) bool {
	return isRenewal(ctx) && (interrupted || cache.InstallsInterrupted())
}

// recordNotKnownNow records the failed stage of such a renewal.
func (r *resolveRun) recordNotKnownNow(ctx context.Context, dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions) {
	var itemErr error
	if !call.ContinueOnError {
		itemErr = fmt.Errorf("api %s item %d failed: %s", id, i, notKnownNowText)
	}
	// DEBUG: the broken watch has its own line (cache.watch.broken).
	r.log.DebugContext(ctx, "stage not sent: a renewal waits until the cluster's types can be told again",
		slog.String("name", id),
		redact.PathAttr("path", call.Path),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName))
	r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, notKnownNowText, ownSample(notKnownNowText), itemErr)
}
