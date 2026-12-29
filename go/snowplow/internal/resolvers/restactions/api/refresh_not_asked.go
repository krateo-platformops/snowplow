// refresh_not_asked.go: the refresher asks no third party.
//
// An answer that holds something from a third party (a server that a RESTAction names with
// endpointRef, inside the cluster or not, on the endpoint's own credential) is never stored
// by a refresh, whatever the third party says: nothing tells snowplow when it changes. So
// a refresh that gets to such a call knows its end already, and does not ask.
//
// The call is left out at the send, like one that needs a caller's token (no_caller.go):
// a stage that plans no call leaves a whole answer, which is stored. The other stages run,
// without the value. ExternalTouchedSink.MarkNotAsked carries the fact to the Put-gate, to
// every resolve that encloses this one and to one served its memo: an older answer goes
// away, or stays for its time where the widget opted in to that. That does not depend on
// how the third party is. It is no error: nothing failed, so nothing is tried again and
// nothing is logged above DEBUG.
//
// Only the refresher. A person's read asks, and so do the warm-up and the seeds, whose
// answer is one that somebody waits for or that finds what a page holds.
package api

import (
	"context"
	"log/slog"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// notAskedText is what such a call leaves under its errorKey. Nobody is served it.
const notAskedText = "not asked: a refresh does not store an answer from outside the cluster"

// leaveOutThirdParty leaves out item i when the refresher would ask a third party. It
// returns true when it did (the caller returns nil).
func (r *resolveRun) leaveOutThirdParty(gctx context.Context, sc *stageCtx, i int) bool {
	if !sc.thirdPartyDial {
		return false
	}
	if origin, _ := cache.BackgroundResolveOriginFromContext(gctx); origin != cache.BackgroundOriginRefresher {
		return false
	}
	call := sc.calls[i]
	sc.dictMu.Lock()
	sc.itemErrs.addErr(i, call.ErrorKey, notAskedText)
	sc.dictMu.Unlock()
	r.taintNarrow() // the lists that this resolve has read say nothing about the whole answer
	r.outcomes.fail(sc.id, StageReasonNotExecuted)
	cache.ExternalTouchedSinkFromContext(gctx).MarkNotAsked()
	r.log.Debug("stage not sent: a refresh asks no third party",
		slog.String("name", sc.id),
		redact.PathAttr("path", call.Path),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName))
	return true
}
