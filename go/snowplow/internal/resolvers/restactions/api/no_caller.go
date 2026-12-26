// no_caller.go — #1870: whose token a bearer-carrying stage presents.
//
// THE RULE. A stage that bearerAppendForStage says carries a bearer presents the
// token of the person who asked. Snowplow presents its own token on its calls to
// itself; a stage that calls another server is not given it. A stage that is left
// without a token by this rule is NOT SENT.
//
// THE DEFECT. Background work (the warm-up, the seeds, the renewals) has no
// caller. A stage with exportJwt then presented snowplow's own token to the
// server it calls, or, where the context had no token source or the source had no
// answer, went out with no token at all. The answer, usually a refusal, described
// snowplow and not a person.
//
// WHY THE STAGE AND NOT THE RESOLVE. Whether the stage calls anything depends on
// the data (an iterator over nothing plans no call, and that result is complete
// and may be stored), and the warm-up needs the rest of the answer to find what
// the page holds. So each planned call is refused at the send, like a write of a
// background resolve (background_write.go): the item records a 401 under its
// errorKey, which is what the called server said to a call without a token, so a
// stage that depends on it sees what it saw before; continueOnError is honoured.
//
// WHAT HOLDS THE RESULT BACK. The stage error and ExternalTouchedSink.
// MarkCallerMissing make the Put-gate verdict a permanent decline, for this
// resolve and for every one that encloses it or is served its memo: nothing is
// stored, the background marks the unit and skips it until something it was built
// from changes, and a stored older answer is evicted. An error that follows from
// the missing stage is not a failure to try again (dispatchers: the seeds and the
// refresher read CallerMissing).
//
// A PERSON'S REQUEST IS UNTOUCHED, as is everything that carries a person's token
// (an export, a demand revalidation). A visitor who is not signed in is a caller
// without a token, and their stage is sent without one, as before.
package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/loopbacktoken"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// noCallerError is why a call that needs a token was not sent. Its text is
// snowplow's own: no URL, no identity, nothing of a token.
type noCallerError struct{ why string }

func (e *noCallerError) Error() string { return "not sent: " + e.why }

// SnowplowDecided makes it a redact.SnowplowDecider: nothing was sent, so no server
// answered, and a log line that reports the 401 carries err.deny_by=snowplow (#1708).
func (e *noCallerError) SnowplowDecided() bool { return true }

var (
	errNoCallerToken = &noCallerError{"the stage forwards the caller's token, and background work has no caller"}
	errNoOwnToken    = &noCallerError{"the call to snowplow itself needs a token, and this background work has none"}
)

// stageToken is what a bearer-carrying stage presents.
type stageToken struct {
	// value is the token; "" with missing nil is a person who has none.
	value string
	// own: value is snowplow's own token, so the hop it opens has no caller either.
	own bool
	// missing is set when the stage must not be sent.
	missing *noCallerError
}

// stageBearer decides the token of a stage that bearerAppendForStage says carries
// a bearer. runStage calls it only then, with the stage's own context: a prewarm
// context carries a token SOURCE, not a token (loopbacktoken, #1530), and only a
// stage that calls snowplow itself ever asks it. toSelf is that very question
// (parsedHostEqualsSelf).
func stageBearer(ctx context.Context, toSelf bool) stageToken {
	tok, _ := xcontext.AccessToken(ctx)
	src := loopbacktoken.SourceFrom(ctx)
	hop := cache.NoCallerHop(ctx)
	if tok != "" && !hop {
		return stageToken{value: tok}
	}
	if !hop && src == nil && cache.RefDenialOrigin(ctx) == cache.RefDenialOriginServe {
		return stageToken{} // a person without a token
	}
	if !toSelf {
		return stageToken{missing: errNoCallerToken}
	}
	if tok == "" && src != nil {
		if own, err := src(ctx); err == nil { // the source's owner logs and counts a failed exchange
			tok = own
		}
	}
	if tok == "" {
		return stageToken{missing: errNoOwnToken}
	}
	return stageToken{value: tok, own: true}
}

// refuseWithoutCaller refuses item i of a stage whose token is missing
// (stageBearer). It returns true when it refused (the caller returns nil: a
// per-item error never cancels the stage, #313 C-A).
func (r *resolveRun) refuseWithoutCaller(gctx context.Context, sc *stageCtx, i int) bool {
	if sc.noCaller == nil {
		return false
	}
	call := sc.calls[i]
	msg := fmt.Sprintf("stage %q was not sent: %s (#1870)", sc.id, sc.noCaller.why)
	var accumVal any = msg
	if m, err := response.AsMap(response.New(http.StatusUnauthorized, errors.New(msg))); err == nil {
		accumVal = m
	}
	var itemErr error
	if !call.ContinueOnError {
		itemErr = &causedItemError{text: fmt.Sprintf("api %s item %d failed: %s", sc.id, i, msg), cause: sc.noCaller}
	}
	r.recordItemError(sc.dictMu, sc.itemErrs, sc.id, i, call.ErrorKey, accumVal, ownSample(msg), itemErr)
	cache.ExternalTouchedSinkFromContext(gctx).MarkCallerMissing()
	r.log.Debug("stage not sent: it needs a caller's token",
		slog.String("name", sc.id),
		slog.String("why", sc.noCaller.why),
		slog.String("origin", cache.RefDenialOrigin(gctx)),
		redact.PathAttr("path", call.Path),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName))
	return true
}
