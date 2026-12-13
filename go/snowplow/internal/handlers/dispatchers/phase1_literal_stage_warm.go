// phase1_literal_stage_warm.go — #1815 S1: the boot warm of every LITERAL
// stage of every harvested RESTAction.
//
// THE GAP. The content pass (runContentPrewarmPass) warms a RESTAction's cells
// by resolving the whole RESTAction. Three things stop that resolve before a
// stage it holds is called:
//   - the RESTAction needs request extras (#1477: a templated endpointRef the
//     no-extras resolve cannot render) — it is not resolved at all;
//   - an earlier stage fails — the resolve stops at the failing stage;
//   - the phase-1 budget runs out — the remaining RESTActions are not resolved.
//
// The per-identity seed skips the same needs-extras RESTActions (#113,
// hasTemplatedEndpointRef). So a plain cluster-scope LIST stage in such a
// RESTAction reached its first customer cold, who paid a full informer fill.
// The Step 7.5 roster removed with the collapse used to cover it (with a PLAIN
// cell, which went stale).
//
// THE WARM. A stage whose call is written out in full in the RESTAction (a GET
// of a literal path on this cluster, nothing templated, no iterator) needs no
// request input and no other stage's output: its call is the same for every
// resolve. Before the full resolves, the pass hands each DISTINCT such call
// once to the content layer (api.WarmContentCall),
// which fills its cell through the same content fill a customer's resolve
// runs: for a LIST, an incremental list cell kept current by the informer's
// events. The full resolves then hit those cells.
//
// The warm is not a resolve (second review of #1815):
//   - each distinct call is warmed once, however many RESTActions share it
//     (distinct by the content it reads: api.ContentWarmKey);
//   - a call the content layer cannot answer from the informer (GVR not
//     servable, sensitive, metadata-only, a query it cannot reproduce) is
//     dropped: a warm exists only to fill cells, and an apiserver answer is
//     not stored. The warm never sends the stage's call to the apiserver. It
//     may start the type's informer (its LIST and WATCH, plus one discovery
//     confirm for a LIST), as a customer's first read of the type would; the
//     sensitive-resource gate comes before that, so no Secret informer starts;
//   - no nested resolve for resolve:true (the raw object's cell is warmed; the
//     nested object's own stages are warmed by its own harvested entry), and
//     no filter.
//
// TWO ROUNDS (#1815 S-A, third review). A call whose type nothing else had
// registered finds the informer it has just started unsynced, and is dropped.
// The Step 7 barrier waited only for the informers registered before it, so
// nothing would wait for this one. The first round runs before the full
// resolves and keeps those calls; after the full resolves, the second round
// waits for each such type to sync, bounded by the phase-1 budget, and warms
// each kept call once more. The cell is then resident before Ready.
//
// Nothing here knows a GVR, a page or a widget: the rule is a property of the
// stage.
package dispatchers

import (
	"context"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// stageCallIsLiteral reports whether s's call is fully written in the
// RESTAction: a GET (the only verb the content cells hold) of an absolute path
// on this cluster (no endpointRef; a path that is not "/"-rooted names another
// server), with no template in its path, headers or payload, and no iterator.
// An access stage dials nothing and is excluded. resolve:true does not exclude
// a stage: the warm fills the raw call's cell and never runs the nested
// resolve (WarmContentCall is not a resolve).
func stageCallIsLiteral(s *templatesv1.API) bool {
	if s == nil || s.EndpointRef != nil || s.Access != nil {
		return false
	}
	if s.DependsOn != nil && s.DependsOn.Iterator != nil {
		return false
	}
	if s.Verb != nil && !strings.EqualFold(*s.Verb, http.MethodGet) {
		return false
	}
	if !strings.HasPrefix(s.Path, "/") || isTemplated(s.Path) {
		return false
	}
	for _, h := range s.Headers {
		if isTemplated(h) {
			return false
		}
	}
	return s.Payload == nil || !isTemplated(*s.Payload)
}

// literalCall is one literal stage's call: the content key's inputs (path,
// with its query) and the headers the informer pivot reads.
type literalCall struct {
	path    string
	headers []string
}

// key identifies the content the call reads (#1815 N-3,
// api.ContentWarmKey): two calls that read the same cell are warmed once.
func (c literalCall) key() string {
	return restactionsapi.ContentWarmKey(c.path, c.headers)
}

// literalCallsOf returns the calls of cr's literal stages, in stage order.
func literalCallsOf(cr *templatesv1.RESTAction) []literalCall {
	if cr == nil {
		return nil
	}
	var out []literalCall
	for _, s := range cr.Spec.API {
		if stageCallIsLiteral(s) {
			out = append(out, literalCall{path: s.Path, headers: s.Headers})
		}
	}
	return out
}

// notSyncedCall is a literal call dropped because its type's informer had not
// synced (the first round registered it), with the type it waits on.
type notSyncedCall struct {
	call literalCall
	gvr  schema.GroupVersionResource
}

// literalStagesResult is what one literal-stage warm did. Stages counts the
// literal stages of every RESTAction; calls the distinct calls among them;
// each call's first round ends warmed, not servable, not synced (dropped; no
// call sent to the apiserver) or in error. Retried counts the not-synced calls
// warmed again after their type synced, retriedWarmed those the retry warmed.
type literalStagesResult struct {
	restactions, stages, calls                 int
	warmed, notServable, notSynced, errorCalls int
	retried, retriedWarmed                     int
	elapsed, retryElapsed                      time.Duration
	pending                                    []notSyncedCall
}

// warmContentCallFn is the content-warm seam (production: api.WarmContentCall).
var warmContentCallFn = restactionsapi.WarmContentCall

// warmLiteralStages is the literal warm's FIRST ROUND: it warms each distinct
// literal call of the fetched RESTActions once, under rctx (the content pass's
// SA context), before the full resolves. Best effort, like the pass: an error
// is counted and the warm goes on; ctx's end stops it. A call whose type's
// informer has not synced is kept (res.pending) for retryNotSyncedLiteralCalls,
// which runs after the full resolves.
func warmLiteralStages(ctx, rctx context.Context, fetched []fetchedRESTAction) *literalStagesResult {
	start := time.Now()
	res := &literalStagesResult{}
	seen := map[string]struct{}{}
	wctx := cache.WithDepGenSink(rctx) // #375 — a real dep-gen sink, as the full resolves install
	for _, f := range fetched {
		if ctx.Err() != nil {
			break
		}
		calls := literalCallsOf(f.cr)
		if len(calls) == 0 {
			continue
		}
		res.restactions++
		res.stages += len(calls)
		for _, c := range calls {
			if ctx.Err() != nil {
				break
			}
			k := c.key()
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			res.calls++
			switch out, gvr, _ := warmContentCallFn(wctx, c.path, c.headers); out {
			case restactionsapi.ContentWarmed:
				res.warmed++
			case restactionsapi.ContentNotServable:
				res.notServable++
			case restactionsapi.ContentNotSynced:
				res.notSynced++
				res.pending = append(res.pending, notSyncedCall{call: c, gvr: gvr})
			default:
				res.errorCalls++
			}
		}
	}
	res.elapsed = time.Since(start)
	return res
}

// retryNotSyncedLiteralCalls is the literal warm's SECOND ROUND (#1815 S-A),
// run after the full resolves. A call dropped in the first round because its
// type's informer had not synced — a type nothing else registered, whose
// informer the first round itself started, so the Step 7 sync barrier never
// waited for it — would leave its cell cold at Ready. Here the pass waits for
// each such type to sync (WaitForGVRSync: false at once for a type that is not
// registered, early on a terminal LIST refusal), bounded by ctx, the phase-1
// budget, as the Step 7 barrier is; then it warms each dropped call once more.
// The full resolves ran first, so their time is not spent behind this wait.
// When ctx ends first, the pass ends as it always did: what is left is filled
// by its first customer read.
func retryNotSyncedLiteralCalls(ctx, rctx context.Context, res *literalStagesResult) {
	if res == nil || len(res.pending) == 0 {
		return
	}
	start := time.Now()
	defer func() { res.retryElapsed = time.Since(start) }()
	// One wait per distinct type. A wait that ends unsynced (budget out, LIST
	// refused, type not registered) does not stop the retry: the retried call
	// is then dropped again, still without being sent to the apiserver.
	waited := map[schema.GroupVersionResource]struct{}{}
	for _, p := range res.pending {
		if _, done := waited[p.gvr]; done {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		waited[p.gvr] = struct{}{}
		cache.Global().WaitForGVRSync(ctx, p.gvr, phase1Remaining(ctx))
	}
	wctx := cache.WithDepGenSink(rctx)
	for _, p := range res.pending {
		if ctx.Err() != nil {
			return
		}
		res.retried++
		if out, _, _ := warmContentCallFn(wctx, p.call.path, p.call.headers); out == restactionsapi.ContentWarmed {
			res.retriedWarmed++
		}
	}
}

// phase1Remaining is ctx's remaining time: the bound of a wait that must end
// with the phase-1 budget. A ctx without a deadline is bounded by its
// cancellation alone, as the Step 7 barrier is.
func phase1Remaining(ctx context.Context) time.Duration {
	if dl, ok := ctx.Deadline(); ok {
		return time.Until(dl)
	}
	return time.Duration(math.MaxInt64)
}

// logLiteralStages records the literal warm's time (literal_stages_ms: both
// rounds) and emits its one log line, after the second round.
func logLiteralStages(ctx context.Context, res *literalStagesResult) {
	if res == nil {
		return
	}
	recordLiteralStagesTiming(ctx, res.elapsed+res.retryElapsed)
	slog.Default().Info("content.prewarm.literal_stages",
		slog.String("subsystem", "cache"),
		slog.Int("restactions", res.restactions),
		slog.Int("stages", res.stages),
		slog.Int("calls", res.calls),
		slog.Int("warmed", res.warmed),
		slog.Int("not_servable", res.notServable),
		slog.Int("not_synced", res.notSynced),
		slog.Int("error", res.errorCalls),
		slog.Int("retried", res.retried),
		slog.Int("retried_warmed", res.retriedWarmed),
		slog.Int64("elapsed_ms", res.elapsed.Milliseconds()),
		slog.Int64("retry_ms", res.retryElapsed.Milliseconds()),
	)
}

type literalStagesTimingKey struct{}

// withLiteralStagesTiming makes the literal-stage warm under ctx record its
// elapsed time into *d (phase1WarmupWith's step timings).
func withLiteralStagesTiming(ctx context.Context, d *time.Duration) context.Context {
	return context.WithValue(ctx, literalStagesTimingKey{}, d)
}

func recordLiteralStagesTiming(ctx context.Context, elapsed time.Duration) {
	if d, ok := ctx.Value(literalStagesTimingKey{}).(*time.Duration); ok && d != nil {
		*d = elapsed
	}
}
