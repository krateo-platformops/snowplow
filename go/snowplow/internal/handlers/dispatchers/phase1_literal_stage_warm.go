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
// waits for those types together, bounded like one Step 7 sync pass, and
// warms once more each kept call whose type synced. The cell is then
// resident before Ready (retryNotSyncedLiteralCalls).
//
// Nothing here knows a GVR, a page or a widget: the rule is a property of the
// stage.
package dispatchers

import (
	"context"
	"log/slog"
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
// synced, with that type. barrierWaited: the Step 7 barrier's last pass
// already waited on the type (cache.SyncBarrierWaitedOn); otherwise nothing
// has waited on it yet (the first round registered it, or something did after
// the barrier).
type notSyncedCall struct {
	call          literalCall
	gvr           schema.GroupVersionResource
	barrierWaited bool
}

// literalStagesResult is what one literal-stage warm did. Stages counts the
// literal stages of every RESTAction; calls the distinct calls among them;
// each call's first round ends warmed, not servable, not synced (dropped; no
// call sent to the apiserver) or in error. The second round: waitedTypes is
// how many types it waited on, unsyncedTypes how many not-synced types were
// still unsynced after it; confirmLate whether a discovery confirm was still
// running when the round stopped waiting, confirmBudget how long it waited for
// them after the sync wait (what was left of the first pass; zero when a
// waited type used the whole pass, so a confirmLate then means no time was
// left, not a slow discovery); retried counts the calls warmed again (their type
// was servable), retriedWarmed those the retry warmed, dropped the not-synced
// calls left cold (their type had not synced or was not servable, or ctx
// ended).
type literalStagesResult struct {
	restactions, stages, calls                 int
	warmed, notServable, notSynced, errorCalls int
	waitedTypes, unsyncedTypes                 int
	retried, retriedWarmed, dropped            int
	confirmLate                                bool
	confirmBudget                              time.Duration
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
				res.pending = append(res.pending, notSyncedCall{call: c, gvr: gvr, barrierWaited: cache.Global().SyncBarrierWaitedOn(gvr)})
			default:
				res.errorCalls++
			}
		}
	}
	res.elapsed = time.Since(start)
	return res
}

// retryNotSyncedLiteralCalls is the literal warm's SECOND ROUND (#1815 S-A),
// run after the full resolves, so their time is never spent behind it. A call
// dropped in the first round because its type's informer had not synced would
// leave its cell cold at Ready. Typically the first round itself registered
// the type (nothing else had), so the Step 7 barrier never waited for it.
//
//   - The types the barrier did not wait on are waited on ALL TOGETHER under
//     the barrier's own policy (cache.WaitInformersSynced: its per-pass
//     grace, its quiescence rule, its #1532 exit on a refused LIST). A type
//     whose LIST keeps failing costs one sync pass at most, never the
//     phase-1 budget, so the seed after the pass keeps its budget.
//   - The types the barrier's last pass waited on are not waited on again:
//     it gave up on those still unsynced.
//   - Each type not confirmed yet is confirmed as soon as it is seen synced,
//     during the wait (cache.TypeConfirmer): servability needs the type
//     confirmed, and the registration's own confirm runs asynchronously, so
//     it may land after the type synced. Discovery reads, not the stage's
//     call: at most two per handed-over type and one per group/version in
//     flight at a time, so bounded by the number of handed-over types; each
//     group/version on its own, so a hanging one holds up only its own
//     types. After the wait, the round
//     waits for the confirms only for what is left of the wait's first pass
//     (confirm_budget_ms): a hanging discovery cannot extend the round.
//   - Every call whose type is servable now is warmed once more, whatever
//     happened to the other types. The others are dropped, still without
//     being sent to the apiserver: their first customer read fills them.
//
// When ctx ends first, the pass ends as it always did.
func retryNotSyncedLiteralCalls(ctx, rctx context.Context, res *literalStagesResult) {
	if res == nil || len(res.pending) == 0 {
		return
	}
	start := time.Now()
	defer func() { res.retryElapsed = time.Since(start) }()
	rw := cache.Global()
	var toWait []schema.GroupVersionResource
	seen := map[schema.GroupVersionResource]struct{}{}
	for _, p := range res.pending {
		if _, dup := seen[p.gvr]; dup || p.barrierWaited {
			continue
		}
		seen[p.gvr] = struct{}{}
		toWait = append(toWait, p.gvr)
	}
	res.waitedTypes = len(toWait)
	confirmer := rw.NewTypeConfirmer(ctx)
	// The types the barrier waited on that have synced since: confirm now.
	for _, p := range res.pending {
		if p.barrierWaited && rw.IsSynced(p.gvr) {
			confirmer.Confirm(p.gvr)
		}
	}
	synced, passEnd := rw.WaitInformersSynced(ctx, toWait, confirmer.Confirm)
	unsynced := map[schema.GroupVersionResource]struct{}{}
	for _, p := range res.pending {
		if p.barrierWaited && !synced[p.gvr] && rw.IsSynced(p.gvr) {
			synced[p.gvr] = true
			confirmer.Confirm(p.gvr) // synced during the wait; a no-op if handed over above
		}
		if !synced[p.gvr] {
			unsynced[p.gvr] = struct{}{}
		}
	}
	res.unsyncedTypes = len(unsynced)
	// The confirms get what is left of the wait's first pass. Zero when a
	// waited type used the whole pass: then confirm_late means no time was
	// left, not a slow discovery (confirm_budget_ms says which).
	if left := time.Until(passEnd); left > 0 {
		res.confirmBudget = left
	}
	res.confirmLate = !confirmer.WaitUntil(ctx, passEnd)
	wctx := cache.WithDepGenSink(rctx)
	for _, p := range res.pending {
		if !synced[p.gvr] || !rw.IsServable(p.gvr) || ctx.Err() != nil {
			res.dropped++
			continue
		}
		res.retried++
		if out, _, _ := warmContentCallFn(wctx, p.call.path, p.call.headers); out == restactionsapi.ContentWarmed {
			res.retriedWarmed++
		}
	}
}

// logLiteralStages records the literal warm's times (literal_stages_ms: the
// first round; literal_stages_retry_ms: the second round, its sync wait, its
// discovery confirm and its retries) and emits its one log line, after the
// second round. The line is a WARN exactly when the second round left cells
// cold (a not-synced call dropped, or a retried call not warmed): production
// logs at WARN, and that is the case an operator needs to see. Counts only.
func logLiteralStages(ctx context.Context, res *literalStagesResult) {
	if res == nil {
		return
	}
	recordLiteralStagesTiming(ctx, res.elapsed, res.retryElapsed)
	level := slog.LevelInfo
	if res.dropped > 0 || res.retriedWarmed < res.retried {
		level = slog.LevelWarn
	}
	slog.Default().Log(ctx, level, "content.prewarm.literal_stages",
		slog.String("subsystem", "cache"),
		slog.Int("restactions", res.restactions),
		slog.Int("stages", res.stages),
		slog.Int("calls", res.calls),
		slog.Int("warmed", res.warmed),
		slog.Int("not_servable", res.notServable),
		slog.Int("not_synced", res.notSynced),
		slog.Int("error", res.errorCalls),
		slog.Int("waited_types", res.waitedTypes),
		slog.Int("unsynced_types", res.unsyncedTypes),
		slog.Int("retried", res.retried),
		slog.Int("retried_warmed", res.retriedWarmed),
		slog.Int("dropped", res.dropped),
		slog.Bool("confirm_late", res.confirmLate),
		slog.Int64("confirm_budget_ms", res.confirmBudget.Milliseconds()),
		slog.Int64("elapsed_ms", res.elapsed.Milliseconds()),
		slog.Int64("retry_ms", res.retryElapsed.Milliseconds()),
	)
}

type literalStagesTimingKey struct{}

// literalStagesTiming is where the literal warm records its two rounds' times
// (phase1WarmupWith's step timings).
type literalStagesTiming struct {
	first, retry *time.Duration
}

// withLiteralStagesTiming makes the literal-stage warm under ctx record its
// first round's time into *first and its second round's into *retry.
func withLiteralStagesTiming(ctx context.Context, first, retry *time.Duration) context.Context {
	return context.WithValue(ctx, literalStagesTimingKey{}, literalStagesTiming{first: first, retry: retry})
}

func recordLiteralStagesTiming(ctx context.Context, first, retry time.Duration) {
	tm, ok := ctx.Value(literalStagesTimingKey{}).(literalStagesTiming)
	if !ok {
		return
	}
	if tm.first != nil {
		*tm.first = first
	}
	if tm.retry != nil {
		*tm.retry = retry
	}
}
