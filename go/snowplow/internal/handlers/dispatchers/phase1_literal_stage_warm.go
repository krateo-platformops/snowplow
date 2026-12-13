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
// (verb + path + headers) once to the content layer (api.WarmContentCall),
// which fills its cell through the same content fill a customer's resolve
// runs: for a LIST, an incremental list cell kept current by the informer's
// events. The full resolves then hit those cells.
//
// The warm is not a resolve (second review of #1815):
//   - each distinct call is warmed once, however many RESTActions share it;
//   - a call the content layer cannot answer from the informer (GVR not
//     servable, sensitive, metadata-only, a query it cannot reproduce) is
//     dropped, never dialled: a warm exists only to fill cells, and an
//     apiserver answer is not stored;
//   - no nested resolve for resolve:true (the raw object's cell is warmed; the
//     nested object's own stages are warmed by its own harvested entry), no
//     filter, no discovery hop.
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

// key identifies the call (verb + path + headers; the verb is always GET).
func (c literalCall) key() string {
	return http.MethodGet + "\x00" + c.path + "\x00" + strings.Join(c.headers, "\x00")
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

// literalStagesResult is what one literal-stage warm did. Stages counts the
// literal stages of every RESTAction; calls the distinct calls among them;
// each call ends warmed, not servable (dropped, no dial) or in error.
type literalStagesResult struct {
	restactions, stages, calls      int
	warmed, notServable, errorCalls int
	elapsed                         time.Duration
}

// warmContentCallFn is the content-warm seam (production: api.WarmContentCall).
var warmContentCallFn = restactionsapi.WarmContentCall

// warmLiteralStages warms each distinct literal call of the fetched
// RESTActions once, under rctx (the content pass's SA context). Best effort,
// like the pass: an error is counted and the warm goes on; ctx's end stops it.
// The elapsed time is recorded into the phase-1 step timings when ctx carries
// the recorder (literal_stages_ms).
func warmLiteralStages(ctx, rctx context.Context, fetched []fetchedRESTAction) literalStagesResult {
	start := time.Now()
	var res literalStagesResult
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
			switch out, _ := warmContentCallFn(wctx, c.path, c.headers); out {
			case restactionsapi.ContentWarmed:
				res.warmed++
			case restactionsapi.ContentNotServable:
				res.notServable++
			default:
				res.errorCalls++
			}
		}
	}
	res.elapsed = time.Since(start)
	recordLiteralStagesTiming(ctx, res.elapsed)
	slog.Default().Info("content.prewarm.literal_stages",
		slog.String("subsystem", "cache"),
		slog.Int("restactions", res.restactions),
		slog.Int("stages", res.stages),
		slog.Int("calls", res.calls),
		slog.Int("warmed", res.warmed),
		slog.Int("not_servable", res.notServable),
		slog.Int("error", res.errorCalls),
		slog.Int64("elapsed_ms", res.elapsed.Milliseconds()),
	)
	return res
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
