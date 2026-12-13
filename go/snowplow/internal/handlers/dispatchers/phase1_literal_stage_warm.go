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
// resolve. Before the full resolves, the pass resolves, per RESTAction, a
// RESTAction holding only those stages, each on its own (no dependsOn, no
// filter: the cell is the call's answer, which neither changes). That runs the
// same content fill a customer's resolve runs, so each cell is written the way
// a customer's first resolve would write it: for a LIST, an incremental list
// cell kept current by the informer's events. One failing stage does not stop
// the others. The full resolves then hit those
// cells. Nothing here knows a GVR, a page or a widget: the rule is a property
// of the stage.
package dispatchers

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
)

// stageCallIsLiteral reports whether s's call is fully written in the
// RESTAction: a GET (the only verb the content cells hold) of an absolute path
// on this cluster (no endpointRef), with no template in its path, headers or
// payload, and no iterator. An access stage dials nothing and is excluded.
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

// literalStagesOf returns a RESTAction holding only cr's literal stages, each
// standing alone: dependsOn and filter dropped (neither changes the call), and
// continueOnError set, so one failing stage does not stop the others. nil when
// cr has none.
func literalStagesOf(cr *templatesv1.RESTAction) *templatesv1.RESTAction {
	if cr == nil {
		return nil
	}
	continueOnError := true
	var stages []*templatesv1.API
	for _, s := range cr.Spec.API {
		if !stageCallIsLiteral(s) {
			continue
		}
		c := *s
		c.DependsOn = nil
		c.Filter = nil
		c.ContinueOnError = &continueOnError
		stages = append(stages, &c)
	}
	if len(stages) == 0 {
		return nil
	}
	out := &templatesv1.RESTAction{TypeMeta: cr.TypeMeta, ObjectMeta: *cr.ObjectMeta.DeepCopy()}
	out.Spec.API = stages
	return out
}

// warmLiteralStages resolves the literal stages of every fetched RESTAction
// under rctx (the content pass's SA context). Best effort, like the pass: a
// failed resolve is counted and the warm goes on; ctx's end stops it.
func warmLiteralStages(ctx, rctx context.Context, fetched []fetchedRESTAction, authnNS string) {
	start := time.Now()
	var restactionsWithLiteral, stages, failed int
	for _, f := range fetched {
		if ctx.Err() != nil {
			break
		}
		lit := literalStagesOf(f.cr)
		if lit == nil {
			continue
		}
		restactionsWithLiteral++
		stages += len(lit.Spec.API)
		// #375 — a real dep-gen sink, as prewarmFetchedRESTAction installs.
		if _, err := restactionsResolveFn(cache.WithDepGenSink(rctx), restactions.ResolveOptions{
			In:      lit,
			SArc:    rcFromCtx(rctx),
			AuthnNS: authnNS,
			PerPage: -1,
			Page:    -1,
		}); err != nil {
			failed++
		}
	}
	slog.Default().Info("content.prewarm.literal_stages",
		slog.String("subsystem", "cache"),
		slog.Int("restactions", restactionsWithLiteral),
		slog.Int("stages", stages),
		slog.Int("failed", failed),
		slog.Int64("elapsed_ms", time.Since(start).Milliseconds()),
	)
}
