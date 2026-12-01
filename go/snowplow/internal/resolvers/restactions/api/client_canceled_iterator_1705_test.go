package api

// client_canceled_iterator_1705_test.go — #1705 review B1: the iterator path
// (jqsupport.IterateValues) keeps a context error, so a cancelled request is
// not an iterator failure: one DEBUG line, no ERROR, no stage error, no sink
// bump, no stage outcome. A real iterator failure still fails the stage.

import (
	"context"
	"errors"
	"strings"
	"testing"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/utils/ptr"
)

func c1705IterAPI(iter string) *templates.API {
	return &templates.API{Name: "s", DependsOn: &templates.Dependency{Name: "up", Iterator: ptr.To(iter)}}
}

func TestIssue1705_Iterator_CancelledRequestIsNotAStageFailure(t *testing.T) {
	dict := map[string]any{"up": map[string]any{"items": []any{map[string]any{"a": "x"}}}}
	const q = `[.up.items[] | .a | ascii_downcase]`

	// stagePlanElements: the error keeps its identity, one DEBUG, nothing loud.
	ctx, rec := c1705Ctx(true)
	_, iterErr := stagePlanElements(ctx, rec.logger(), c1705IterAPI(q), dict)
	if !errors.Is(iterErr, context.Canceled) {
		t.Fatalf("#1705 RED: iterErr=%v, want context.Canceled preserved", iterErr)
	}
	if loud := rec.loud(); len(loud) != 0 {
		t.Fatalf("#1705 RED: a cancelled request logged WARN/ERROR: %q", loud)
	}
	if rec.debugCanceled() != 1 {
		t.Fatalf("want exactly one client_canceled DEBUG line, got %d: %q", rec.debugCanceled(), rec.lines)
	}

	// planStage: no stage error sample, no sink bump, no stage outcome.
	ctx2, rec2 := c1705Ctx(true)
	ctx2, sink := cache.WithStageErrorSink(ctx2)
	r := &resolveRun{ctx: ctx2, log: rec2.logger(), dict: dict, stageErrSink: sink, outcomes: newStageOutcomes()}
	r.outcomes.register([]string{"s"})
	elems, ok := r.planStage(ctx2, "s", c1705IterAPI(q))
	if ok || elems != nil {
		t.Fatalf("a cancelled plan dispatched something: ok=%v elems=%v", ok, elems)
	}
	if sink.Count() != 0 || r.outcomes.failed("s") || len(r.dict) != 1 {
		t.Fatalf("#1705 RED: stage error recorded for a cancelled request: sink=%d failed=%v dict=%v", sink.Count(), r.outcomes.failed("s"), r.dict)
	}
	if loud := rec2.loud(); len(loud) != 0 {
		t.Fatalf("#1705 RED: planStage logged WARN/ERROR: %q", loud)
	}

	// Control: the same stage, a live request, a REAL iterator failure
	// (keys on a string) fails the stage loudly with its class.
	ctx3, rec3 := c1705Ctx(false)
	ctx3, sink3 := cache.WithStageErrorSink(ctx3)
	r3 := &resolveRun{ctx: ctx3, log: rec3.logger(), dict: map[string]any{"up": "text"}, stageErrSink: sink3, outcomes: newStageOutcomes()}
	r3.outcomes.register([]string{"s"})
	if _, ok := r3.planStage(ctx3, "s", c1705IterAPI(`.up | keys`)); ok {
		t.Fatalf("control: a failing iterator planned a request")
	}
	joined := strings.Join(rec3.loud(), "\n")
	if sink3.Count() != 1 || !r3.outcomes.failed("s") || !strings.Contains(joined, "unable to execute iterator") || rec3.debugCanceled() != 0 {
		t.Fatalf("control: sink=%d failed=%v loud=%q", sink3.Count(), r3.outcomes.failed("s"), rec3.loud())
	}
}
