package cache

// certain_stage_errors_test.go: the sinks' side of the rule that an answer is stored
// when every stage error is certain.
//
//	S1  the sample names the first failure that is not certain; when all are, the first.
//	S2  the same through a child sink and through a replay.
//	S3  a refused read is counted on the child and on its parent, and both verdicts store.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/redact"
)

func certainSample(s *StageErrorSink) string {
	stage, _ := s.Sample()
	return stage
}

func TestCertainStageErrors_S1_SampleIsTheFirstFailureThatIsNotCertain(t *testing.T) {
	s := &StageErrorSink{}
	s.BumpCertain("certain-1", redact.OwnSample("a"))
	s.BumpCertain("certain-2", redact.OwnSample("b"))
	if got := certainSample(s); got != "certain-1" {
		t.Fatalf("all failures are certain: the sample is %q, want the first", got)
	}
	s.Bump("other-1", "c")
	if got := certainSample(s); got != "other-1" {
		t.Fatalf("the sample is %q, want the failure that is not certain", got)
	}
	s.Bump("other-2", "d")
	s.BumpCertain("certain-3", redact.OwnSample("e"))
	if got := certainSample(s); got != "other-1" {
		t.Fatalf("the sample is %q, want the FIRST failure that is not certain", got)
	}
	if s.Count() != 5 {
		t.Fatalf("%d stage errors counted, want 5: a certain one counts like any other", s.Count())
	}
}

func TestCertainStageErrors_S2_ReplayAndChildKeepTheRule(t *testing.T) {
	prodCtx, prod := e912Fresh()
	capCtx, capture := WithPutGateEffectsCapture(prodCtx)
	StageErrorSinkFromContext(capCtx).BumpCertain("certain", redact.OwnSample("a"))
	StageErrorSinkFromContext(capCtx).Bump("other", "b")
	if got := certainSample(prod.stage); got != "other" {
		t.Fatalf("through a child sink the sample is %q, want other", got)
	}
	if e := capture.Effects(); e.StageSampleStage != "other" || e.StageSampleCertain {
		t.Fatalf("the capture holds %q (certain=%v), want other", e.StageSampleStage, e.StageSampleCertain)
	}

	onlyCtx, _ := e912Fresh()
	onlyCtx, only := WithPutGateEffectsCapture(onlyCtx)
	StageErrorSinkFromContext(onlyCtx).BumpCertain("certain", redact.OwnSample("a"))
	hitCtx, hit := e912Fresh()
	only.Effects().Replay(hitCtx)
	StageErrorSinkFromContext(hitCtx).Bump("own", "c")
	if got := certainSample(hit.stage); got != "own" {
		t.Fatalf("a replayed certain failure kept the sample %q over the resolve's own failure", got)
	}
}

func TestCertainStageErrors_S3_ARefusedReadCountsOnChildAndParent(t *testing.T) {
	ctx, outer := e912Fresh()
	childCtx, child := WithChildPutGateSinks(ctx)
	StageErrorSinkFromContext(childCtx).BumpCertain("read", redact.OwnSample("a"))
	PerIdentityForbiddenSinkFromContext(childCtx).BumpRefused()
	if child.Forbidden.Refused() != 1 || outer.forb.Refused() != 1 || outer.forb.Stage() != 0 {
		t.Fatalf("refused: child %d parent %d (parent's denials %d), want 1, 1, 0",
			child.Forbidden.Refused(), outer.forb.Refused(), outer.forb.Stage())
	}
	for name, g := range map[string]PutGateSinks{"child": child, "parent": PutGateSinksFromContext(ctx)} {
		if v := PutGateVerdict(g, "restactions"); !v.Store() || !v.DenialOnly() {
			t.Errorf("%s: verdict %+v, want a store with certain stage errors", name, v)
		}
	}
	var none *PerIdentityForbiddenSink
	none.BumpRefused()
	if none.Refused() != 0 || none.Certain() != 0 || PerIdentityForbiddenSinkFromContext(context.Background()) != nil {
		t.Error("a missing sink must count nothing")
	}
}
