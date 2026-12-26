package cache

// no_caller_1870_test.go — #1870: that a stage was not sent for want of a caller
// reaches every resolve that uses the answer: the one that encloses it, and one
// that is served it from a memo.

import "testing"

func TestIssue1870_AnEnclosingResolveKnowsThatTheCallerWasMissing(t *testing.T) {
	ctx, outer := e912Fresh()
	child, g := WithChildPutGateSinks(ctx)
	if outer.ext.CallerMissing() || g.External.CallerMissing() {
		t.Fatal("SETUP: a new sink must not be marked")
	}
	StageErrorSinkFromContext(child).Bump("fwd", "not sent")
	ExternalTouchedSinkFromContext(child).MarkCallerMissing()
	if !outer.ext.CallerMissing() || !g.External.CallerMissing() {
		t.Fatalf("RED: marked in the inner resolve %v, in the outer one %v", g.External.CallerMissing(), outer.ext.CallerMissing())
	}
	if v := PutGateVerdict(PutGateSinksFromContext(ctx), "widgets"); v.Store() || !v.Permanent() {
		t.Fatalf("RED: the outer answer lacks the stage too: store=%v permanent=%v", v.Store(), v.Permanent())
	}
	var none *ExternalTouchedSink
	none.MarkCallerMissing()
	if none.CallerMissing() {
		t.Fatal("RED: no sink reads as marked")
	}
}

func TestIssue1870_AMemoHitReplaysThatTheCallerWasMissing(t *testing.T) {
	ctx, _ := e912Fresh()
	capCtx, capture := WithPutGateEffectsCapture(ctx)
	ExternalTouchedSinkFromContext(capCtx).MarkCallerMissing()
	hitCtx, hit := e912Fresh()
	capture.Effects().Replay(hitCtx)
	if !hit.ext.CallerMissing() || hit.ext.Count() != 1 {
		t.Fatalf("RED: the replay lost the mark (marked=%v, touches=%d)", hit.ext.CallerMissing(), hit.ext.Count())
	}
	freshCtx, fresh := e912Fresh()
	PutGateEffects{}.Replay(freshCtx)
	if fresh.ext.CallerMissing() {
		t.Fatal("RED: an empty replay marked the resolve")
	}
}
