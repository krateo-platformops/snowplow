package cache

// refresh_not_asked_test.go: that the refresher left out a call of a third party reaches
// every resolve that uses the answer: the one that encloses it, and one that is served it
// from a memo.

import "testing"

func TestRefreshNotAsked_AnEnclosingResolveKnowsIt(t *testing.T) {
	ctx, outer := e912Fresh()
	child, g := WithChildPutGateSinks(ctx)
	if outer.ext.NotAsked() || g.External.NotAsked() {
		t.Fatal("SETUP: a new sink must not be marked")
	}
	ExternalTouchedSinkFromContext(child).MarkNotAsked()
	if !outer.ext.NotAsked() || !g.External.NotAsked() {
		t.Fatalf("RED: marked in the inner resolve %v, in the outer one %v", g.External.NotAsked(), outer.ext.NotAsked())
	}
	v := PutGateVerdict(PutGateSinksFromContext(ctx), "widgets")
	if v.Store() || !v.Permanent() || v.Reason() != PutReasonExternal || !v.StorableUnderExternalTTL() {
		t.Fatalf("RED: the outer answer lacks the call too: %+v", v)
	}
	if v.WithExternalTTL(true).Store() {
		t.Fatal("RED: the opt-in stores an answer that lacks what was not asked for")
	}
	var none *ExternalTouchedSink
	none.MarkNotAsked()
	if none.NotAsked() {
		t.Fatal("RED: no sink reads as marked")
	}
}

func TestRefreshNotAsked_AMemoHitReplaysIt(t *testing.T) {
	ctx, _ := e912Fresh()
	capCtx, capture := WithPutGateEffectsCapture(ctx)
	ExternalTouchedSinkFromContext(capCtx).MarkNotAsked()
	hitCtx, hit := e912Fresh()
	capture.Effects().Replay(hitCtx)
	if !hit.ext.NotAsked() || hit.ext.Count() != 1 || !hit.ext.OnlyThirdParty() {
		t.Fatalf("RED: the replay lost the mark (marked=%v, touches=%d, only third parties=%v)",
			hit.ext.NotAsked(), hit.ext.Count(), hit.ext.OnlyThirdParty())
	}
	freshCtx, fresh := e912Fresh()
	PutGateEffects{}.Replay(freshCtx)
	if fresh.ext.NotAsked() {
		t.Fatal("RED: an empty replay marked the resolve")
	}
}
