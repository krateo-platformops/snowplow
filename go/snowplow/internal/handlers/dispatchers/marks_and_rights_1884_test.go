package dispatchers

// marks_and_rights_1884_test.go — #1884: a declined-external mark knows what its key was
// made of, so that it ends with the rights in it; and the served-objects observer when a
// stored answer has no dependency record.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestMarks1884_AMarkKnowsWhatItsKeyIsMadeOf(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	a1BuildTwoTenantWatcher(t)
	cache.ResetEngineDeclinedExternalSetForTest()
	t.Cleanup(cache.ResetEngineDeclinedExternalSetForTest)
	set := cache.EngineDeclinedExternalSet()
	_, key, _, _, inputs := s394Keys(t)
	mark := func(in *cache.ResolvedKeyInputs) {
		ctx := cache.WithSeedDeclinedExternalSet(cache.WithL1KeyContext(context.Background(), key), set)
		markDeclinedExternal(withDeclineUnit(ctx, declineUnit{inputs: in}), key)
	}
	mark(inputs)
	m, ok := set.MarksForTest()[key]
	if !ok || m.Inputs == nil || m.Inputs == inputs || cache.ComputeKey(*m.Inputs) != key {
		t.Fatalf("RED: marked %v, and its inputs do not give its key", ok)
	}

	// The rights changed while the answer was being built: the pass that ends such marks
	// has been by already.
	set.Unmark(key)
	moved := *inputs
	moved.RBACSubGen++
	mark(&moved)
	if set.Marked(key) {
		t.Fatal("RED: a key nobody derives any more is marked, and nothing ends that mark")
	}
}

// A stored answer without a record is served as always; the observer is told nothing,
// and nothing is logged about it.
func TestServedObserver_AnAnswerWithoutARecordTellsNothing(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			rec := registerServedRecorder(t)
			cache.ResetDepsForTest()
			t.Cleanup(cache.ResetDepsForTest)
			ctx := h1ReqCtx(h1User)
			key := e.warmCell(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n")})
			if n := len(cache.Deps().EdgesUnder(key)); n != 0 {
				t.Fatalf("PRECONDITION: the entry has %d records", n)
			}
			s1265Header(t, "a hit", e.serve(ctx, nil), "fresh")
			if calls := rec.settle(t); len(calls) != 0 {
				t.Fatalf("RED: the observer was told %v for an answer without a record", calls)
			}
		})
	}
}
