package api

import (
	"context"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// An answer that was given at once from a copy known to be old is replaced outside any refresh
// from the queue. The old copy did not hold the object of a wrong decision, and the one that
// replaces it does: that goes through the check of the marks (cache/marks_check.go).
func TestMarksStored_TheReplacementOfAnAnswerFromAnOldCopy(t *testing.T) {
	f := newD2Fixture(t)
	const key = "dep-marks"
	_, sink := cache.WithStaleServeSink(cache.WithL1KeyContext(r1Ctx(), key), key, "restactions", "")
	if sink == nil {
		t.Fatal("SETUP: no sink")
	}
	cache.RegisterRefreshFunc("restactions", func(ctx context.Context, k string, in cache.ResolvedKeyInputs) error {
		ctx = cache.WithL1KeyContext(ctx, k)
		f.store.ReplaceResolvedIfGenRefresh(ctx, fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: []byte(`{"fresh":true}`), Inputs: &in}, f.store.CaptureGen(k))
		return nil
	})
	store := func(stale bool) {
		t.Helper()
		if !f.store.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{
			RawJSON:      []byte(`{"fresh":false}`),
			Inputs:       &cache.ResolvedKeyInputs{CacheEntryClass: "restactions", Namespace: "d2", Name: key},
			StaleDerived: stale,
		}) {
			t.Fatal("SETUP: the store refused the answer")
		}
	}
	var mu sync.Mutex
	var out strings.Builder
	was := slog.Default()
	t.Cleanup(func() { slog.SetDefault(was) })
	slog.SetDefault(slog.New(slog.NewJSONHandler(&lockingWriter{mu: &mu, b: &out}, &slog.HandlerOptions{Level: slog.LevelWarn})))
	before := cache.MarksCheckForTest()
	since := func() map[string]uint64 {
		got := map[string]uint64{}
		for name, n := range cache.MarksCheckForTest() {
			if n > before[name] {
				got[name] = n - before[name]
			}
		}
		return got
	}

	store(false)
	cache.MarkLeftOutForTest(key, r1FsaGVR)
	store(true)
	if got := since(); len(got) != 0 {
		t.Errorf("RED: an answer from an old copy decides about the marks: %v", got)
	}
	if !replaceStaleDependentOnce(sink) {
		t.Fatal("SETUP: the answer was not replaced")
	}
	if got, want := since(), map[string]uint64{"refreshes_total": 1, "wrong": 1}; !reflect.DeepEqual(got, want) {
		t.Errorf("RED: the answer that replaces it: %v, want %v", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	if n := strings.Count(out.String(), `"outcome":"wrong"`); n != 1 {
		t.Errorf("RED: %d lines about it, want 1", n)
	}
}
