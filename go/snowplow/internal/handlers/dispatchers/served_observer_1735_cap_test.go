package dispatchers

// served_observer_1735_cap_test.go — #1735 decision 6: a resident cell whose edge the tracker's
// DEPS_MAX_RECORDS cap dropped cannot be read back. The observer is told nothing for it, and ONE
// WARN per process says so: the tracker's dropped-records count and the words "served rule may
// miss an object", and no key, key hash, rule, object or identity.

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// A cell with no readable edge and NO dropped record is not a cap loss: no WARN.
func TestServedObserver_NoCapDropNoWarn(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			buf := captureDefaultSlogForTest(t, slog.LevelDebug)
			rec := registerServedRecorder(t)
			servedEdgesCapWarned.Store(false)
			t.Cleanup(func() { servedEdgesCapWarned.Store(false) })
			cache.ResetDepsForTest()
			t.Cleanup(cache.ResetDepsForTest)
			ctx := h1ReqCtx(h1User)
			key, handle, inputs := e.key(t, ctx)
			putFixture(handle, key, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n"), Inputs: inputs})
			if cache.Deps().Stats().RecordDroppedCap != 0 {
				t.Fatal("setup: the cap must not have dropped anything")
			}
			s1265Header(t, "a hit", e.serve(ctx, nil), "fresh")
			rec.settle(t)
			if strings.Contains(buf.String(), "served rule may miss an object") {
				t.Fatalf("WARN without a cap drop: %s", buf.String())
			}
		})
	}
}

func TestServedObserver_CapDroppedEdgeWarnsOncePerProcessWithoutKeyOrIdentity(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			buf := captureDefaultSlogForTest(t, slog.LevelDebug)
			rec := registerServedRecorder(t)
			servedEdgesCapWarned.Store(false)
			t.Cleanup(func() { servedEdgesCapWarned.Store(false) })
			// A tracker of one record, already full: the warmed cell's edges are dropped at the cap.
			t.Setenv("DEPS_MAX_RECORDS", "1")
			cache.ResetDepsForTest()
			t.Cleanup(cache.ResetDepsForTest)
			ctx := h1ReqCtx(h1User)
			cache.Deps().Record(ctx, "some-other-key", gvr1735, h1NS, "filler")
			key := e.warmWithEdge(t, ctx, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":1}` + "\n")})
			dropped := cache.Deps().Stats().RecordDroppedCap
			if len(cache.Deps().EdgesUnder(key)) != 0 || dropped == 0 {
				t.Fatalf("setup: the cell must have lost its edges to the cap (edges=%d dropped=%d)",
					len(cache.Deps().EdgesUnder(key)), dropped)
			}
			for i := 0; i < 3; i++ {
				s1265Header(t, "a hit", e.serve(ctx, nil), "fresh")
			}
			if calls := rec.settle(t); len(calls) != 0 {
				t.Fatalf("the observer was told %v for a cell with no readable edge", calls)
			}
			var lines []string
			for _, l := range strings.Split(buf.String(), "\n") {
				if strings.Contains(l, "served rule may miss an object") {
					lines = append(lines, l)
				}
			}
			if len(lines) != 1 {
				t.Fatalf("want exactly one WARN per process, got %d: %v", len(lines), lines)
			}
			l := lines[0]
			if !strings.Contains(l, `"level":"WARN"`) || !strings.Contains(l, `"dropped_records":`) {
				t.Errorf("the WARN must be level WARN and carry dropped_records: %s", l)
			}
			for _, banned := range []string{key, h1User, obj1735, tg.crName} {
				if banned != "" && strings.Contains(l, banned) {
					t.Errorf("the WARN names %q: %s", banned, l)
				}
			}
		})
	}
}
