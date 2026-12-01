package cache

// put_verdict_1699_test.go — #1699: a resolve whose filters read the clock is
// never stored. Reason reads_clock on the shared Put-gate verdict.
//
//   R1  the verdict: reads_clock is permanent, beats an external touch and a stage
//       error, and the widget's external-TTL opt-in cannot turn it into a store.
//   R2  the mark rides the sinks: a child sink's mark reaches every parent, a
//       memo hit replays it, and the support/jq hook is wired to the sink.
//   R3  EVERY verdict-gated store write (found by reflection, so a new one is
//       driven too) refuses a reads_clock verdict and leaves the resident cell as
//       it was.
//   R4  the decline counter and the reads_clock latency.
//   R5  an external-TTL cell is evicted on a reads_clock decline.

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

func clockSinks(mark bool) PutGateSinks {
	g := freshSinks(nil, nil, nil)
	if mark {
		g.External.MarkReadsClock()
	}
	return g
}

func TestIssue1699_R1_VerdictReadsClock(t *testing.T) {
	// the reason string is the metric label
	if PutReasonReadsClock != "reads_clock" {
		t.Fatalf("reason = %q", PutReasonReadsClock)
	}
	v := PutGateVerdict(clockSinks(true), "widgets")
	if v.Store() || !v.Permanent() || v.Reason() != PutReasonReadsClock {
		t.Fatalf("a clock read: store=%v permanent=%v reason=%q, want a permanent reads_clock decline", v.Store(), v.Permanent(), v.Reason())
	}
	if got := PutGateVerdict(clockSinks(false), "widgets"); !got.Store() {
		t.Fatalf("control: a resolve that read no clock must store (reason %q)", got.Reason())
	}

	// precedence: beats a third-party external touch and a stage error (the
	// external-TTL opt-in only ever turns an external-ONLY decline into a store)
	g := clockSinks(true)
	g.External.BumpThirdParty()
	g.Stage.count.Store(1)
	v = PutGateVerdict(g, "widgets")
	if v.Reason() != PutReasonReadsClock || !v.Permanent() {
		t.Fatalf("clock + third-party touch + stage error: reason %q permanent=%v, want reads_clock", v.Reason(), v.Permanent())
	}
	// ...but a declared write is still first (it is never storable either, and says why)
	g.External.MarkDeclaredWrite()
	if got := PutGateVerdict(g, "widgets").Reason(); got != PutReasonDeclaredWrite {
		t.Fatalf("declared write + clock: reason %q, want declared_write", got)
	}

	// R1b — the external-TTL widget: a third-party touch alone IS stored by the
	// opt-in (control), the same resolve that also reads the clock is NOT.
	ext := freshSinks(nil, nil, nil)
	ext.External.BumpThirdParty()
	if ctl := PutGateVerdict(ext, "widgets").WithExternalTTL(true); !ctl.Store() || !ctl.ExternalTTL() {
		t.Fatalf("control: the external-TTL opt-in no longer stores a third-party touch (%+v)", ctl)
	}
	both := freshSinks(nil, nil, nil)
	both.External.BumpThirdParty()
	both.External.MarkReadsClock()
	bv := PutGateVerdict(both, "widgets").WithExternalTTL(true)
	if bv.Store() || bv.ExternalTTL() || bv.Reason() != PutReasonReadsClock {
		t.Fatalf("#1699 RED: external-TTL opt-in stored a clock-reading resolve (store=%v ttl=%v reason=%q)", bv.Store(), bv.ExternalTTL(), bv.Reason())
	}
	if bv.StorableUnderExternalTTL() {
		t.Fatal("#1699 RED: a reads_clock decline is reported storable under the external-TTL opt-in (it would keep the old cell)")
	}
}

func TestIssue1699_R2_MarkRidesTheSinks(t *testing.T) {
	// a child sink forwards to its parent: the nested RESTAction's mark reaches
	// the cell that embeds its output
	parentCtx, parent := WithExternalTouchedSink(context.Background())
	childCtx, child := WithChildPutGateSinks(parentCtx)
	child.External.MarkReadsClock()
	if !child.External.ReadsClock() || !ExternalTouchedSinkFromContext(parentCtx).ReadsClock() || parent.ReadsClock() != true {
		t.Fatalf("a mark on the child sink did not reach the parent: child=%v parent=%v", child.External.ReadsClock(), parent.ReadsClock())
	}
	// ...and not the other way (a widget's own clock read is not its RA's)
	p2Ctx, _ := WithExternalTouchedSink(context.Background())
	_, c2 := WithChildPutGateSinks(p2Ctx)
	ExternalTouchedSinkFromContext(p2Ctx).MarkReadsClock()
	if c2.External.ReadsClock() {
		t.Fatal("a parent's mark leaked into a child sink")
	}
	_ = childCtx

	// the jq hook is wired to the resolve's sink: running a program that reads the
	// clock under that ctx marks it, whatever context it executes on
	rctx, sink := WithExternalTouchedSink(context.Background())
	p, err := jqsupport.Compile(`(now|todate)`)
	if err != nil {
		t.Fatal(err)
	}
	for _, run := range []func() interface{ Next() (any, bool) }{
		func() interface{ Next() (any, bool) } { return p.RunDetached(rctx, nil) },
	} {
		it := run()
		for {
			if _, ok := it.Next(); !ok {
				break
			}
		}
	}
	if !sink.ReadsClock() {
		t.Fatal("#1699 RED: a detached run of a program that calls now did not mark the resolve's sink")
	}
	cleanCtx, cleanSink := WithExternalTouchedSink(context.Background())
	q, _ := jqsupport.Compile(`.a`)
	it := q.RunDetached(cleanCtx, map[string]any{"a": 1})
	for {
		if _, ok := it.Next(); !ok {
			break
		}
	}
	if cleanSink.ReadsClock() {
		t.Fatal("a program without now marked the sink")
	}

	// a memo hit replays the producer's mark onto the hitter (put_gate_effects.go)
	capCtx, capture := WithPutGateEffectsCapture(parentOnly())
	ExternalTouchedSinkFromContext(capCtx).MarkReadsClock()
	eff := capture.Effects()
	if !eff.ReadsClock {
		t.Fatal("the effects capture lost the clock mark")
	}
	hitCtx, hit := WithExternalTouchedSink(context.Background())
	eff.Replay(hitCtx)
	if !hit.ReadsClock() {
		t.Fatal("#1699 RED: a memo hit did not replay the producer's reads_clock mark onto the hitter")
	}
	if (PutGateEffects{}) != (PutGateEffects{ReadsClock: false}) || (PutGateEffects{ReadsClock: true}) == (PutGateEffects{}) {
		t.Fatal("PutGateEffects: ReadsClock must be part of the value's identity (Replay skips the zero value)")
	}
}

func parentOnly() context.Context {
	ctx, _ := WithExternalTouchedSink(context.Background())
	return ctx
}

// R3 — every verdict-gated write refuses a reads_clock verdict. The methods are
// found by reflection: a new exported write that takes a PutVerdict is driven
// without anyone listing it.
func TestIssue1699_R3_EveryGatedWriteRefusesAReadsClockVerdict(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(0, 0, time.Minute)
	verdict := PutGateVerdict(clockSinks(true), "restactions")
	if verdict.Store() {
		t.Fatal("SETUP: the verdict stores")
	}
	ctxType := reflect.TypeOf((*context.Context)(nil)).Elem()
	verdictType := reflect.TypeOf(PutVerdict{})
	st := reflect.TypeOf(c)
	driven := map[string]bool{}
	for i := 0; i < st.NumMethod(); i++ {
		m := st.Method(i)
		takesVerdict := false
		for j := 1; j < m.Type.NumIn(); j++ {
			if m.Type.In(j) == verdictType {
				takesVerdict = true
			}
		}
		if !takesVerdict {
			continue
		}
		in := ResolvedKeyInputs{CacheEntryClass: CacheEntryClassRAFullList, Namespace: "r1699", Name: m.Name}
		key := ComputeKey(in)
		inCopy := in
		seed := &ResolvedEntry{RawJSON: []byte(`{"items":[{"v":"resident"}]}`), Inputs: &inCopy}
		c.put(key, seed)
		before, ok := c.GetNoTouch(key)
		if !ok {
			t.Fatalf("SETUP: %s cell not resident", m.Name)
		}
		args := []reflect.Value{reflect.ValueOf(c)}
		for j := 1; j < m.Type.NumIn(); j++ {
			pt := m.Type.In(j)
			switch {
			case pt == ctxType:
				args = append(args, reflect.ValueOf(context.Background()))
			case pt == verdictType:
				args = append(args, reflect.ValueOf(verdict))
			case pt.Kind() == reflect.String && strings.Contains(m.Type.In(j).String(), "string") && j > 0 && len(args) <= 3:
				args = append(args, reflect.ValueOf(key))
			case pt == reflect.TypeOf(&ResolvedEntry{}):
				e := inCopy
				args = append(args, reflect.ValueOf(&ResolvedEntry{RawJSON: []byte(`{"items":[{"v":"REWRITE"}]}`), Inputs: &e}))
			case pt.Kind() == reflect.Uint64:
				args = append(args, reflect.ValueOf(c.CaptureGen(key)))
			case pt == reflect.TypeOf(ResolvedKeyInputs{}):
				args = append(args, reflect.ValueOf(in))
			case pt == reflect.TypeOf(map[string]any{}):
				args = append(args, reflect.ValueOf(map[string]any{"items": []any{map[string]any{"v": "REWRITE"}}}))
			case pt.Kind() == reflect.String:
				args = append(args, reflect.ValueOf(""))
			default:
				t.Fatalf("#1699: gated write %s has a parameter of type %s this enumeration cannot synthesize — extend it so the method is DRIVEN, never skipped", m.Name, pt)
			}
		}
		m.Func.Call(args)
		after, ok := c.GetNoTouch(key)
		if !ok || after != before || string(after.RawJSON) != string(before.RawJSON) {
			t.Errorf("#1699 RED: %s wrote through a reads_clock verdict (resident=%v)", m.Name, ok)
		}
		driven[m.Name] = true
	}
	for _, must := range []string{"PutResolved", "PutResolvedIfGen", "PutResolvedIfGenOutcome", "PutResolvedThenRemark",
		"PutResolvedEndingKnownStale", "ReplaceResolvedIfGen", "ReplaceResolvedIfGenRefresh",
		"PutRAFullList", "PutRAFullListIfGen", "PutRAFullListIfGenOutcome"} {
		if !driven[must] {
			t.Errorf("the enumeration did not find %s (found %v)", must, driven)
		}
	}
}

func TestIssue1699_R4_DeclineCounterAndLatency(t *testing.T) {
	v := PutGateVerdict(clockSinks(true), "widgets")
	ext := newExternalTouchedSink(nil)
	time.Sleep(15 * time.Millisecond) // the resolve takes a measurable time; the sleep IS the measured work
	before := PutDeclineStats()
	NotePutDecline(context.Background(), v, ext)
	NotePutDecline(context.Background(), PutGateVerdict(clockSinks(false), "widgets"), ext) // a store counts nothing
	after := PutDeclineStats()
	if d := after["reads_clock_total"] - before["reads_clock_total"]; d != 1 {
		t.Fatalf("reads_clock_total moved by %d, want 1 (a storing verdict counts nothing)", d)
	}
	if d := after["reads_clock_resolve_count"] - before["reads_clock_resolve_count"]; d != 1 {
		t.Fatalf("reads_clock_resolve_count moved by %d, want 1", d)
	}
	if d := after["reads_clock_resolve_ns_sum"] - before["reads_clock_resolve_ns_sum"]; d < int64(15*time.Millisecond) {
		t.Fatalf("reads_clock_resolve_ns_sum moved by %dns, want >= 15ms (latency since the resolve's sink was installed)", d)
	}
	if after["reads_clock_resolve_ns_max"] < int64(15*time.Millisecond) {
		t.Fatalf("reads_clock_resolve_ns_max = %d", after["reads_clock_resolve_ns_max"])
	}
	// the other reasons are keys too (a closed set, zeros included)
	for _, r := range PutDeclineReasons {
		if _, ok := after[string(r)+"_total"]; !ok {
			t.Errorf("reason %s missing from the stats map", r)
		}
	}
	// an inert (dry-run) resolve leaves no trace (#443)
	b2 := PutDeclineStats()
	NotePutDecline(WithInert(context.Background()), v, ext)
	if PutDeclineStats()["reads_clock_total"] != b2["reads_clock_total"] {
		t.Fatal("an inert resolve was counted")
	}
}

func TestIssue1699_R5_ReadsClockEvictsAnExternalTTLCell(t *testing.T) {
	g := freshSinks(nil, nil, nil)
	g.External.BumpThirdParty()
	ctl := PutGateVerdict(g, "widgets")
	g.External.MarkReadsClock()
	clock := PutGateVerdict(g, "widgets")

	// control: a third-party external decline of an external-TTL cell keeps it, its
	// own opt-in stores exactly that resolve
	c := u1255Store(t)
	u1255Put(t, c, u1255Resolve("k"), "k", `{"v":1}`, func(e *ResolvedEntry) { e.ExternalTTL = true })
	u1255Change()
	if c.EvictOnPermanentDecline(u1255Resolve("k"), ctl, "k") || !c.Has("k") {
		t.Fatal("control: an external decline evicted an external-TTL cell its own opt-in stores")
	}
	// a reads_clock decline proves the key unstorable whatever the opt-in: evicted
	if !c.EvictOnPermanentDecline(u1255Resolve("k"), clock, "k") || c.Has("k") {
		t.Fatal("#1699 RED: a reads_clock decline kept an external-TTL cell (its frozen now would be served until the TTL)")
	}
}
