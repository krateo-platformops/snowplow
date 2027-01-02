// marks_check_test.go — what comes of a refresh that no mark but "leave_out" ones caused:
// a wrong one is found every time, and one that proves nothing is never counted as fine.
package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

const mcKey = "L1_marks_check"

// mcHarness is a stored part with a real refresher, a real watcher and an oracle that says
// that its person may not see any object.
func mcHarness(t *testing.T) (*mcEnv, *auditHarness) {
	t.Helper()
	h := newAuditHarness(t)
	t.Cleanup(SetDirtyMarkWatchedForTest(func(gvr schema.GroupVersionResource) bool { return gvr == h.gvr }))
	e := &mcEnv{t: t, d: h.d, allowed: map[string]bool{}, class: "c1"}
	e.oracle()
	narrowCreate(t, h.rw, h.dyn, h.gvr, narrowObj(h.gvr, "a", "p0", "n0"))
	waitQueueIdle(t, harnessWaitBound)
	in := mcInputs(mcKey)
	in.CacheEntryClass = "widgets"
	if !h.store.put(mcKey, &ResolvedEntry{RawJSON: h.body(t), Inputs: in}) {
		t.Fatalf("SETUP: the store refused the part")
	}
	e.part(mcKey, map[DepKey]RightsVerdict{narrowDK(h.gvr): RightsFiltered(mcFilter)})
	return e, h
}

// mcChecked waits for n refreshes of the part and until each has its outcome, and returns
// all outcomes. Their sum must be the number of refreshes that had a mark to look at.
func mcChecked(t *testing.T, h *auditHarness, n int64) map[string]uint64 {
	t.Helper()
	h.waitRefreshed(t, mcKey, n)
	waitQueueIdle(t, harnessWaitBound)
	var got map[string]uint64
	for end := time.Now().Add(harnessWaitBound); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		got = MarksCheckForTest()
		sum := uint64(0)
		for name, v := range got {
			if name != "refreshes_total" {
				sum += v
			}
		}
		if sum == got["refreshes_total"] && RefresherWorkSnapshot().Outstanding == 0 {
			delete(got, "refreshes_total")
			return got
		}
	}
	t.Fatalf("RED: the outcomes do not add up to the refreshes: %v", got)
	return nil
}

func mcLog(t *testing.T) *lockedBuffer819 {
	t.Helper()
	logged, prev := &lockedBuffer819{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logged, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return logged
}

// noteMarksCheck is a write by hand: put says whether the store took next, where prior was.
func noteMarksCheck(ctx context.Context, key string, prior, next *ResolvedEntry, put PutOutcome) {
	if put.Stored() {
		noteMarksWrite(marksWrite{ctx: ctx, key: key, prior: prior, next: next})
	}
}

// mcLines are the lines about answers that are others than before.
func mcLines(logged *lockedBuffer819) (lines []string) {
	for _, line := range strings.Split(logged.String(), "\n") {
		if strings.Contains(line, "deps.marks_by_rights.different") {
			lines = append(lines, line)
		}
	}
	return lines
}

// The oracle says "no" and the part shows what changed: that is a wrong decision, and each
// of them is counted and logged. What changes nothing is fine.
func TestMarksCheck_AWrongDecisionIsFoundEveryTime(t *testing.T) {
	_, h := mcHarness(t)
	logged := mcLog(t)
	const trials = 25
	for i := int64(1); i <= trials; i++ {
		narrowUpdate(t, h.dyn, h.gvr, "a", setAnn("n"+strings.Repeat("x", int(i))))
		mcChecked(t, h, 2*i-1)
		narrowUpdate(t, h.dyn, h.gvr, "a", setPhase("p"+strings.Repeat("x", int(i))))
		if got, want := mcChecked(t, h, 2*i), map[string]uint64{"same": uint64(i), "wrong": uint64(i)}; !reflect.DeepEqual(got, want) {
			t.Fatalf("RED: after %d changes that are not in the answer and %d that are: %v, want %v", i, i, got, want)
		}
	}
	lines := 0
	for _, line := range mcLines(logged) {
		lines++
		for _, want := range []string{`"outcome":"wrong"`, `"kind":"change"`, `"reason":"leave_out"`, `"entry_class":"widgets"`, `"key_hash":"` + mcKey, h.gvr.Resource + " change: 1"} {
			if !strings.Contains(line, want) {
				t.Errorf("RED: the line does not say %s: %s", want, line)
			}
		}
		for _, secret := range []string{"someone", narrowNS, "pxx", "a=p"} {
			if strings.Contains(line, secret) {
				t.Errorf("RED: the line names a person, an object or an answer (%q): %s", secret, line)
			}
		}
	}
	if lines != trials {
		t.Errorf("RED: %d lines for %d wrong decisions", lines, trials)
	}
}

// A refresh that stored nothing leaves its causes to the next one: what the next answer
// holds more than the old one may come from either. Somebody waits for that next refresh
// (RightsAwaited), so its own mark is one to make. But that mark explains no other answer: a
// mistake before it has an outcome of its own, and its line.
func TestMarksCheck_ARefreshThatStoresNothingKeepsItsCauses(t *testing.T) {
	e, h := mcHarness(t)
	logged := mcLog(t)
	step := func(what string, refreshes int64, check, control map[string]uint64, awaited uint64, lines int) {
		t.Helper()
		e.want(what, mcChecked(t, h, refreshes), check)
		followed := MarksControlForTest()
		delete(followed, "refreshes_total")
		e.want(what+", the control", followed, control)
		if got := RightsMarksForTest()["awaited"]; got != awaited {
			t.Errorf("RED: %s: %d marks for a refresh that somebody waits for, want %d", what, got, awaited)
		}
		if got := mcLines(logged); len(got) != lines {
			t.Errorf("RED: %s: the log says %q, want %d lines", what, got, lines)
		}
	}
	none := map[string]uint64{}
	h.decline.Store(mcKey, true)
	e.allowed["things/"+narrowNS] = true
	narrowUpdate(t, h.dyn, h.gvr, "a", setPhase("p1")) // a mark that is needed
	kept := map[string]uint64{"not_stored": 1}
	step("it is not one to look at", 1, none, kept, 0, 0)

	e.allowed["things/"+narrowNS] = false
	narrowUpdate(t, h.dyn, h.gvr, "a", setAnn("n1"))
	control := map[string]uint64{"not_stored": 1, "different_after_failed": 1}
	step("the next refresh is for that one too", 2, none, control, 1, 0)

	h.decline.Store(mcKey, true)
	narrowUpdate(t, h.dyn, h.gvr, "a", setPhase("p2")) // the oracle is wrong about this one
	step("one that stored nothing", 3, map[string]uint64{"not_stored": 1}, control, 1, 0)

	narrowUpdate(t, h.dyn, h.gvr, "a", setAnn("n2"))
	step("the next one shows it", 4, map[string]uint64{"not_stored": 1, "wrong_after_failed": 1}, control, 2, 1)
	if got, want := mcPublished("check_different"), map[string]uint64{"total": 1, "with_other_mark": 0, "without_other_mark": 1}; !reflect.DeepEqual(got, want) {
		t.Errorf("RED: other answers than before: %v, want %v", got, want)
	}
	for _, line := range mcLines(logged) {
		for _, want := range []string{`"outcome":"wrong_after_failed"`, `"after_failed":true`, h.gvr.Resource + " change: 1"} {
			if !strings.Contains(line, want) {
				t.Errorf("RED: the line of the mark that was waiting does not say %s: %s", want, line)
			}
		}
	}
}

// The same by hand, without a mark that somebody waits for: whichever cause the refresh that
// stored nothing had, the next outcome is that of both together.
func TestMarksCheck_ACauseOutlivesARefreshThatStoresNothing(t *testing.T) {
	const a, b = `{"x":1}`, `{"x":2}`
	for _, c := range []struct {
		name        string
		first, then string // the cause of each refresh: l one that could be left out, o any other
		next        string // what the second one stores
		want        map[string]uint64
		marks       map[string]uint64 // behind the outcomes; those of "not_stored" wait on
		line        string            // "" none
	}{
		{"first another cause", "o", "l", b, map[string]uint64{"refreshes_total": 1, "undecided_other_mark": 1},
			map[string]uint64{"undecided_other_mark": 1}, ""},
		{"first another cause, and the same answer", "o", "l", a, map[string]uint64{"refreshes_total": 1, "undecided_other_mark": 1},
			map[string]uint64{"undecided_other_mark": 1}, ""},
		{"then another cause", "l", "o", b, map[string]uint64{"refreshes_total": 2, "not_stored": 1, "undecided_other_mark": 1},
			map[string]uint64{"undecided_other_mark": 1}, ""},
		{"both could be left out", "l", "l", b, map[string]uint64{"refreshes_total": 2, "not_stored": 1, "wrong_after_failed": 1},
			map[string]uint64{"wrong_after_failed": 2}, "wrong_after_failed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			logged := mcLog(t)
			e := newMCEnv(t)
			e.part(mcKey, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
			seen := e.d.seenOf(mcKey)
			prior := &ResolvedEntry{RawJSON: []byte(a), CreatedAt: time.Now(), Inputs: mcInputs(mcKey)}
			refresh := func(cause, next string, put PutOutcome) {
				if cause == "o" {
					seen.enqueued()
				} else {
					seen.enqueueAs(&markNote{side: sideLeaveOut, cell: e.d.markCellOf(sideLeaveOut, mcGVR, rightsChange),
						event: depEventKey{gvr: mcGVR, namespace: "ns-a", name: "x"}, decoded: prior.CreatedAt.Add(time.Second), seq: mcSeq}, seen.enqueued)
				}
				ctx, check := beginMarksCheck(context.Background(), mcKey)
				noteMarksCheck(ctx, mcKey, prior, &ResolvedEntry{RawJSON: []byte(next), Inputs: mcInputs(mcKey)}, put)
				check.end()
			}
			refresh(c.first, b, PutRefused)
			refresh(c.then, c.next, PutChanged)
			if got := MarksCheckForTest(); !reflect.DeepEqual(got, c.want) {
				t.Errorf("RED: %s: %v, want %v", c.name, got, c.want)
			}
			marks := map[string]uint64{}
			for outcome, n := range mcPublished("check_marks") {
				if n > 0 {
					marks[outcome] = n
				}
			}
			if !reflect.DeepEqual(marks, c.marks) {
				t.Errorf("RED: %s: the marks behind the outcomes: %v, want %v", c.name, marks, c.marks)
			}
			lines := mcLines(logged)
			if c.line == "" && len(lines) != 0 || c.line != "" && (len(lines) != 1 || !strings.Contains(lines[0], `"outcome":"`+c.line+`"`)) {
				t.Errorf("RED: %s: the log says %q, want one line with %q", c.name, lines, c.line)
			}
		})
	}
}

// mcSeq is the number of the event behind the marks of mcOnce.
const mcSeq = 10

// mcOnce is one refresh by hand: causes come, it begins, during runs, and it stores.
type mcOnce struct {
	// causes, in order: l one that could be left out, a one of somebody who may see the
	// object, o any other, x one like l that reached no queue; g only asks again for what is
	// marked already, and f does so after a refresh has failed.
	causes string
	prior  string // "" none
	next   string
	before bool           // the object was decoded before the old answer was stored
	never  bool           // nobody knows when it was decoded
	copied *ResolvedEntry // the answer is cut from this stored one …
	covers []DepKey       // … which depends on these
	part   *RightsPart
	during func(ds *depSet)
	put    PutOutcome
}

func mcRefreshOnce(t *testing.T, c mcOnce) map[string]uint64 {
	t.Helper()
	e := newMCEnv(t)
	e.part(mcKey, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
	dsI, _ := e.d.reverse.Load(mcKey)
	ds := dsI.(*depSet)
	stored := time.Now()
	decoded := stored.Add(time.Second)
	if c.before {
		decoded = stored.Add(-time.Second)
	}
	if c.never {
		decoded = time.Time{}
	}
	for _, cause := range c.causes {
		side := sideLeaveOut
		if cause == 'a' {
			side = sideControl
		}
		note := &markNote{side: side, cell: e.d.markCellOf(side, mcGVR, rightsChange),
			event: depEventKey{gvr: mcGVR, namespace: "ns-a", name: "x"}, decoded: decoded, seq: mcSeq}
		switch cause {
		case 'o':
			ds.seen.enqueued()
		case 'x':
			ds.seen.enqueueAs(note, func() {})
		case 'g', 'f':
			ds.seen.enqueueAs(&markNote{again: true, failed: cause == 'f', event: depEventKey{gvr: mcGVR, namespace: "ns-a", name: "y"}, seq: mcSeq}, ds.seen.enqueued)
		default:
			ds.seen.enqueueAs(note, ds.seen.enqueued)
		}
	}
	ctx, check := beginMarksCheck(context.Background(), mcKey)
	ctx = WithDepGenSink(ctx)
	ds.rights.mu.Lock()
	if ds.rights.known = c.part != nil; c.part != nil {
		ds.rights.part = *c.part
	}
	ds.rights.mu.Unlock()
	if c.copied != nil {
		noteMarksCopy(ctx, "a list", c.copied, c.covers)
	}
	if c.during != nil {
		c.during(ds)
	}
	var prior *ResolvedEntry
	if c.prior != "" {
		prior = &ResolvedEntry{RawJSON: []byte(c.prior), CreatedAt: stored, Inputs: mcInputs(mcKey)}
	}
	noteMarksCheck(ctx, "another key", prior, prior, PutChanged) // a part inside this one
	noteMarksCheck(ctx, mcKey, prior, &ResolvedEntry{RawJSON: []byte(c.next), Inputs: mcInputs(mcKey)}, c.put)
	check.end()
	return MarksCheckForTest()
}

// mcPublished is one group of numbers as it is published.
func mcPublished(group string) map[string]uint64 {
	return MarksByRightsExpvar().(map[string]any)[group].(map[string]uint64)
}

// Each refresh has one outcome. One with another answer is counted as such, whatever the
// outcome is, and writes one line unless it had another cause as well.
func TestMarksCheck_EveryOutcome(t *testing.T) {
	const a, b = `{"x":1}`, `{"x":2}`
	elsewhere := schema.GroupVersionResource{Group: "x.krateo.io", Version: "v1", Resource: "xs"}
	waits := func(k depEventKey, processing bool) func(*depSet) {
		return func(*depSet) {
			w := depWatchSingleton()
			w.maskMu.Lock()
			defer w.maskMu.Unlock()
			if processing {
				w.processing = map[depEventKey]struct{}{k: {}}
				return
			}
			w.queued = map[schema.GroupVersionResource]map[depEventKey]struct{}{k.gvr: {k: {}}}
		}
	}
	own := depEventKey{gvr: mcGVR, namespace: "ns-a", name: "x"}
	other := depEventKey{gvr: mcGVR, namespace: "ns-b", name: "y"}
	for _, c := range []struct {
		name string
		once mcOnce
		want string // "" none
		line bool
	}{
		{"the same answer", mcOnce{causes: "l", prior: a, next: a, put: PutIdentical}, "same", false},
		{"the same answer, written anew", mcOnce{causes: "ll", prior: a, next: a, put: PutChanged}, "same", false},
		{"another answer", mcOnce{causes: "l", prior: a, next: b, put: PutChanged}, "wrong", true},
		{"another answer, and the part says nothing special", mcOnce{causes: "l", prior: a, next: b, part: &RightsPart{}, put: PutChanged}, "wrong", true},
		{"the clock", mcOnce{causes: "l", prior: a, next: b, part: &RightsPart{Clock: true}, put: PutChanged}, "changed_by_time", true},
		{"outside data", mcOnce{causes: "l", prior: a, next: b, part: &RightsPart{Unwatched: true}, put: PutChanged}, "changed_by_outside_data", true},
		{"a call failed", mcOnce{causes: "l", prior: a, next: b, part: &RightsPart{Failed: true}, put: PutChanged}, "changed_by_outside_data", true},
		{"mixed, the same answer", mcOnce{causes: "lo", prior: a, next: a, put: PutIdentical}, "undecided_other_mark", false},
		{"mixed, the other one first", mcOnce{causes: "ol", prior: a, next: a, put: PutIdentical}, "undecided_other_mark", false},
		{"mixed, another answer", mcOnce{causes: "lol", prior: a, next: b, put: PutChanged}, "undecided_other_mark", false},
		{"mixed with one that is allowed", mcOnce{causes: "la", prior: a, next: b, put: PutChanged}, "undecided_other_mark", false},
		{"only asked for again, another answer", mcOnce{causes: "lg", prior: a, next: b, put: PutChanged}, "wrong", true},
		{"only asked for again, the same answer", mcOnce{causes: "lg", prior: a, next: a, put: PutIdentical}, "undecided_other_mark", false},
		{"a refresh had failed", mcOnce{causes: "lf", prior: a, next: b, put: PutChanged}, "wrong_after_failed", true},
		{"a refresh had failed, and the same answer", mcOnce{causes: "lf", prior: a, next: a, put: PutIdentical}, "undecided_other_mark", false},
		{"a refresh had failed, and mixed", mcOnce{causes: "lfo", prior: a, next: b, put: PutChanged}, "undecided_other_mark", false},
		{"a refresh had failed, and the clock", mcOnce{causes: "lf", prior: a, next: b, part: &RightsPart{Clock: true}, put: PutChanged}, "changed_by_time", true},
		{"a refresh had failed, and its next mark is still in hand", mcOnce{causes: "lf", prior: a, next: b,
			during: waits(depEventKey{gvr: mcGVR, namespace: "ns-a", name: "y"}, true), put: PutChanged}, "wrong_after_failed", true},
		{"asked for again meanwhile", mcOnce{causes: "l", prior: a, next: b, during: func(ds *depSet) {
			ds.seen.enqueueAs(&markNote{again: true}, ds.seen.enqueued)
		}, put: PutChanged}, "wrong", true},
		{"the old answer may hold it", mcOnce{causes: "l", before: true, prior: a, next: a, put: PutIdentical}, "undecided_already_in", false},
		{"nobody knows when it could be read", mcOnce{causes: "l", never: true, prior: a, next: a, put: PutIdentical}, "undecided_already_in", false},
		{"an old event and another answer", mcOnce{causes: "l", before: true, prior: a, next: b, put: PutChanged}, "wrong", true},
		{"another cause came meanwhile", mcOnce{causes: "l", prior: a, next: b, during: func(ds *depSet) { ds.seen.enqueued() }, put: PutChanged}, "undecided_on_its_way", true},
		{"an event waits", mcOnce{causes: "l", prior: a, next: b, during: waits(other, false), put: PutChanged}, "undecided_on_its_way", true},
		{"an event is in hand", mcOnce{causes: "l", prior: a, next: b, during: waits(other, true), put: PutChanged}, "undecided_on_its_way", true},
		{"the same object changed again", mcOnce{causes: "l", prior: a, next: b, during: waits(own, false), put: PutChanged}, "undecided_on_its_way", true},
		{"its own event is still in hand", mcOnce{causes: "l", prior: a, next: b, during: waits(own, true), put: PutChanged}, "wrong", true},
		{"an event of no concern waits", mcOnce{causes: "l", prior: a, next: b, during: waits(depEventKey{gvr: elsewhere, name: "z"}, false), put: PutChanged}, "wrong", true},
		{"a type comes", mcOnce{causes: "l", prior: a, next: b, during: waits(depEventKey{gvr: crdGVR, name: "z"}, false), put: PutChanged}, "undecided_on_its_way", true},
		{"nothing to compare with", mcOnce{causes: "l", next: b, put: PutChanged}, "no_earlier_answer", false},
		{"the key left the store", mcOnce{causes: "l", prior: a, next: b, during: func(ds *depSet) { ds.gone.Store(true) }, put: PutChanged}, "no_earlier_answer", false},
		{"nothing was stored", mcOnce{causes: "l", prior: a, next: b, put: PutRefused}, "not_stored", false},
		{"only asked for again", mcOnce{causes: "gf", prior: a, next: b, put: PutChanged}, "", false},
		{"only other causes", mcOnce{causes: "oo", prior: a, next: b, put: PutChanged}, "", false},
		{"only one that is allowed", mcOnce{causes: "a", prior: a, next: b, put: PutChanged}, "", false},
		{"one that reached no queue, and another", mcOnce{causes: "xo", prior: a, next: b, put: PutChanged}, "", false},
		{"no cause at all", mcOnce{prior: a, next: b, put: PutChanged}, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			logged := mcLog(t)
			want, different := map[string]uint64{}, map[string]uint64{"total": 0, "with_other_mark": 0, "without_other_mark": 0}
			if c.want != "" {
				want = map[string]uint64{"refreshes_total": 1, c.want: 1}
			}
			switch {
			case c.line:
				different["total"], different["without_other_mark"] = 1, 1
			case c.want == "undecided_other_mark" && c.once.next != c.once.prior:
				different["total"], different["with_other_mark"] = 1, 1
			}
			if got := mcRefreshOnce(t, c.once); !reflect.DeepEqual(got, want) {
				t.Errorf("RED: %v, want %v", got, want)
			}
			if got := mcPublished("check_different"); !reflect.DeepEqual(got, different) {
				t.Errorf("RED: other answers than before: %v, want %v", got, different)
			}
			lines := mcLines(logged)
			if !c.line && len(lines) != 0 || c.line && (len(lines) != 1 || !strings.Contains(lines[0], `"outcome":"`+c.want+`"`)) {
				t.Errorf("RED: the log says %q, want one line with %q: %t", lines, c.want, c.line)
			}
		})
	}
}

// An answer that is cut from a stored list which may not hold the change yet never looked at
// the change: it is undecided, also when it is the same as before.
func TestMarksCheck_AnAnswerFromAnOlderCopyProvesNothing(t *testing.T) {
	const a, b = `{"x":1}`, `{"x":2}`
	begun := func(seq uint64) *ResolvedEntry { return &ResolvedEntry{resolveStart: seq, hasResolveStart: true} }
	elsewhere := DepKey{GVR: schema.GroupVersionResource{Group: "x.krateo.io", Version: "v1", Resource: "xs"}, Name: listWildcard}
	list := []DepKey{elsewhere, mcInNS}
	for _, c := range []struct {
		name string
		once mcOnce
		want string
	}{
		{"begun before the change", mcOnce{causes: "l", next: a, copied: begun(mcSeq - 1), covers: list}, "undecided_older_copy"},
		{"begun after it", mcOnce{causes: "l", next: a, copied: begun(mcSeq), covers: list}, "same"},
		{"nobody knows when it was begun", mcOnce{causes: "l", next: a, copied: &ResolvedEntry{}, covers: list}, "undecided_older_copy"},
		{"begun before, and it has no such objects", mcOnce{causes: "l", next: a, copied: begun(mcSeq - 1), covers: []DepKey{elsewhere}}, "same"},
		{"nobody knows what it has", mcOnce{causes: "l", next: a, copied: begun(mcSeq - 1)}, "undecided_older_copy"},
		{"begun before, and another answer", mcOnce{causes: "l", next: b, copied: begun(mcSeq - 1), covers: list}, "undecided_older_copy"},
		{"begun before, and another cause", mcOnce{causes: "lo", next: a, copied: begun(mcSeq - 1), covers: list}, "undecided_other_mark"},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.once.prior, c.once.put = a, PutChanged
			if got, want := mcRefreshOnce(t, c.once), map[string]uint64{"refreshes_total": 1, c.want: 1}; !reflect.DeepEqual(got, want) {
				t.Errorf("RED: %v, want %v", got, want)
			}
			want := uint64(0)
			if c.once.next != a {
				want = 1
			}
			if got := mcPublished("check_different")["total"]; got != want {
				t.Errorf("RED: %d other answers than before, want %d", got, want)
			}
		})
	}
}

// One change marks a page and the full list it is cut from. Which of the two is refreshed
// first decides whether the page's answer says anything.
func TestMarksCheck_APageBeforeItsFullListIsUndecided(t *testing.T) {
	for _, c := range []struct {
		name  string
		order []string
		want  map[string]uint64
	}{
		{"the page first", []string{"page", "full"}, map[string]uint64{"refreshes_total": 2, "undecided_older_copy": 1, "same": 1}},
		{"the full list first", []string{"full", "page"}, map[string]uint64{"refreshes_total": 2, "same": 2}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newMCEnv(t)
			ResetResolvedCacheForTest()
			t.Cleanup(ResetResolvedCacheForTest)
			store := ResolvedCache()
			if store == nil {
				t.Fatalf("SETUP: no store")
			}
			e.d.SetStore(store)
			e.d.SetRefreshHook(func(key string, gvr schema.GroupVersionResource) {
				e.rec.hook(key, gvr)
				e.d.seenOf(key).enqueued() // as the refresher's hook does
			})
			compute := func(key string) { // the first time, and as the refresher does
				ctx, _ := e.begin(key, false, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
				ctx, check := beginMarksCheck(ctx, key)
				gen := store.CaptureGen(key)
				if key == "page" {
					if _, ok := ServeCell(ctx, store, "full", false, e.d.EdgesUnder("full")...); !ok {
						t.Fatalf("SETUP: the full list is not stored")
					}
				}
				if !store.putIfGen(ctx, key, &ResolvedEntry{RawJSON: []byte(`{"rows":[]}`), Inputs: mcInputs(key)}, gen) {
					t.Fatalf("SETUP: the store refused %s", key)
				}
				check.end()
			}
			compute("full")
			compute("page")
			got := e.eventWith(2, objExists, &eventMask{membership: true, decoded: time.Now()}, 0)
			e.want("both could be left out", got, map[string]uint64{"leave_out": 2})
			for _, key := range c.order {
				compute(key)
			}
			e.want("the check", MarksCheckForTest(), c.want)
		})
	}
}

// A full list can itself hold a part of another stored list, and a page is then cut from a cut.
// The full list was computed after the change, and it is the other list that did not hold it
// yet: neither the full list nor its page looked at the change.
func TestMarksCheck_APageOfAListThatWasCutFromAnOlderOneIsUndecided(t *testing.T) {
	from := map[string]string{"page": "full", "full": "other"}
	for _, c := range []struct {
		name  string
		order []string
		want  map[string]uint64
	}{
		{"the other list last", []string{"full", "page", "other"}, map[string]uint64{"refreshes_total": 3, "undecided_older_copy": 2, "same": 1}},
		{"the other list first", []string{"other", "full", "page"}, map[string]uint64{"refreshes_total": 3, "same": 3}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newMCEnv(t)
			ResetResolvedCacheForTest()
			t.Cleanup(ResetResolvedCacheForTest)
			store := ResolvedCache()
			if store == nil {
				t.Fatalf("SETUP: no store")
			}
			e.d.SetStore(store)
			e.d.SetRefreshHook(func(key string, gvr schema.GroupVersionResource) {
				e.rec.hook(key, gvr)
				e.d.seenOf(key).enqueued() // as the refresher's hook does
			})
			compute := func(key string) {
				ctx, _ := e.begin(key, false, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
				ctx, check := beginMarksCheck(ctx, key)
				gen := store.CaptureGen(key)
				if list := from[key]; list != "" {
					if _, ok := ServeCell(ctx, store, list, false, e.d.EdgesUnder(list)...); !ok {
						t.Fatalf("SETUP: %s is not stored", list)
					}
				}
				in := mcInputs(key)
				if key != "page" {
					in.CacheEntryClass = CacheEntryClassRAFullList
				}
				if !store.putIfGen(ctx, key, &ResolvedEntry{RawJSON: []byte(`{"rows":[]}`), Inputs: in}, gen) {
					t.Fatalf("SETUP: the store refused %s", key)
				}
				check.end()
			}
			for _, key := range []string{"other", "full", "page"} {
				compute(key)
			}
			if entry, ok := store.GetNoTouch("full"); !ok || len(entry.olderCopies) != 0 {
				t.Errorf("RED: nothing changed yet, and the full list says that it was cut from an old one")
			}
			got := e.eventWith(3, objExists, &eventMask{membership: true, decoded: time.Now()}, 0)
			e.want("all could be left out", got, map[string]uint64{"leave_out": 3})
			for _, key := range c.order {
				compute(key)
			}
			e.want("the check", MarksCheckForTest(), c.want)
			if entry, ok := store.GetNoTouch("page"); !ok || len(entry.olderCopies) != 0 {
				t.Errorf("RED: nothing is cut from a page, and it remembers %d older copies", len(entry.olderCopies))
			}
		})
	}
}

// A list that is cut from its own earlier answer, over and over, remembers one older copy of
// itself and not one for each time.
func TestMarksCheck_AListThatIsCutFromItselfRemembersOneOlderCopy(t *testing.T) {
	e := newMCEnv(t)
	ResetResolvedCacheForTest()
	t.Cleanup(ResetResolvedCacheForTest)
	store := ResolvedCache()
	if store == nil {
		t.Fatalf("SETUP: no store")
	}
	e.d.SetStore(store)
	for i := range 6 {
		if i > 0 {
			e.eventWith(1, objExists, &eventMask{membership: true, decoded: time.Now()}, 0)
		}
		ctx, _ := e.begin("self", false, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
		gen := store.CaptureGen("self")
		if _, ok := ServeCell(ctx, store, "self", false, e.d.EdgesUnder("self")...); ok != (i > 0) {
			t.Fatalf("SETUP: the list is stored: %t", ok)
		}
		in := mcInputs("self")
		in.CacheEntryClass = CacheEntryClassRAFullList
		if !store.putIfGen(ctx, "self", &ResolvedEntry{RawJSON: []byte(`{"rows":[]}`), Inputs: in}, gen) {
			t.Fatalf("SETUP: the store refused the list")
		}
		entry, ok := store.GetNoTouch("self")
		if !ok {
			t.Fatalf("SETUP: the list is not stored")
		}
		if n := len(entry.olderCopies); n != min(i, 1) {
			t.Fatalf("RED: after %d changes the list remembers %d older copies of itself, want %d", i, n, min(i, 1))
		}
	}

	a, b := DepKey{Name: "a"}, DepKey{Name: "b"}
	one := marksCopy{key: "k", start: 5, known: true, covers: []DepKey{a}}
	for _, c := range []struct{ other, want marksCopy }{
		{marksCopy{key: "k", start: 3, known: true, covers: []DepKey{b, a}}, marksCopy{key: "k", start: 3, known: true, covers: []DepKey{a, b}}},
		{marksCopy{key: "k", start: 9, covers: []DepKey{a}}, marksCopy{key: "k", start: 5, covers: []DepKey{a}}},
		{marksCopy{key: "k", start: 9, known: true}, marksCopy{key: "k", start: 5, known: true}},
	} {
		if got := one.and(c.other); !reflect.DeepEqual(got, c.want) {
			t.Errorf("RED: %+v and %+v are %+v, want %+v", one, c.other, got, c.want)
		}
	}
}

// The marks of people who may see the object are followed in the same way, and apart: how
// often their answers differ says how often a mistake would be seen. They write no line.
func TestMarksCheck_TheControlSaysHowOftenAMistakeWouldShow(t *testing.T) {
	const a, b = `{"x":1}`, `{"x":2}`
	for _, c := range []struct {
		name string
		once mcOnce
		want string // "" none
	}{
		{"the change does not show", mcOnce{causes: "a", next: a}, "same"},
		{"it shows", mcOnce{causes: "a", next: b}, "different"},
		{"it may have been in already", mcOnce{causes: "a", next: a, before: true}, "undecided_already_in"},
		{"the answer is cut from an older list", mcOnce{causes: "a", next: a, copied: &ResolvedEntry{}}, "undecided_older_copy"},
		{"another cause", mcOnce{causes: "ao", next: b}, "undecided_other_mark"},
		{"another cause came meanwhile", mcOnce{causes: "a", next: b, during: func(ds *depSet) { ds.seen.enqueued() }}, "undecided_on_its_way"},
		{"one that could be left out is another cause", mcOnce{causes: "la", next: b}, "undecided_other_mark"},
		{"only one that could be left out", mcOnce{causes: "l", next: b}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			logged := mcLog(t)
			c.once.prior, c.once.put = a, PutChanged
			check, want := mcRefreshOnce(t, c.once), map[string]uint64{}
			if c.want != "" {
				want = map[string]uint64{"refreshes_total": 1, c.want: 1}
			}
			if got := MarksControlForTest(); !reflect.DeepEqual(got, want) {
				t.Errorf("RED: the control says %v, want %v", got, want)
			}
			if !strings.Contains(c.once.causes, "l") && (len(check) != 0 || len(mcLines(logged)) != 0) {
				t.Errorf("RED: the control counts as a check: %v, %q", check, mcLines(logged))
			}
		})
	}
}

// Every outcome is also there by type of object and kind of change, with the number of
// marks it stands for.
func TestMarksCheck_TheOutcomesByTypeAndKind(t *testing.T) {
	e := newMCEnv(t)
	e.d.SetRefreshHook(func(key string, gvr schema.GroupVersionResource) {
		e.rec.hook(key, gvr)
		e.d.seenOf(key).enqueued() // as the refresher's hook does
	})
	e.part("k", map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
	refresh := func(next string) {
		ctx, check := beginMarksCheck(context.Background(), "k")
		noteMarksCheck(ctx, "k", &ResolvedEntry{RawJSON: []byte(`{"x":1}`), CreatedAt: time.Now().Add(-time.Hour)},
			&ResolvedEntry{RawJSON: []byte(next), Inputs: mcInputs("k")}, PutChanged)
		check.end()
	}
	event := func(state objectState, membership bool) {
		t.Helper()
		e.eventWith(1, state, &eventMask{membership: membership, decoded: time.Now()}, 0)
	}
	n := func(outcome string, n uint64) map[string]uint64 { return map[string]uint64{outcome: n} }
	none := map[string]uint64{}
	event(objExists, false)
	event(objExists, false)
	event(objExists, true)
	refresh(`{"x":1}`)
	event(objAbsent, true)
	refresh(`{"x":2}`)
	e.allowed["things/ns-a"] = true
	event(objExists, false)
	refresh(`{"x":2}`)
	gvr := mcGVR.String()
	for group, want := range map[string][]MarksByTypeRow{
		"check_by_type": {
			{GVR: gvr, Kind: "change", Events: 2, Compared: 1, Made: 2, Most: 1, Refreshes: n("same", 1), Different: none, Marks: n("same", 2)},
			{GVR: gvr, Kind: "create", Events: 1, Compared: 1, Made: 1, Most: 1, Refreshes: n("same", 1), Different: none, Marks: n("same", 1)},
			{GVR: gvr, Kind: "delete", Events: 1, Compared: 1, Made: 1, Most: 1, Refreshes: n("wrong", 1), Different: n("wrong", 1), Marks: n("wrong", 1)},
		},
		"control_by_type": {{GVR: gvr, Kind: "change", Events: 1, Compared: 1, Made: 1, Most: 1, Refreshes: n("different", 1), Different: n("different", 1), Marks: n("different", 1)}},
	} {
		if got := MarksByRightsExpvar().(map[string]any)[group]; !reflect.DeepEqual(got, want) {
			t.Errorf("RED: %s is %+v, want %+v", group, got, want)
		}
	}
	marks := map[string]uint64{}
	for outcome, n := range mcPublished("check_marks") {
		if n > 0 {
			marks[outcome] = n
		}
	}
	e.want("the marks behind the outcomes", marks, map[string]uint64{"same": 3, "wrong": 1})
	unwatched := schema.GroupVersionResource{Group: "x.krateo.io", Version: "v1", Resource: "xs"}
	if got := e.d.markCellOf(sideLeaveOut, unwatched, rightsChange).typeName(); got != dmGVROther {
		t.Errorf("RED: a type that is not watched is counted as %s, want %s", got, dmGVROther)
	}
}

// One change that marks many parts is one try of the decision, not many: the changes are
// counted apart from the marks, by type and kind, and whether their marks were looked at yet
// or not. One whose marks are all needed is not among them.
func TestMarksCheck_OneChangeIsOneEventHoweverManyPartsItMarks(t *testing.T) {
	e := newMCEnv(t)
	reads := map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)}
	e.part("k3", map[DepKey]RightsVerdict{mcAll: RightsKept(RightsUnfiltered)})
	e.eventWith(1, objExists, &eventMask{decoded: time.Now()}, 0) // its only mark is needed
	e.part("k1", reads)
	e.part("k2", reads)
	e.eventWith(3, objExists, &eventMask{decoded: time.Now()}, 0)
	e.part("k4", reads)
	for range 2 {
		e.eventWith(4, objExists, &eventMask{decoded: time.Now()}, 0)
	}
	e.eventWith(4, objExists, &eventMask{membership: true, decoded: time.Now()}, 0)
	e.allowed["things/ns-a"] = true
	e.eventWith(4, objAbsent, &eventMask{membership: true, decoded: time.Now()}, 0)

	e.want("the changes", mcPublished("check_events"), map[string]uint64{"total": 4, "create": 1, "change": 3, "delete": 0, "unknown": 0})
	e.want("the changes, the control", mcPublished("control_events"), map[string]uint64{"total": 1, "create": 0, "change": 0, "delete": 1, "unknown": 0})
	none := map[string]uint64{}
	row := func(kind string, events, made, most uint64) MarksByTypeRow {
		return MarksByTypeRow{GVR: mcGVR.String(), Kind: kind, Events: events, Made: made, Most: most, Refreshes: none, Different: none, Marks: none}
	}
	for group, want := range map[string][]MarksByTypeRow{
		"check_by_type":   {row("change", 3, 8, 3), row("create", 1, 3, 3)},
		"control_by_type": {row("delete", 1, 3, 3)},
	} {
		if got := MarksByRightsExpvar().(map[string]any)[group]; !reflect.DeepEqual(got, want) {
			t.Errorf("RED: %s is %+v, want %+v", group, got, want)
		}
	}
}

// mcTries sends changes of one object that mark every part, and computes answers of a part.
type mcTries struct{ *mcEnv }

func newMCTries(t *testing.T, parts ...string) *mcTries {
	t.Helper()
	e := newMCEnv(t)
	e.d.SetRefreshHook(func(key string, gvr schema.GroupVersionResource) {
		e.rec.hook(key, gvr)
		e.d.seenOf(key).enqueued() // as the refresher's hook does
	})
	for _, key := range parts {
		e.part(key, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
	}
	return &mcTries{e}
}

func (s *mcTries) event(marked int, state objectState, membership bool) {
	s.t.Helper()
	s.eventWith(marked, state, &eventMask{membership: membership, decoded: time.Now()}, 0)
}

// begin is a refresh of key from the queue; done stores next over {"x":1}, or nothing when put
// says so. old: it was cut from a list that nobody knows the age of.
func (s *mcTries) begin(key string) (done func(next string, old bool, put PutOutcome)) {
	ctx, check := beginMarksCheck(context.Background(), key)
	ctx = WithDepGenSink(ctx)
	return func(next string, old bool, put PutOutcome) {
		if old {
			noteMarksCopy(ctx, "a list", &ResolvedEntry{}, nil)
		}
		noteMarksCheck(ctx, key, &ResolvedEntry{RawJSON: []byte(`{"x":1}`), CreatedAt: time.Now().Add(-time.Hour)},
			&ResolvedEntry{RawJSON: []byte(next), Inputs: mcInputs(key)}, put)
		check.end()
	}
}

// How many different changes an answer was compared for. That is what a number of compared
// answers is worth: each change counts once, however many parts it marked, and not at all when
// every one of its marks ends undecided.
func TestMarksCheck_AChangeIsComparedOnceOrNotAtAll(t *testing.T) {
	const a, b = `{"x":1}`, `{"x":2}`
	for _, c := range []struct {
		name string
		do   func(s *mcTries)
		side string
		made uint64            // changes that made marks
		want map[string]uint64 // compared, by kind; without total
	}{
		{"all its marks end undecided", func(s *mcTries) {
			s.event(2, objExists, true)
			s.begin("k1")(a, true, PutChanged)
			s.begin("k2")(b, true, PutChanged)
		}, "check", 1, map[string]uint64{}},
		{"nothing was computed yet", func(s *mcTries) { s.event(2, objExists, true) }, "check", 1, map[string]uint64{}},
		{"two parts are compared", func(s *mcTries) {
			s.event(2, objExists, true)
			s.begin("k1")(a, false, PutChanged)
			s.begin("k2")(a, false, PutChanged)
		}, "check", 1, map[string]uint64{"create": 1}},
		{"one part is undecided and one is compared", func(s *mcTries) {
			s.event(2, objAbsent, true)
			s.begin("k1")(a, true, PutChanged)
			s.begin("k2")(a, false, PutChanged)
		}, "check", 1, map[string]uint64{"delete": 1}},
		{"another answer", func(s *mcTries) {
			s.event(2, objExists, false)
			s.begin("k1")(b, false, PutChanged)
		}, "check", 1, map[string]uint64{"change": 1}},
		{"a creation and a change before one answer", func(s *mcTries) {
			s.event(2, objExists, true)
			s.event(2, objExists, false)
			s.begin("k1")(a, false, PutChanged)
		}, "check", 2, map[string]uint64{"create": 1, "change": 1}},
		{"two changes before one answer", func(s *mcTries) {
			s.event(2, objExists, false)
			s.event(2, objExists, false)
			s.begin("k1")(a, false, PutChanged)
			s.begin("k2")(a, false, PutChanged)
		}, "check", 2, map[string]uint64{"change": 1}},
		{"two changes, and an answer after each", func(s *mcTries) {
			s.event(2, objExists, false)
			s.begin("k1")(a, false, PutChanged)
			s.event(2, objExists, false)
			s.begin("k1")(a, false, PutChanged)
		}, "check", 2, map[string]uint64{"change": 2}},
		{"a refresh that fails, and its retry", func(s *mcTries) {
			s.event(2, objExists, false)
			s.begin("k1")(a, false, PutRefused)
			s.begin("k1")(a, false, PutChanged)
		}, "check", 1, map[string]uint64{"change": 1}},
		{"a refresh that fails while the next change comes", func(s *mcTries) {
			s.event(2, objExists, false)
			s.begin("k2")(a, false, PutChanged) // the first change is compared
			done := s.begin("k1")
			s.event(2, objExists, false)
			done(a, false, PutRefused)
			s.begin("k1")(a, false, PutChanged) // for both: the second one counts
		}, "check", 2, map[string]uint64{"change": 2}},
		{"people who may see the object", func(s *mcTries) {
			s.allowed["things/ns-a"] = true
			s.event(2, objExists, true)
			s.begin("k1")(a, false, PutChanged)
			s.begin("k2")(b, false, PutChanged)
		}, "control", 1, map[string]uint64{"create": 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := newMCTries(t, "k1", "k2")
			c.do(s)
			want, rows := map[string]uint64{"total": 0, "create": 0, "change": 0, "delete": 0, "unknown": 0}, map[string]uint64{}
			for kind, n := range c.want {
				want[kind] = n
				want["total"] += n
			}
			s.want(c.name, mcPublished(c.side+"_events_compared"), want)
			if got := mcPublished(c.side + "_events")["total"]; got != c.made {
				t.Errorf("RED: %s: %d changes made marks, want %d", c.name, got, c.made)
			}
			for _, row := range MarksByRightsExpvar().(map[string]any)[c.side+"_by_type"].([]MarksByTypeRow) {
				if row.Compared > 0 {
					rows[row.Kind] += row.Compared
				}
			}
			s.want(c.name+", by type", rows, c.want)
		})
	}
}

// Ten thousand compared answers of one change are one try.
func TestMarksCheck_TenThousandComparedAnswersOfOneChangeCountOnce(t *testing.T) {
	const n = 10000
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprint("k", i)
	}
	s := newMCTries(t, keys...)
	s.event(n, objExists, true)
	for _, key := range keys {
		s.begin(key)(`{"x":1}`, false, PutIdentical)
	}
	if got := MarksCheckForTest()["same"]; got != n {
		t.Fatalf("RED: %d answers were compared, want %d", got, n)
	}
	s.want("the changes behind them", mcPublished("check_events_compared"), map[string]uint64{"total": 1, "create": 1, "change": 0, "delete": 0, "unknown": 0})
}

// The change could be read from the moment in which its object was decoded: not from the
// later one in which its event was handed over. Of several events the first one counts, and
// one that nobody knows the time of makes the time unknown.
func TestMarksCheck_TheTimeOfAnEventIsThatOfTheDecoding(t *testing.T) {
	w, k := &depWatch{}, depEventKey{gvr: mcGVR, namespace: "ns-a", name: "x"}
	begun := time.Now()
	first, err := newBytesObjectFromRaw([]byte(`{"metadata":{"name":"x"}}`))
	if err != nil {
		t.Fatal(err)
	}
	done := time.Now()
	second, err := newBytesObject(narrowObj(mcGVR, "x", "p", "n"))
	if err != nil {
		t.Fatal(err)
	}
	w.mergeMask(k, (&eventMask{membership: true}).of(second))
	if got := w.takeMask(k).decoded; got.Before(done) || got.After(time.Now()) {
		t.Errorf("RED: an object of a watch was decoded at %s, not after %s", got, done)
	}
	w.mergeMask(k, (&eventMask{membership: true}).of(second))
	w.mergeMask(k, (&eventMask{}).of(first))
	got := w.takeMask(k)
	if got.decoded.Before(begun) || got.decoded.After(done) {
		t.Errorf("RED: the first object was decoded between %s and %s, the event says %s", begun, done, got.decoded)
	}
	w.mergeMask(k, got) // put back for another try
	w.mergeMask(k, unknownMask())
	if got := w.takeMask(k).decoded; !got.IsZero() {
		t.Errorf("RED: one of the events has no time, and together they have %s", got)
	}
}

// Which queued events explain another answer is the same question as whether the event
// marks the part, asked from the other end.
func TestMarksCheck_AQueuedEventIsAwaitedWhenItMarks(t *testing.T) {
	elsewhere := schema.GroupVersionResource{Group: "x.krateo.io", Version: "v1", Resource: "xs"}
	awaited := 0
	for _, dk := range []DepKey{mcAll, mcInNS, {GVR: mcGVR, Namespace: "ns-a", Name: "x"}, {GVR: mcGVR, Name: "x"}} {
		ds := &depSet{}
		ds.deps.Store(dk, struct{}{})
		for _, k := range []depEventKey{{gvr: mcGVR, namespace: "ns-a", name: "x"}, {gvr: mcGVR, namespace: "ns-a", name: "y"},
			{gvr: mcGVR, namespace: "ns-b", name: "x"}, {gvr: mcGVR, name: "x"}, {gvr: elsewhere, namespace: "ns-a", name: "x"}, {gvr: crdGVR, name: "x"}} {
			want := ds.dependsOn(k)
			if got := ds.awaits(map[schema.GroupVersionResource]map[depEventKey]struct{}{elsewhere: {}, k.gvr: {k: {}}}); got != want {
				t.Errorf("RED: a part with %v and the event %v: awaited: %t, want %t", dk, k, got, want)
			}
			if want {
				awaited++
			}
		}
	}
	if awaited == 0 {
		t.Errorf("SETUP: no event marks any of the parts")
	}
}

// Every mark is made, in the same order, whoever may see the object; and only the ones that
// are followed are told to the check.
func TestMarksCheck_EveryMarkIsMadeAndOnlySomeAreLookedAt(t *testing.T) {
	e := newMCEnv(t)
	f := RightsFiltered(mcFilter)
	e.d.SetRefreshHook(func(key string, gvr schema.GroupVersionResource) {
		e.rec.hook(key, gvr)
		e.d.seenOf(key).enqueued() // as the refresher's hook does
	})
	e.part("k1", map[DepKey]RightsVerdict{mcAll: f})
	e.part("k2", map[DepKey]RightsVerdict{mcAll: f, mcInNS: f})
	e.part("k3", map[DepKey]RightsVerdict{mcAll: RightsKept(RightsUnfiltered)})
	say := func(w marksWaiting) string {
		out := ""
		for side, name := range [checkSides]string{"could be left out ", "may see it "} {
			if w.sides[side] != nil {
				out += name
			}
		}
		if w.other {
			out += "other"
		}
		return out
	}
	want := map[bool]map[string]string{
		false: {"k1": "could be left out ", "k2": "could be left out ", "k3": "other"},
		true:  {"k1": "may see it ", "k2": "may see it ", "k3": "other"},
	}
	for _, allowed := range []bool{false, true, false} {
		e.allowed["things/ns-a"] = allowed
		marks := e.d.dirtyMarkTotal.Load()
		e.event(3)
		if made := e.d.dirtyMarkTotal.Load() - marks; made != 3 {
			t.Errorf("RED: may see it: %t: %d marks are reported, want 3", allowed, made)
		}
		for key, w := range want[allowed] {
			if got := say(e.d.seenOf(key).take()); got != w {
				t.Errorf("RED: may see it: %t: %s was marked as %q, want %q", allowed, key, got, w)
			}
		}
	}
}

// A mark whose enqueue fails is not taken for the next one.
func TestMarksCheck_AnEnqueueThatPanicsIsForgotten(t *testing.T) {
	e := newMCEnv(t)
	seen := &marksSeen{}
	note := &markNote{cell: e.d.markCellOf(sideLeaveOut, mcGVR, rightsChange)}
	func() {
		defer func() { _ = recover() }()
		seen.enqueueAs(note, func() { panic("x") })
	}()
	seen.enqueued()
	if w := seen.take(); !w.other || w.sides[sideLeaveOut] != nil {
		t.Errorf("RED: the next enqueue was taken for the mark that failed: %+v", w)
	}
}

// A question that panics costs the count of that event and no mark.
func TestMarksCheck_APanicCostsNoMark(t *testing.T) {
	e := newMCEnv(t)
	e.part("k", map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
	e.during = func() { panic("x") }
	e.want("nothing is counted", e.event(1), map[string]uint64{})
	e.during = nil
	e.want("the next event", e.event(1), mcOne(RightsLeaveOut))
	if n := MarksByRightsExpvar().(map[string]any)["events_not_counted"]; n != uint64(1) {
		t.Errorf("RED: events_not_counted is %v, want 1", n)
	}
}

// What is published adds up to the marks, says since when it counts, and holds no name of a
// person, a namespace or an object.
func TestMarksCheck_TheNumbersAddUp(t *testing.T) {
	e := newMCEnv(t)
	e.part("k1", map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
	e.part("k2", map[DepKey]RightsVerdict{mcInNS: RightsKept(RightsUnfiltered)})
	e.event(2)
	e.eventAs(2, objAbsent, 0)
	v := MarksByRightsExpvar().(map[string]any)
	total := uint64(0)
	for _, n := range v["marks_total_by_reason"].(map[string]uint64) {
		total += n
	}
	byKind := uint64(0)
	for _, by := range v["marks_by_kind"].(map[string]any) {
		for _, n := range by.(map[string]uint64) {
			byKind += n
		}
	}
	if total != 4 || byKind != 4 || e.d.dirtyMarkTotal.Load() != 4 || v["events_total"] != uint64(2) || v["events_not_counted"] != uint64(0) {
		t.Errorf("RED: %d marks by reason, %d by kind, %d made: %v", total, byKind, e.d.dirtyMarkTotal.Load(), v)
	}
	longest, all, decided := v["longest_event_ns"].(uint64), v["count_ns_total"].(uint64), v["decide_ns_total"].(uint64)
	if longest == 0 || longest > all || decided > all {
		t.Errorf("RED: the time of two events: the longest %d ns, all %d ns, the decisions %d ns", longest, all, decided)
	}
	if since, err := time.Parse(time.RFC3339, v["counting_since"].(string)); err != nil || since.After(time.Now()) || time.Since(since) > time.Since(marksCountingSince)+2*time.Second {
		t.Errorf("RED: counting_since is %v, want the start of this process (%v)", v["counting_since"], err)
	}
	if got := len(v["check"].(map[string]uint64)); got != checkOutcomes+1 {
		t.Errorf("RED: %d numbers of the check, want every outcome and the total (%d), also at 0", got, checkOutcomes+1)
	}
	raw, err := json.Marshal(v)
	if err != nil || strings.Contains(string(raw), "someone") || strings.Contains(string(raw), "ns-a") {
		t.Errorf("RED: the published value cannot be written, or names somebody: %v %s", err, raw)
	}
}
