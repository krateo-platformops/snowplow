// marks_stored_test.go — every answer that is stored goes through the check of the marks,
// whoever computed it: no way of storing one may pass it by.
package cache

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// A page shows the part, and the refresh after a wrong decision fails. The retry stores the
// answer with the object, and not a refresh from the queue: the mistake is found all the same.
func TestMarksStored_TheRetryThatRepairsAFailedRefresh(t *testing.T) {
	clock := retryEngineSetup(t)
	e, h := mcHarness(t)
	logged := mcLog(t)
	page := SubscribeRefreshStream(map[string]struct{}{mcKey: {}})
	t.Cleanup(page.Unsub)
	h.decline.Store(mcKey, true)
	narrowUpdate(t, h.dyn, h.gvr, "a", setPhase("p1")) // the oracle is wrong about this one
	e.want("the refresh that failed", mcChecked(t, h, 1), map[string]uint64{"not_stored": 1})
	waitFor(t, harnessWaitBound, "a retry", func() bool { return len(clock.Pending()) > 0 })
	clock.FireNext()
	e.want("the retry", mcChecked(t, h, 2), map[string]uint64{"not_stored": 1, "wrong_after_failed": 1})
	if lines := mcLines(logged); len(lines) != 1 || !strings.Contains(lines[0], `"outcome":"wrong_after_failed"`) {
		t.Errorf("RED: the log says %q, want one line with wrong_after_failed", lines)
	}
}

// Which answer decides about the marks: the first one that began to be computed after them.
// One that began before, or that was made from an old copy, is remembered when it is another
// one than before.
func TestMarksStored_WhoseAnswerDecides(t *testing.T) {
	const a, b, c = `{"x":1}`, `{"x":2}`, `{"x":3}`
	for _, tc := range []struct {
		name  string
		do    func(s *mcStorer)
		want  map[string]uint64 // without refreshes_total
		lines int
	}{
		{"begun after the marks", func(s *mcStorer) { s.mark(0); s.write(0, b) },
			map[string]uint64{"wrong": 1}, 1},
		{"begun after the marks, and the same", func(s *mcStorer) { s.mark(0); s.write(0, a) },
			map[string]uint64{"same": 1}, 0},
		{"nobody knows when it was begun", func(s *mcStorer) { s.mark(0); s.store(context.Background(), b, func(*ResolvedEntry) {}) },
			map[string]uint64{"undecided_older_copy": 1}, 1},
		{"begun before the mark, then the refresh", func(s *mcStorer) { s.mark(0); s.write(-1, b); s.refresh(b) },
			map[string]uint64{"wrong": 1}, 1},
		{"begun before the mark, and the same", func(s *mcStorer) { s.mark(0); s.write(-1, a); s.refresh(b) },
			map[string]uint64{"wrong": 1}, 1},
		{"while the refresh runs", func(s *mcStorer) {
			s.mark(0)
			ctx, end := s.begin()
			s.write(0, b)
			s.store(ctx, b, func(*ResolvedEntry) {})
			end()
		}, map[string]uint64{"wrong": 1}, 1},
		{"while a refresh runs that fails", func(s *mcStorer) {
			s.mark(0)
			_, end := s.begin()
			s.write(0, b)
			end()
		}, map[string]uint64{"wrong": 1}, 1},
		{"begun before the mark of a refresh that fails", func(s *mcStorer) {
			s.mark(0)
			_, end := s.begin()
			s.write(-1, b)
			end()
			s.write(0, b)
		}, map[string]uint64{"not_stored": 1, "wrong_after_failed": 1}, 1},
		{"between two marks", func(s *mcStorer) {
			s.mark(0)
			_, end := s.begin()
			s.mark(1)
			s.write(0, b)
			end()
			s.write(1, b)
		}, map[string]uint64{"wrong": 1, "undecided_other_mark": 1}, 1},
		{"made from an old copy, and the same, then replaced", func(s *mcStorer) { s.mark(0); s.old(a); s.write(0, b) },
			map[string]uint64{"wrong": 1}, 1},
		{"made from an old copy, and another one, then replaced", func(s *mcStorer) { s.mark(0); s.old(b); s.write(0, c) },
			map[string]uint64{"undecided_older_copy": 1}, 1},
		{"made from an old copy, and it holds the object already", func(s *mcStorer) { s.mark(0); s.old(b); s.write(0, b) },
			map[string]uint64{"undecided_older_copy": 1}, 1},
		{"made from an old copy, and another one, before the mark", func(s *mcStorer) { s.old(b); s.mark(0); s.write(0, c) },
			map[string]uint64{"undecided_older_copy": 1}, 1},
		{"made from an old copy, and another one, before the mark, then the same", func(s *mcStorer) { s.old(b); s.mark(0); s.write(0, b) },
			map[string]uint64{"undecided_older_copy": 1}, 0},
		{"made from an old copy, and another one, while a refresh runs that fails", func(s *mcStorer) {
			s.mark(0)
			_, end := s.begin()
			s.old(b)
			end()
			s.write(0, b)
		}, map[string]uint64{"not_stored": 1, "undecided_older_copy": 1}, 1},
		{"made from an old copy, and another one, before a refresh that fails", func(s *mcStorer) {
			s.mark(0)
			s.old(b)
			_, end := s.begin()
			end()
			s.write(0, b)
		}, map[string]uint64{"not_stored": 1, "undecided_older_copy": 1}, 1},
		{"made from an old copy, and another one, with another cause", func(s *mcStorer) { s.ds.seen.enqueued(); s.mark(0); s.old(b); s.write(0, c) },
			map[string]uint64{"undecided_other_mark": 1}, 0},
		{"with another cause", func(s *mcStorer) { s.ds.seen.enqueued(); s.mark(0); s.write(0, b) },
			map[string]uint64{"undecided_other_mark": 1}, 0},
		{"another cause that an answer came after", func(s *mcStorer) { s.ds.seen.enqueued(); s.write(0, b); s.mark(0); s.refresh(c) },
			map[string]uint64{"wrong": 1}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged := mcLog(t)
			s := newMCStorer(t, a)
			tc.do(s)
			got := MarksCheckForTest()
			delete(got, "refreshes_total")
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("RED: %s: %v, want %v", tc.name, got, tc.want)
			}
			if lines := mcLines(logged); len(lines) != tc.lines {
				t.Errorf("RED: %s: the log says %q, want %d lines", tc.name, lines, tc.lines)
			}
		})
	}
}

// mcStorer stores answers of one part by hand.
type mcStorer struct {
	e    *mcEnv
	ds   *depSet
	seq  uint64 // of the mark 0
	last *ResolvedEntry
}

func newMCStorer(t *testing.T, body string) *mcStorer {
	t.Helper()
	e := newMCEnv(t)
	e.part(mcKey, map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)})
	v, _ := e.d.reverse.Load(mcKey)
	return &mcStorer{e: e, ds: v.(*depSet), seq: depEventSeq.Load() + mcSeq,
		last: &ResolvedEntry{RawJSON: []byte(body), CreatedAt: time.Now(), Inputs: mcInputs(mcKey)}}
}

// mark is one that could be left out, of an event with the number n.
func (s *mcStorer) mark(n int) {
	s.ds.seen.enqueueAs(&markNote{side: sideLeaveOut, cell: s.e.d.markCellOf(sideLeaveOut, mcGVR, rightsChange),
		event: depEventKey{gvr: mcGVR, namespace: "ns-a", name: "x"}, decoded: time.Now().Add(time.Hour), seq: s.seq + uint64(n)}, s.ds.seen.enqueued)
}

func (s *mcStorer) store(ctx context.Context, body string, with func(*ResolvedEntry)) {
	next := &ResolvedEntry{RawJSON: []byte(body), CreatedAt: time.Now(), Inputs: mcInputs(mcKey)}
	with(next)
	noteMarksWrite(marksWrite{ctx: ctx, key: mcKey, prior: s.last, next: next})
	s.last = next
}

// write is the answer of somebody who began when the event n was the last one; -1: before all.
func (s *mcStorer) write(n int, body string) {
	s.store(context.Background(), body, func(e *ResolvedEntry) {
		e.resolveStart, e.hasResolveStart = s.seq+uint64(n+1)-1, true
	})
}

// old is an answer that was made from a copy known to be old.
func (s *mcStorer) old(body string) {
	s.store(context.Background(), body, func(e *ResolvedEntry) {
		e.resolveStart, e.hasResolveStart, e.StaleDerived = s.seq, true, true
	})
}

func (s *mcStorer) begin() (ctx context.Context, end func()) {
	return BeginMarksCheckForTest(context.Background(), mcKey)
}

// refresh is one from the queue.
func (s *mcStorer) refresh(body string) {
	ctx, end := s.begin()
	s.store(ctx, body, func(*ResolvedEntry) {})
	end()
}

// An enqueue for no new change explains no other answer: a part that a page begins to show, one
// whose dequeue had to wait for the refresh that ran, and one that is tried again after a failure.
func TestMarksStored_WhatOnlyAsksAgainIsNoOtherCause(t *testing.T) {
	resetRefresherForTest()
	t.Cleanup(resetRefresherForTest)
	s := newMCStorer(t, `{"x":1}`)
	r := refresherSingleton()
	for _, c := range []struct {
		name   string
		ask    func()
		failed bool
	}{
		{"a page shows it", func() { r.markDirty(mcKey, windowNow()); r.promoteOnArm(mcKey) }, false},
		{"its dequeue waited", func() { r.claimInFlight(mcKey); r.claimInFlight(mcKey); r.releaseInFlight(mcKey) }, false},
		{"it is tried again", func() { r.enqueueRevalidation(mcKey) }, true},
	} {
		c.ask()
		if w := s.ds.seen.take(); !w.again || w.other || w.followed() || w.failed != c.failed {
			t.Errorf("RED: %s: again %t, another cause %t, failed %t", c.name, w.again, w.other, w.failed)
		}
	}
	r.enqueue(mcKey)
	if w := s.ds.seen.take(); !w.other || w.again {
		t.Errorf("RED: an enqueue nobody spoke for: again %t, another cause %t, want only the second", w.again, w.other)
	}
}

// mcWriters are the functions of the store that put an entry into it (putCoreLocked), each
// with one call of it over a stored answer.
var mcWriters = map[string]func(ctx context.Context, c *ResolvedCacheStore, next *ResolvedEntry) bool{
	"putPlain": func(ctx context.Context, c *ResolvedCacheStore, next *ResolvedEntry) bool {
		return c.putPlain(ctx, true, true, mcKey, next).Stored()
	},
	"putIfGenWrite": func(ctx context.Context, c *ResolvedCacheStore, next *ResolvedEntry) bool {
		return c.putIfGenWrite(ctx, mcKey, next, c.CaptureGen(mcKey), true).Stored()
	},
	"replaceIfGen": func(ctx context.Context, c *ResolvedCacheStore, next *ResolvedEntry) bool {
		return c.replaceIfGen(ctx, mcKey, next, c.CaptureGen(mcKey))
	},
	"replaceIfGenRefresh": func(ctx context.Context, c *ResolvedCacheStore, next *ResolvedEntry) bool {
		return c.replaceIfGenRefresh(ctx, mcKey, next, c.CaptureGen(mcKey)).Stored()
	},
}

// Each way into the store, by itself and without a refresh from the queue: another answer
// after a mark that could be left out is found.
func TestMarksStored_EveryWriteIsLookedAt(t *testing.T) {
	for _, name := range slices.Sorted(maps.Keys(mcWriters)) {
		t.Run(name, func(t *testing.T) {
			e := newMCEnv(t)
			ResetResolvedCacheForTest()
			t.Cleanup(ResetResolvedCacheForTest)
			store := ResolvedCache()
			if store == nil {
				t.Fatalf("SETUP: no store")
			}
			e.d.SetStore(store)
			reads := map[DepKey]RightsVerdict{mcAll: RightsFiltered(mcFilter)}
			ctx, _ := e.begin(mcKey, false, reads)
			if !store.putIfGen(ctx, mcKey, &ResolvedEntry{RawJSON: []byte(`{"x":1}`), Inputs: mcInputs(mcKey)}, store.CaptureGen(mcKey)) {
				t.Fatalf("SETUP: the store refused the part")
			}
			MarkLeftOutForTest(mcKey, mcGVR)
			ctx, _ = e.begin(mcKey, false, reads)
			if !mcWriters[name](ctx, store, &ResolvedEntry{RawJSON: []byte(`{"x":2}`), Inputs: mcInputs(mcKey)}) {
				t.Fatalf("SETUP: the store refused the next answer")
			}
			if got, want := MarksCheckForTest(), map[string]uint64{"refreshes_total": 1, "wrong": 1}; !reflect.DeepEqual(got, want) {
				t.Errorf("RED: %s stores an answer that is not looked at: %v, want %v", name, got, want)
			}
		})
	}
}

// The same as a rule about the source: only putCoreLocked puts an entry into the store, it
// always hands the entry to the check (storedLocked), and each function that calls it ends
// with unlockAndTell, which tells the check. A new one needs a line in mcWriters.
func TestMarksStored_NoWriteCanPassTheCheckBy(t *testing.T) {
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset, writers := token.NewFileSet(), map[string]bool{}
	for _, file := range files {
		if !strings.HasSuffix(file.Name(), ".go") || strings.HasSuffix(file.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, file.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
				mcLookAtWrites(t, fn, writers)
			}
		}
	}
	if !writers["putCoreLocked"] {
		t.Errorf("SETUP: putCoreLocked puts no entry into the store: this test looks at nothing")
	}
	delete(writers, "putCoreLocked")
	got, want := slices.Sorted(maps.Keys(writers)), slices.Sorted(maps.Keys(mcWriters))
	if !slices.Equal(got, want) {
		t.Errorf("RED: %v put an entry into the store, and mcWriters has %v", got, want)
	}
}

// mcLookAtWrites notes fn in writers when it stores an entry, and says what it does wrong.
func mcLookAtWrites(t *testing.T, fn *ast.FuncDecl, writers map[string]bool) {
	t.Helper()
	name, core := fn.Name.Name, fn.Name.Name == "putCoreLocked"
	var stored token.Pos // the call of putCoreLocked
	var ends, unlocks []token.Pos
	sel := func(x ast.Expr) string {
		if s, ok := x.(*ast.SelectorExpr); ok {
			return s.Sel.Name
		}
		return ""
	}
	puts := func(what string) {
		if core {
			writers[name] = true
			return
		}
		t.Errorf("RED: %s %s: only putCoreLocked may", name, what)
	}
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CompositeLit:
			if id, ok := x.Type.(*ast.Ident); ok && id.Name == "lruItem" {
				puts("makes an item of the store")
			}
		case *ast.AssignStmt:
			for _, to := range x.Lhs {
				if sel(to) == "entry" {
					puts("replaces the entry of an item")
				}
			}
		case *ast.ReturnStmt:
			if !core {
				break
			}
			for _, r := range x.Results {
				if call, ok := r.(*ast.CallExpr); !ok || sel(call.Fun) != "storedLocked" {
					t.Errorf("RED: a way out of putCoreLocked does not hand the entry to the check")
				}
			}
		case *ast.CallExpr:
			switch sel(x.Fun) {
			case "putCoreLocked":
				writers[name], stored = true, x.Pos()
			case "unlockAndTell":
				ends = append(ends, x.Pos())
			case "Unlock":
				unlocks = append(unlocks, x.Pos())
			}
		}
		return true
	})
	if stored == token.NoPos {
		return
	}
	after := func(p token.Pos) bool { return p > stored }
	if !slices.ContainsFunc(ends, after) || slices.ContainsFunc(unlocks, after) {
		t.Errorf("RED: %s stores an entry and does not end with unlockAndTell", name)
	}
}
