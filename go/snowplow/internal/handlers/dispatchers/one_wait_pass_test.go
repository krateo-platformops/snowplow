package dispatchers

// one_wait_pass_test.go: the boot pass that a type asks for when it can be read at last
// (onUnreadableTypeWatched): how many there are, and that it walks,
// in the end also if the walk fails at first.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func oneWaitType(name string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: "one-wait.example", Version: "v1", Resource: name}
}

func TestOneWaitPass_TypesThatComeBackTogetherShareOne(t *testing.T) {
	e := newTestEngine()
	t.Cleanup(e.queue.ShutDown)
	for _, name := range []string{"as", "bs", "cs"} {
		e.onUnreadableTypeWatched(oneWaitType(name))
	}
	if n := e.queue.Len(); n != 1 {
		t.Fatalf("RED: %d passes wait for 3 types, want 1", n)
	}
	// Two more while it runs: it may have read them before, so one more follows.
	s, _ := e.queue.Get()
	if s.kind != scopeKindBoot {
		t.Fatalf("RED: a %q pass is queued, want a boot pass", s.kind)
	}
	e.onUnreadableTypeWatched(oneWaitType("ds"))
	e.onUnreadableTypeWatched(oneWaitType("es"))
	if n := e.queue.Len(); n != 0 {
		t.Fatalf("RED: %d passes wait beside the one that runs, want 0", n)
	}
	e.queue.Done(s)
	if n := e.queue.Len(); n != 1 {
		t.Fatalf("RED: %d passes follow the one that ran, want 1", n)
	}
}

// The type comes back while a pass runs, and that pass is cut in its seed. The next one is
// the rest of a cut pass, which reuses what was found before; but the walk was before the
// type was back.
func TestOneWaitPass_ItWalksAfterACutPassToo(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	t.Setenv("CACHE_ENABLED", "true")
	zeroCustomerInFlight()
	e := newTestEngine()
	t.Cleanup(e.queue.ShutDown)
	var walks []bool
	e.scopeHandler = func(ctx context.Context, _ prewarmScope) error {
		walks = append(walks, bootShouldWalk(cache.BootResumeAttemptFromContext(ctx), 1))
		if len(walks) == 1 {
			e.onUnreadableTypeWatched(oneWaitType("as"))
		}
		prewarmPassStatsFromContext(ctx).noteWalked() // cut in the seed, after the walk
		return errors.New("cut")
	}
	e.enqueueScope(prewarmScope{kind: scopeKindBoot})
	for i := 0; i < 3; i++ {
		s, _ := e.queue.Get() // the third comes from the limiter, after its delay
		e.processScope(context.Background(), s)
	}
	if !walks[0] {
		t.Fatal("SETUP: the first pass must walk")
	}
	if !walks[1] {
		t.Error("RED: the pass after the type came back reuses what was found before")
	}
	if walks[2] {
		t.Error("RED: the rest of that pass walks again: the type asked once")
	}
}

// oneWaitWalk is an engine with the real boot pass over a walk that can be made to fail.
type oneWaitWalk struct {
	e      *prewarmEngine
	walk   *walkCountingLister
	roots  rootsLister // instead of walk, if not nil
	seeded map[string]bool
	cuts   int // walks of cutPass that found something
}

// newOneWaitWalk has walked once and found widget-A. Now there is a widget-B to find, and a
// boot pass is queued: by a type that came back, or, if not comesBack, by anything else. The
// second is how boot passes went before types that come back asked for one.
func newOneWaitWalk(t *testing.T, comesBack bool) *oneWaitWalk {
	t.Helper()
	deps, walk, _ := leverBRealDeps(t)
	o := &oneWaitWalk{e: newTestEngine(), walk: walk, seeded: map[string]bool{}}
	t.Cleanup(o.e.queue.ShutDown)
	leverBSeedSeams(t, func(_ context.Context, n navWidgetEntry) error {
		o.seeded[n.Name] = true // the seed is one loop, on this goroutine
		return nil
	})
	deps.lister = func(ctx context.Context) ([]navigationRoot, error) {
		if o.roots != nil {
			return o.roots(ctx)
		}
		return walk.lister(ctx)
	}
	o.e.scopeHandler = makeBootScopeHandler(deps)
	o.e.enqueueScope(prewarmScope{kind: scopeKindBoot})
	o.pass(t)
	if walk.walkCount() != 1 || !o.seeded["widget-A"] {
		t.Fatalf("SETUP: the first pass must walk and prepare widget-A: %d walks, %v", walk.walkCount(), o.seeded)
	}
	walk.setTopology("widget-A", "widget-B")
	clear(o.seeded)
	if comesBack {
		o.e.onUnreadableTypeWatched(oneWaitType("as"))
	} else {
		o.e.enqueueScope(prewarmScope{kind: scopeKindBoot})
	}
	return o
}

func (o *oneWaitWalk) pass(t *testing.T) {
	t.Helper()
	leverBWaitReady(o.e)
	if o.e.queue.Len() == 0 {
		t.Fatal("RED: no pass is queued")
	}
	s, _ := o.e.queue.Get()
	o.e.processScope(context.Background(), s)
}

// noRoots is the navigation roots as long as they can't be read.
func noRoots(context.Context) ([]navigationRoot, error) { return nil, errors.New("503") }

// oneWaitCut says where the budget ends the walk: with a root left, or in the last one.
type oneWaitCut struct {
	name string
	left []navigationRoot // never walked: the budget is over
}

var oneWaitCuts = []oneWaitCut{{"a root is left", []navigationRoot{{}}}, {"in the last root", nil}}

// cutPass is a pass whose budget ends while it walks. The walk finds widget-A, which is known,
// and, if finds, one more that no walk found before.
func (o *oneWaitWalk) cutPass(t *testing.T, cut oneWaitCut, finds bool) {
	t.Helper()
	names := []string{"widget-A"}
	if finds {
		o.cuts++
		names = append(names, "cut-"+itoaLine(o.cuts))
	}
	o.walk.setTopology(names...)
	budget, walks := prewarmScopeTimeoutFn, o.walk.walkCount()
	prewarmScopeTimeoutFn = func(prewarmScope) time.Duration { return 20 * time.Millisecond }
	o.roots = func(ctx context.Context) ([]navigationRoot, error) {
		_, _ = o.walk.lister(ctx) // finds them
		<-ctx.Done()
		return cut.left, nil
	}
	o.pass(t)
	o.roots, prewarmScopeTimeoutFn = nil, budget
	o.walk.setTopology("widget-A", "widget-B")
	if n := o.walk.walkCount() - walks; n != 1 {
		t.Fatalf("RED: the pass that is cut walked %d times, want 1", n)
	}
}

// unreadablePass is a pass that can't read the roots. Nor can the passes after it.
func (o *oneWaitWalk) unreadablePass(t *testing.T) {
	t.Helper()
	o.roots = noRoots
	o.pass(t)
}

// oneWaitUnfinished: the walk fails several times. What is known is prepared after each
// failure, as by a boot pass that no type asked for; and when the walk can be done, it is
// done, once.
func oneWaitUnfinished(t *testing.T, fail func(*oneWaitWalk, *testing.T)) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	boot := prewarmScope{kind: scopeKindBoot}
	var before map[string]bool
	t.Run("a boot pass as before", func(t *testing.T) {
		o := newOneWaitWalk(t, false)
		fail(o, t)
		walks := o.walk.walkCount()
		clear(o.seeded)
		o.pass(t)
		before = o.seeded
		if n := o.walk.walkCount() - walks; !before["widget-A"] || n != 0 {
			t.Fatalf("SETUP: the pass after the failed walk must prepare widget-A without a walk: %v, %d walks", before, n)
		}
	})
	t.Run("a type that came back", func(t *testing.T) {
		o := newOneWaitWalk(t, true)
		for round := 1; round <= 3; round++ {
			fail(o, t)
			pauses, walks := o.e.queue.NumRequeues(boot), o.walk.walkCount()
			clear(o.seeded)
			o.pass(t)
			if n := o.walk.walkCount() - walks; n != 0 {
				t.Fatalf("RED: failed walk %d: the next pass walks, before it prepares what is known", round)
			}
			for name := range before {
				if !o.seeded[name] {
					t.Fatalf("RED: failed walk %d: the next pass prepared %v, and before it was %v", round, o.seeded, before)
				}
			}
			if n := o.e.queue.NumRequeues(boot); n <= pauses {
				t.Fatalf("RED: failed walk %d: the pause before the next walk does not grow (%d, then %d)", round, pauses, n)
			}
		}
		o.roots = nil
		walks := o.walk.walkCount()
		o.pass(t)
		if n := o.walk.walkCount() - walks; n != 1 || !o.seeded["widget-B"] {
			t.Fatalf("RED: the walk can be done: %d walks, prepared %v, want 1 and widget-B", n, o.seeded)
		}
		o.noneFollows(t, "the walk is done")
	})
}

// noneFollows: no pass is left behind.
func (o *oneWaitWalk) noneFollows(t *testing.T, when string) {
	t.Helper()
	if n := o.e.queue.NumRequeues(prewarmScope{kind: scopeKindBoot}); n != 0 {
		t.Fatalf("RED: %s, and the pass is queued again (%d)", when, n)
	}
	time.Sleep(200 * time.Millisecond) // longer than the pauses here
	if n := o.e.queue.Len(); n != 0 {
		t.Fatalf("RED: %s, and %d passes wait", when, n)
	}
}

func TestOneWaitPass_RootsThatCannotBeRead(t *testing.T) {
	oneWaitUnfinished(t, (*oneWaitWalk).unreadablePass)
}

// A walk that is cut is done again as long as it finds something new.
func TestOneWaitPass_ABudgetThatEndsInTheWalk(t *testing.T) {
	for _, cut := range oneWaitCuts {
		t.Run(cut.name, func(t *testing.T) {
			oneWaitUnfinished(t, func(o *oneWaitWalk, t *testing.T) { o.cutPass(t, cut, true) })
		})
	}
}

// A walk that is cut and finds nothing new would be cut at the same place again: what is
// known is prepared, and no pass is left behind.
func TestOneWaitPass_ACutWalkThatFindsNothingNew(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	for _, cut := range oneWaitCuts {
		t.Run(cut.name, func(t *testing.T) {
			o := newOneWaitWalk(t, true)
			o.cutPass(t, cut, true) // finds cut-1, so there is another walk
			o.pass(t)
			o.cutPass(t, cut, false)
			walks := o.walk.walkCount()
			clear(o.seeded)
			o.pass(t)
			if n := o.walk.walkCount() - walks; n != 0 || !o.seeded["widget-A"] || !o.seeded["cut-1"] {
				t.Fatalf("RED: the pass after it: %d walks, prepared %v, want none, and widget-A and cut-1", n, o.seeded)
			}
			o.noneFollows(t, "the cut walk found nothing new")
		})
	}
}

// Nothing is known yet: every pass walks, as at any start.
func TestOneWaitPass_WithoutAHarvestEachPassWalks(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	deps, walk, _ := leverBRealDeps(t)
	leverBSeedSeams(t, func(context.Context, navWidgetEntry) error { return nil })
	o := &oneWaitWalk{e: newTestEngine(), walk: walk}
	t.Cleanup(o.e.queue.ShutDown)
	deps.lister = func(ctx context.Context) ([]navigationRoot, error) {
		if o.roots != nil {
			return o.roots(ctx)
		}
		return walk.lister(ctx)
	}
	o.e.scopeHandler = makeBootScopeHandler(deps)
	o.e.onUnreadableTypeWatched(oneWaitType("as"))
	o.unreadablePass(t)
	o.roots = nil
	o.pass(t)
	if n, again := walk.walkCount(), o.e.queue.NumRequeues(prewarmScope{kind: scopeKindBoot}); n != 1 || again != 0 {
		t.Fatalf("RED: the second pass: %d walks, queued again %d times, want 1 and 0", n, again)
	}
}
