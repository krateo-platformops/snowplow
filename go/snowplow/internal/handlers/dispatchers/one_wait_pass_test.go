package dispatchers

// one_wait_pass_test.go: the boot pass that a type asks for when it can be read at last
// (onUnreadableTypeWatched): how many there are, and that it walks.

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
}

// newOneWaitWalk has walked once and found widget-A. Then the type came back, and there is
// a widget-B to find.
func newOneWaitWalk(t *testing.T) *oneWaitWalk {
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
	o.e.onUnreadableTypeWatched(oneWaitType("as"))
	return o
}

func (o *oneWaitWalk) pass(t *testing.T) {
	t.Helper()
	leverBWaitReady(o.e)
	if o.e.queue.Len() == 0 {
		t.Fatal("SETUP: no pass is queued")
	}
	s, _ := o.e.queue.Get()
	o.e.processScope(context.Background(), s)
}

// cutPass is a pass whose budget ends while it walks.
func (o *oneWaitWalk) cutPass(t *testing.T) {
	t.Helper()
	budget := prewarmScopeTimeoutFn
	prewarmScopeTimeoutFn = func(prewarmScope) time.Duration { return 20 * time.Millisecond }
	o.roots = func(ctx context.Context) ([]navigationRoot, error) {
		<-ctx.Done()
		return []navigationRoot{{}}, nil // never walked: the budget is over
	}
	o.pass(t)
	o.roots, prewarmScopeTimeoutFn = nil, budget
}

func TestOneWaitPass_RootsThatCannotBeReadLeaveTheWalkToTheNext(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	o := newOneWaitWalk(t)
	o.roots = func(context.Context) ([]navigationRoot, error) { return nil, errors.New("503") }
	for i := 0; i < 3; i++ {
		o.pass(t)
	}
	o.roots = nil
	o.pass(t)
	if n := o.walk.walkCount(); n != 2 || !o.seeded["widget-B"] {
		t.Fatalf("RED: the roots can be read again: %d walks, prepared %v, want 2 and widget-B", n, o.seeded)
	}
}

func TestOneWaitPass_ABudgetThatEndsInTheWalkLeavesItToTheNext(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	o := newOneWaitWalk(t)
	o.cutPass(t)
	o.pass(t)
	if n := o.walk.walkCount(); n != 2 || !o.seeded["widget-B"] {
		t.Fatalf("RED: the pass after the cut walk: %d walks, prepared %v, want 2 and widget-B", n, o.seeded)
	}
}

// A walk that never fits into the budget must not keep the known pages from being prepared.
func TestOneWaitPass_AWalkThatNeverFitsIsGivenUp(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	o := newOneWaitWalk(t)
	for i := 0; i < bootMaxNoProgressPasses; i++ {
		o.cutPass(t)
	}
	clear(o.seeded)
	o.pass(t)
	if n := o.walk.walkCount(); n != 1 || !o.seeded["widget-A"] {
		t.Fatalf("RED: the pass after %d cut walks: %d walks, prepared %v, want no new walk and widget-A", bootMaxNoProgressPasses, n, o.seeded)
	}
}
