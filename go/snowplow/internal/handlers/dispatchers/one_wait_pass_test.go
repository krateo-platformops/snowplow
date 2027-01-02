package dispatchers

// one_wait_pass_test.go: the boot pass that a type asks for when it can be read at last
// (onUnreadableTypeWatched): how many there are, and that it walks.

import (
	"context"
	"errors"
	"testing"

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

// The type comes back while a pass runs, and that pass is cut. The next one is the rest of
// a cut pass, which reuses what was found before; but the walk was before the type was back.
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
