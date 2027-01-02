package dispatchers

// one_wait_heal_test.go: a type that can't be read while snowplow starts, and can be
// read later. The pages that need it must get warm without anybody opening them.
//
// The order of events is the start's own (phase1WarmupWith, with the real walk, barrier
// and content pass, and the real engine behind the seed):
//  1. the walk reads the type: one wait, then a 500. The filter of heal-page's RESTAction
//     can't do without that list, so the page fails and what hangs below it is not found.
//     heal-plain has no filter: it is computed without the list, and not stored;
//  2. the barrier ends without the type, the content pass fails for it once;
//  3. the boot passes fail for heal-page, and after two without progress none is queued.
//     For heal-plain none is queued at all: an answer that is not stored is no failure;
//  4. the start is over, the pages are cold;
//  5. the apiserver can list the type again, and the informer syncs.
// Nothing else happens then: no visit, no refresh, no keep-warm sweep (none is started).
//
// Not t.Parallel(): reassigns package vars.

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// oneWaitEngine is the process's engine, new for this test, with its passes counted.
type oneWaitEngine struct {
	t     *testing.T
	begun atomic.Int64
	ended atomic.Int64
	boots atomic.Int64
}

// start is what Phase1Warmup does with the engine.
func (o *oneWaitEngine) start(env *h643Env) {
	handler := makeBootScopeHandler(env.deps)
	cache.ResetGVRDiscoveredHooksForTest()
	cache.ResetRBACShiftHooksForTest()
	prewarmEngineInstance = nil
	prewarmEngineOnce = sync.Once{}
	ctx, stop := context.WithCancel(context.Background())
	o.t.Cleanup(func() {
		stop()
		for end := time.Now().Add(30 * time.Second); o.begun.Load() != o.ended.Load() && time.Now().Before(end); {
			time.Sleep(10 * time.Millisecond)
		}
		cache.ResetGVRDiscoveredHooksForTest()
		cache.ResetRBACShiftHooksForTest()
		cache.SetUnreadableTypeWatchedHook(nil)
		prewarmEngineInstance = nil
		prewarmEngineOnce = sync.Once{}
	})
	StartPrewarmEngine(ctx, func(ctx context.Context, s prewarmScope) error {
		o.begun.Add(1)
		if s.kind == scopeKindBoot {
			o.boots.Add(1)
		}
		return handler(ctx, s)
	}, func(prewarmScope, error) { o.ended.Add(1) })
	prewarmEngineSingleton().enqueueScope(prewarmScope{kind: scopeKindBoot})
}

// idle waits until no pass runs or waits, for half a second in a row.
func (o *oneWaitEngine) idle(when string) {
	o.t.Helper()
	quiet := 0
	for end := time.Now().Add(90 * time.Second); quiet < 50; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			o.t.Fatalf("SETUP: %s: the engine never came to rest", when)
		}
		if n := o.ended.Load(); n > 0 && n == o.begun.Load() && prewarmEngineSingleton().queue.Len() == 0 {
			quiet++
		} else {
			quiet = 0
		}
	}
}

// oneWaitAnswers is the prepared answers of a widget by the group of people they are for.
// The answer that all share is not among them.
func oneWaitAnswers(name string, groups []string) map[string]string {
	out := map[string]string{}
	for _, k := range h643WidgetKeysFor(name) {
		e, ok := cache.ResolvedCache().GetNoTouch(k)
		if !ok || e == nil || e.Inputs == nil || e.Inputs.CacheEntryClass != "widgets" {
			continue
		}
		for _, g := range groups {
			if slices.Contains(e.Inputs.RepresentativeGroups, g) {
				out[g] = string(e.RawJSON)
			}
		}
	}
	return out
}

func TestOneWaitHeal_ThePagesGetWarmWithoutAVisit(t *testing.T) {
	t.Setenv("PHASE1_SYNC_PASS_GRACE_SECONDS", "1")
	t.Setenv("PHASE1_SYNC_QUIESCENCE_SECONDS", "1")
	const root, page, below, plain = "b2-root", "heal-page", "heal-below", "heal-plain"
	tree := (&b2Tree{}).
		panel(root, "b2-root-ra", false, []string{page, plain}, "").
		panel(below, "heal-below-ra", false, nil, "")
	list := "/apis/" + h643ThingsGVR.Group + "/" + h643ThingsGVR.Version + "/namespaces/" + h643NS + "/" + h643ThingsGVR.Resource
	filtered := h643RA("heal-ra", "", list)
	filtered.Object["spec"].(map[string]any)["filter"] = `{names: [.s0.items[].metadata.name]}`
	tree.objs = append(tree.objs, filtered, h643RA("heal-plain-ra", "", list),
		b2Panel(page, "heal-ra", []string{below}, ""), b2Panel(plain, "heal-plain-ra", nil, ""))
	var unreadable atomic.Bool
	unreadable.Store(true)
	env := setup1233Prewarm(t, h643Opts{cohorts: 2, things: 2, objs: tree.objs, unreadable: &unreadable})
	resetExitWorld(t)
	b2ResetWalkChildren(t)
	h643Budget(t, nil)
	env.deps.lister = func(ctx context.Context) ([]navigationRoot, error) {
		u, err := env.dyn.Resource(h643WidgetGVR).Namespace(h643NS).Get(ctx, root, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		return []navigationRoot{{Root: u, GVR: h643WidgetGVR}}, nil
	}
	env.rw.EnsureResourceType(h643ThingsGVR)

	engine := &oneWaitEngine{t: t}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	d := env.deps
	err := phase1WarmupWith(ctx, env.rw, d.lister,
		func(ctx context.Context, r navigationRoot) error {
			return resolveNavigationRoot(ctx, r, d.saEP, d.saRC, d.authnNS, d.harvester, d.navHarv, nil)
		},
		func(ctx context.Context) { runContentPrewarmPass(ctx, d.harvester, d.saEP, d.saRC, d.authnNS) },
		func(context.Context) error {
			engine.start(env)
			engine.idle("the start")
			return nil
		}, nil)
	warm := func(name string) int { return len(h643WidgetKeysFor(name)) }
	t.Logf("the start: err=%v, %d boot passes, answers: %s %d, %s %d, %s %d, %s %d", err, engine.boots.Load(),
		root, warm(root), page, warm(page), below, warm(below), plain, warm(plain))
	if !cache.IsPhase1Done() {
		t.Fatal("SETUP: the start is not over")
	}
	groups := []string{"h643-g0", "h643-g1"} // the fixture's cohorts
	if len(oneWaitAnswers(root, groups)) != len(groups) || warm(page) != 0 || warm(plain) != 0 || warm(below) != 0 || b2WalkObs(below) != 0 {
		t.Fatalf("SETUP: after the start %s must be warm for each group, %s and %s cold, and %s not found yet (walked %d times)", root, page, plain, below, b2WalkObs(below))
	}
	if env.rw.IsServable(h643ThingsGVR) {
		t.Fatal("SETUP: the type was read during the start")
	}
	before := engine.boots.Load()

	unreadable.Store(false)
	for end := time.Now().Add(90 * time.Second); !env.rw.IsServable(h643ThingsGVR); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("SETUP: the informer never read the type")
		}
	}
	env.rw.WaitTypesWatchedForTest(t, h643ThingsGVR)
	engine.idle("the type is back")

	for _, name := range []string{page, below, plain} {
		answers := oneWaitAnswers(name, groups)
		if len(answers) != len(groups) {
			t.Errorf("RED: %s has %d prepared answers after the type came back, want one for each of %v", name, len(answers), groups)
		}
		if name == below {
			continue // it does not read the type
		}
		for g, body := range answers {
			for _, thing := range []string{"thing-0", "thing-1"} {
				if !strings.Contains(body, `"`+thing+`"`) {
					t.Errorf("RED: the prepared answer of %s for %s does not have %s: %s", name, g, thing, body)
				}
			}
		}
	}
	if got := engine.boots.Load() - before; got != 1 {
		t.Errorf("RED: %d boot passes after the type came back, want 1", got)
	}
}
