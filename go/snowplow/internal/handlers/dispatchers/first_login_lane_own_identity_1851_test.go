package dispatchers

// first_login_lane_own_identity_1851_test.go — #1851: the first-login lane
// builds a new class under the class's OWN identity.
//
// THE DEFECT (run35e: 843 home_unresolved during the ramp; code at b9159eba).
// laneTargetFor looked the class up in the seed target list, which holds ONE
// learned class per identity-class signature, the most recently seen. A new
// class whose group set another user already held (the normal external-IdP
// case) got no target: its nav read returned errHomeNotAuthorised, nothing was
// built, and the class was handed back.
//
//	R1 alice, then bob with the same groups (one signature; alice the most
//	   recently seen holder): bob's lane completes (no home_unresolved, no
//	   hand-back); the cells keyed by the signature, already live from alice's
//	   run, are skipped with ZERO resolves; the widget whose key folds the user
//	   name is built for bob, under bob's own key.
//	R2 a class the binding index does not authorise for the GVR gets no target
//	   (the existing check, unchanged).
//
// Everything below the resolver edge is real: the RBAC and Secrets informers,
// the learned registry and its first-login hook, the binding index, the lane,
// the Nav built as a unit and read back from its cell (laneMenuFromCell), the
// widget seed with its key derivation, liveness skip and Put.

import (
	"context"
	"sync"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// s1851Resolves counts widget resolves per requester and widget.
type s1851Resolves struct {
	mu sync.Mutex
	by map[string]map[string]int // user -> widget name -> resolves
}

func (r *s1851Resolves) add(user, name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.by[user] == nil {
		r.by[user] = map[string]int{}
	}
	r.by[user][name]++
}

func (r *s1851Resolves) of(user string) map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]int{}
	for k, v := range r.by[user] {
		out[k] = v
	}
	return out
}

func TestR1_1851_ASecondClassWithTheSameSignature_IsBuiltUnderItsOwnIdentity(t *testing.T) {
	const (
		team    = "team-1"
		alice   = "alice"
		bob     = "bob"
		perUser = "pb1" // a home-page widget whose key folds the user name
	)
	// Two groups per user (the base group + one team), as the bench's load
	// users: no one-binding representative holds that binding set, so the
	// signature is matched only through a learned class.
	groups := []string{l262Group, team}
	env := &l1646Env{l262Env: l262Setup(t, l262Opts{groupCohorts: []string{team}})}
	l262Stubs(t, l262StubOpts{})
	env.nav = l1646Declared(l1646Id)
	env.deps.navHarv = env.nav
	// The home page's pb1 declares spec.identityContext: its key folds the
	// requester's user name (effectiveKeyExtras).
	w := l1646Widget(perUser)
	w.Object["spec"] = map[string]any{"identityContext": []any{"username"}}
	putLive(h1WidgetGVR, w)
	// The Nav is built as a unit and read back from its cell (production).
	prevMenu := laneMenuObjectFn
	laneMenuObjectFn = laneMenuFromCell
	t.Cleanup(func() { laneMenuObjectFn = prevMenu })
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	resetFirstLoginLaneMetricsForTest()
	t.Cleanup(resetFirstLoginLaneMetricsForTest)
	res := &s1851Resolves{by: map[string]map[string]int{}}
	t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		user := ""
		if ui, err := xcontext.UserInfo(ctx); err == nil {
			user = ui.Username
		}
		res.add(user, o.In.GetName())
		if o.In.GetName() == l1646Menu {
			return &unstructured.Unstructured{Object: l1646StdMenu()}, nil
		}
		return h1WidgetUnstructured(map[string]any{}), nil
	}))
	lctx, lcancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		lcancel()
		deadline := time.Now().Add(15 * time.Second)
		for {
			env.lane.mu.Lock()
			idle := env.lane.workers == 0
			env.lane.mu.Unlock()
			if idle || time.Now().After(deadline) {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
	})
	env.lane = newFirstLoginLane(lctx, env.deps)
	env.lane.ready = func() bool { return true }
	env.lane.admit = func() (int64, int64, int64) { return 1 << 40, 1 << 30, 1 << 10 }
	cache.RegisterFirstLoginHook(env.lane.onFirstLogin)

	login := func(user string, notBefore time.Time) {
		t.Helper()
		s := l262ClientconfigSecret(t, user+"-clientconfig", user, groups, notBefore, "1")
		if _, err := env.kube.CoreV1().Secrets(l262AuthnNS).Create(context.Background(), s, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	// alice signs in first: the lane builds her landing set.
	login(alice, time.Now().Add(-2*time.Minute))
	l1646WaitFor(t, "alice's lane run", func() bool { return laneCompleted.Load()+laneHandedBack.Load() == 1 && laneRunning.Load() == 0 })
	if laneCompleted.Load() != 1 {
		t.Fatalf("PRECONDITION: alice's class completes (completed=%d handed_back=%d home_unresolved=%d)",
			laneCompleted.Load(), laneHandedBack.Load(), laneHomeUnresolved.Load())
	}
	landing, home, _ := landingSetFor(context.Background(), env.deps, cache.LearnedIdentity{Username: alice, Groups: groups})
	if !home || len(landing) == 0 {
		t.Fatal("PRECONDITION: alice's landing set has a home page")
	}
	aliceCtx := l262CustomerCtx(alice, groups)
	if warm := l1646Warm(t, aliceCtx, landing); warm != len(landing) {
		t.Fatalf("PRECONDITION: alice's landing set is warm (%d of %d)", warm, len(landing))
	}

	// alice keeps using the portal: her class is the most recently seen holder
	// of the signature.
	cache.ObserveLiveIdentity(alice, groups, time.Now().Add(time.Hour))
	login(bob, time.Now().Add(-time.Minute))
	l1646WaitFor(t, "bob's lane run", func() bool { return laneStarted.Load() == 2 && laneRunning.Load() == 0 })

	// The defect's shape: one signature, and the signature-deduplicated seed
	// target list holds no target of bob's own.
	if learnedClassSignature(alice, groups) != learnedClassSignature(bob, groups) {
		t.Fatal("PRECONDITION: alice and bob share one identity-class signature")
	}
	bobKey := cache.LearnedIdentity{Username: bob, Groups: groups}.Key()
	for _, tg := range reseedIdentityTargetsAll(h1WidgetGVR) {
		if tg.Learned && learnedKey(tg) == bobKey {
			t.Fatal("PRECONDITION: the signature-deduplicated target list holds no target of bob's own")
		}
	}

	bobRes := res.of(bob)
	total := 0
	for _, v := range bobRes {
		total += v
	}
	t.Logf("lane after bob: started=%d completed=%d handed_back=%d home_unresolved=%d nav_unknown=%d; resolves(bob)=%d over %d widgets",
		laneStarted.Load(), laneCompleted.Load(), laneHandedBack.Load(), laneHomeUnresolved.Load(), laneNavUnknown.Load(),
		total, len(bobRes))
	if laneCompleted.Load() != 2 || laneHandedBack.Load() != 0 || laneHomeUnresolved.Load() != 0 || laneNavUnknown.Load() != 0 {
		t.Fatalf("bob's class: completed=%d handed_back=%d home_unresolved=%d nav_unknown=%d, want 2/0/0/0",
			laneCompleted.Load(), laneHandedBack.Load(), laneHomeUnresolved.Load(), laneNavUnknown.Load())
	}
	// Cells keyed by the signature are not rebuilt; the user-folded one is.
	if len(bobRes) != 1 || bobRes[perUser] != 1 {
		t.Fatalf("resolves under bob's identity: %d over %d widgets, want exactly one, of %s (got %d)", total, len(bobRes), perUser, bobRes[perUser])
	}
	bobCtx := l262CustomerCtx(bob, groups)
	for _, u := range landing {
		ka, _ := l1646Key(t, aliceCtx, u)
		kb, h := l1646Key(t, bobCtx, u)
		if _, ok := h.GetNoTouch(kb); !ok {
			t.Fatalf("bob's cell for %s is cold", u.Name)
		}
		if folds := u.Name == perUser; folds == (ka == kb) {
			t.Fatalf("%s: alice's and bob's keys equal=%v, want equal only for a signature-keyed cell", u.Name, ka == kb)
		}
	}
}

// R2 — the authorisation check is the one the learned enumeration applies: a
// class no binding in the GVR's bucket names gets no target; an authorised one
// gets ITSELF.
func TestR2_1851_TheTargetIsTheClassItself_AuthorisedByTheExistingCheck(t *testing.T) {
	const team = "team-1"
	_ = l262Setup(t, l262Opts{groupCohorts: []string{team}})
	authorised := cache.LearnedIdentity{Username: "carol", Groups: []string{l262Group, team}}
	tg, ok := laneTargetFor(authorised, h1WidgetGVR)
	if !ok || tg.Username != authorised.Username || len(tg.Groups) != 2 || !tg.Learned {
		t.Fatalf("an authorised class's target is itself (ok=%v learned=%v groups=%d same_user=%v)",
			ok, tg.Learned, len(tg.Groups), tg.Username == authorised.Username)
	}
	if _, ok := laneTargetFor(cache.LearnedIdentity{Username: "dave", Groups: []string{"unbound"}}, h1WidgetGVR); ok {
		t.Fatal("a class no binding names gets no target")
	}
	unindexed := schema.GroupVersionResource{Group: "unindexed.example", Version: "v1", Resource: "things"}
	if _, ok := laneTargetFor(authorised, unindexed); ok {
		t.Fatal("a class gets no target for a GVR no binding of it covers")
	}
}
