package dispatchers

// first_login_lane_follow_test.go — the lane builds what the person's own answers name,
// starting at the frame, for everybody from the sign-in on.
//
//	F1 what an answer names (laneNext): allowed, a GET, named in widgetData, served by
//	   a resolve handler, live; at the pagination of its path; a menu names the home page
//	F2 a part that is allowed but isn't shown is not built by the lane, and the class
//	   still goes to the background preparation
//	F3 with one slot, everybody who signed in is worked on, and the slots go round
//	F4 an answer that can't be stored still names what is next, without a second resolve
//	F5 a failed part ends its own branch only

import (
	"context"
	"sync"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestLaneFollow_F1_WhatAnAnswerNames(t *testing.T) {
	h := newNavWidgetHarvester()
	for _, n := range []string{"shown", "deep", "windowed", "hidden", "denied", "write"} {
		putLive(h1WidgetGVR, l1646Widget(n))
	}
	ref := func(id, name string, over map[string]any) map[string]any {
		m := l1646Ref(id, name, true)
		for k, v := range over {
			m[k] = v
		}
		return m
	}
	item := func(id string) map[string]any { return map[string]any{"resourceRefId": id} }
	obj := map[string]any{"status": map[string]any{
		"widgetData": map[string]any{
			"items": []any{item("r-shown"), item("r-denied"), item("r-write"), item("r-gone"), item("r-token"), item("r-raw")},
			"slots": map[string]any{"left": map[string]any{"any": []any{"r-deep", "r-windowed", "r-source"}}},
			"title": "about r-hidden", // a text that mentions an id is not the id
		},
		"resourcesRefs": map[string]any{"items": []any{
			ref("r-shown", "shown", nil),
			ref("r-hidden", "hidden", nil),
			ref("r-denied", "denied", map[string]any{"allowed": false}),
			ref("r-write", "write", map[string]any{"verb": "POST"}),
			ref("r-gone", "never-installed", nil),
			ref("r-token", "{name}-x", nil),
			ref("r-raw", "x", map[string]any{"path": "/call?apiVersion=v1&resource=configmaps&namespace=n&name=x"}),
			ref("r-deep", "deep", nil),
			ref("r-windowed", "windowed", map[string]any{"path": l1646RefPath("windowed") + "&perPage=5&page=2"}),
			ref("r-source", "x", map[string]any{"path": "/call?apiVersion=templates.krateo.io%2Fv1&resource=restactions&namespace=n&name=source"}),
			ref("", "shown", nil),
		}},
	}}
	next, menu := laneNext(context.Background(), h, obj)
	if menu {
		t.Fatal("items without a path are no menu")
	}
	l1646Same(t, l1646Names(next), []string{"shown", "deep", "windowed", "source"})
	if pg := next[2].Pagination; pg != (prewarmPagination{PerPage: 5, Page: 2}) {
		t.Fatalf("the part is built for another page than its path names: %+v", pg)
	}
	if !next[3].RESTAction || next[0].RESTAction {
		t.Fatal("a path that the RESTAction handler serves is a RESTAction, one that the widget handler serves is not")
	}

	// A menu names one page, whatever else its refs allow.
	for _, n := range []string{"pa", "pb", "pc"} {
		putLive(h1WidgetGVR, l1646Widget(n))
	}
	next, menu = laneNext(context.Background(), h, l1646StdMenu())
	if !menu {
		t.Fatal("items with a path are a menu")
	}
	l1646Same(t, l1646Names(next), []string{"pb"})
}

func TestLaneFollow_F2_APartThatIsNotShownIsLeftToTheBackground(t *testing.T) {
	env := l1646Setup(t, "newbie")
	// Page pb's answer still allows both children, but its widgetData names pb1 only.
	prev := laneAnswerFn
	laneAnswerFn = func(ctx context.Context, d rePrewarmDeps, id cache.LearnedIdentity, u navWidgetEntry) (map[string]any, error) {
		obj, err := prev(ctx, d, id, u)
		if err == nil && u.Name == "pb" {
			data := obj["status"].(map[string]any)["widgetData"].(map[string]any)
			data["items"] = data["items"].([]any)[:1]
		}
		return obj, err
	}
	t.Cleanup(func() { laneAnswerFn = prev })
	l1646Login(t, env, "newbie")
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	if n, m := env.resolvesOf("pb1"), env.resolvesOf("pb2"); n != 1 || m != 0 {
		t.Fatalf("RED: the part that the page shows was built %d times and the one it doesn't show %d times, want 1 and 0", n, m)
	}
	if got, want := laneUnits.Load(), uint64(len(env.landing)-1); got != want {
		t.Fatalf("the lane built %d parts, want %d: all that is shown", got, want)
	}
	if _, ok := cache.DrainPendingLearnedClasses()[cache.LearnedClassKey("newbie", []string{l262Group})]; !ok {
		t.Fatal("RED: the rest of the person's parts was not given to the background preparation")
	}
}

func TestLaneFollow_F3_EverybodyStartsAtTheSignIn_AndTheSlotsGoRound(t *testing.T) {
	users := []string{"one", "two", "three"}
	env := l1646Setup(t, users...)
	l1849OneUnitAtATime(env)
	step := make(chan struct{})
	var mu sync.Mutex
	var order []string // who got a slot, in order
	prev := laneBuildFn
	laneBuildFn = func(ctx context.Context, d rePrewarmDeps, req reseedRequest) error {
		mu.Lock()
		order = append(order, req.identity.Username)
		mu.Unlock()
		select {
		case <-step:
		case <-ctx.Done():
			return ctx.Err()
		}
		return prev(ctx, d, req)
	}
	t.Cleanup(func() { laneBuildFn = prev })
	for i, u := range users {
		l1646Login(t, env, u)
		l1646WaitFor(t, "everybody who signed in to be worked on, all but one waiting for the slot", func() bool {
			env.lane.mu.Lock()
			defer env.lane.mu.Unlock()
			return env.lane.workers == i+1 && len(env.lane.unitWaiters) == i
		})
	}
	close(step)
	l1646WaitFor(t, "every class to complete", func() bool { return laneCompleted.Load() == uint64(len(users)) })
	mu.Lock()
	defer mu.Unlock()
	if len(order) < 3 || order[0] != "one" || order[1] != "two" || order[2] != "three" {
		t.Fatalf("RED: the parts were built in the order %v, want everybody's frame before anybody's second part", order)
	}
}

func TestLaneFollow_F4_AnAnswerThatIsNotStoredStillNamesWhatIsNext(t *testing.T) {
	env, g := l1718Setup(t)
	direct := l1728CountDirectMenuResolves(t)
	g.mu.Lock()
	g.declineOne["sider"] = true
	g.mu.Unlock()
	l1646Login(t, env, "newbie")
	l1646WaitFor(t, "the lane to complete", func() bool { return laneCompleted.Load() == 1 })
	if w := l1646Warm(t, l1718Ctx(), []navWidgetEntry{l1718Unit(t, env, "sider")}); w != 0 {
		t.Fatal("PRECONDITION: the answer was not stored")
	}
	if env.resolvesOf("sider") != 1 || direct.Load() != 0 {
		t.Fatalf("RED: sider was resolved %d times and %d answers were resolved a second time, want 1 and 0", env.resolvesOf("sider"), direct.Load())
	}
	if env.resolvesOf("nav") != 1 || env.resolvesOf("pb2") != 1 {
		t.Fatal("RED: what is below an answer that was not stored was not built")
	}
}

func TestLaneFollow_F5_AFailedPartEndsItsOwnBranchOnly(t *testing.T) {
	env, g := l1718Setup(t)
	g.mu.Lock()
	g.failOne["ctx"] = true
	g.mu.Unlock()
	l1646Login(t, env, "newbie")
	l1646WaitFor(t, "the lane to hand the class back", func() bool { return laneHandedBack.Load() == 1 })
	if env.resolvesOf("ctx") != 1 || env.resolvesOf("chip") != 0 {
		t.Fatalf("ctx was resolved %d times and chip %d times, want 1 and 0", env.resolvesOf("ctx"), env.resolvesOf("chip"))
	}
	if env.resolvesOf("pb2") != 1 {
		t.Fatal("RED: a failed part kept the home page from being built")
	}
	l1718NoLandingFlights(t, env)
}
