package cache

import (
	"context"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func shareForTest(t *testing.T, user string, groups ...string) *FirstLoginShare {
	t.Helper()
	memoCacheOn(t)
	ObserveLiveIdentity(user, groups, time.Now().Add(time.Hour))
	SetFirstLoginLaneOwned(LearnedClassKey(user, groups), true)
	t.Cleanup(ResetLearnedIdentitiesForTest)
	s := OpenFirstLoginShare(user, groups)
	t.Cleanup(s.Close)
	return s
}

// Every input of an answer is in its key.
func TestFirstLoginShare_EveryInputIsInTheKey(t *testing.T) {
	type in struct {
		gvr                     schema.GroupVersionResource
		version, ns, name, user string
		groups                  []string
		rights, extras          string
		perPage, page           int
	}
	var s *FirstLoginShare
	key := func(i in) string {
		return s.Key(i.gvr, i.version, i.ns, i.name, i.user, i.groups, i.rights, i.extras, i.perPage, i.page)
	}
	base := in{schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "r"}, "7", "ns", "n", "u", []string{"a", "b"}, "c", "x", 5, 1}
	seen := map[string]string{key(base): "the base"}
	for what, change := range map[string]func(*in){
		"the API group":           func(i *in) { i.gvr.Group = "g2" },
		"the API version":         func(i *in) { i.gvr.Version = "v2" },
		"the resource":            func(i *in) { i.gvr.Resource = "r2" },
		"the object's version":    func(i *in) { i.version = "8" },
		"the namespace":           func(i *in) { i.ns = "ns2" },
		"the name":                func(i *in) { i.name = "n2" },
		"the user":                func(i *in) { i.user = "u2" },
		"the groups":              func(i *in) { i.groups = []string{"a"} },
		"the rights":              func(i *in) { i.rights = "c2" },
		"the values handed to it": func(i *in) { i.extras = "x2" },
		"the size of the page":    func(i *in) { i.perPage = 6 },
		"the number of the page":  func(i *in) { i.page = 2 },
	} {
		i := base
		change(&i)
		k := key(i)
		if other, dup := seen[k]; dup {
			t.Errorf("RED: %s isn't in the key: the same as %s", what, other)
		}
		seen[k] = what
	}
	same := base
	same.groups = []string{"b", "a"}
	if key(same) != key(base) {
		t.Error("the order of the groups must not matter")
	}
}

// The memory is found for the person whose job it is, and only while the job runs.
func TestFirstLoginShare_FoundForItsPersonWhileTheJobRuns(t *testing.T) {
	s := shareForTest(t, "newbie", "devs", "ops")
	if FirstLoginShareOf("newbie", []string{"ops", "devs"}) != s {
		t.Error("RED: not found for its own person")
	}
	if FirstLoginShareOf("newbie", []string{"devs"}) != nil || FirstLoginShareOf("other", []string{"devs", "ops"}) != nil {
		t.Error("RED: found for somebody with another name or other groups")
	}
	if _, first := s.Begin(t.Context(), "k"); !first {
		t.Fatal("SETUP: the first who asks computes")
	}
	s.Close()
	s.Close() // idempotent
	if FirstLoginShareOf("newbie", []string{"devs", "ops"}) != nil {
		t.Error("RED: found after the job")
	}
	if r, _ := s.Begin(t.Context(), "k2"); r != nil {
		t.Error("RED: a computation is registered after the job")
	}
}

// meetsTheCircle: the computation comes to an object that is being resolved above it.
func meetsTheCircle(_ *FirstLoginShare, r *ShareRun, _ func(), ctx context.Context) {
	NoteNestedResolve(r.On(ctx), "above")
}

// Whatever ends a computation wakes who waits, once and with the right advice.
func TestFirstLoginShare_WhoWaitsIsWoken(t *testing.T) {
	for name, c := range map[string]struct {
		ends  func(s *FirstLoginShare, r *ShareRun, cancel func(), ctx context.Context)
		again bool // look and begin again
		apart bool // nobody waits for this answer any more
	}{
		"the token of who asks is sent": {ends: func(_ *FirstLoginShare, r *ShareRun, _ func(), _ context.Context) { r.Outside(true) }, apart: true},
		"a third party is asked":        {ends: func(_ *FirstLoginShare, r *ShareRun, _ func(), _ context.Context) { r.Outside(false) }, apart: true},
		"it fails":                      {ends: func(_ *FirstLoginShare, r *ShareRun, _ func(), ctx context.Context) { r.End(ctx) }},
		"a circle that begins above it": {ends: meetsTheCircle, again: true},
		"it is cut":                     {ends: func(_ *FirstLoginShare, _ *ShareRun, cancel func(), _ context.Context) { cancel() }, again: true},
		"the job ends":                  {ends: func(s *FirstLoginShare, _ *ShareRun, _ func(), _ context.Context) { s.Close() }, apart: true},
	} {
		t.Run(name, func(t *testing.T) {
			s := shareForTest(t, "newbie", "devs")
			ctx, cancel := context.WithCancel(WithNestedResolveAncestor(t.Context(), "above"))
			defer cancel()
			run, first := s.Begin(ctx, "k")
			joined, second := s.Begin(t.Context(), "k")
			if !first || second || joined != run {
				t.Fatal("SETUP: the first computes and the second waits for it")
			}
			woken := make(chan bool, 1)
			go func() { woken <- joined.Wait(t.Context()) }()
			c.ends(s, run, cancel, ctx)
			select {
			case again := <-woken:
				if again != c.again {
					t.Errorf("RED: again = %v, want %v", again, c.again)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("RED: still waiting after 20 seconds")
			}
			run.End(ctx) // what the one who computes does in the end, whatever happened
			if next, begins := s.Begin(t.Context(), "k"); c.apart != (next == nil) || begins != !c.apart {
				t.Errorf("RED: the next one: run %v, first %v; want it to compute alone: %v", next != nil, begins, c.apart)
			}
		})
	}
}

// woken waits for r under ctx on its own goroutine and hands on what Wait says.
func woken(ctx context.Context, r *ShareRun) <-chan bool {
	again := make(chan bool, 1)
	go func() { again <- r.Wait(ctx) }()
	return again
}

func wantWoken(t *testing.T, who string, again <-chan bool) {
	t.Helper()
	select {
	case a := <-again:
		if !a {
			t.Errorf("RED: %s is told to compute alone, want to look and begin again", who)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("RED: %s still waits after 20 seconds", who)
	}
}

// While a part of the lane queues for memory, a person's request takes its place, and who
// waited for that part waits for the person's computation. Once it goes on, it is waited for.
func TestFirstLoginShare_APersonDoesNotWaitForAComputationThatQueues(t *testing.T) {
	s := shareForTest(t, "newbie", "devs")
	lane := WithBackgroundResolveOrigin(t.Context(), BackgroundOriginCohortSeed)
	person := t.Context()
	run, first := s.Begin(lane, "k")
	if !first {
		t.Fatal("SETUP: the first who asks computes")
	}

	// It queues, nobody takes its place, and it goes on.
	waits := woken(person, run)
	goesOn := NoteComputationParked(run.On(lane))
	wantWoken(t, "the person", waits)
	goesOn()
	if r, first := s.Begin(person, "k"); r != run || first {
		t.Fatal("RED: a computation that doesn't queue any more is computed a second time")
	}

	// Two of its steps queue, and one of them goes on: it still queues.
	one, two := NoteComputationParked(run.On(lane)), NoteComputationParked(run.On(lane))
	defer two()
	one()
	if r, first := s.Begin(lane, "k"); r != run || first {
		t.Fatal("RED: a part of the lane takes the place, only to queue as well")
	}
	part := woken(lane, run)
	select {
	case <-part:
		t.Fatal("RED: a part of the lane is woken while nobody computes in its place")
	case <-time.After(50 * time.Millisecond):
	}
	taken, first := s.Begin(person, "k")
	if !first || taken == run {
		t.Fatal("RED: the person's request doesn't compute in the place of the one that queues")
	}
	wantWoken(t, "the other part of the lane", part)
	for who, ctx := range map[string]context.Context{"a second request": person, "a part of the lane": lane} {
		if r, first := s.Begin(ctx, "k"); r != taken || first {
			t.Errorf("RED: %s doesn't wait for the person's computation", who)
		}
	}
	run.End(lane) // the one that was replaced ends: the other one stays
	if r, _ := s.Begin(person, "k"); r != taken {
		t.Error("RED: the end of the one that queued ends the person's computation")
	}
	NoteComputationParked(lane)() // no computation that others wait for: nothing
}

func TestFirstLoginShare_TheWaitIsCounted(t *testing.T) {
	s := shareForTest(t, "newbie", "devs")
	run, _ := s.Begin(t.Context(), "k")
	begins := make(chan struct{})
	t.Cleanup(SetShareWaitHookForTest(func() { close(begins) }))
	before := FirstLoginLaneStatsSnapshot()
	waits := woken(t.Context(), run)
	<-begins
	time.Sleep(50 * time.Millisecond)
	run.Leave()
	wantWoken(t, "the one who waits", waits)
	now := FirstLoginLaneStatsSnapshot()
	if n, ms := now.SharedWaited-before.SharedWaited, now.SharedWaitMS-before.SharedWaitMS; n != 1 || ms < 25 {
		t.Errorf("RED: counted %d wait(s) of %d ms together, want 1 of about 50", n, ms)
	}
}

// An answer that resolved an object inside it isn't for somebody who is asked for from inside
// that object: there the nested resolve would have stopped. For everybody else it is.
func TestFirstLoginShare_AKeptAnswerIsNotTakenFromInsideItsOwnCircle(t *testing.T) {
	s := shareForTest(t, "newbie", "devs")
	ctx := WithNestedResolveAncestor(t.Context(), "panels/ns/other")
	run, first := s.Begin(ctx, "k")
	if !first {
		t.Fatal("SETUP: the first who asks computes")
	}
	NoteNestedResolve(run.On(ctx), "panels/ns/inside")
	run.judged, run.kept = true, true // Judge let it pass
	run.Keep([]byte(`{"v":"1"}`), nil, nil, DepGenEpochNow(), nil, PutGateEffects{})
	run.End(ctx)
	takes := func(ctx context.Context) bool {
		body, _, _, _, _, _, ok := s.Load(ctx, "k")
		return ok && body["v"] == "1"
	}
	inside := WithNestedResolveAncestor(t.Context(), "panels/ns/inside")
	before := FirstLoginLaneStatsSnapshot().SharedRefusedCircle
	if takes(inside) {
		t.Error("RED: taken from inside its own circle")
	}
	if n := FirstLoginLaneStatsSnapshot().SharedRefusedCircle - before; n != 1 {
		t.Errorf("RED: counted %d time(s), want 1", n)
	}
	if r, _ := s.Begin(inside, "k"); r != nil {
		t.Error("RED: who can't take it computes for others, or waits")
	}
	if !takes(ctx) || !takes(t.Context()) {
		t.Error("RED: not taken by who would compute the same")
	}
	s.Close()
	if takes(ctx) || s.answers != nil {
		t.Error("RED: the answers outlive the job")
	}
}
