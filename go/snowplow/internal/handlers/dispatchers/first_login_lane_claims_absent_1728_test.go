package dispatchers

// first_login_lane_claims_absent_1728_test.go — #1718/#1728 review: claim() for
// a landing widget the live informer does not hold (#859: the key folds the
// widget's own inline extras, read live).
//
//	A1  an absent widget registers NO flight: a /call for its key builds cold,
//	    with no join and no wait
//	A2  the same unit, once live, IS claimed by the next claim() of the same job

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/objects"
)

func TestL1728_A_AnAbsentLandingWidgetIsNeverClaimed_AndIsClaimedOnceLive(t *testing.T) {
	env, _ := l1718Setup(t)
	env.lane.ready = func() bool { return false } // the hook leaves the class to this test
	u := l1718Unit(t, env, "chip")
	saved := liveObj(u) // the object the informer holds now
	key := l1718KeyOf(t, u)
	if saved.GetName() != u.Name {
		t.Fatal("PRECONDITION: the unit is live in the informer")
	}
	l1646Login(t, env, "newbie")
	id, _ := learnedIdentityFor(t, env)
	if _, ok := laneTargetFor(id, u.GVR); !ok {
		t.Fatal("PRECONDITION: the class has a target for the unit")
	}
	// The customer's /call is answered from the fetch seam whatever the
	// informer read the lane does: only the lane's read is under test.
	t.Cleanup(setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: u.GVR, Unstructured: saved.DeepCopy()}
	}))

	deleteLive(u.GVR, u.Namespace, u.Name)
	t.Cleanup(func() { putLive(u.GVR, saved) })
	if _, ok := peekLiveWidgetOK(u); ok {
		t.Fatal("PRECONDITION: the widget is absent from the informer")
	}

	c := newLaneClaims(time.Now())
	if err := c.claim(context.Background(), env.deps, id, []navWidgetEntry{u}); err != nil {
		t.Fatal(err)
	}
	if buildInFlight(key) {
		t.Fatal("A1 RED: claim() registered a flight for a widget the informer does not hold")
	}
	c.mu.Lock()
	n := len(c.byUnit)
	c.mu.Unlock()
	if n != 0 {
		t.Fatalf("A1 RED: %d unit(s) recorded as claimed for an absent widget", n)
	}

	// A later /call for the key builds cold: it is the leader at once, never a joiner.
	before := env.resolvesOf(u.Name)
	done := l1718Async(env, l1718Ctx(), u)
	select {
	case rec := <-done:
		if rec.Code != 200 {
			t.Fatalf("A1: the /call answered %d", rec.Code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("A1 RED: the /call waited (on a join or a claim) instead of building cold")
	}
	if got := env.resolvesOf(u.Name) - before; got != 1 {
		t.Fatalf("A1: the /call resolved the unit %d times, want exactly its own cold build", got)
	}
	if buildJoinWaiting.Load() != 0 {
		t.Fatal("A1 RED: a join waiter is parked on the key")
	}
	l1646WaitFor(t, "the /call's flight to end", func() bool { return !buildInFlight(key) })

	// The widget becomes live before the second claim() of the same job: claimed.
	putLive(u.GVR, saved)
	if err := c.claim(context.Background(), env.deps, id, []navWidgetEntry{u}); err != nil {
		t.Fatal(err)
	}
	if !buildInFlight(key) {
		t.Fatal("A2 RED: the now-live widget was not claimed by the next claim() of the job")
	}
	c.releaseAll()
	l1646WaitFor(t, "the claim to be released", func() bool { return !buildInFlight(key) })
}
