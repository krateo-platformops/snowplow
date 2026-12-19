package dispatchers

// build_flight_1646_test.go — #1646: the single-flight join at the /call
// handler (the RESTAction handler through the H1 harness), and the registry.
//
//	J1 a /call during another /call's build joins it: ONE resolve, equal bytes.
//	J2 the leader fails: the joiner wakes, resolves once itself, inherits nothing.
//	J3 a cancelled joiner leaves without touching the build; a cancelled leader
//	   wakes the joiners.
//	J4 identity: a request whose key differs (or is ineligible) never waits.
//	J5 a nested loopback re-entry never joins and never leads.
//	J6 registry: another key never joins; end is idempotent; a busy key refuses
//	   a second leader.

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
)

type j1646Env struct {
	t       *testing.T
	resolve atomic.Int64
	entered chan struct{}
	gate    chan struct{}
	failFn  atomic.Pointer[func() error]
}

func j1646Setup(t *testing.T) *j1646Env {
	t.Helper()
	h1BuildWatcher(t)
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	e := &j1646Env{t: t, entered: make(chan struct{}, 16), gate: make(chan struct{})}
	resolved := &templatesv1.RESTAction{}
	resolved.SetName(h1RAName)
	resolved.SetNamespace(h1NS)
	restore := installRAFakes(t, h1RAUnstructured(), func() bool { return true },
		func(ctx context.Context, _ restactions.ResolveOptions) (*templatesv1.RESTAction, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			e.resolve.Add(1)
			e.entered <- struct{}{}
			select {
			case <-e.gate:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			if f := e.failFn.Load(); f != nil {
				if err := (*f)(); err != nil {
					return nil, err
				}
			}
			return resolved, nil
		})
	t.Cleanup(restore)
	return e
}

func (e *j1646Env) serve(ctx context.Context, hdr map[string]string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/call", nil).WithContext(ctx)
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	RESTAction().ServeHTTP(rec, req)
	return rec
}

func (e *j1646Env) key(ctx context.Context) string {
	k, _, _ := dispatchCacheLookupKey(ctx, "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource,
		h1NS, h1RAName, -1, -1, nil)
	return k
}

func TestJ1646_ACallDuringAnotherCallsBuildJoinsIt_OneResolve(t *testing.T) {
	e := j1646Setup(t)
	ctx := h1ReqCtx(h1User)
	leader := make(chan *httptest.ResponseRecorder, 1)
	go func() { leader <- e.serve(ctx, nil) }()
	<-e.entered
	if !buildInFlight(e.key(ctx)) {
		t.Fatal("the leader's key must be in flight")
	}
	joiner := make(chan *httptest.ResponseRecorder, 1)
	go func() { joiner <- e.serve(ctx, nil) }()
	l1646WaitFor(t, "the second /call to join", func() bool { return buildJoinWaiting.Load() == 1 })
	close(e.gate)
	a, b := <-leader, <-joiner
	if a.Code != 200 || b.Code != 200 {
		t.Fatalf("codes %d %d", a.Code, b.Code)
	}
	if got := e.resolve.Load(); got != 1 {
		t.Fatalf("J1 RED: %d resolves for one key; the second /call must join the build", got)
	}
	if a.Body.String() != b.Body.String() {
		t.Fatalf("joiner body differs from the leader's")
	}
	if buildInFlight(e.key(ctx)) || buildInflight.Load() != 0 {
		t.Fatal("the flight must be over")
	}
}

func TestJ1646_ALeaderThatFails_JoinerResolvesOnceItself_InheritsNothing(t *testing.T) {
	e := j1646Setup(t)
	var calls atomic.Int64
	fail := func() error { // the FIRST resolve (the leader's) fails, later ones succeed
		if calls.Add(1) == 1 {
			return errors.New("leader boom")
		}
		return nil
	}
	e.failFn.Store(&fail)
	ctx := h1ReqCtx(h1User)
	leader := make(chan *httptest.ResponseRecorder, 1)
	go func() { leader <- e.serve(ctx, nil) }()
	<-e.entered
	joiner := make(chan *httptest.ResponseRecorder, 1)
	go func() { joiner <- e.serve(ctx, nil) }()
	l1646WaitFor(t, "the joiner to wait", func() bool { return buildJoinWaiting.Load() == 1 })
	close(e.gate)
	a, b := <-leader, <-joiner
	if a.Code == 200 {
		t.Fatalf("the leader should have failed, got 200")
	}
	if b.Code != 200 {
		t.Fatalf("J2 RED: the joiner inherited the leader's error: %d %s", b.Code, b.Body.String())
	}
	if got := e.resolve.Load(); got != 2 {
		t.Fatalf("resolves=%d, want 2 (leader + the joiner once, no chain)", got)
	}
	if buildJoinFellThrough.Load() != 1 {
		t.Fatalf("fell_through=%d", buildJoinFellThrough.Load())
	}
}

func TestJ1646_ACancelledJoinerLeavesAlone_ACancelledLeaderWakesTheJoiners(t *testing.T) {
	e := j1646Setup(t)
	ctx := h1ReqCtx(h1User)
	lctx, lcancel := context.WithCancel(ctx)
	leader := make(chan *httptest.ResponseRecorder, 1)
	go func() { leader <- e.serve(lctx, nil) }()
	<-e.entered

	jctx, jcancel := context.WithCancel(ctx)
	jdone := make(chan *httptest.ResponseRecorder, 1)
	go func() { jdone <- e.serve(jctx, nil) }()
	l1646WaitFor(t, "joiner waiting", func() bool { return buildJoinWaiting.Load() == 1 })
	jcancel()
	<-jdone
	if buildJoinCancelled.Load() != 1 || buildJoinWaiting.Load() != 0 {
		t.Fatalf("cancelled=%d waiting=%d", buildJoinCancelled.Load(), buildJoinWaiting.Load())
	}
	if !buildInFlight(e.key(ctx)) {
		t.Fatal("a cancelled joiner must not end the leader's build")
	}

	// A second joiner, then the leader is cancelled: the joiner wakes and resolves.
	second := make(chan *httptest.ResponseRecorder, 1)
	go func() { second <- e.serve(ctx, nil) }()
	l1646WaitFor(t, "second joiner waiting", func() bool { return buildJoinWaiting.Load() == 1 })
	lcancel()
	<-leader
	<-e.entered // the woken joiner resolves for itself
	close(e.gate)
	if r := <-second; r.Code != 200 {
		t.Fatalf("woken joiner: %d", r.Code)
	}
}

func TestJ1646_AnotherKeyNeverWaits_AndAnIneligibleKeyNeverJoins(t *testing.T) {
	e := j1646Setup(t)
	ctx := h1ReqCtx(h1User)
	leader := make(chan *httptest.ResponseRecorder, 1)
	go func() { leader <- e.serve(ctx, nil) }()
	<-e.entered

	// A different identity with no binding derives an ineligible key (#95): it
	// resolves under its own identity at once, never waiting on alice's build.
	bob := h1ReqCtx("bob")
	if k, _, in := dispatchCacheLookupKey(bob, "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource,
		h1NS, h1RAName, -1, -1, nil); k == e.key(ctx) && serveFromCacheEligible(in) {
		t.Fatal("PRECONDITION: bob must not share alice's eligible key")
	}
	bdone := make(chan *httptest.ResponseRecorder, 1)
	go func() { bdone <- e.serve(bob, nil) }()
	<-e.entered // bob's own resolve started while alice's is still in flight
	if buildJoinTotal.Load() != 0 || buildJoinWaiting.Load() != 0 {
		t.Fatalf("a different identity must never join: joined=%d waiting=%d", buildJoinTotal.Load(), buildJoinWaiting.Load())
	}
	close(e.gate)
	<-leader
	<-bdone
	if got := e.resolve.Load(); got != 2 {
		t.Fatalf("resolves=%d, want 2 (one per identity)", got)
	}
}

func TestJ1646_ANestedLoopbackReentryNeverJoinsNorLeads(t *testing.T) {
	e := j1646Setup(t)
	ctx := h1ReqCtx(h1User)
	leader := make(chan *httptest.ResponseRecorder, 1)
	go func() { leader <- e.serve(ctx, nil) }()
	<-e.entered
	nested := make(chan *httptest.ResponseRecorder, 1)
	go func() { nested <- e.serve(ctx, map[string]string{cache.NestedDepthHeader: "1"}) }()
	<-e.entered // resolves at once: it did not wait
	if buildJoinTotal.Load() != 0 {
		t.Fatalf("a nested loopback request joined a build")
	}
	close(e.gate)
	<-leader
	<-nested
	if buildInflight.Load() != 0 {
		t.Fatalf("inflight=%d: the nested request must not have led", buildInflight.Load())
	}
}

func TestJ1646_Registry_OtherKeyNeverJoins_EndIsIdempotent_BusyKeyRefusesASecondLeader(t *testing.T) {
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	end, leader := beginBuild("kA")
	if !leader {
		t.Fatal("first leader")
	}
	if _, second := beginBuild("kA"); second {
		t.Fatal("a busy key must refuse a second leader")
	}
	jr := joinBuild(context.Background(), "kB", true)
	if jr.waited || jr.err != nil {
		t.Fatalf("another key must not join: %v %v", jr.waited, jr.err)
	}
	if jr := joinBuild(context.Background(), "", true); jr.waited {
		t.Fatal("the empty key never joins")
	}
	end()
	end() // idempotent
	if buildInflight.Load() != 0 || buildInFlight("kA") {
		t.Fatal("ended")
	}
	if _, l := beginBuild("kA"); !l {
		t.Fatal("a finished key can be led again")
	}
	_ = http.StatusOK
	_ = time.Second
}
