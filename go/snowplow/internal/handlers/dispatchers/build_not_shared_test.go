//go:build unit

package dispatchers

// build_not_shared_test.go: nobody waits for a build whose answer cannot be theirs
// (build_flight.go, WHO STOPS WAITING). On the real handlers, with the service, the cluster
// and the calls of older_response_test.go. A failure of the rule starts with "RED:".

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
)

// nsPeople have the same rights, so they have the same key.
var nsPeople = []string{"ns-erin", "ns-frank", "ns-grace"}

// nsEnv is a widget, or a RESTAction, with one stage. Its first computation is held before
// it reads anything until begin is called. The service answers when free is called.
type nsEnv struct {
	*orEnv
	kind     string
	computed atomic.Int64
	entered  chan struct{}
	begin    func()
	free     func()
	signIns  sync.Map // the Authorization of each request that the service has got
	all      sync.WaitGroup
}

func nsSetup(t *testing.T, kind, ttl string, stage func() map[string]any) *nsEnv {
	t.Helper()
	users := psUsers
	psUsers = append(slices.Clone(users), nsPeople...)
	t.Cleanup(func() { psUsers = users })
	started, answered := make(chan struct{}), make(chan struct{})
	e := &nsEnv{orEnv: orSetup(t, orFeed("")), kind: kind, entered: make(chan struct{}),
		begin: sync.OnceFunc(func() { close(started) }), free: sync.OnceFunc(func() { close(answered) })}
	e.edit(t, stage())
	cache.Global().WaitQuietForTest(t) // every handler has been told of the edit
	e.ra = k1221RA(stage())
	if ttl != "" {
		e.cr.SetAnnotations(map[string]string{externalCacheTTLAnnotation: ttl})
	}
	e.src.says(func(w http.ResponseWriter, r *http.Request) {
		e.signIns.Store(r.Header.Get("Authorization"), true)
		select {
		case <-answered:
			orGood("for-"+r.Header.Get("Authorization"))(w, r)
		case <-r.Context().Done():
		}
	})
	hold := func() {
		if e.computed.Add(1) == 1 {
			close(e.entered)
			<-started
		}
	}
	if kind == "widget" {
		real := widgetsResolveFn
		t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
			hold()
			return real(ctx, o)
		}))
	} else {
		real := restactionsResolveFn
		t.Cleanup(setRestactionsResolveForTest(func(ctx context.Context, o restactions.ResolveOptions) (*templatesv1.RESTAction, error) {
			hold()
			return real(ctx, o)
		}))
	}
	t.Cleanup(func() { e.begin(); e.free(); e.all.Wait() })
	return e
}

func (e *nsEnv) keyOf(ctx context.Context) string {
	if e.kind == "widget" {
		return e.key(ctx)
	}
	k, _, _ := dispatchCacheLookupKey(ctx, "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource,
		h1NS, psRAName, -1, -1, nil)
	return k
}

func (e *nsEnv) open(ctx context.Context) <-chan *httptest.ResponseRecorder {
	got := make(chan *httptest.ResponseRecorder, 1)
	e.all.Go(func() { got <- e.callAs(e.kind, ctx, "") })
	return got
}

// firstAndSecond opens it for two people with one key: the first computes it, the second
// waits. Then the computation goes on.
func (e *nsEnv) firstAndSecond(first, second context.Context) (a, b <-chan *httptest.ResponseRecorder) {
	e.t.Helper()
	if k := e.keyOf(first); k == "" || k != e.keyOf(second) {
		e.t.Fatal("SETUP: the two must have one key")
	}
	a = e.open(first)
	select {
	case <-e.entered:
	case <-time.After(20 * time.Second):
		e.t.Fatal("SETUP: the first one must compute it")
	}
	b = e.open(second)
	nsSoon(e.t, "somebody with the same key waits for a build that has sent nothing", func() bool { return buildJoinWaiting.Load() == 1 })
	e.begin()
	return a, b
}

// nsSoon reports whether ok holds within 10 seconds, and says RED if not.
func nsSoon(t *testing.T, want string, ok func() bool) bool {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Errorf("RED: not so after 10 seconds: %s", want)
			return false
		}
	}
	return true
}

func nsAnswer(t *testing.T, who string, got <-chan *httptest.ResponseRecorder) string {
	t.Helper()
	select {
	case rec := <-got:
		if rec.Code != http.StatusOK {
			t.Errorf("RED: %s: want a 200, got %d: %s", who, rec.Code, psTrunc(rec.Body.String(), 400))
		}
		return rec.Body.String()
	case <-time.After(20 * time.Second):
		t.Fatalf("RED: %s has no answer although the service has answered", who)
		return ""
	}
}

func nsSignedIn() map[string]any {
	s := orFeed("")
	s["exportJwt"] = true
	return s
}

// The service hangs for the first person. The call of the second, who waited, and of the
// third, who comes later, reaches it all the same, and each gets their own answer.
func TestBuildNotShared_ACallWithThePersonsSignInHoldsUpNobodyElse(t *testing.T) {
	for _, c := range []struct{ name, kind, ttl string }{
		{"a RESTAction", "restaction", ""},
		{"a widget around it", "widget", ""},
		{"a widget that may be stored for a time", "widget", "60"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := nsSetup(t, c.kind, c.ttl, nsSignedIn)
			sent := func(who string) func() bool {
				return func() bool { _, ok := e.signIns.Load("Bearer jwt-" + who); return ok }
			}
			var got [3]<-chan *httptest.ResponseRecorder
			got[0], got[1] = e.firstAndSecond(e.user(nsPeople[0]), e.user(nsPeople[1]))
			if nsSoon(t, "the second person's call is sent while the first one's hangs", sent(nsPeople[1])) {
				if !buildInFlight(e.keyOf(e.user(nsPeople[0]))) {
					t.Error("SETUP: the first one's build must not have ended")
				}
			}
			got[2] = e.open(e.user(nsPeople[2]))
			nsSoon(t, "the call of a third person, who comes later, is sent while the first one's hangs", sent(nsPeople[2]))
			e.free()
			for i, who := range nsPeople {
				body := nsAnswer(t, who, got[i])
				if !strings.Contains(body, "for-Bearer jwt-"+who) {
					t.Errorf("RED: %s has no answer to their own sign-in: %s", who, psTrunc(body, 400))
				}
				for _, other := range nsPeople {
					if other != who && strings.Contains(body, "jwt-"+other) {
						t.Errorf("RED: %s got the answer made for %s", who, other)
					}
				}
			}
			for _, k := range e.store.KeysForTest() {
				if cell, ok := e.store.GetNoTouch(k); ok && cell != nil && strings.Contains(string(cell.Raw()), "for-Bearer") {
					t.Error("RED: an answer to a person's sign-in is stored")
				}
			}
		})
	}
}

// The service is asked with the endpoint's own credential: what it says may be anybody's.
func TestBuildNotShared_AServiceIsWaitedForOnlyWhereTheAnswerMayBeStored(t *testing.T) {
	for _, c := range []struct {
		name, kind, ttl string
		waits           bool
	}{
		{"a RESTAction", "restaction", "", false},
		{"a widget", "widget", "", false},
		{"a widget that may be stored for a time", "widget", "60", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := nsSetup(t, c.kind, c.ttl, func() map[string]any { return orFeed("") })
			erin, frank := e.user(nsPeople[0]), e.user(nsPeople[1])
			first, second := e.firstAndSecond(erin, frank)
			nsSoon(t, "the first one's call is sent", func() bool { return e.src.asked.Load() >= 1 })
			if c.waits {
				time.Sleep(300 * time.Millisecond)
				if buildJoinWaiting.Load() != 1 {
					t.Error("RED: the second person doesn't wait for an answer that will be stored for both")
				}
			} else if nsSoon(t, "the second person waits no longer", func() bool { return buildJoinWaiting.Load() == 0 }) && !buildInFlight(e.keyOf(erin)) {
				t.Error("RED: the second person went on only when the first one's build had ended")
			}
			e.free()
			for who, got := range map[string]<-chan *httptest.ResponseRecorder{"the first": first, "the second": second} {
				if body := nsAnswer(t, who, got); !strings.Contains(body, "for-Bearer "+k1221Token) {
					t.Errorf("RED: %s lacks what the service said: %s", who, psTrunc(body, 400))
				}
			}
			if n := e.computed.Load(); c.waits && (n != 1 || e.src.asked.Load() != 1) {
				t.Errorf("RED: computed %d time(s), the service asked %d time(s), want once each", n, e.src.asked.Load())
			}
		})
	}
}

// A build that asks nobody outside is made once, as ever.
func TestBuildNotShared_AnOrdinaryBuildIsMadeOnce(t *testing.T) {
	for _, kind := range []string{"restaction", "widget"} {
		t.Run(kind, func(t *testing.T) {
			e := nsSetup(t, kind, "", func() map[string]any { return k1221TargetStage(k1221Shapes[0]) })
			first, second := e.firstAndSecond(e.aliceCtx, e.aliceCtx)
			if a, b := nsAnswer(t, "the first", first), nsAnswer(t, "the second", second); a != b || !strings.Contains(a, psSentinel) {
				t.Errorf("RED: the two answers differ, or lack the object: %s / %s", psTrunc(a, 300), psTrunc(b, 300))
			}
			if n := e.computed.Load(); n != 1 {
				t.Errorf("RED: computed %d times, want once", n)
			}
		})
	}
}

// Who resolves beside a build says nothing about it: what it asks is not what the build asks.
func TestBuildNotShared_OnlyTheOneWhoBuildsSaysSo(t *testing.T) {
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	end, build, _ := beginBuildState("not-shared")
	defer end()
	if build == nil {
		t.Fatal("SETUP: the first one builds")
	}
	if _, second, _ := beginBuildState("not-shared"); second != nil {
		t.Error("RED: a second one speaks for the build")
	}
	if ctx := t.Context(); withFlightNotice(ctx, nil, false) != ctx {
		t.Error("RED: a resolve that leads no build has a notice")
	}
}
