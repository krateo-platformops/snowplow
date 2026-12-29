//go:build unit

package dispatchers

// older_answer_shared_test.go: an answer that only an older response of an outside
// service keeps out of the store is handed to the openings that wait for its build
// (build_flight.go). On the real widget handler, with the service, the cluster and the
// people of older_response_test.go. A failure of the rule starts with "RED:".

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// osEnv is a widget with a kept response of 90 seconds. The first computation of it is
// held until free is called: before it reads anything, or when it has read everything.
type osEnv struct {
	*orEnv
	computed   atomic.Int64
	entered    chan struct{}
	free       func()
	holdBefore bool
	fails      error  // what the first computation ends with
	outcomes   string // what the first computation says about its stages; "": what it is
}

// osSetup: the widget's owner lets its answer be stored for ttl seconds ("": not at all).
func osSetup(t *testing.T, ttl string) *osEnv {
	t.Helper()
	e := &osEnv{orEnv: orSetup(t, orFeed("")), entered: make(chan struct{})}
	e.first()
	cache.Global().WaitQuietForTest(t) // what the first read had watched is told of
	if ttl != "" {
		e.cr.SetAnnotations(map[string]string{externalCacheTTLAnnotation: ttl})
	}
	api.AgeKeptResponsesForTest(90 * time.Second)
	e.src.says(orGood("fig-two"))
	held := make(chan struct{})
	e.free = sync.OnceFunc(func() { close(held) })
	real := widgetsResolveFn
	t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		if e.computed.Add(1) != 1 {
			return real(ctx, o)
		}
		wait := func() { close(e.entered); <-held }
		if e.holdBefore {
			wait()
		}
		if e.outcomes != "" {
			api.ReplayStageOutcomes(ctx, e.outcomes)
		}
		res, err := real(ctx, o)
		if !e.holdBefore {
			wait()
		}
		if e.fails != nil {
			return nil, e.fails
		}
		return res, err
	}))
	return e
}

// together starts a first opening, then one with each of words. When all of these wait
// for the first, during runs, and the first goes on. The answers, the first one's first.
func (e *osEnv) together(leader context.Context, during func(), words ...string) []*httptest.ResponseRecorder {
	e.t.Helper()
	ctx, cancel := context.WithCancel(e.aliceCtx)
	recs := make([]*httptest.ResponseRecorder, len(words)+1)
	var all sync.WaitGroup
	e.t.Cleanup(func() { cancel(); e.free(); all.Wait() })
	all.Go(func() { recs[0] = e.call(leader, orOpening) })
	select {
	case <-e.entered:
	case <-time.After(20 * time.Second):
		e.t.Fatal("SETUP: the first opening must compute the widget")
	}
	for i, w := range words {
		all.Go(func() { recs[i+1] = e.call(ctx, w) })
	}
	l1646WaitFor(e.t, "everybody else to wait for the first", func() bool { return buildJoinWaiting.Load() == int64(len(words)) })
	if during != nil {
		during()
	}
	e.free()
	done := make(chan struct{})
	go func() { all.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		e.t.Fatal("RED: somebody still waits although the first computation has ended")
	}
	return recs
}

// wantComputed: so many computations since the setup.
func (e *osEnv) wantComputed(what string, want int64) {
	e.t.Helper()
	if n := e.computed.Load(); n != want {
		e.t.Errorf("RED: %s: computed %d time(s), want %d", what, n, want)
	}
}

func osWords(n int) []string {
	words := make([]string, n)
	for i := range words {
		words[i] = orOpening
	}
	return words
}

func TestOlderAnswer_AThousandOpeningsComputeItOnce(t *testing.T) {
	const people = 1000
	e := osSetup(t, "20")
	e.outcomes = `[{"name":"target","reason":"Forbidden"}]`
	recs := e.together(e.aliceCtx, nil, osWords(people-1)...)
	e.wantComputed("a thousand openings", 1)
	first := recs[0]
	e.want("the first opening", first, `"title":"fig-one|`, 90, 1)
	if first.Header().Get(util.HeaderStageOutcomes) != e.outcomes {
		t.Fatalf("SETUP: the first answer must say what became of its stages, got %q", first.Header().Get(util.HeaderStageOutcomes))
	}
	for i, rec := range recs[1:] {
		e.want("an opening that waited", rec, `"title":"fig-one|`, 90, 1)
		if rec.Body.String() != first.Body.String() {
			t.Errorf("RED: opening %d has another body than the first", i+1)
		}
		// Why nothing was stored for it is each one's own; the age is counted on.
		for _, h := range []http.Header{first.Header(), rec.Header()} {
			for name := range h {
				if name != ServeCauseHeader && name != "Age" && rec.Header().Get(name) != first.Header().Get(name) {
					t.Errorf("RED: opening %d: header %s is %q, the first one's %q", i+1, name, rec.Header().Get(name), first.Header().Get(name))
				}
			}
		}
		if t.Failed() {
			break
		}
	}
	if e.store.Has(e.key(e.aliceCtx)) {
		t.Error("RED: an answer with an older response in it is stored")
	}

	// Nothing of it is left for whoever comes later.
	e.want("the next opening", e.call(e.aliceCtx, orOpening), `"title":"fig-one|`, 90, 1)
	e.wantComputed("the next opening", 2)
}

func TestOlderAnswer_OnlyWhereItsOwnerLetsItBeStored(t *testing.T) {
	e := osSetup(t, "")
	for _, rec := range e.together(e.aliceCtx, nil, osWords(5)...) {
		e.want("an opening", rec, `"title":"fig-one|`, 90, 1)
	}
	e.wantComputed("six openings of a widget that may not be stored", 6)
}

// Bob may open the widget, and not see the object that Alice sees in it: another key.
func TestOlderAnswer_NeverForSomebodyWithOtherRights(t *testing.T) {
	e := osSetup(t, "20")
	bobs := make(chan *httptest.ResponseRecorder, 1)
	alice := e.together(e.aliceCtx, func() {
		before := buildJoinWaiting.Load()
		go func() { bobs <- e.call(e.user(psBob), orOpening) }()
		l1646WaitFor(t, "Bob to compute it, or to wait", func() bool {
			return e.computed.Load() == 2 || buildJoinWaiting.Load() > before
		})
	}, orOpening)
	if !psHasSentinel(alice[0].Body.Bytes()) || !psHasSentinel(alice[1].Body.Bytes()) {
		t.Fatal("SETUP: Alice must see the object that only she may read")
	}
	select {
	case bob := <-bobs:
		if psHasSentinel(bob.Body.Bytes()) {
			t.Error("RED: Bob got the answer made for Alice")
		}
		e.want("Bob's opening", bob, `"title":"fig-one|none"`, 90, 1)
	case <-time.After(20 * time.Second):
		t.Fatal("RED: Bob waits for somebody with other rights")
	}
	e.wantComputed("Alice twice and Bob once", 2)
}

func TestOlderAnswer_WhoWaitsGetsItOnlyWithinItsOwnWords(t *testing.T) {
	for _, c := range []struct {
		name, words string
		takes       bool
	}{
		{"300 seconds", "max-stale=300", true},
		{"60 seconds", "max-stale=60", false},
		{"no word", "", false},
		{"the second read", orSecond, false},
		{"no-cache", "max-stale, no-cache", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := osSetup(t, "20")
			recs := e.together(e.aliceCtx, nil, c.words)
			if c.takes {
				e.want("who waited", recs[1], `"title":"fig-one|`, 90, 1)
				e.wantComputed("the two", 1)
				return
			}
			e.want("who waited", recs[1], `"title":"fig-two|`, -1, 2)
			e.wantComputed("the two", 2)
		})
	}
}

// What is checked before an answer is stored is checked here too.
func TestOlderAnswer_AChangeDuringTheBuildCounts(t *testing.T) {
	for what, change := range map[string]func(e *osEnv){
		"an object it has read": func(e *osEnv) {
			objs := e.dyn.Resource(psConfigmapsGVR).Namespace(psTargetNS)
			obj, err := objs.Get(context.Background(), psTargetObj, metav1.GetOptions{})
			if err != nil {
				e.t.Fatalf("SETUP: %v", err)
			}
			if err := unstructured.SetNestedField(obj.Object, "changed", "data", "password"); err != nil {
				e.t.Fatalf("SETUP: %v", err)
			}
			since := cache.DepEventSeqForTest()
			if _, err := objs.Update(context.Background(), obj, metav1.UpdateOptions{}); err != nil {
				e.t.Fatalf("SETUP: %v", err)
			}
			l1646WaitFor(e.t, "snowplow to see the change", func() bool {
				return cache.ContentCoordinateMovedSince(psConfigmapsGVR, psTargetNS, psTargetObj, since)
			})
		},
		"a right that is lost": func(e *osEnv) {
			// The fixture seeds the binding typed, and an informer drops the deletion of a
			// typed object. So it is written once more as it is, the way a client does it.
			bindings := e.dyn.Resource(k424RBGVR).Namespace(psTargetNS)
			rb, err := bindings.Get(context.Background(), "alice-target", metav1.GetOptions{})
			if err != nil {
				e.t.Fatalf("SETUP: %v", err)
			}
			rb.SetAPIVersion("rbac.authorization.k8s.io/v1")
			rb.SetKind("RoleBinding")
			if _, err := bindings.Update(context.Background(), rb, metav1.UpdateOptions{}); err != nil {
				e.t.Fatalf("SETUP: %v", err)
			}
			if !k424Can(e.a, psAlice, "get") {
				e.t.Fatal("SETUP: Alice must still have the right")
			}
			if err := bindings.Delete(context.Background(), "alice-target", metav1.DeleteOptions{}); err != nil {
				e.t.Fatalf("SETUP: %v", err)
			}
			l1646WaitFor(e.t, "snowplow to see the loss", func() bool { return !k424Can(e.a, psAlice, "get") })
		},
		"rights not known completely": func(e *osEnv) { cache.PartialRBACSnapshotForTest(e.t) },
	} {
		t.Run(what, func(t *testing.T) {
			e := osSetup(t, "20")
			e.together(e.aliceCtx, func() { change(e) }, orOpening)
			if n := e.computed.Load(); n < 2 {
				t.Errorf("RED: who waited got the answer from before the change (computed %d time(s))", n)
			}
		})
	}
}

func TestOlderAnswer_WhenTheFirstEndsWithoutAnAnswerTheOthersGoOn(t *testing.T) {
	check := func(e *osEnv, recs []*httptest.ResponseRecorder) {
		e.t.Helper()
		if recs[0].Code == http.StatusOK {
			e.t.Fatal("SETUP: the first opening must not end with an answer")
		}
		for _, rec := range recs[1:] {
			e.want("who waited", rec, `"title":"fig-one|`, 90, 1)
		}
		if n := e.computed.Load(); n < 2 {
			e.t.Errorf("RED: computed %d time(s): nobody computed it anew", n)
		}
	}
	t.Run("it fails", func(t *testing.T) {
		e := osSetup(t, "20")
		e.fails = errors.New("the first computation fails")
		check(e, e.together(e.aliceCtx, nil, osWords(3)...))
	})
	t.Run("its caller leaves", func(t *testing.T) {
		e := osSetup(t, "20")
		e.holdBefore = true
		ctx, leave := context.WithCancel(e.aliceCtx)
		defer leave()
		check(e, e.together(ctx, leave, osWords(3)...))
	})
}
