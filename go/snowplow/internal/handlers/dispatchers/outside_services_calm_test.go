//go:build unit

package dispatchers

// outside_services_calm_test.go: where three rules meet. A refresh asks no service outside
// (api/refresh_not_asked.go), a refresh that failed is tried again while a page is open
// (cache/refresh_retry.go), and a read may take the service's last good response
// (api/external_response_kept.go). With the real refresher and the widget, the service and
// the people of older_response_test.go; the clock of the retries is moved by hand.
//
//   - No attempt of the refresher asks the service or uses its kept response. One that gets
//     that far ends the retries: an ordinary answer goes away, and one that is stored for a
//     time stays for that time.
//   - The page that then reads gets the kept response at once, and its second read is live.
//   - The renewal that a person's read starts is live whatever the read says. A kept response
//     never counts as its success.
//
// A failure of the rule starts with "RED:".

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// calmEnv is orEnv with the running refresher, whose resolves are refused while refused is
// set.
type calmEnv struct {
	*orEnv
	clock   *cache.StaleRetryManualClock
	refused atomic.Bool
}

func calmSetup(t *testing.T) *calmEnv {
	t.Helper()
	i187RefresherEnv(t)
	t.Setenv("REFRESH_SSE_ENABLED", "true")
	t.Setenv("REFRESH_COALESCE_WINDOW_MS", "0")
	naReset(t)
	cache.ResetRefreshBroadcasterForTest()
	t.Cleanup(cache.ResetRefreshBroadcasterForTest)
	e := &calmEnv{orEnv: orSetup(t, orFeed("")), clock: k740Clock(t)}
	t.Cleanup(setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
		if e.refused.Load() {
			return nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, psTargetObj, errors.New("refused by the test"))
		}
		return resolveOnceProd(ctx, in)
	}))
	saEP, saRC := &endpoints.Endpoint{ServerURL: e.saURL, Token: "tok-" + psAlice}, &rest.Config{Host: e.saURL}
	cache.RegisterRefreshFunc("widgets", func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		return resolveAndPopulateL1(ctx, in, saEP, saRC)
	})
	ctx, cancel := context.WithCancel(context.Background())
	cache.StartRefresher(ctx)
	// First of all cleanups: nothing of the test runs any more when the rest is taken down.
	t.Cleanup(func() {
		cache.ResetStaleRetryForTest()
		if !k547WaitFor(t, 10*time.Second, "the renewals", func() bool { return cache.DemandRevalidationsInFlight() == 0 }) {
			t.Error("cleanup: a renewal still runs")
		}
		cancel()
		cache.ResetRefresherForTest()
	})
	return e
}

// stored has Alice's answer stored, before the RESTAction asks the service ("ordinary") or
// with the service's figure in it ("for a time"), and the service's response kept. The
// service has been asked once. The page is open on the answer.
func (e *calmEnv) stored(forATime bool) (string, cache.RefreshStream) {
	e.t.Helper()
	if forATime {
		e.cr.SetAnnotations(map[string]string{externalCacheTTLAnnotation: "60"})
		e.want("SETUP: the first read", e.call(e.aliceCtx, ""), "fig-one", -1, 1)
	} else {
		e.want("SETUP: the read whose response is kept", e.callAs("restaction", e.aliceCtx, ""), "fig-one", -1, 1)
		n1870Edit(e.t, e.n1255Env, k1221RA(k1221TargetStage(e.a)))
		e.want("SETUP: the read of the ordinary answer", e.call(e.aliceCtx, ""), "null|", -1, 1)
	}
	key := e.key(e.aliceCtx)
	if c, ok := e.store.GetNoTouch(key); !ok || c.ExternalTTL != forATime {
		e.t.Fatalf("SETUP: the answer must be stored (stored=%v), for a time: %v", ok, forATime)
	}
	return key, k740ViewStream(e.t, key)
}

// change makes the stored answer old, and the refresher is told: the RESTAction asks the
// service from now on, or the object beside it is another one.
func (e *calmEnv) change(key string, forATime bool, filter string) {
	e.t.Helper()
	if forATime {
		cache.BumpCoordinateForTest(e.a.target, psTargetNS, psTargetObj)
	} else {
		n1870Edit(e.t, e.n1255Env, n1870RA(filter, k1221TargetStage(e.a), orFeed("")))
	}
	cache.DirtyMarkForTest(key)
}

func (e *calmEnv) rests() bool {
	return k547Stat("queue_depth") == 0 && cache.RefreshesInFlightForTest() == 0
}

// failed: the refresh of the change was refused, and its retries have begun.
func (e *calmEnv) failed(key string, forATime bool) {
	e.t.Helper()
	e.refused.Store(true)
	e.change(key, forATime, "")
	if !k547WaitFor(e.t, 20*time.Second, "the retries", func() bool {
		open, _ := cache.StaleRetryChainOpenForTest(key)
		return open && e.rests()
	}) {
		e.t.Fatal("SETUP: a refresh that was refused must be tried again")
	}
	if d := k740AwaitWake(e.t, e.clock, "the first attempt"); d != time.Second {
		e.t.Fatalf("SETUP: the first attempt comes after %v, want 1 s", d)
	}
}

func (e *calmEnv) wantAsked(what string, want int64) {
	e.t.Helper()
	if n := e.src.asked.Load(); n != want {
		e.t.Errorf("RED: %s: the service was asked %d time(s) so far, want %d", what, n, want)
	}
}

func (e *calmEnv) wantNoRetry(key string) {
	e.t.Helper()
	if open, _ := cache.StaleRetryChainOpenForTest(key); open || len(e.clock.Pending()) != 0 {
		e.t.Errorf("RED: it is still tried again (open=%v, waits %v), and no attempt can store it", open, e.clock.Pending())
	}
}

func TestOutsideCalm_AnAttemptThatGetsToTheServiceEndsTheRetries(t *testing.T) {
	t.Run("an ordinary answer goes away", func(t *testing.T) {
		e := calmSetup(t)
		key, page := e.stored(false)
		e.failed(key, false)
		e.clock.FireNext()
		if d := k740AwaitWake(t, e.clock, "the second attempt"); d != 2*time.Second {
			t.Fatalf("SETUP: the second attempt comes after %v, want 2 s", d)
		}
		if n := rrEvents(page, key, 300*time.Millisecond); n != 0 || !e.store.Has(key) {
			t.Fatalf("RED: the refused attempts told the page %d time(s), or took the answer away", n)
		}
		e.src.says(orGood("fig-two"))
		e.refused.Store(false)
		e.clock.FireNext()
		e.wantAsked("after the attempts", 1)
		if e.store.Has(key) {
			t.Fatal("RED: the answer from before the change is still stored")
		}
		if n := rrEvents(page, key, time.Second); n != 1 {
			t.Errorf("RED: the page heard %d time(s), want once", n)
		}
		e.wantNoRetry(key)
		// What the page does then: at once with the kept response, and live after it.
		e.want("the page's read", e.call(e.aliceCtx, orOpening), "fig-one", 0, 1)
		e.want("its second read", e.call(e.aliceCtx, orSecond), "fig-two", -1, 2)
	})
	t.Run("an answer stored for a time stays for it", func(t *testing.T) {
		e := calmSetup(t)
		key, page := e.stored(true)
		prior, _ := e.store.GetNoTouch(key)
		e.failed(key, true)
		e.refused.Store(false)
		e.clock.FireNext()
		e.wantAsked("after the attempt", 1)
		if got, ok := e.store.GetNoTouch(key); !ok || got != prior {
			t.Errorf("RED: the answer must stay as it is until its time is over (stored=%v)", ok)
		}
		if n := rrEvents(page, key, 300*time.Millisecond); n != 0 {
			t.Errorf("RED: the page heard %d time(s) of an answer that is the same", n)
		}
		e.wantNoRetry(key)
	})
}

// The filter gives an error without the service's response. That is no failure of the
// refresh: nothing is tried again.
func TestOutsideCalm_AStageThatIsLeftOutStartsNoRetries(t *testing.T) {
	for name, forATime := range map[string]bool{"an ordinary answer": false, "an answer stored for a time": true} {
		t.Run(name, func(t *testing.T) {
			e := calmSetup(t)
			if forATime {
				n1870Edit(t, e.n1255Env, n1870RA(n1870Filter, k1221TargetStage(e.a), orFeed("")))
			}
			key, _ := e.stored(forATime)
			e.change(key, forATime, n1870Filter)
			if !k547WaitFor(t, 20*time.Second, "the refresh", func() bool {
				_, suppressed := cache.RefreshSuppressedReason(key)
				return e.rests() && (suppressed || !e.store.Has(key))
			}) {
				t.Error("RED: the refresh ended neither with the answer gone nor with it kept for its time")
			}
			if e.store.Has(key) != forATime {
				t.Errorf("RED: the answer is stored: %v, want %v", !forATime, forATime)
			}
			e.wantAsked("after the refresh", 1)
			e.wantNoRetry(key)
		})
	}
}

func TestOutsideCalm_AKeptResponseIsNoSuccessOfARenewal(t *testing.T) {
	e := calmSetup(t)
	key, _ := e.stored(true)
	t.Cleanup(func() { demandTemplates.Delete(key) })
	e.failed(key, true) // the refresher is refused all through the test
	e.src.says(orStatus(http.StatusServiceUnavailable))
	if rec := e.call(e.aliceCtx, orOpening); rec.Code != http.StatusOK || n1255Title(t, rec.Body.Bytes()) == "" {
		t.Fatalf("SETUP: the read must get the stored answer, got %d", rec.Code)
	}
	if !k547WaitFor(t, 15*time.Second, "the renewal", func() bool {
		return cache.StaleRetryHolds(key, cache.StaleRetryDemand) && cache.DemandRevalidationsInFlight() == 0
	}) {
		t.Fatalf("RED: the renewal must fail as the service does, and be tried again (asked %d time(s))", e.src.asked.Load())
	}
	e.wantAsked("the renewal", 2)
	k740AwaitWake(t, e.clock, "the next attempt")
	e.clock.FireNext()
	e.wantAsked("the next attempt", 3)
	if _, _, stale := cache.KnownStale(key); !stale {
		t.Error("RED: the answer counts as renewed, and the service has failed each time")
	}
	k740AwaitWake(t, e.clock, "the attempt after it")
	e.src.says(orGood("fig-two"))
	e.clock.FireNext()
	e.wantAsked("the attempt that succeeds", 4)
	if c, ok := e.store.GetNoTouch(key); !ok || c.TTLOverride != 60*time.Second {
		t.Errorf("RED: the live answer must be stored for the whole time (stored=%v)", ok)
	}
	if _, _, stale := cache.KnownStale(key); stale {
		t.Error("RED: the renewed answer still counts as old")
	}
	e.wantNoRetry(key)
	e.want("the next read", e.call(e.aliceCtx, orOpening), "fig-two", -1, 4)
}
