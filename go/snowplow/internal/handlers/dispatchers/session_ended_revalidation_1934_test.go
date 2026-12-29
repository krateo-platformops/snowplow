// session_ended_revalidation_1934_test.go — #1934: a revalidation of a
// known-stale cell runs a request kept from earlier, behind the auth middleware.
// Once its person's sign-in was ended it runs nothing more: the request is
// dropped, and the cell is repaired by the next viewer's own request, which one
// refresh frame asks for. On the #547/#740 harness (real informers, the real
// Widgets() handler, a real /refreshes subscription, the engine's manual clock).
//
// Two people with the same rights share the cell: the first one's sign-in is
// ended, the second one's page stays open.
package dispatchers

import (
	"context"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
)

const (
	s1934First  = "s1934-first"
	s1934Second = "s1934-second"
)

func s1934TeamCtx(user string, iat time.Time) context.Context {
	return xcontext.BuildContext(credsecret.WithIssuedAt(context.Background(), iat),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: user, Groups: []string{k547TeamGroup}}))
}

func s1934EndSignIn(t *testing.T, user string, end time.Time) {
	t.Helper()
	name := credsecret.SessionNames(user)[0]
	cache.ForceSecretsCacheReadyForTest(k547WNS)
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{name: {
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{
			endpoints.UsernameAnnotation: user, endpoints.ValidAfterAnnotation: endpoints.FormatValidAfter(end)}},
		Data: map[string][]byte{"token": []byte("t")},
	}}})
}

// s1934SharedStaleCell is a known-stale cell both people view, and its key.
func s1934SharedStaleCell(t *testing.T, h *k547Harness, first, second context.Context) string {
	t.Helper()
	keyOf := func(ctx context.Context) string {
		key, handle, _ := dispatchCacheLookupKey(ctx, "widgets", k547WidgetGVR.Group, k547WidgetGVR.Version, k547WidgetGVR.Resource,
			k547WNS, k547WName, -1, -1, effectiveKeyExtras(ctx, h.widgetU.Object, k547Extras(k547Changed)))
		if handle == nil || key == "" {
			t.Fatal("PRE: no cacheable key")
		}
		return key
	}
	key := keyOf(first)
	if key != keyOf(second) {
		t.Fatal("PRE: two people with the same rights must share the cell")
	}
	h.warm()
	if r, code := h.getCtx(first, k547Changed); code != 200 || r != "v0" {
		t.Fatalf("PRE: the shared cell did not fill (code %d)", code)
	}
	h.driveChangedToKnownStale("v1")
	if !k547WaitFor(t, 30*time.Second, "the shared cell is known-stale", func() bool { _, _, ks := cache.KnownStale(key); return ks }) {
		t.Fatal("PRE: the shared cell is not known-stale")
	}
	k547WaitFor(t, 5*time.Second, "queue drained", func() bool { return k547Stat("queue_depth") == 0 })
	h.endRefresherRetry(key)
	return key
}

func s1934Drain(st cache.RefreshStream) {
	for {
		select {
		case <-st.Keys:
		default:
			return
		}
	}
}

func s1934Frame(st cache.RefreshStream, key string, within time.Duration) bool {
	select {
	case k := <-st.Keys:
		return k == key
	case <-time.After(within):
		return false
	}
}

func TestIssue1934_ARetryNeverRunsAnEndedPersonsRequest(t *testing.T) {
	for _, when := range []string{"while retries go on", "before the first attempt"} {
		for _, next := range []string{"the next viewer's read succeeds", "the next viewer's read fails first"} {
			t.Run(when+", "+next, func(t *testing.T) {
				cache.ResetSecretsSnapshotForTest()
				t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
				h := newK547Harness(t, k547DenyBackground)
				clock := k740Clock(t)
				now := time.Now()
				first, second := s1934TeamCtx(s1934First, now.Add(-time.Hour)), s1934TeamCtx(s1934Second, now.Add(-time.Hour))
				key := s1934SharedStaleCell(t, h, first, second)
				tab := k740ViewStream(t, key) // the second person's open page

				var before int64
				if when == "while retries go on" {
					h.failCustomer.Store(true)
					h.getCtx(first, k547Changed) // served stale; its revalidation fails
					if d := k740AwaitWake(t, clock, "first retry scheduled"); d != time.Second {
						t.Fatalf("PRE: the retry waits %v, want 1 s", d)
					}
					clock.FireNext() // CONTROL: while the sign-in stands, the retry runs the kept request
					k740AwaitWake(t, clock, "second retry scheduled")
					h.failCustomer.Store(false) // from here a replay would succeed, and be seen
					s1934Drain(tab)
					before = h.custCalls.Load()
					s1934EndSignIn(t, s1934First, now)
					clock.FireNext()
				} else {
					before = h.custCalls.Load()
					s1934EndSignIn(t, s1934First, now)
					h.getCtx(first, k547Changed) // passed the middleware just before the end
					if !k547WaitFor(t, 5*time.Second, "slot released", func() bool { return cache.DemandRevalidationsInFlight() == 0 }) {
						t.Fatal("the revalidation slot was not released")
					}
				}

				if !s1934Frame(tab, key, 5*time.Second) {
					t.Fatal("the second person's page was not asked to read again: it would stay stale")
				}
				if n := h.custCalls.Load() - before; n != 0 {
					t.Fatalf("the ended person's request was run %d times", n)
				}
				if loadDemandTemplate(key) != nil {
					t.Fatal("the ended person's request, and its credential, are still kept")
				}
				if open, _ := cache.StaleRetryChainOpenForTest(key); open || len(clock.Pending()) != 0 {
					t.Fatalf("a retry is still scheduled on the dropped request (%d pending)", len(clock.Pending()))
				}
				if r, _ := h.residentReason(key); r != "v0" {
					t.Fatalf("PRE: the cell must still hold the old answer, has %q", r)
				}

				// The page reads again under its own person and repairs the cell.
				h.failCustomer.Store(next == "the next viewer's read fails first")
				if r, code := h.getCtx(second, k547Changed); code != 200 || r != "v0" {
					t.Fatalf("the next read: code %d, %q; want the old answer at once", code, r)
				}
				if h.failCustomer.Load() {
					// An ordinary failure, with the ordinary backoff on the new request: no
					// second frame, so no loop.
					if d := k740AwaitWake(t, clock, "the next viewer's retry scheduled"); d != time.Second {
						t.Fatalf("the next viewer's retry waits %v, want 1 s", d)
					}
					if s1934Frame(tab, key, 500*time.Millisecond) {
						t.Fatal("an ordinary failure asked the page to read again")
					}
					h.failCustomer.Store(false)
					clock.FireNext()
				}
				if !k547WaitFor(t, 10*time.Second, "the cell is repaired", func() bool { r, _ := h.residentReason(key); return r == "v1" }) {
					t.Fatal("the cell was left stale")
				}
				if !s1934Frame(tab, key, 5*time.Second) {
					t.Fatal("the page was not told of the new answer")
				}
				if r, code := h.getCtx(second, k547Changed); code != 200 || r != "v1" {
					t.Fatalf("the page's last read: code %d, %q; want the new answer", code, r)
				}
			})
		}
	}
}
