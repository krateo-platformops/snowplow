package dispatchers

// refused_read_stored_test.go: an answer whose only failure is a read that snowplow
// did not send, because the rendered path is invalid, is stored like any other.
//
// REFRESHER (the i677 harness: the real refresher, informers and rights):
//
//	U1  the definition changes so that a later path becomes invalid: the refresh
//	    replaces the old answer, and the window closes fresh.
//	U2  the data that the first stage reads changes so that the path becomes valid:
//	    the stored answer is refreshed by itself.
//	U3  the first stage fails with a 5xx, and the path is invalid only for that: the
//	    old answer stays.
//
// CUSTOMER /call (the c681 harness):
//
//	U4  the second /call is served from the store, with the same body and the same
//	    outcomes header. The first stage's answer costs a request, so a second
//	    resolve would be seen.
//	U5  with a 5xx in the first stage nothing is stored.
//	U6  without continueOnError nothing is stored.

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/objects"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sdynamic "k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

const (
	rrsRefused = "a path segment rendered empty"
	rrsOld     = "OLD-ANSWER"
	rrsTarget  = "TARGET-ANSWER"
	rrsNext    = `${ "/api/v1/namespaces/team-a/configmaps/" + (.first.data.next // "") }`
)

func rrsCM(name, rv string, data map[string]any) *unstructured.Unstructured {
	u := n1080CM("team-a", name, "")
	u.Object["data"] = data
	u.SetResourceVersion(rv)
	return u
}

// rrsStages is first, a read of a ConfigMap, and then second, at secondPath.
func rrsStages(firstPath, secondPath string) []map[string]any {
	second := i677Stage("second", secondPath)
	second["dependsOn"] = map[string]any{"name": "first"}
	return []map[string]any{i677Stage("first", firstPath), second}
}

// rrsSetup is the refresher harness with ConfigMaps served by their informer:
// team-a/other names no next object, team-a/target can be named.
func rrsSetup(t *testing.T, secondPath string) *i677Env {
	t.Helper()
	e := i677SetupWith(t, i677RAObject(rrsStages(i677Allowed, secondPath)...), false,
		func(c k8sdynamic.Interface) k8sdynamic.Interface { return c },
		rrsCM("other", "1", map[string]any{"v": rrsOld}), rrsCM("target", "1", map[string]any{"v": rrsTarget}))
	rw := cache.Global()
	if _, ch := rw.EnsureResourceType(i677CMGVR); ch != nil {
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Fatal("configmaps informer did not sync")
		}
	}
	if !rw.IsServable(i677CMGVR) {
		t.Fatal("PRE: configmaps must be servable")
	}
	return e
}

func (e *i677Env) rrsWaitBody(t *testing.T, what string, ok func(string) bool) {
	t.Helper()
	i1126WaitFor(t, 15*time.Second, what, func() bool {
		got, resident := e.store.GetNoTouch(e.key)
		return resident && ok(string(got.RawJSON))
	})
}

func TestRefusedReadStored_U1_ADefinitionChangeReplacesTheOldAnswer(t *testing.T) {
	e := rrsSetup(t, "/api/v1/namespaces/team-a/configmaps/target")
	e.cycle(t)
	if b := e.body(t); !strings.Contains(b, rrsTarget) || strings.Contains(b, rrsRefused) {
		t.Fatalf("PRE: the cell must hold the first definition's answer: %s", b)
	}

	ra := i677RAObject(rrsStages(i677Allowed, rrsNext)...)
	ra.SetResourceVersion("2")
	if _, err := e.dyn.Resource(restActionGVR).Namespace(i677NS).Update(context.Background(), ra, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	i1126WaitFor(t, 10*time.Second, "PRE: the informer holds the new definition", func() bool {
		got, ok := cache.Global().GetObject(context.Background(), restActionGVR, i677NS, i677RA)
		return ok && got.GetResourceVersion() == "2"
	})
	e.cycle(t)
	e.rrsWaitBody(t, "U1 RED: the refresh declined the new answer and kept the old one", func(b string) bool {
		return strings.Contains(b, rrsRefused) && !strings.Contains(b, rrsTarget)
	})
	if b := e.body(t); !strings.Contains(b, rrsOld) {
		t.Fatalf("U1: the first stage's data must be in the new answer: %s", b)
	}
	if _, reason, stale := cache.KnownStale(e.key); stale {
		t.Fatalf("U1: the accepted answer left the window known-stale (%s)", reason)
	}
	if got := i681DenialPuts(cache.DenialOnlyPutSiteRefresher); got == 0 {
		t.Fatal("U1: the store of an answer with a certain stage error was not counted")
	}
}

func TestRefusedReadStored_U2_AChangeOfTheReadDataRefreshesTheAnswer(t *testing.T) {
	e := rrsSetup(t, rrsNext)
	e.cycle(t)
	if b := e.body(t); !strings.Contains(b, rrsRefused) {
		t.Fatalf("PRE: the cell must hold the answer with the refused read: %s", b)
	}
	if _, err := e.dyn.Resource(i677CMGVR).Namespace("team-a").Update(context.Background(),
		rrsCM("other", "2", map[string]any{"v": rrsOld, "next": "target"}), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	// No manual mark: the change reaches the cell through the first read's edge.
	e.rrsWaitBody(t, "U2 RED: the data that makes the path valid never refreshed the answer", func(b string) bool {
		return strings.Contains(b, rrsTarget) && !strings.Contains(b, rrsRefused)
	})
}

func TestRefusedReadStored_U3_AFailureThatPassesKeepsTheOldAnswer(t *testing.T) {
	// The ConfigMap informer does not sync here, so the first read reaches the 5xx.
	e := i677Setup(t, i677RAObject(rrsStages(i677Boom, rrsNext)...))
	e.cycle(t)
	if d := e.pathDials(i677Boom); d != 1 {
		t.Fatalf("PRE: the failing read was sent %d time(s), want 1", d)
	}
	if b := e.body(t); b != `{"prior":true}` {
		t.Fatalf("U3 RED: the answer built around a 5xx replaced the good one: %s", b)
	}
	if _, reason, ok := cache.KnownStale(e.key); !ok || reason != "declined" {
		t.Fatalf("U3: the window must end known-stale(declined), got ok=%v reason=%q", ok, reason)
	}
}

// --- /call -------------------------------------------------------------------

// rrsRA is sa, a read of firstPath, and sb, whose path is empty without a value from sa.
func rrsRA(firstPath string) *unstructured.Unstructured {
	ra := c681RAObj(firstPath, `${ "/api/v1/namespaces/pub/configmaps/" + (.sa.data.next // "") }`)
	api := ra.Object["spec"].(map[string]any)["api"].([]any)
	api[1].(map[string]any)["dependsOn"] = map[string]any{"name": "sa"}
	return ra
}

// rrsServe is c681Env.call keeping the whole answer.
func rrsServe(t *testing.T, e *c681Env) (*httptest.ResponseRecorder, int64) {
	t.Helper()
	restore := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	})
	defer restore()
	d0 := e.dials.Load()
	h := &restActionHandler{authnNS: c681AuthnNS, saRC: &rest.Config{Host: e.user.URL}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(c681A.ctx()))
	return rec, e.dials.Load() - d0
}

func TestRefusedReadStored_U4_TheNextCallIsServedFromTheStore(t *testing.T) {
	e := c681Setup(t)
	e.ra = rrsRA("/api/v1/namespaces/pub/configmaps/ghost")
	rec1, d1 := rrsServe(t, e)
	if rec1.Code != http.StatusOK || d1 != 1 {
		t.Fatalf("PRE: the first /call answered %d with %d request(s), want 200 and 1", rec1.Code, d1)
	}
	if !strings.Contains(rec1.Body.String(), rrsRefused) {
		t.Fatalf("PRE: the body must carry the refusal: %s", s425Trunc(rec1.Body.Bytes()))
	}
	c681NoIdentity(t, "the body", rec1.Body.Bytes())
	if _, ok := e.cell(c681A, t); !ok {
		t.Fatal("U4 RED: an answer whose failures are all certain was not stored")
	}
	if got := c681DenialPuts(cache.DenialOnlyPutSiteCallRA); got != 1 {
		t.Fatalf("denial_only_put_total{call_ra} = %d, want 1", got)
	}
	rec2, d2 := rrsServe(t, e)
	if d2 != 0 {
		t.Fatalf("U4 RED: the second /call sent %d request(s): it was not served from the store", d2)
	}
	if !bytes.Equal(rec1.Body.Bytes(), rec2.Body.Bytes()) {
		t.Fatal("U4: the stored body differs from the first one")
	}
	h1, h2 := rec1.Header().Get(util.HeaderStageOutcomes), rec2.Header().Get(util.HeaderStageOutcomes)
	if !strings.Contains(h1, "InvalidPath") || h1 != h2 {
		t.Fatalf("U4: the stored answer must say what the first one said: %q, then %q", h1, h2)
	}
}

func TestRefusedReadStored_U5_AFailureThatPassesIsNotStored(t *testing.T) {
	e := c681Setup(t)
	e.ra = rrsRA("/api/v1/namespaces/pub/configmaps/boom")
	rec, d := rrsServe(t, e)
	if d != 1 || !strings.Contains(rec.Body.String(), rrsRefused) {
		t.Fatalf("PRE: want the 5xx (1 request) and the refusal, got %d: %s", d, s425Trunc(rec.Body.Bytes()))
	}
	if _, ok := e.cell(c681A, t); ok {
		t.Fatal("U5 RED: an answer built around a 5xx was stored")
	}
}

func TestRefusedReadStored_U6_WithoutContinueOnErrorIsNotStored(t *testing.T) {
	e := c681Setup(t)
	e.ra = rrsRA("/api/v1/namespaces/pub/configmaps/p")
	api := e.ra.Object["spec"].(map[string]any)["api"].([]any)
	delete(api[1].(map[string]any), "continueOnError")
	rec, _ := rrsServe(t, e)
	if !strings.Contains(rec.Header().Get(util.HeaderStageOutcomes), "InvalidPath") {
		t.Fatalf("PRE: the read must be refused, the header says %q", rec.Header().Get(util.HeaderStageOutcomes))
	}
	if _, ok := e.cell(c681A, t); ok {
		t.Fatal("U6 RED: a refused read without continueOnError was stored")
	}
}
