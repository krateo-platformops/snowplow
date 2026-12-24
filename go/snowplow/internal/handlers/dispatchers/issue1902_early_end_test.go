package dispatchers

// issue1902_early_end_test.go — #1902 at the Put sites: an answer that stopped
// before its last stage is stored nowhere, and one that ran every stage is kept
// even when its time ran out during the last one. Real seedOneRestaction, real
// restActionHandler, real resolver and L1 (the #681 harness). The first stage is
// answered in-process (resolve:true), so a test ends the time exactly there.
//
//   P1  a prewarm unit cut between its two stages stores nothing; the next pass,
//       with time, stores the whole answer. Control: cut during its last stage, it
//       is stored.
//   P2  a cut unit that already touched an external endpoint keeps its
//       declined-external mark, so later passes do not dial again.
//   D1  the renewal of a known-stale cell (its REAL deadline) is cut: the old body
//       stays and the cell stays known-stale; the next renewal replaces it.
//   C1  a customer's /call whose endpointRef Secret cannot be read is answered and
//       not stored; once the Secret is there the next /call is whole.
//
// Mutation (logic-only): drop recordStageStopped's Bump → P1, D1 and C1 RED. P2 is
// a guard: it goes RED if a cut is ever reported as a resolve error instead.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/testsupport/limitctx"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

const inner1902 = "inner-1902"

func ra1902(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1RAGVR.Group + "/" + h1RAGVR.Version,
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": name, "namespace": h1NS},
		"spec":       spec,
	}}
}

func stage1902(name, dependsOn string, more map[string]any) map[string]any {
	s := map[string]any{"name": name}
	for k, v := range more {
		s[k] = v
	}
	if dependsOn != "" {
		s["dependsOn"] = map[string]any{"name": dependsOn}
	}
	return s
}

// The two stages: "nested" is answered by nested1902's hook, "cm" is an
// informer-served read of pub/p, which A may read.
func nestedStage1902(dependsOn string) map[string]any {
	return stage1902("nested", dependsOn, map[string]any{"resolve": true,
		"path": "/apis/" + h1RAGVR.Group + "/" + h1RAGVR.Version + "/namespaces/" + h1NS + "/restactions/" + inner1902})
}

func cmStage1902(dependsOn string) map[string]any {
	return stage1902("cm", dependsOn, map[string]any{"path": "/api/v1/namespaces/pub/configmaps/p"})
}

const (
	filter1902  = `{nested: .nested.v, cm: (.cm.data.v // "MISSING-1902")}`
	missing1902 = "MISSING-1902"
	data1902    = "PUBDATA-681"
)

func setup1902(t *testing.T, stages ...any) *c681Env {
	t.Helper()
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	e := c681Setup(t)
	e.ra = ra1902(c681RA, map[string]any{"filter": filter1902, "api": stages})
	e.create(t, h1RAGVR, ra1902(inner1902, map[string]any{}))
	if _, ch := e.rw.EnsureResourceType(h1RAGVR); ch != nil {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("SETUP: the restactions informer did not sync")
		}
	}
	if !k547WaitFor(t, 5*time.Second, "the inner RESTAction", func() bool {
		_, ok := e.rw.GetObject(context.Background(), h1RAGVR, h1NS, inner1902)
		return ok && e.rw.IsServable(h1RAGVR)
	}) {
		t.Fatal("SETUP: the inner RESTAction never reached the informer")
	}
	return e
}

// status1902 is the answer inside a RESTAction body. The body also carries the
// spec, whose filter holds the text of missing1902, so an assertion on the answer
// must never read the whole body.
func status1902(t *testing.T, body []byte) string {
	t.Helper()
	var env struct {
		Status json.RawMessage `json:"status"`
	}
	if err := json.Unmarshal(body, &env); err != nil || len(env.Status) == 0 {
		t.Fatalf("PRE: no status in the RESTAction body (%v): %s", err, s425Trunc(body))
	}
	return string(env.Status)
}

// nested1902 answers every nested resolve with what at returns for the call's
// number.
func nested1902(t *testing.T, at func(ctx context.Context, n int64) string) *atomic.Int64 {
	t.Helper()
	calls := &atomic.Int64{}
	restactionsapi.RegisterNestedCallResolver(func(ctx context.Context, _ templatesv1.ObjectReference, _, _ int, _ map[string]any) ([]byte, error) {
		return []byte(`{"v":"` + at(ctx, calls.Add(1)) + `"}`), nil
	})
	t.Cleanup(func() { restactionsapi.RegisterNestedCallResolver(nil) })
	return calls
}

// seed1902 runs one prewarm unit of e.ra under parent for A's cohort.
func (e *c681Env) seed1902(t *testing.T, parent context.Context, set *cache.SeedDeclinedExternalSet) {
	t.Helper()
	var saDials atomic.Int64
	sa := c681SAServer(t, &saDials)
	prev := seedObjectsGetFn
	seedObjectsGetFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	}
	defer func() { seedObjectsGetFn = prev }()
	tok := s425SAToken()
	ctx := withCohortSeedContext(parent, seedTarget{Groups: []string{c681All}},
		endpoints.Endpoint{ServerURL: sa.URL, Token: tok}, &rest.Config{Host: sa.URL, BearerToken: tok})
	ctx = cache.WithSeedDeclinedExternalSet(ctx, set)
	ref := templatesv1.ObjectReference{Reference: templatesv1.Reference{Name: c681RA, Namespace: h1NS},
		APIVersion: h1RAGVR.Group + "/" + h1RAGVR.Version, Resource: h1RAGVR.Resource}
	if err := seedOneRestaction(ctx, ref, c681AuthnNS, seedModeBoot); err != nil {
		t.Fatalf("seedOneRestaction: %v", err)
	}
}

func TestIssue1902_P1_ACutPrewarmUnitStoresNothing(t *testing.T) {
	for _, c := range []struct {
		name     string
		stages   []any
		complete bool
	}{
		{"cut between two stages", []any{nestedStage1902(""), cmStage1902("nested")}, false},
		{"control, cut during the last stage", []any{cmStage1902(""), nestedStage1902("cm")}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := setup1902(t, c.stages...)
			ctx, pass := limitctx.New(context.Background())
			calls := nested1902(t, func(ctx context.Context, n int64) string {
				if n == 1 {
					pass()
					<-ctx.Done()
				}
				return "one"
			})
			e.seed1902(t, ctx, cache.NewSeedDeclinedExternalSet())
			if calls.Load() != 1 {
				t.Fatalf("PRE: the time must run out inside the unit's nested stage (calls %d)", calls.Load())
			}
			body, stored := e.cell(c681A, t)
			if c.complete {
				if !stored {
					t.Fatal("RED: a whole answer that ended just after the limit was not stored")
				}
				if got := status1902(t, body); got != `{"nested":"one","cm":"`+data1902+`"}` && got != `{"cm":"`+data1902+`","nested":"one"}` {
					t.Fatalf("RED: the stored late answer is not whole: %s", got)
				}
				return
			}
			if stored {
				t.Fatalf("#1902 RED: a prewarm unit cut between its stages was stored as if it were whole: %s", status1902(t, body))
			}
			e.seed1902(t, context.Background(), cache.NewSeedDeclinedExternalSet())
			body, stored = e.cell(c681A, t)
			if !stored {
				t.Fatal("RED: the next pass, with time, stored nothing")
			}
			if got := status1902(t, body); !strings.Contains(got, data1902) || strings.Contains(got, missing1902) {
				t.Fatalf("RED: the next pass must store the whole answer, got %s", got)
			}
		})
	}
}

func TestIssue1902_P2_ACutUnitKeepsItsExternalMark(t *testing.T) {
	remote := stage1902("remote", "", map[string]any{"path": "/servers/s1",
		"endpointRef": map[string]any{"name": t903EP, "namespace": c681AuthnNS}})
	e := setup1902(t, remote, nestedStage1902("remote"), cmStage1902("nested"))
	up := newB903Counter(t)
	t903PublishSecrets(e, up.srv.URL, true)
	ctx, pass := limitctx.New(context.Background())
	nested1902(t, func(ctx context.Context, _ int64) string { pass(); <-ctx.Done(); return "one" })
	set := cache.NewSeedDeclinedExternalSet()
	e.seed1902(t, ctx, set)
	if up.count(http.MethodGet) != 1 {
		t.Fatalf("PRE: the unit must reach the external endpoint once, got %d", up.count(http.MethodGet))
	}
	if body, stored := e.cell(c681A, t); stored {
		t.Fatalf("an answer with external data was stored: %s", s425Trunc(body))
	}
	if set.Len() == 0 {
		t.Fatal("#1902: the cut unit lost its declined-external mark; every later pass would dial the endpoint again")
	}
}

func TestIssue1902_D1_ACutRenewalKeepsTheOldAnswerAndStaysStale(t *testing.T) {
	i187RefresherEnv(t)
	cache.ResetRefresherForTest()
	t.Cleanup(cache.ResetRefresherForTest)
	e := setup1902(t, nestedStage1902(""), cmStage1902("nested"))
	store := cache.ResolvedCache()
	calls := nested1902(t, func(ctx context.Context, n int64) string {
		switch n {
		case 1:
			return "old"
		case 2:
			<-ctx.Done() // the renewal's own deadline
			return "cut"
		}
		return "new"
	})
	e.call(t, c681A)
	key := e.key(t, c681A)
	if body, ok := e.cell(c681A, t); !ok || !strings.Contains(status1902(t, body), `"old"`) {
		t.Fatalf("PRE: A's /call must store its answer (stored %v): %s", ok, s425Trunc(body))
	}

	// The background refresh of the cell fails for good: known-stale.
	cache.RegisterRefreshFunc("restactions", k547RefresherDenied)
	rctx, rcancel := context.WithCancel(context.Background())
	defer rcancel()
	cache.StartRefresher(rctx)
	if n := cache.Deps().OnUpdate(h1RAGVR, h1NS, c681RA); n == 0 {
		t.Fatal("PRE: the RESTAction's update must mark its cell")
	}
	if !k547WaitFor(t, 30*time.Second, "known-stale", func() bool { _, _, ok := cache.KnownStale(key); return ok }) {
		t.Fatal("PRE: the cell never became known-stale")
	}

	restore := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	})
	defer restore()
	h := &restActionHandler{authnNS: c681AuthnNS, saRC: &rest.Config{Host: e.user.URL}}
	renew := func() cache.DemandSettle {
		t.Helper()
		t0, reason, ok := cache.KnownStale(key)
		if !ok || !cache.ClaimDemandRevalidation(key, t0) {
			t.Fatalf("PRE: the renewal must be claimable (known-stale %v)", ok)
		}
		return demandRevalidateOnce(h, httptest.NewRequest("GET", "/call", nil).WithContext(c681A.ctx()), key, t0, reason)
	}

	store.SetTombstoneTTL(2 * time.Second) // cache.DemandRevalidationDeadline
	s := renew()
	if calls.Load() != 2 {
		t.Fatalf("PRE: the first renewal must reach the nested stage before its deadline (calls %d)", calls.Load())
	}
	body, _ := e.cell(c681A, t)
	if got := status1902(t, body); s.Fresh || !strings.Contains(got, `"old"`) || !strings.Contains(got, data1902) {
		t.Fatalf("#1902 RED: a renewal cut by its deadline replaced the answer (fresh %v): %s", s.Fresh, got)
	}
	if _, _, ok := cache.KnownStale(key); !ok {
		t.Fatal("#1902 RED: a cut renewal ended the cell's known-stale state; nothing would renew it")
	}

	s = renew()
	body, _ = e.cell(c681A, t)
	if got := status1902(t, body); !s.Fresh || !strings.Contains(got, `"new"`) || !strings.Contains(got, data1902) {
		t.Fatalf("RED: the next renewal must store the whole answer (fresh %v): %s", s.Fresh, got)
	}
}

func TestIssue1902_C1_FailedSecretRead_AnsweredNotStored(t *testing.T) {
	remote := stage1902("remote", "cm", map[string]any{"path": "/servers/s1",
		"endpointRef": map[string]any{"name": t903EP, "namespace": c681AuthnNS}})
	e := setup1902(t, cmStage1902(""), remote)
	e.ra.Object["spec"].(map[string]any)["filter"] = `{cm: .cm.data.v, remote: (.remote.ok // "` + missing1902 + `")}`
	up := newB903Counter(t)
	t903PublishSecrets(e, up.srv.URL, false)

	body, _ := e.call(t, c681A)
	if got := status1902(t, body); !strings.Contains(got, data1902) || !strings.Contains(got, missing1902) {
		t.Fatalf("PRE: the /call must answer with what it could read, got %s", got)
	}
	if _, stored := e.cell(c681A, t); stored {
		t.Fatal("#1902 RED: the endpointRef Secret could not be read, the stage was skipped, and the answer was stored as whole")
	}

	t903PublishSecrets(e, up.srv.URL, true)
	body, _ = e.call(t, c681A)
	if got := status1902(t, body); up.count(http.MethodGet) != 1 || !strings.Contains(got, `"remote":true`) {
		t.Fatalf("#1902 RED: with the Secret back the next /call must run the stage (upstream GETs %d): %s", up.count(http.MethodGet), got)
	}
}
