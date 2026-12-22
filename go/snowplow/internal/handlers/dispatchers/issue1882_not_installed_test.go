package dispatchers

// issue1882_not_installed_test.go — #1882: "this type isn't installed" is an answer. A
// page that asks for a type the cluster doesn't have is stored like any other page, costs
// no request, and shows the type as soon as it is there.
//
//	A   stored at the second visit, no request, no log line, the body the portal tests
//	B   the dashboard's shape: three missing types in two groups, iterated, one refused
//	C   never wrong: every case that is not "not installed", or not certain
//	D   who may know it: the visitor, a refused visitor, a draft, the background
//	E   an install reaches the stored page and its open tab, and the page is not empty
//	    for ever afterwards (R1, R2)
//	F   a dropped version and a deleted CRD (R3)
//	G   what stays as it was: a stage without continueOnError, another cluster
//
// The arms start the two informers themselves where they are not about that start.

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

func n1882Want(a n1882Answer, id string) n1882Part {
	a.t.Helper()
	p, ok := a.parts[id]
	if !ok {
		a.t.Fatalf("SETUP: no %s in the answer: %s", id, s425Trunc([]byte(a.raw)))
	}
	if !p.Missing || p.Items != 0 {
		a.t.Fatalf("RED #1882: the portal must read %s as not installed: %+v", id, p)
	}
	return p
}

// A1 — the first visit answers, the second is served from the store.
func TestIssue1882N_A1_StoredAtTheSecondVisit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stage map[string]any
	}{
		{"a list, as the caller", n1882Stage("agents", n1882Path(n1882Agents))},
		{"a list, sent by snowplow (userAccessFilter)", n1882UAF(n1882Agents)},
		{"a list in a namespace", n1882Stage("agents", "/apis/kagent.dev/v1alpha2/namespaces/team/agents")},
		{"a named object", n1882Stage("agents", "/apis/kagent.dev/v1alpha2/namespaces/team/agents/one")},
		{"a list with a query", n1882Stage("agents", n1882Path(n1882Agents)+"?fieldSelector=spec.x%3D1")},
		{"a list with a parameter nobody knows", n1882Stage("agents", n1882Path(n1882Agents)+"?limit=5&nosuch=1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := n1882Setup(t)
			e.page(tc.stage)
			e.watch(n1882CRDs, n1882APIs)
			first := e.visit(n1882Alice)
			p := n1882Want(first, "agents")
			if first.reads != 0 {
				t.Errorf("RED #1882: snowplow watches the CRDs and asked the API server %d times", first.reads)
			}
			if len(first.log) != 0 {
				t.Errorf("RED #1882: an answer is no failure, and it was logged as one: %v", first.log)
			}
			if _, ok := e.stored(n1882Alice); !ok {
				t.Fatal("RED #1882: the page was not stored: every visit computes it again")
			}
			second := e.visit(n1882Alice)
			if second.reads != 0 || second.raw != first.raw {
				t.Errorf("RED #1882: the second visit made %d requests, same body: %v", second.reads, second.raw == first.raw)
			}
			// The body is the one the API server's answer gave the portal: a Status with its text.
			errs, _ := p.Error.([]any)
			if len(errs) != 1 {
				t.Fatalf("the error is a list with one entry, got %v", p.Error)
			}
			st, _ := errs[0].(map[string]any)
			if st["code"] != float64(404) || st["reason"] != "NotFound" || st["status"] != "Failure" || !strings.Contains(fmt.Sprint(st["message"]), n1882Text) {
				t.Errorf("RED #1882: the errorKey entry changed: %v", st)
			}
			if strings.Contains(first.raw, n1882Alice.user) || strings.Contains(first.raw, n1882Alice.groups[0]) {
				t.Error("the stored answer names the visitor")
			}
			for what, a := range map[string]n1882Answer{"first": first, "second": second} {
				if !strings.Contains(a.outcomes, `"reason":"NotInstalled"`) {
					t.Errorf("RED #1882: the %s visit reports the stage as %s, want NotInstalled", what, a.outcomes)
				}
			}
		})
	}
}

// A2 — nobody started the informers: the first visit asks the API server, as today, and
// from then on snowplow knows.
func TestIssue1882N_A2_SnowplowStartsToWatchByItself(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	if first := e.visit(n1882Alice); first.reads != 1 {
		t.Fatalf("SETUP: nothing is watched yet, so the visit asks once: %d", first.reads)
	}
	if _, ok := e.stored(n1882Alice); ok {
		t.Fatal("RED #1882: a 404 nobody can explain yet was stored: nothing would ever refresh it")
	}
	for end := time.Now().Add(20 * time.Second); !e.isWatched(n1882CRDs) || !e.isWatched(n1882APIs); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("RED #1882: a type was not found and snowplow does not start to watch CRDs and APIServices")
		}
	}
	if a := e.visit(n1882Alice); a.reads != 0 {
		t.Errorf("RED #1882: the next visit asked the API server %d times", a.reads)
	}
	if _, ok := e.stored(n1882Alice); !ok {
		t.Error("RED #1882: the next visit was not stored")
	}
}

// A2b — many visitors get that first 404 at once: one start, and nobody waits for it. The
// CRD list hangs all the while.
func TestIssue1882N_A2b_ManyFirstVisitors_OneStart_NobodyWaits(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	release := e.holdList(n1882CRDs)
	const visitors = 50
	codes := make(chan int, visitors)
	start := time.Now()
	for i := 0; i < visitors; i++ {
		go func() {
			ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: n1882Alice.user, Groups: n1882Alice.groups}))
			rec := httptest.NewRecorder()
			(&restActionHandler{authnNS: n1882AuthnNS, saRC: &rest.Config{Host: e.srv.URL}}).
				ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
			codes <- rec.Code
		}()
	}
	for i := 0; i < visitors; i++ {
		select {
		case c := <-codes:
			if c != http.StatusOK {
				t.Fatalf("a visitor got %d", c)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("RED #1882: after %s %d of %d visitors still wait for the CRD list", time.Since(start), visitors-i, visitors)
		}
	}
	i1126WaitFor(t, 20*time.Second, "RED #1882: the informers to start", func() bool { return e.rw.IsRegistered(n1882CRDs) && e.rw.IsRegistered(n1882APIs) })
	release()
	for _, gvr := range []schema.GroupVersionResource{n1882CRDs, n1882APIs} {
		i1126WaitFor(t, 20*time.Second, "RED #1882: "+gvr.Resource+" to be watched", func() bool { return e.isWatched(gvr) })
	}
	e.mu.Lock()
	crds, apis := e.lists[n1882CRDs], e.lists[n1882APIs]
	e.mu.Unlock()
	if crds != 1 || apis != 1 {
		t.Errorf("RED #1882: %d visitors listed the CRDs %d times and the APIServices %d times, want once each", visitors, crds, apis)
	}
}

// A3 — a page with nothing missing starts no informer. The type's own informer is held: if
// it were quicker than the request, it would answer, and nobody would come near the place
// where the two others are started.
func TestIssue1882N_A3_NothingMissing_NothingIsWatched(t *testing.T) {
	e := n1882Setup(t)
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	defer e.holdList(n1882Agents)()
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	if a := e.visit(n1882Alice); a.reads != 1 || a.parts["agents"].Missing {
		t.Fatalf("SETUP: the API server must be asked, and have the type (%d requests): %+v", a.reads, a.parts["agents"])
	}
	time.Sleep(200 * time.Millisecond) // the start would be on a goroutine of its own
	if e.rw.IsRegistered(n1882CRDs) || e.rw.IsRegistered(n1882APIs) {
		t.Fatal("RED #1882: a page whose types are all there made snowplow watch CRDs or APIServices")
	}
}

// A4 — a core type is always there: a missing ConfigMap starts nothing, although its
// informer has not loaded and cannot explain the 404.
func TestIssue1882N_A4_AMissingCoreObjectStartsNothing(t *testing.T) {
	e := n1882Setup(t)
	release := e.holdList(c681CMs)
	defer release()
	e.page(n1882Stage("login", "/api/v1/namespaces/team/configmaps/login-times"))
	if p := e.visit(n1882Alice).parts["login"]; !p.Missing {
		t.Fatalf("SETUP: the ConfigMap must be missing: %+v", p)
	}
	time.Sleep(200 * time.Millisecond) // the start would be on a goroutine of its own
	if e.rw.IsRegistered(n1882CRDs) || e.rw.IsRegistered(n1882APIs) {
		t.Fatal("RED #1882: a missing ConfigMap made snowplow watch CRDs and APIServices")
	}
}

// B — the dashboard: agents and servers of one missing group, proposals of another, each
// behind an iterator, one page for a visitor who may list them and one for who may not.
func TestIssue1882N_B_TheDashboard_ThreeMissingTypes(t *testing.T) {
	e := n1882Setup(t)
	var stages []map[string]any
	for _, gvr := range []schema.GroupVersionResource{n1882Agents, n1882Servers, n1882Proposals} {
		s := n1882UAF(gvr)
		s["dependsOn"] = map[string]any{"name": "", "iterator": "[true]"}
		stages = append(stages, s)
	}
	e.page(stages...)
	e.watch(n1882CRDs, n1882APIs)
	for _, id := range []ident681{n1882Alice, n1882Dora} { // snowplow sends these stages, so both are told today
		first, second := e.visit(id), e.visit(id)
		for _, s := range stages {
			n1882Want(first, s["name"].(string))
		}
		if _, ok := e.stored(id); !ok {
			t.Fatalf("RED #1882: %s's dashboard is computed again at every visit", id.user)
		}
		if first.reads+second.reads != 0 || first.raw != second.raw {
			t.Errorf("RED #1882: two visits of %s made %d requests, same body: %v", id.user, first.reads+second.reads, first.raw == second.raw)
		}
	}
}

// B2 — per item: a stage iterated over namespaces answers each item, in order, once.
func TestIssue1882N_B2_EveryIteratedItemAnswers(t *testing.T) {
	e := n1882Setup(t)
	s := n1882Stage("agents", `${ "/apis/kagent.dev/v1alpha2/namespaces/" + .ns + "/agents" }`)
	s["dependsOn"] = map[string]any{"name": "", "iterator": `[{"ns":"a"},{"ns":"b"},{"ns":"c"}]`}
	e.page(s)
	e.watch(n1882CRDs, n1882APIs)
	a := e.visit(n1882Alice)
	if errs, _ := n1882Want(a, "agents").Error.([]any); len(errs) != 3 {
		t.Errorf("three items, %d errors", len(errs))
	}
	if _, ok := e.stored(n1882Alice); !ok || a.reads != 0 {
		t.Errorf("RED #1882: stored=%v, %d requests", ok, a.reads)
	}
}

// C — never wrong. In each case the type is served, or nobody can be sure; the API server
// is asked, its answer reaches the visitor, and "not installed" is neither said nor stored.
func TestIssue1882N_C_AskWhenItIsNotCertain(t *testing.T) {
	gizmos := schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "gizmos"}
	for _, tc := range []struct {
		name   string
		path   string
		before func(*n1882Env)
	}{
		{"a CRD serves it, the API server does not yet", "", func(e *n1882Env) {
			e.crd(n1882Agents, []string{"v1alpha2"}, "NamesAccepted", "Established")
			e.apiService(n1882Agents, "true", false)
		}},
		{"a CRD whose names are accepted is served before it is Established", "", func(e *n1882Env) {
			e.crd(n1882Agents, []string{"v1alpha2"}, "NamesAccepted")
		}},
		{"an extension API server that is down", "", func(e *n1882Env) {
			e.apiService(n1882Agents, "", true)
			e.fail(503)
		}},
		{"an extension API server behind a managed APIService", "", func(e *n1882Env) {
			e.apiService(n1882Agents, "true", true)
			e.fail(503)
		}},
		{"an APIService nobody labelled", "", func(e *n1882Env) { e.apiService(n1882Agents, "", false) }},
		{"a group of the API server itself", n1882Path(gizmos), func(e *n1882Env) { e.apiService(gizmos, "onstart", false) }},
		{"snowplow may not list the APIServices", "", func(e *n1882Env) { e.set(e.refused, n1882APIs, true) }},
		{"snowplow may not list the CRDs", "", func(e *n1882Env) { e.set(e.refused, n1882CRDs, true) }},
		{"nobody can answer: the API server is failing and nothing is watched", "", func(e *n1882Env) {
			e.set(e.refused, n1882APIs, true)
			e.set(e.refused, n1882CRDs, true)
			e.fail(503)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := n1882Setup(t)
			tc.before(e)
			path := tc.path
			if path == "" {
				path = n1882Path(n1882Agents)
			}
			e.page(n1882Stage("agents", path))
			for _, gvr := range []schema.GroupVersionResource{n1882CRDs, n1882APIs} {
				e.rw.EnsureResourceType(gvr)
				if e.informerErr(gvr) == nil {
					e.watch(gvr)
				}
			}
			for i := 0; i < 2; i++ {
				a := e.visit(n1882Alice)
				if a.reads == 0 {
					t.Fatalf("RED #1882: visit %d was answered without asking: %s", i, s425Trunc([]byte(a.raw)))
				}
				if strings.Contains(a.outcomes, "NotInstalled") {
					t.Errorf("RED #1882: the stage says NotInstalled: %s", a.outcomes)
				}
			}
			if got, ok := e.stored(n1882Alice); ok {
				t.Errorf("RED #1882: an answer nobody is sure of was stored: %+v", got)
			}
		})
	}
}

// C3 — snowplow knew, and then its watch of the CRDs breaks: from then on it asks, and
// stores nothing it is not sure of.
func TestIssue1882N_C3_TheCRDWatchBreaks(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs)
	n1882Want(e.visit(n1882Alice), "agents")
	e.set(e.refused, n1882CRDs, true)
	e.endWatch(n1882CRDs)
	i1126WaitFor(t, 20*time.Second, "SETUP: the broken watch to be noticed", func() bool { return !e.rw.IsServable(n1882CRDs) })
	cache.ResetResolvedCacheForTest() // somebody whose page is not stored yet
	cache.Deps().SetStore(cache.ResolvedCache())
	a := e.visit(n1882Alice)
	if a.reads == 0 || strings.Contains(a.outcomes, "NotInstalled") {
		t.Errorf("RED #1882: snowplow no longer watches the CRDs and still answers for them (%d requests): %s", a.reads, a.outcomes)
	}
	if _, ok := e.stored(n1882Alice); ok {
		t.Error("RED #1882: an answer nobody is sure of was stored")
	}
}

// C2 — the other way round: these CRDs are there and do not serve the version, by the API
// server's own rule.
func TestIssue1882N_C2_ACRDThatDoesNotServeIt(t *testing.T) {
	for _, tc := range []struct {
		name     string
		versions []string
		conds    []string
	}{
		{"just created, no conditions", []string{"v1alpha2"}, nil},
		{"the version is not served", []string{"v1", "-v1alpha2"}, []string{"NamesAccepted", "Established"}},
		{"the version is not there", []string{"v1"}, []string{"NamesAccepted", "Established"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := n1882Setup(t)
			e.crd(n1882Agents, tc.versions, tc.conds...)
			e.apiService(n1882Agents, "true", false)
			e.page(n1882Stage("agents", n1882Path(n1882Agents)))
			e.watch(n1882CRDs, n1882APIs)
			a := e.visit(n1882Alice)
			n1882Want(a, "agents")
			if _, ok := e.stored(n1882Alice); !ok || a.reads != 0 {
				t.Errorf("RED #1882: stored=%v, %d requests", ok, a.reads)
			}
		})
	}
}

// R4 — a type that is there and watched, with a query snowplow leaves to the API server.
func TestIssue1882N_R4_AWatchedTypeIsNeverMissing(t *testing.T) {
	e := n1882Setup(t)
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	e.object(n1882Agents, "one")
	e.watch(n1882CRDs, n1882APIs, n1882Agents) // and no CRD object: only the type's own informer knows better
	e.page(n1882Stage("agents", n1882Path(n1882Agents)+"?fieldSelector=spec.x%3D1"))
	a := e.visit(n1882Alice)
	if a.reads == 0 || a.parts["agents"].Items != 1 {
		t.Fatalf("RED #1882: a served type was called not installed (%d requests): %+v", a.reads, a.parts["agents"])
	}
}

// D1 — a visitor who may not list the type is told what the API server tells them.
func TestIssue1882N_D1_ARefusedVisitorLearnsNothing(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs)
	e.visit(n1882Alice) // the answer is in the store, under her key
	a := e.visit(n1882Dora)
	if p := a.parts["agents"]; p.Missing || !strings.Contains(fmt.Sprint(p.Error), "Forbidden") {
		t.Errorf("RED #1882: a visitor without the right is told that the type isn't installed: %+v", p)
	}
	if a.reads != 1 {
		t.Errorf("%d requests, want 1: another authorizer of the API server may allow what RBAC refuses", a.reads)
	}
	if strings.Contains(a.outcomes, "NotInstalled") {
		t.Errorf("RED #1882: the outcome tells them: %s", a.outcomes)
	}
}

// D2 — a draft in the request body runs with the caller's credentials, userAccessFilter
// or not: decided by who sends, not by the filter.
func TestIssue1882N_D2_ADraftIsSentAsItsAuthor(t *testing.T) {
	for _, tc := range []struct {
		id      ident681
		missing bool
	}{{n1882Alice, true}, {n1882Dora, false}} {
		t.Run(tc.id.user, func(t *testing.T) {
			e := n1882Setup(t)
			e.page(n1882UAF(n1882Agents))
			e.watch(n1882CRDs, n1882APIs)
			ctx := xcontext.BuildContext(context.Background(),
				xcontext.WithUserInfo(jwtutil.UserInfo{Username: tc.id.user, Groups: tc.id.groups}),
				xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.srv.URL, Token: tc.id.token()}))
			f := &in443API{srv: e.srv}
			rec := serveInline(t, f, ctx, e.ra.DeepCopy().Object)
			if rec.Code != http.StatusOK {
				t.Fatalf("the draft got %d: %s", rec.Code, s425Trunc(rec.Body.Bytes()))
			}
			p := n1882Parse(t, rec.Body.String())["agents"]
			if p.Missing != tc.missing || (!tc.missing && !strings.Contains(fmt.Sprint(p.Error), "Forbidden")) {
				t.Errorf("RED #1882: %s's draft reads the type as missing=%v: %v", tc.id.user, p.Missing, p.Error)
			}
		})
	}
}

// D4 — a query can need another right: Alice may list the type, but not watch it. snowplow
// doesn't tell her that it is missing; it sends the request, and the API server answers.
func TestIssue1882N_D4_AWatchIsAnotherRight(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)+"?watch=1"))
	e.watch(n1882CRDs, n1882APIs)
	if a := e.visit(n1882Alice); a.reads != 1 || strings.Contains(a.outcomes, "NotInstalled") {
		t.Errorf("RED #1882: a visitor who may not watch the type is told that it isn't installed (%d requests): %s", a.reads, a.outcomes)
	}
}

// D3 — in the background snowplow's own account would send the request. For somebody who
// may not list the type it records the refusal instead: no request, no ERROR, no 404.
func TestIssue1882N_D3_TheBackgroundOfARefusedVisitor(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs)
	_, _, in := dispatchCacheLookupKey(n1882Dora.ctx(), "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, n1882RA, -1, -1, nil)
	in.RepresentativeUsername, in.RepresentativeGroups = n1882Dora.user, n1882Dora.groups
	e.watch(h1RAGVR)
	cache.ResolvedCache().PutResolved(fixtureStoreVerdict, e.key(n1882Dora), &cache.ResolvedEntry{RawJSON: []byte(`{"status":{}}`), Inputs: in})

	buf := &syncBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelError})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	before := e.count()
	if err := resolveAndPopulateL1(context.Background(), *in, &e.saEP, e.saRC); err != nil {
		t.Fatalf("the refresh failed: %v", err)
	}
	if n := e.count() - before; n != 0 {
		t.Errorf("RED #1882: snowplow asked %d times on behalf of somebody it knows is refused", n)
	}
	if strings.Contains(buf.String(), "api call response failure") {
		t.Errorf("RED #1882: a refusal is no error: %s", s425Trunc([]byte(buf.String())))
	}
	got, _ := e.stored(n1882Dora)
	if p, ok := got["agents"]; !ok || p.Missing || !strings.Contains(fmt.Sprint(p.Error), "Forbidden") {
		t.Errorf("RED #1882: the refreshed page of a refused visitor must hold the refusal: %+v", got)
	}
}

// E — the CRD is installed while the page is stored and open. Discovery lags behind the
// whole time (R1): snowplow read the list of groups just before, and it lacks this one.
func TestIssue1882N_E_AnInstallReachesTheOpenPage(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	n1882Want(e.visit(n1882Alice), "agents")
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("RED #1882: the page is not stored, so nothing can refresh it")
	}
	frames := e.refresh(n1882Alice)

	e.install(n1882Agents)
	e.becomes(n1882Alice, "the installed type", func(p map[string]n1882Part) bool { return !p["agents"].Missing && p["agents"].Error == nil })
	n1882Told(t, frames, "the install")

	// R1 — an object created later still arrives: the type is watched although discovery
	// says that its group does not exist.
	i1126WaitFor(t, 20*time.Second, "RED #1882 (R1): the installed type to be watched", func() bool { return e.isWatched(n1882Agents) })
	e.object(n1882Agents, "later")
	e.becomes(n1882Alice, "the first object (R1)", func(p map[string]n1882Part) bool { return reflect.DeepEqual(p["agents"].Names, []string{"later"}) })
	if a := e.visit(n1882Alice); a.reads != 0 || a.parts["agents"].Items != 1 {
		t.Errorf("the visit after it: %d requests, %+v", a.reads, a.parts["agents"])
	}
}

// E4 — another type of the group is installed already, so the group's APIService is there
// and does not change: the CRD is the only one of the two that says anything. The type's
// informer was started when the page was first read; between two tries it can wait 30 s
// (here its list is held), so it cannot bring the page either.
func TestIssue1882N_E4_TheGroupIsAlreadyThere(t *testing.T) {
	e := n1882Setup(t)
	e.install(n1882Servers)
	release := e.holdList(n1882Agents)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	n1882Want(e.visit(n1882Alice), "agents")
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("RED #1882: the page is not stored, so nothing can refresh it")
	}
	frames := e.refresh(n1882Alice)

	e.crd(n1882Agents, []string{"v1alpha2"})
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	e.crd(n1882Agents, []string{"v1alpha2"}, "NamesAccepted", "Established")
	e.becomes(n1882Alice, "the installed type", func(p map[string]n1882Part) bool { return !p["agents"].Missing && p["agents"].Error == nil })
	n1882Told(t, frames, "the install")

	release()
	e.object(n1882Agents, "later")
	e.becomes(n1882Alice, "the first object", func(p map[string]n1882Part) bool { return p["agents"].Items == 1 })
}

// R1 — a feature is installed: its CRD, and the object that makes a stored page ask for the
// type. The page is refreshed at a moment at which the CRD serves the type, snowplow has
// not seen the APIService yet, and its list of groups is older than the install. In the
// background the API server's answer is stored: an empty list, which depends on the type
// and on nothing that installs it, because the page never said "not installed". If that
// read does not start the type's informer, nothing ever will, and the page stays empty for
// good. (A visitor's own request to the API server is never stored, and a page that said
// "not installed" before still depends on the APIService.)
func TestIssue1882N_R1_ABackgroundReadBeforeTheAPIServiceIsSeen(t *testing.T) {
	e := n1882Setup(t)
	gate := map[string]any{"name": "gate", "path": "/api/v1/namespaces/team/configmaps", "verb": "GET", "filter": "[.gate.items[]?.metadata.name]"}
	s := n1882Stage("agents", n1882Path(n1882Agents))
	s["dependsOn"] = map[string]any{"name": "gate", "iterator": ".gate"}
	e.page(gate, s)
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, c681CMs)
	if a := e.visit(n1882Alice); a.reads != 0 || a.parts["agents"].Missing {
		t.Fatalf("SETUP: the page must not ask for the type yet (%d requests): %+v", a.reads, a.parts["agents"])
	}
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("SETUP: the page must be stored")
	}
	e.refresh(n1882Alice)

	seq := cache.DepGenEpochNow()
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	e.crd(n1882Agents, []string{"v1alpha2"}, "NamesAccepted", "Established")
	i1126WaitFor(t, 20*time.Second, "SETUP: the CRD to be seen", func() bool {
		return cache.ContentCoordinateMovedSince(n1882CRDs, "", n1882Agents.Resource+"."+n1882Agents.Group, seq)
	})
	e.apply(c681CMs, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"namespace": "team", "name": "agents-page"}}})
	i1126WaitFor(t, 20*time.Second, "SETUP: the background to ask for the type", func() bool {
		// A request, or the informer the read started, if that one was quicker.
		return (e.count() > 0 || e.rw.IsRegistered(n1882Agents)) && cache.RefresherWorkSnapshot().Outstanding == 0
	})
	if got, ok := e.stored(n1882Alice); !ok || got["agents"].Missing || got["agents"].Error != nil || got["agents"].Items != 0 {
		t.Fatalf("SETUP: the empty list must be stored (%v): %+v", ok, got["agents"])
	}

	e.apiService(n1882Agents, "true", false)
	e.object(n1882Agents, "later")
	e.becomes(n1882Alice, "the first object, so it stays empty for good (R1)", func(p map[string]n1882Part) bool { return reflect.DeepEqual(p["agents"].Names, []string{"later"}) })
	i1126WaitFor(t, 20*time.Second, "RED #1882 (R1): the installed type to be watched", func() bool { return e.isWatched(n1882Agents) })
}

// R2 — an object created after the page's request and before the new informer's first list
// raises no event of its own.
func TestIssue1882N_R2_AnObjectInTheFirstList(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	e.visit(n1882Alice)
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("RED #1882: the page is not stored, so nothing can refresh it")
	}
	e.refresh(n1882Alice)
	release := e.holdList(n1882Agents)
	e.install(n1882Agents)
	e.becomes(n1882Alice, "the installed type", func(p map[string]n1882Part) bool { return !p["agents"].Missing && p["agents"].Error == nil })
	e.object(n1882Agents, "between")
	release()
	e.becomes(n1882Alice, "the object of the first list (R2)", func(p map[string]n1882Part) bool { return p["agents"].Items == 1 })
}

// E2 — the type arrives through an extension API server: there is never a CRD.
func TestIssue1882N_E2_AnExtensionAPIServerArrives(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	e.visit(n1882Alice)
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("RED #1882: the page is not stored, so nothing can refresh it")
	}
	frames := e.refresh(n1882Alice)
	e.object(n1882Agents, "aggregated")
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	e.apiService(n1882Agents, "", true)
	e.becomes(n1882Alice, "the aggregated type", func(p map[string]n1882Part) bool { return p["agents"].Items == 1 })
	n1882Told(t, frames, "the new API")
	i1126WaitFor(t, 20*time.Second, "RED #1882 (R1): the aggregated type to be watched", func() bool { return e.isWatched(n1882Agents) })
	e.object(n1882Agents, "later")
	e.becomes(n1882Alice, "an object created later (R1)", func(p map[string]n1882Part) bool { return p["agents"].Items == 2 })
}

// E3 — the API server serves the type later than the last event about it: the refreshes
// the install caused all got a 404 and gave up. Nothing is left to happen to the CRD or
// the APIService; that snowplow can watch the type at last is what brings the page (#1787).
func TestIssue1882N_E3_TheTypeIsServedAfterTheLastEvent(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	n1882Want(e.visit(n1882Alice), "agents")
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("RED #1882: the page is not stored, so nothing can refresh it")
	}
	frames := e.refresh(n1882Alice)
	e.object(n1882Agents, "first")
	e.crd(n1882Agents, []string{"v1alpha2"}, "NamesAccepted", "Established")
	seq := cache.DepGenEpochNow()
	e.apiService(n1882Agents, "true", false)
	key := e.key(n1882Alice)
	// The last event has been counted, and nothing it caused is left: quiet for a while,
	// because an event is counted a moment before it marks the page.
	var quiet time.Time
	i1126WaitFor(t, 20*time.Second, "SETUP: the refreshes to give up", func() bool {
		_, _, stale := cache.KnownStale(key)
		if !stale || cache.RefresherWorkSnapshot().Outstanding != 0 ||
			!cache.ContentCoordinateMovedSince(n1882APIs, "", n1882Agents.Version+"."+n1882Agents.Group, seq) {
			quiet = time.Time{}
			return false
		}
		if quiet.IsZero() {
			quiet = time.Now()
		}
		return time.Since(quiet) > 300*time.Millisecond
	})
	if got, _ := e.stored(n1882Alice); !got["agents"].Missing {
		t.Fatalf("SETUP: the page keeps its last answer: %+v", got["agents"])
	}
	e.set(e.listed, n1882Agents, true)
	e.set(e.served, n1882Agents, true) // no event
	e.becomes(n1882Alice, "the type that is served at last", func(p map[string]n1882Part) bool { return p["agents"].Items == 1 })
	n1882Told(t, frames, "it")
}

// F — a version the CRD drops, and the CRD deleted and installed again.
func TestIssue1882N_F_AVersionDroppedAndACRDDeleted(t *testing.T) {
	e := n1882Setup(t)
	e.crd(n1882Agents, []string{"v1", "v1alpha2"}, "NamesAccepted", "Established")
	e.apiService(n1882Agents, "true", false)
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	e.object(n1882Agents, "one")
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, n1882Agents)
	e.crd(n1882Agents, []string{"v1", "v1alpha2"}, "NamesAccepted", "Established") // the bridge learns what it serves
	if a := e.visit(n1882Alice); a.parts["agents"].Items != 1 {
		t.Fatalf("SETUP: the page must show the object: %+v", a.parts["agents"])
	}
	frames := e.refresh(n1882Alice)

	e.set(e.served, n1882Agents, false)
	e.crd(n1882Agents, []string{"v1"}, "NamesAccepted", "Established")
	e.becomes(n1882Alice, "that the version is gone (R3)", func(p map[string]n1882Part) bool { return p["agents"].Missing })
	n1882Told(t, frames, "the dropped version")

	e.set(e.served, n1882Agents, true)
	e.crd(n1882Agents, []string{"v1", "v1alpha2"}, "NamesAccepted", "Established")
	e.becomes(n1882Alice, "the version served again", func(p map[string]n1882Part) bool { return p["agents"].Items == 1 })

	e.set(e.served, n1882Agents, false)
	e.remove(n1882CRDs, n1882Agents.Resource+"."+n1882Agents.Group)
	e.becomes(n1882Alice, "that the CRD is deleted", func(p map[string]n1882Part) bool { return p["agents"].Missing })
}

// F2 — the first thing snowplow hears of the CRD is that the version is no longer served;
// what the CRD served before, it never learned. The API server ends the watch of the
// version, and the 404 the informer gets then is what tells the page (#807, #1921).
func TestIssue1882N_F2_AVersionSwitchedOff_NothingKnownBefore(t *testing.T) {
	e := n1882Setup(t)
	e.crd(n1882Agents, []string{"v1", "v1alpha2"}, "NamesAccepted", "Established")
	e.apiService(n1882Agents, "true", false)
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	e.object(n1882Agents, "one")
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, n1882Agents)
	if a := e.visit(n1882Alice); a.parts["agents"].Items != 1 {
		t.Fatalf("SETUP: the page must show the object: %+v", a.parts["agents"])
	}
	frames := e.refresh(n1882Alice)
	e.set(e.served, n1882Agents, false)
	e.set(e.listed, n1882Agents, false)
	e.crd(n1882Agents, []string{"v1", "-v1alpha2"}, "NamesAccepted", "Established")
	e.endWatch(n1882Agents)
	e.becomes(n1882Alice, "that the version is switched off", func(p map[string]n1882Part) bool { return p["agents"].Missing })
	n1882Told(t, frames, "it")
}

// F3 — a page is refreshed twice after its type is gone: once for that, once because
// something else on it changed. The second refresh must not find the type in the shared
// copy its first answer was built from (#1921). That copy waits for its own refresh, which
// cannot succeed; with the delay between two tries at a minute it waits as long as the arm
// lasts, as it does for some 15 s in production.
func TestIssue1882N_F3_TheSharedCopyOfAGoneType(t *testing.T) {
	e := n1882Setup(t)
	t.Setenv("RESOLVED_CACHE_REFRESHER_BASE_DELAY_MS", "60000")
	t.Setenv("RESOLVED_CACHE_REFRESHER_MAX_DELAY_MS", "60000")
	e.install(n1882Agents)
	e.object(n1882Agents, "one")
	e.page(n1882Stage("agents", "/apis/kagent.dev/v1alpha2/namespaces/team/agents/one"), n1882Stage("cms", "/api/v1/namespaces/team/configmaps"))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, c681CMs, n1882Agents)
	if a := e.visit(n1882Alice); a.reads != 0 || a.parts["agents"].Missing {
		t.Fatalf("SETUP: the type's informer must answer (%d requests): %+v", a.reads, a.parts["agents"])
	}
	e.refresh(n1882Alice)

	e.set(e.served, n1882Agents, false)
	e.set(e.listed, n1882Agents, false)
	e.remove(n1882CRDs, n1882Agents.Resource+"."+n1882Agents.Group)
	e.becomes(n1882Alice, "that the CRD is deleted", func(p map[string]n1882Part) bool { return p["agents"].Missing })

	e.apply(c681CMs, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"namespace": "team", "name": "something-else"}}})
	e.becomes(n1882Alice, "the other change", func(p map[string]n1882Part) bool { return p["cms"].Items == 1 })
	if got, _ := e.stored(n1882Alice); !got["agents"].Missing {
		t.Errorf("RED #1921: the page said that the type is gone, and the next refresh brought it back: %+v", got["agents"])
	}

	// Somebody who opens the page now.
	cache.ResolvedCache().DeleteForTest(e.key(n1882Alice))
	n1882Want(e.visit(n1882Alice), "agents")
}

// G1 — without continueOnError a missing type fails the request, as today.
func TestIssue1882N_G1_WithoutContinueOnError_TheRequestFails(t *testing.T) {
	e := n1882Setup(t)
	s := n1882Stage("agents", n1882Path(n1882Agents))
	s["continueOnError"] = false
	e.page(s)
	e.ra.Object["spec"].(map[string]any)["filter"] = ".agents.items[0].metadata.name | error"
	e.watch(n1882CRDs, n1882APIs)
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: n1882Alice.user, Groups: n1882Alice.groups}))
	rec := httptest.NewRecorder()
	before := e.count()
	(&restActionHandler{authnNS: n1882AuthnNS, saRC: &rest.Config{Host: e.srv.URL}}).
		ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
	if rec.Code != http.StatusNotFound {
		t.Errorf("the request got %d: %s; want the 404 it gets today", rec.Code, s425Trunc(rec.Body.Bytes()))
	}
	if n := e.count() - before; n != 0 {
		t.Errorf("RED #1882: %d requests for what snowplow knows", n)
	}
	if _, ok := cache.ResolvedCache().GetNoTouch(e.key(n1882Alice)); ok {
		t.Error("a failed request was stored")
	}
}

// G2 — a stage of another cluster is sent there: this cluster knows nothing about it.
func TestIssue1882N_G2_AnotherClusterIsAsked(t *testing.T) {
	e := n1882Setup(t)
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"apiVersion":"kagent.dev/v1alpha2","kind":"AgentList","metadata":{},"items":[{"apiVersion":"kagent.dev/v1alpha2","kind":"Agent","metadata":{"namespace":"r","name":"remote"}}]}`)
	}))
	t.Cleanup(remote.Close)
	e.secret("remote1882", remote.URL)
	s := n1882Stage("agents", n1882Path(n1882Agents))
	s["endpointRef"] = map[string]any{"name": "remote1882", "namespace": n1882AuthnNS}
	e.page(s)
	e.watch(n1882CRDs, n1882APIs)
	if a := e.visit(n1882Alice); a.parts["agents"].Items != 1 || a.reads != 0 {
		t.Errorf("RED #1882: the other cluster's list: %+v (%d requests here)", a.parts["agents"], a.reads)
	}
}

// G3 — a missing type leaves the other lists of the page as they are: a stage that sent no
// request gets no dependency on its target because of it (#1883).
func TestIssue1882N_G3_TheOtherStagesKeepTheirRules(t *testing.T) {
	e := n1882Setup(t)
	idle := n1882Stage("idle", "/api/v1/configmaps")
	idle["dependsOn"] = map[string]any{"name": "", "iterator": "[]"}
	e.page(n1882Stage("agents", n1882Path(n1882Agents)), idle)
	e.watch(n1882CRDs, n1882APIs)
	e.visit(n1882Alice)
	if _, ok := e.stored(n1882Alice); !ok {
		t.Fatal("RED #1882: the page is not stored")
	}
	for _, d := range cache.Deps().EdgesUnder(e.key(n1882Alice)) {
		if d.GVR == c681CMs {
			t.Errorf("RED #1882: the missing type counts as a read nothing can refresh, so the idle stage got an edge: %v", d)
		}
	}
}

// G4 — a dry run of the page stores nothing and starts nothing.
func TestIssue1882N_G4_ADryRunLeavesNoTrace(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: n1882Alice.user, Groups: n1882Alice.groups}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.srv.URL, Token: n1882Alice.token()}))
	serveInline(t, &in443API{srv: e.srv}, ctx, e.ra.DeepCopy().Object)
	time.Sleep(50 * time.Millisecond)
	if e.rw.IsRegistered(n1882CRDs) || e.rw.IsRegistered(n1882APIs) {
		t.Error("a dry run made snowplow watch something")
	}
}
