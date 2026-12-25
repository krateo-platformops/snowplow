package dispatchers

// issue1896_refused_step_and_group_test.go — a widget whose RESTAction has a step the API
// server refuses to this person (403 on the person's own request, continueOnError) AND a
// step that reads /apis/<group>.
//
// Each of the two was tested alone: the refusal is stored (#681), the group document is
// stored (#1896). Together they were not: while the group document went out as the person,
// it counted as an external read, and the page was computed again at every visit.
//
//	J   stored at the first visit, fresh at the second without a request; somebody with
//	    other rights has an answer of their own; a binding that gives the right is seen at
//	    the next visit
//	K   with a real external endpoint beside the two, the page is still not stored
//
// REAL: the widget's /call handler with its own fetch and rights check, the resolver, the
// store, the watcher and its informers, the RBAC snapshot. FAKED: the API server, by the
// cluster of the #1882 and #1896 arms; the check of the answer against the widget's CRD
// (there is none here).
//
// Mutation, RED in J: a group document answered from what snowplow watches counts as an
// external read again (resolve.go, after answerDiscovery).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

const (
	g1896Guide = "/api/v1/namespaces/team/configmaps/guide"
	g1896Text  = "the guide's text"
	g1896RA    = "guide-1896"
	g1896Wait  = 20 * time.Second
)

// g1896Filter says what each step got.
const g1896Filter = `{guide: (.guide.data.text // ""), group: (.group.name // ""), rate: (.rate.v // ""), refused: (.guideError | tostring | contains("Forbidden"))}`

type g1896Env struct {
	*d1896Env
	// rights writes roles and bindings through the dynamic client.
	rights *c681Env
	widget *unstructured.Unstructured
	// all is the requests the API server got, of any kind.
	all atomic.Int64
}

// g1896Setup is the #1896 cluster with a widget over a RESTAction of the two steps, and of
// more. Both persons may read the widget and discovery. Alice may read the ConfigMap, Dora
// may not.
func g1896Setup(t *testing.T, more ...map[string]any) *g1896Env {
	t.Helper()
	e := &g1896Env{d1896Env: d1896Setup(t)}
	inner := e.srv.Config.Handler
	e.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.all.Add(1)
		inner.ServeHTTP(w, r)
	})
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))
	e.rights = &c681Env{dyn: e.dyn}
	e.rights.create(t, c681CRGVR, c681CR("everybody-1896",
		rbacv1.PolicyRule{APIGroups: []string{h1WidgetGVR.Group}, Resources: []string{h1WidgetGVR.Resource}, Verbs: []string{"get", "list"}},
		rbacv1.PolicyRule{NonResourceURLs: []string{"/apis", "/apis/*"}, Verbs: []string{"get"}}))
	e.rights.create(t, c681CRBGVR, a1845CRB("everybody-1896", "everybody-1896", c681Group(n1882Alice.groups[0]), c681Group(n1882Dora.groups[0])))

	e.installed()
	e.apply(c681CMs, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"namespace": "team", "name": "guide"},
		"data": map[string]any{"text": g1896Text}}})
	stages := []any{n1882Stage("guide", g1896Guide), n1882Stage("group", d1896Group)}
	for _, s := range more {
		stages = append(stages, s)
	}
	e.apply(h1RAGVR, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1RAGVR.GroupVersion().String(), "kind": "RESTAction",
		"metadata": map[string]any{"name": g1896RA, "namespace": h1NS},
		"spec":     map[string]any{"api": stages, "filter": g1896Filter}}})
	e.widget = h1WidgetUnstructured(map[string]any{
		"apiRef": map[string]any{"name": g1896RA, "namespace": h1NS, "resource": h1RAGVR.Resource, "apiVersion": h1RAGVR.GroupVersion().String()},
		"widgetDataTemplate": []any{
			map[string]any{"forPath": "guide", "expression": "${ .guide }"},
			map[string]any{"forPath": "group", "expression": "${ .group }"},
			map[string]any{"forPath": "rate", "expression": "${ .rate }"},
			map[string]any{"forPath": "refused", "expression": "${ .refused }"},
		}})
	e.apply(h1WidgetGVR, e.widget)
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, h1WidgetGVR, c681CMs)

	i1126WaitFor(t, g1896Wait, "SETUP: both persons to have their rights", func() bool {
		for _, id := range []ident681{n1882Alice, n1882Dora} {
			if _, in := e.lookup(id); in == nil || in.BindingUID == "" || !d1896May(id, d1896Group) {
				return false
			}
		}
		return true
	})
	e.settle()
	if !g1896MayRead(n1882Alice) || g1896MayRead(n1882Dora) {
		t.Fatal("SETUP: Alice may read the ConfigMap, Dora may not")
	}
	return e
}

// settle waits until no RBAC change is under way.
func (e *g1896Env) settle() {
	e.t.Helper()
	if err := cache.WaitRBACRebuildQuiesceForTest(g1896Wait); err != nil {
		e.t.Fatalf("SETUP: the RBAC snapshot: %v", err)
	}
}

func (e *g1896Env) ctx(id ident681) context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.srv.URL, Token: id.token()}))
}

// g1896MayRead is the RBAC verdict on the ConfigMap, by which the API server answers too.
func g1896MayRead(id ident681) bool {
	ok, _, err := rbac.EvaluateRBAC(context.Background(), rbac.EvaluateOptions{Username: id.user, Groups: id.groups,
		Verb: "get", Resource: c681CMs.Resource, Namespace: "team", Name: "guide"})
	return err == nil && ok
}

// lookup is the key of id's answer, and what it was made of.
func (e *g1896Env) lookup(id ident681) (string, *cache.ResolvedKeyInputs) {
	ctx := e.ctx(id)
	key, _, in := dispatchCacheLookupKey(ctx, "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version, h1WidgetGVR.Resource,
		h1NS, h1WName, -1, -1, effectiveKeyExtras(ctx, e.widget.Object, nil))
	return key, in
}

func (e *g1896Env) inStore(id ident681) bool {
	key, _ := e.lookup(id)
	_, ok := cache.ResolvedCache().GetNoTouch(key)
	return ok
}

// guideReads is how often the API server was asked for a ConfigMap.
func (e *g1896Env) guideReads() int {
	e.n1882Env.mu.Lock()
	defer e.n1882Env.mu.Unlock()
	return e.reads[c681CMs]
}

type g1896Data struct {
	Guide   string `json:"guide"`
	Group   string `json:"group"`
	Rate    string `json:"rate"`
	Refused bool   `json:"refused"`
}

type g1896Answer struct {
	raw     string
	outcome string
	data    g1896Data
	// sent is the requests the API server got meanwhile.
	sent int64
}

// ask is one request of id for the widget, as the browser sends it.
func (e *g1896Env) ask(id ident681) g1896Answer {
	e.t.Helper()
	before := e.all.Load()
	q := url.Values{"apiVersion": {h1WidgetGVR.GroupVersion().String()}, "resource": {h1WidgetGVR.Resource}, "namespace": {h1NS}, "name": {h1WName}}
	rec := httptest.NewRecorder()
	(&widgetsHandler{authnNS: n1882AuthnNS, saRC: &rest.Config{Host: e.srv.URL}}).
		ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call?"+q.Encode(), nil).WithContext(e.ctx(id)))
	if rec.Code != http.StatusOK {
		e.t.Fatalf("RED: the visit of %s got %d: %s", id.user, rec.Code, s425Trunc(rec.Body.Bytes()))
	}
	var body struct {
		Status struct {
			WidgetData g1896Data `json:"widgetData"`
		} `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		e.t.Fatalf("RED: the answer is no JSON: %v: %s", err, s425Trunc(rec.Body.Bytes()))
	}
	return g1896Answer{raw: rec.Body.String(), outcome: rec.Header().Get(ServeOutcomeHeader), sent: e.all.Load() - before, data: body.Status.WidgetData}
}

// TestIssue1896_J — the refusal and the group document in one page.
func TestIssue1896_J_ARefusedStepBesideAGroupDocument(t *testing.T) {
	e := g1896Setup(t)
	refused := g1896Data{Group: "kagent.dev", Refused: true}
	allowed := g1896Data{Group: "kagent.dev", Guide: g1896Text}

	first := e.ask(n1882Dora)
	if first.data != refused || first.outcome != "cold" {
		t.Fatalf("RED: the first visit is %q and shows %+v, want a cold one with %+v", first.outcome, first.data, refused)
	}
	if n := e.guideReads(); n != 1 {
		t.Fatalf("SETUP: the API server was asked %d times for the ConfigMap, want 1: its refusal is what this arm is about", n)
	}
	if n := e.requests(); n != 0 {
		t.Errorf("RED: snowplow watches the group's types and asked the API server %d times for the group", n)
	}
	if !e.inStore(n1882Dora) {
		t.Fatal("RED: a refused step beside a group document: the page was not stored, so every visit computes it again")
	}
	if second := e.ask(n1882Dora); second.outcome != "fresh" || second.sent != 0 || second.raw != first.raw {
		t.Errorf("RED: the second visit is %q with %d requests, same body: %v; want a fresh one with none", second.outcome, second.sent, second.raw == first.raw)
	}

	// Alice may read the ConfigMap. Dora's answer is in the store, and is not hers.
	doraKey, _ := e.lookup(n1882Dora)
	if aliceKey, _ := e.lookup(n1882Alice); aliceKey == doraKey {
		t.Fatal("RED: two persons with different rights have one key")
	}
	if a := e.ask(n1882Alice); a.data != allowed || a.outcome != "cold" {
		t.Errorf("RED: the person who may read it gets %q with %+v, want a cold one with %+v", a.outcome, a.data, allowed)
	}
	if a := e.ask(n1882Alice); a.data != allowed || a.outcome != "fresh" {
		t.Errorf("RED: that person's second visit is %q with %+v, want a fresh one with %+v", a.outcome, a.data, allowed)
	}
	if d := e.ask(n1882Dora); d.data != refused || d.outcome != "fresh" {
		t.Errorf("RED: after that visit the person who may not read it gets %q with %+v, want a fresh one with %+v", d.outcome, d.data, refused)
	}

	// The right is given: nobody touches the store, only the binding is written.
	e.rights.create(t, c681CRGVR, c681CR("guide-1896", c681GetCM))
	e.rights.create(t, c681CRBGVR, a1845CRB("guide-1896", "guide-1896", c681Group(n1882Dora.groups[0])))
	for end := time.Now().Add(g1896Wait); ; time.Sleep(10 * time.Millisecond) {
		key, _ := e.lookup(n1882Dora)
		may := g1896MayRead(n1882Dora)
		if may && key != doraKey {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("RED: %v after the binding the person has the right: %v, and another key: %v", g1896Wait, may, key != doraKey)
		}
	}
	e.settle()
	if d := e.ask(n1882Dora); d.data != allowed || d.outcome != "cold" {
		t.Errorf("RED: after the right was given the person gets %q with %+v, want a cold one with %+v", d.outcome, d.data, allowed)
	}
	if d := e.ask(n1882Dora); d.data != allowed || d.outcome != "fresh" {
		t.Errorf("RED: the visit after that is %q with %+v, want a fresh one with %+v", d.outcome, d.data, allowed)
	}
}

// TestIssue1896_K — nothing tells snowplow that an external answer changed, so a page with
// one is never stored, whatever stands beside it.
func TestIssue1896_K_AnExternalEndpointBesideThem(t *testing.T) {
	var asked atomic.Int64
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"v":"answer %d"}`, asked.Add(1))
	}))
	t.Cleanup(remote.Close)
	s := n1882Stage("rate", "/rate")
	s["endpointRef"] = map[string]any{"name": "remote1896", "namespace": n1882AuthnNS}
	e := g1896Setup(t, s)
	e.secret("remote1896", remote.URL)

	for visit := int64(1); visit <= 2; visit++ {
		want := g1896Data{Group: "kagent.dev", Refused: true, Rate: fmt.Sprintf("answer %d", visit)}
		if a := e.ask(n1882Dora); a.data != want || a.outcome != "cold" {
			t.Errorf("RED: visit %d is %q with %+v, want a cold one with %+v", visit, a.outcome, a.data, want)
		}
		if e.inStore(n1882Dora) {
			t.Fatalf("RED: after visit %d a page with an external answer is stored, and nothing would refresh it", visit)
		}
	}
	if n := asked.Load(); n != 2 {
		t.Errorf("RED: the external endpoint was asked %d times in two visits, want 2", n)
	}
}
