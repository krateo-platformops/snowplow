//go:build !js

package dispatchers

// schema_document_read_test.go — a page that reads the schemas of a group's types
// (/openapi/v3/apis/<group>/<version>) is stored, also beside a step the API server refuses
// to this person, and changes when the schemas do. Before, it was computed at every visit.
//
// The cluster is the one of the #1882 and #1896 arms. Its schema documents are built from
// its CRDs by the API server's own code (testsupport/schemadoc), and can be made to lag
// behind them, as the real ones do. Dora may read them and not the ConfigMap; Alice may read
// the ConfigMap and not them.
//
// Not in the browser build: the API server's code is no part of it.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/testsupport/schemadoc"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	schemaReadPath = "/openapi/v3/apis/kagent.dev/v1alpha2"
	schemaReadType = "dev.kagent.v1alpha2.Agent"
	schemaReadWait = 20 * time.Second
	schemaReadSelf = "snowplow" // who asked: its own account
)

// schemaServer is the API server's /openapi.
type schemaServer struct {
	e      *d1896Env
	mu     sync.Mutex
	asked  []string // who asked for what is under /openapi/
	old    []byte   // the document it still has, if it lags
	open   bool     // another authorizer allows everybody
	during func()   // runs once, when a document has been built and not yet sent
}

// serveSchemas adds /openapi to e's API server and lets Dora read it.
func serveSchemas(e *d1896Env) *schemaServer {
	e.t.Helper()
	s := &schemaServer{e: e}
	inner := e.srv.Config.Handler
	e.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/openapi/") {
			inner.ServeHTTP(w, r)
			return
		}
		s.serve(w, r)
	})
	e.t.Cleanup(dynamic.SetServiceAccountRESTConfigForTest(e.saRC))
	rights := &c681Env{dyn: e.dyn}
	rights.create(e.t, c681CRGVR, c681CR("schemas", rbacv1.PolicyRule{NonResourceURLs: []string{"/openapi/*"}, Verbs: []string{"get"}}))
	rights.create(e.t, c681CRBGVR, a1845CRB("schemas", "schemas", c681Group(n1882Dora.groups[0])))
	i1126WaitFor(e.t, schemaReadWait, "SETUP: Dora to have the right", func() bool { return d1896May(n1882Dora, schemaReadPath) })
	if err := cache.WaitRBACRebuildQuiesceForTest(schemaReadWait); err != nil {
		e.t.Fatalf("SETUP: the RBAC snapshot: %v", err)
	}
	if d1896May(n1882Alice, schemaReadPath) || g1896MayRead(n1882Dora) || !g1896MayRead(n1882Alice) {
		e.t.Fatal("SETUP: Dora may read the schemas and not the ConfigMap, Alice the other way round")
	}
	return s
}

func (s *schemaServer) serve(w http.ResponseWriter, r *http.Request) {
	who := schemaReadSelf
	if as := r.Header.Get("Impersonate-User"); as != "" {
		who = as
	}
	refused := false
	for _, id := range []ident681{n1882Alice, n1882Dora} {
		if r.Header.Get("Authorization") == "Bearer "+id.token() {
			who, refused = id.user, !d1896May(id, r.URL.Path)
		}
	}
	s.mu.Lock()
	s.asked = append(s.asked, who)
	old, open, during := s.old, s.open, s.during
	s.during = nil
	s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	gv, one := cache.ParseAPIServerSchemaPath(r.URL.Path)
	switch {
	case refused && !open:
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"forbidden: cannot get path","reason":"Forbidden","details":{},"code":403}`)
		return
	case !one || gv.Group != n1882Agents.Group:
		_, _ = fmt.Fprint(w, `{"from":"the API server"}`)
		return
	}
	body := old
	if body == nil {
		var err error
		if body, err = s.build(gv); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if during != nil {
		during()
	}
	if body == nil {
		http.Error(w, "404 page not found", http.StatusNotFound)
		return
	}
	_, _ = w.Write(body)
}

// build is the document of gv for the CRDs the cluster has now.
func (s *schemaServer) build(gv schema.GroupVersion) ([]byte, error) {
	list, err := s.e.dyn.Tracker().List(n1882CRDs, n1882CRDs.GroupVersion().WithKind("CustomResourceDefinition"), "")
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(list)
	if err != nil {
		return nil, err
	}
	var out struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	var crds []*unstructured.Unstructured
	for _, o := range out.Items {
		crds = append(crds, &unstructured.Unstructured{Object: o})
	}
	return schemadoc.Build(gv, crds...)
}

// lag makes the API server keep the document it has now, until follow.
func (s *schemaServer) lag() {
	s.e.t.Helper()
	body, err := s.build(n1882Agents.GroupVersion())
	if err != nil || body == nil {
		s.e.t.Fatalf("SETUP: no document: %v", err)
	}
	s.mu.Lock()
	s.old = body
	s.mu.Unlock()
}

func (s *schemaServer) follow() {
	s.mu.Lock()
	s.old = nil
	s.mu.Unlock()
}

// who empties the list of who asked, and returns it.
func (s *schemaServer) who() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.asked
	s.asked = nil
	return out
}

// crd writes the CRD of the agents, whose spec has these fields.
func (s *schemaServer) crd(fields ...string) {
	s.e.t.Helper()
	props := map[string]any{}
	for _, f := range fields {
		props[f] = map[string]any{"type": "string"}
	}
	names := map[string]any{"plural": "agents", "singular": "agent", "kind": "Agent", "listKind": "AgentList"}
	s.e.apply(n1882CRDs, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": answer1882CRD},
		"spec": map[string]any{"group": n1882Agents.Group, "scope": "Namespaced", "names": names, "versions": []any{map[string]any{
			"name": "v1alpha2", "served": true, "storage": true, "schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object",
				"properties": map[string]any{"spec": map[string]any{"type": "object", "properties": props}}}}}}},
		"status": map[string]any{"acceptedNames": names, "conditions": []any{
			map[string]any{"type": "NamesAccepted", "status": "True"}, map[string]any{"type": "Established", "status": "True"}}}}})
}

// known waits until snowplow's informer has the CRD with field.
func (s *schemaServer) known(field string) bool {
	for end := time.Now().Add(schemaReadWait); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if o, ok := s.e.rw.GetObject(context.Background(), n1882CRDs, "", answer1882CRD); ok && strings.Contains(fmt.Sprint(o.Object["spec"]), field+":") {
			return true
		}
	}
	return false
}

// schemaReadSetup is the cluster with the type installed and watched, and Dora's page: a
// step that she is refused, and the schemas.
func schemaReadSetup(t *testing.T) (*d1896Env, *schemaServer) {
	t.Helper()
	e := d1896Setup(t)
	s := serveSchemas(e)
	s.crd("size")
	e.api("kagent.dev", "v1alpha2", "true", 100)
	e.docs(map[string]string{"guide": g1896Guide, "schemas": schemaReadPath})
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, c681CMs)
	return e, s
}

// schemaReadFields is what a page says the type's spec has; nil without a document.
func schemaReadFields(p map[string]d1896Part) map[string]any {
	m := p["schemas"].Doc
	for _, k := range []string{"components", "schemas", schemaReadType, "properties", "spec", "properties"} {
		m, _ = m[k].(map[string]any)
	}
	return m
}

func (s *schemaServer) heldHas(field string) bool {
	p, ok := s.e.held(n1882Dora)
	return ok && schemaReadFields(p)[field] != nil
}

// TestSchemaRead_StoredBesideARefusedStep is the defect: a refused step alone is stored, and
// with the schemas beside it the page never was.
func TestSchemaRead_StoredBesideARefusedStep(t *testing.T) {
	e, s := schemaReadSetup(t)
	first := e.visit(n1882Dora)
	p := d1896Parse(t, first.raw)
	if !strings.Contains(fmt.Sprint(p["guide"].Error), "Forbidden") || schemaReadFields(p)["size"] == nil {
		t.Fatalf("SETUP: the page has a refused step and the schemas: %v", p)
	}
	if who := s.who(); !reflect.DeepEqual(who, []string{schemaReadSelf}) {
		t.Errorf("RED: the document was asked for by %v, want once by snowplow's own account", who)
	}
	if !s.heldHas("size") {
		t.Fatal("RED: a refused step beside the schemas of a type: the page was not stored, so every visit computes it again")
	}
	if second := e.visit(n1882Dora); second.raw != first.raw || len(s.who()) != 0 {
		t.Errorf("RED: the second visit asked again, same body: %v", second.raw == first.raw)
	}
}

// TestSchemaRead_AWidgetOverIt is the same for a widget, whose answer is a store entry of
// its own.
func TestSchemaRead_AWidgetOverIt(t *testing.T) {
	e := g1896Setup(t, n1882Stage("schemas", schemaReadPath))
	s := serveSchemas(e.d1896Env)
	want := g1896Data{Group: "kagent.dev", Refused: true}
	if a := e.ask(n1882Dora); a.data != want || a.outcome != "cold" {
		t.Fatalf("SETUP: the first visit is %q with %+v, want a cold one with %+v", a.outcome, a.data, want)
	}
	if who := s.who(); !reflect.DeepEqual(who, []string{schemaReadSelf}) {
		t.Errorf("RED: the document was asked for by %v, want once by snowplow's own account", who)
	}
	if a := e.ask(n1882Dora); a.data != want || a.outcome != "fresh" || a.sent != 0 || len(s.who()) != 0 {
		t.Errorf("RED: the second visit is %q with %d requests, want a fresh one with none", a.outcome, a.sent)
	}
}

// TestSchemaRead_WhichWriteRefreshesIt: one mark for a write that changes the document, none
// for one that does not.
func TestSchemaRead_WhichWriteRefreshesIt(t *testing.T) {
	e, s := schemaReadSetup(t)
	e.visit(n1882Dora)
	if !s.heldHas("size") {
		t.Fatal("RED: the page is not stored, so nothing can refresh it")
	}
	c := &answer1882{n1882Env: e.n1882Env, page: e.key(n1882Dora), marks: map[string]int{}}
	ctx, d := context.Background(), cache.Deps()
	d.RecordList(ctx, answer1882Lists, n1882CRDs, "") // marked at every write
	d.RecordList(ctx, answer1882Lists, n1882APIs, "")
	d.Record(ctx, answer1882Barrier, c681CMs, "team", "barrier")
	d.SetRefreshHook(func(key string, _ schema.GroupVersionResource) {
		c.mu.Lock()
		c.marks[key]++
		c.mu.Unlock()
	})
	for _, tc := range []struct {
		what string
		want int
		do   func()
	}{
		{"the APIService becomes available", 0, c.available},
		{"the CRD gets a label", 0, func() {
			c.change(n1882CRDs, answer1882CRD, func(o map[string]any) { o["metadata"].(map[string]any)["labels"] = map[string]any{"a": "b"} })
		}},
		{"its short name is accepted", 0, func() {
			c.change(n1882CRDs, answer1882CRD, func(o map[string]any) {
				o["status"].(map[string]any)["acceptedNames"].(map[string]any)["shortNames"] = []any{"ag"}
			})
		}},
		{"its schema has a new field", 1, func() { s.crd("size", "color") }},
		{"the same again", 0, func() { s.crd("size", "color") }},
		{"a CRD of another group", 0, func() { e.n1882Env.crd(n1882Proposals, []string{"v1alpha1"}, "NamesAccepted", "Established") }},
		{"another CRD of the group", 1, func() { e.n1882Env.crd(n1882Servers, []string{"v1alpha2"}, "NamesAccepted", "Established") }},
		{"the CRD is deleted", 1, func() { e.remove(n1882CRDs, answer1882CRD) }},
	} {
		marks, lists := c.marked(c.page), c.marked(answer1882Lists)
		tc.do()
		i1126WaitFor(t, schemaReadWait, "SETUP: the event of: "+tc.what, func() bool { return c.marked(answer1882Lists) > lists })
		c.settle()
		if got := c.marked(c.page) - marks; got != tc.want {
			t.Errorf("RED: %s: the page was marked %d times, want %d", tc.what, got, tc.want)
		}
	}
}

// TestSchemaRead_TheStoredPageFollows: nobody visits, so only the background can have made
// the stored page the new one. It has two ways to ask for what the person may see.
func TestSchemaRead_TheStoredPageFollows(t *testing.T) {
	for _, as := range []string{"as_the_user", "own_account"} {
		t.Run(as, func(t *testing.T) {
			e, s := schemaReadSetup(t)
			cache.ResetImpersonationCapabilityForTest()
			t.Cleanup(cache.ResetImpersonationCapabilityForTest)
			if as == "as_the_user" {
				t.Cleanup(cache.SetImpersonationAvailableForTest(true))
				cache.SetImpersonationReviewer(func(context.Context, string, string, string) (bool, error) { return true, nil })
			}
			e.visit(n1882Dora)
			if !s.heldHas("size") {
				t.Fatal("RED: the page is not stored")
			}
			s.who()
			frames := e.refresh(n1882Dora)
			s.crd("size", "color")
			i1126WaitFor(t, schemaReadWait, "RED: the stored page to show the new field", func() bool { return s.heldHas("color") })
			n1882Told(t, frames, "the new field")
			for _, who := range s.who() {
				if who != schemaReadSelf {
					t.Errorf("RED: the background asked as %s", who)
				}
			}
		})
	}
}

// TestSchemaRead_TheDocumentLagsBehind: the API server writes its document some time after
// the CRD's event, and no event says when. A page with the one from before is never the
// stored one, whoever computed it.
func TestSchemaRead_TheDocumentLagsBehind(t *testing.T) {
	old := func(t *testing.T, e *d1896Env, s *schemaServer) {
		t.Helper()
		p := d1896Parse(t, e.visit(n1882Dora).raw)
		if f := schemaReadFields(p); f["size"] == nil || f["color"] != nil {
			t.Errorf("SETUP: the visitor gets what the API server has: %v", f)
		}
		if _, ok := e.held(n1882Dora); ok {
			t.Error("RED: the document from before the change was stored, and no event would repair it")
		}
		s.follow()
		if p := d1896Parse(t, e.visit(n1882Dora).raw); schemaReadFields(p)["color"] == nil {
			t.Errorf("RED: the API server has the new document, and the visitor gets %v", schemaReadFields(p))
		}
		if !s.heldHas("color") {
			t.Error("RED: the page with the new document is not stored")
		}
	}
	t.Run("at a first visit", func(t *testing.T) {
		e, s := schemaReadSetup(t)
		s.lag()
		s.crd("size", "color")
		if !s.known("color") {
			t.Fatal("SETUP: snowplow does not know the change")
		}
		old(t, e, s)
	})
	t.Run("at a refresh", func(t *testing.T) {
		e, s := schemaReadSetup(t)
		e.visit(n1882Dora)
		if !s.heldHas("size") {
			t.Fatal("RED: the page is not stored")
		}
		e.refresh(n1882Dora)
		s.lag()
		s.crd("size", "color")
		i1126WaitFor(t, schemaReadWait, "RED: the stored page from before the change to go", func() bool {
			_, ok := e.held(n1882Dora)
			return !ok
		})
		old(t, e, s)
	})
	t.Run("the change comes while it is read", func(t *testing.T) {
		e, s := schemaReadSetup(t)
		knew := make(chan bool, 1)
		s.mu.Lock()
		s.during = func() {
			s.crd("size", "color")
			knew <- s.known("color")
		}
		s.mu.Unlock()
		e.visit(n1882Dora)
		select {
		case ok := <-knew:
			if !ok {
				t.Fatal("SETUP: snowplow does not know the change")
			}
		default:
			t.Fatal("SETUP: the document was not read")
		}
		if _, ok := e.held(n1882Dora); ok {
			t.Error("RED: the document from before the change was stored, and no event would repair it")
		}
	})
}

// TestSchemaRead_WhoMayReadIt: the right is the requester's own, and RBAC is not the only
// authorizer.
func TestSchemaRead_WhoMayReadIt(t *testing.T) {
	e, s := schemaReadSetup(t)
	e.visit(n1882Dora) // in the store, under her key
	s.who()
	p := d1896Parse(t, e.visit(n1882Alice).raw)["schemas"]
	if who := s.who(); p.Doc != nil || !strings.Contains(fmt.Sprint(p.Error), "Forbidden") || !reflect.DeepEqual(who, []string{n1882Alice.user}) {
		t.Errorf("RED: a visitor whom the API server refuses got %v, asked by %v", p, who)
	}
	s.mu.Lock()
	s.open = true
	s.mu.Unlock()
	got := d1896Parse(t, e.visit(n1882Alice).raw)
	if who := s.who(); schemaReadFields(got)["size"] == nil || !reflect.DeepEqual(who, []string{n1882Alice.user}) {
		t.Errorf("RED: another authorizer allows it, and the visitor got %v, asked by %v", got["schemas"], who)
	}
	if _, ok := e.held(n1882Alice); ok {
		t.Error("RED: what only another authorizer allows was stored: nothing would take it back")
	}
}

// TestSchemaRead_AsBefore: what no watched object describes is sent as the person, and not
// stored.
func TestSchemaRead_AsBefore(t *testing.T) {
	watched := func(e *d1896Env) { e.watch(n1882CRDs, n1882APIs) }
	for _, tc := range []struct {
		name, path string
		headers    []any
		do         func(e *d1896Env)
	}{
		{"with the hash of a document", schemaReadPath + "?hash=ABC", nil, watched},
		{"the index", "/openapi/v3", nil, watched},
		{"all in one", "/openapi/v2", nil, watched},
		{"the core group", "/openapi/v3/api/v1", nil, watched},
		{"a built-in group", "/openapi/v3/apis/apps/v1", nil, func(e *d1896Env) { e.api("apps", "v1", "onstart", 15); watched(e) }},
		{"another form", schemaReadPath, []any{"Accept: application/com.github.proto-openapi.spec.v3.v1.0+protobuf"}, watched},
		{"an extension API server", schemaReadPath, nil, func(e *d1896Env) { e.apiService(n1882Agents, "", true); watched(e) }},
		{"nothing is watched yet", schemaReadPath, nil, func(*d1896Env) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := d1896Setup(t)
			s := serveSchemas(e)
			s.crd("size")
			e.api("kagent.dev", "v1alpha2", "true", 100)
			tc.do(e)
			unwatched := !e.isWatched(n1882APIs)
			e.docs(map[string]string{"schemas": tc.path}, tc.headers...)
			p := d1896Parse(t, e.visit(n1882Dora).raw)["schemas"]
			if who := s.who(); p.Doc == nil || !reflect.DeepEqual(who, []string{n1882Dora.user}) {
				t.Errorf("RED: asked by %v, want once by the person; the page got %v, error %v", who, len(p.Doc), p.Error)
			}
			if _, ok := e.held(n1882Dora); ok {
				t.Error("RED: what the API server said was stored, and nothing would refresh it")
			}
			if unwatched {
				i1126WaitFor(t, schemaReadWait, "RED: snowplow to watch both types from now on, and a later visit to be stored", func() bool {
					e.visit(n1882Dora)
					return s.heldHas("size")
				})
			}
		})
	}
}

// TestSchemaRead_AnExternalEndpointBesideIt: nothing tells snowplow that an external answer
// changed, so a page with one is not stored, whatever stands beside it.
func TestSchemaRead_AnExternalEndpointBesideIt(t *testing.T) {
	var asked atomic.Int64
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"v":"answer %d"}`, asked.Add(1))
	}))
	t.Cleanup(remote.Close)
	e, s := schemaReadSetup(t)
	stage := n1882Stage("rate", "/rate")
	stage["endpointRef"] = map[string]any{"name": "remote-schemas", "namespace": n1882AuthnNS}
	spec := e.ra.Object["spec"].(map[string]any)
	spec["api"] = append(spec["api"].([]any), stage)
	e.apply(h1RAGVR, e.ra)
	e.secret("remote-schemas", remote.URL)
	for visit := int64(1); visit <= 2; visit++ {
		p := d1896Parse(t, e.visit(n1882Dora).raw)
		if schemaReadFields(p)["size"] == nil || asked.Load() != visit {
			t.Errorf("RED: visit %d has the fields %v, and the external endpoint was asked %d times", visit, schemaReadFields(p), asked.Load())
		}
		if _, ok := e.held(n1882Dora); ok {
			t.Fatalf("RED: after visit %d a page with an external answer is stored, and nothing would refresh it", visit)
		}
	}
	if who := s.who(); !reflect.DeepEqual(who, []string{schemaReadSelf, schemaReadSelf}) {
		t.Errorf("RED: the document was asked for by %v", who)
	}
}
