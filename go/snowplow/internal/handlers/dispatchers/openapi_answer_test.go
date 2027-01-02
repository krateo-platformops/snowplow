package dispatchers

// openapi_answer_test.go: a page that reads /openapi/v3/apis/<group>/<version> is stored,
// carries its X-Snowplow-Refresh-Key, and changes when a schema in the document does.
//
//	A   a person who may only get one object by its name: the key, the notice of a changed
//	    object, and the notice and the new content after a changed schema
//	B   which write of a CRD refreshes which page (openapi_marks_test.go)
//	C   who may know it: a visitor without the right is sent to the API server
//	D   never a guess: what snowplow does not know, the API server is asked
//	E   a version that nobody serves is an answer too, and its arrival is told
//	F, G, H   in openapi_interrupted_test.go
//	I   in openapi_ended_test.go
//
// The API server of these arms never publishes anything new in its OpenAPI document: it is
// the real one in the moment after a CRD event. Its document says "from: the API server",
// so an answer shows where it came from.

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const openAPIDoc = "/openapi/v3/apis/kagent.dev/v1alpha2"

// openAPISetup is the #1896 cluster with an API server that also has OpenAPI documents.
// e.asked holds the requests for them.
func openAPISetup(t *testing.T) *d1896Env {
	t.Helper()
	e := d1896Setup(t)
	inner := e.srv.Config.Handler
	e.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/openapi/v3") {
			inner.ServeHTTP(w, r)
			return
		}
		e.mu.Lock()
		e.asked = append(e.asked, r.URL.RequestURI())
		open := e.webhook
		e.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		for _, who := range []ident681{n1882Nora, n1882Dora} {
			if r.Header.Get("Authorization") == "Bearer "+who.token() && !open && !d1896May(who, r.URL.Path) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"forbidden: cannot get path","reason":"Forbidden","details":{},"code":403}`)
				return
			}
		}
		_, _ = fmt.Fprint(w, `{"openapi":"3.0.0","from":"the API server"}`)
	})
	if !d1896May(n1882Nora, openAPIDoc) || d1896May(n1882Dora, openAPIDoc) {
		t.Fatal("SETUP: Nora may read OpenAPI, Dora may not")
	}
	return e
}

// openAPICRD writes the CRD of gvr's type, Established. fields is the one field of the spec
// in each version that it serves.
func openAPICRD(e *d1896Env, gvr schema.GroupVersionResource, fields map[string]string, edit ...func(spec map[string]any)) {
	e.t.Helper()
	var versions []any
	for _, v := range slices.Sorted(maps.Keys(fields)) {
		versions = append(versions, map[string]any{"name": v, "served": true, "storage": len(versions) == 0,
			"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "properties": map[string]any{
				"spec": map[string]any{"type": "object", "properties": map[string]any{fields[v]: map[string]any{"type": "string"}}}}}}})
	}
	kind := n1882Kinds[gvr]
	names := map[string]any{"plural": gvr.Resource, "singular": strings.ToLower(kind), "kind": kind, "listKind": kind + "List"}
	spec := map[string]any{"group": gvr.Group, "scope": "Namespaced", "versions": versions, "names": names}
	for _, f := range edit {
		f(spec)
	}
	e.apply(n1882CRDs, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": gvr.Resource + "." + gvr.Group}, "spec": spec,
		"status": map[string]any{"acceptedNames": spec["names"], "conditions": []any{
			map[string]any{"type": "NamesAccepted", "status": "True"}, map[string]any{"type": "Established", "status": "True"}}}}})
}

// openAPIFields are the fields of the Agent's spec in the document p shows.
func openAPIFields(p d1896Part) []string {
	o := p.Doc
	for _, k := range []string{"components", "schemas", "dev.kagent.v1alpha2.Agent", "properties", "spec", "properties"} {
		o, _ = o[k].(map[string]any)
	}
	return slices.Sorted(maps.Keys(o))
}

// openAPIVisit is one request of id for the page: what it shows, and its refresh key.
func openAPIVisit(e *d1896Env, id ident681) (map[string]d1896Part, string) {
	e.t.Helper()
	rec := openAPIRequest(e, id)
	return d1896Parse(e.t, rec.Body.String()), rec.Header().Get(refreshKeyHeader)
}

func openAPIRequest(e *d1896Env, id ident681) *httptest.ResponseRecorder {
	e.t.Helper()
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithLogger(slog.New(slog.DiscardHandler)),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}))
	rec := httptest.NewRecorder()
	(&restActionHandler{authnNS: n1882AuthnNS, saRC: &rest.Config{Host: e.srv.URL}}).
		ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
	if rec.Code != http.StatusOK {
		e.t.Fatalf("the visit of %s got %d: %s", id.user, rec.Code, s425Trunc(rec.Body.Bytes()))
	}
	return rec
}

func TestOpenAPI_A_TheTabOfAPersonWithOneObject(t *testing.T) {
	e := openAPISetup(t)
	object := func(value string) {
		e.apply(n1882Agents, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "kagent.dev/v1alpha2", "kind": "Agent",
			"metadata": map[string]any{"namespace": "team", "name": "one"}, "spec": map[string]any{"before": value}}})
	}
	openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "before"})
	e.api("kagent.dev", "v1alpha2", "true", 100)
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	object("first")
	e.docs(map[string]string{"one": "/apis/kagent.dev/v1alpha2/namespaces/team/agents/one", "openapi": openAPIDoc}, "Accept: application/json")
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, n1882Agents)

	p, key := openAPIVisit(e, n1882Nora)
	if key == "" {
		t.Fatalf("RED: the answer has no refresh key (%d requests for the document)", e.requests())
	}
	if key != e.key(n1882Nora) {
		t.Fatalf("SETUP: the key is %s, the page's %s", key, e.key(n1882Nora))
	}
	if got := openAPIFields(p["openapi"]); !reflect.DeepEqual(got, []string{"before"}) {
		t.Fatalf("RED: the document has the fields %v, want the CRD's: %v", got, p["openapi"])
	}
	frames := e.refresh(n1882Nora)
	shows := func(what string, ok func(map[string]d1896Part) bool) { // the tab reads only when it is told to
		t.Helper()
		for end := time.After(15 * time.Second); ; {
			select {
			case <-frames:
				if p, key = openAPIVisit(e, n1882Nora); ok(p) {
					if key == "" {
						t.Errorf("RED: after %s the answer has no refresh key", what)
					}
					return
				}
			case <-end:
				t.Fatalf("RED: the open tab was not told of %s; it shows the object %v and the fields %v", what, p["one"].Doc["spec"], openAPIFields(p["openapi"]))
			}
		}
	}
	object("second")
	shows("the changed object", func(p map[string]d1896Part) bool { return strings.Contains(fmt.Sprint(p["one"].Doc["spec"]), "second") })
	openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "after"})
	shows("the changed schema", func(p map[string]d1896Part) bool {
		return reflect.DeepEqual(openAPIFields(p["openapi"]), []string{"after"})
	})
	if n := e.requests(); n != 0 {
		t.Errorf("RED: the API server was asked %d times for a document it may not have published yet", n)
	}
}

func TestOpenAPI_C_WhoMayKnowIt(t *testing.T) {
	e := openAPISetup(t)
	openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "a"})
	e.api("kagent.dev", "v1alpha2", "true", 100)
	e.watch(n1882CRDs, n1882APIs)
	e.docs(map[string]string{"openapi": openAPIDoc})
	if p, _ := openAPIVisit(e, n1882Nora); len(openAPIFields(p["openapi"])) != 1 || e.requests() != 0 {
		t.Errorf("RED: Nora got %v, with %d requests", p["openapi"], e.requests())
	}
	p, key := openAPIVisit(e, n1882Dora)
	if p["openapi"].Doc != nil || !strings.Contains(fmt.Sprint(p["openapi"].Error), "Forbidden") || e.requests() != 1 || key != "" {
		t.Errorf("RED: a visitor whom the API server refuses got %v, with %d requests and the key %q", p["openapi"], e.requests(), key)
	}
	e.mu.Lock()
	e.webhook = true
	e.mu.Unlock()
	if p, _ := openAPIVisit(e, n1882Dora); p["openapi"].Doc["from"] != "the API server" || e.requests() != 2 {
		t.Errorf("RED: another authorizer allows it, and the visitor got %v, with %d requests", p["openapi"], e.requests())
	}
}

func TestOpenAPI_D_AskWhenItIsNotKnown(t *testing.T) {
	installed := func(e *d1896Env) {
		openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "a"})
		e.api("kagent.dev", "v1alpha2", "true", 100)
	}
	for _, tc := range []struct {
		name, path string
		headers    []any
		do         func(e *d1896Env)
	}{
		{"the_document_of_one_moment", openAPIDoc + "?hash=ABC", nil, func(e *d1896Env) { installed(e); e.watch(n1882CRDs, n1882APIs) }},
		{"the_index", "/openapi/v3", nil, func(e *d1896Env) { installed(e); e.watch(n1882CRDs, n1882APIs) }},
		{"another_form", openAPIDoc, []any{"Accept: application/com.github.proto-openapi.spec.v3@v1.0+protobuf"}, func(e *d1896Env) { installed(e); e.watch(n1882CRDs, n1882APIs) }},
		{"a_built-in_group", "/openapi/v3/apis/apps/v1", nil, func(e *d1896Env) { e.api("apps", "v1", "onstart", 15); e.watch(n1882CRDs, n1882APIs) }},
		{"an_extension_API_server", openAPIDoc, nil, func(e *d1896Env) {
			installed(e)
			e.apiService(n1882Agents, "", true)
			e.watch(n1882CRDs, n1882APIs)
		}},
		{"nothing_is_watched_yet", openAPIDoc, nil, installed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := openAPISetup(t)
			tc.do(e)
			watched := e.isWatched(n1882APIs)
			e.docs(map[string]string{"openapi": tc.path}, tc.headers...)
			p, key := openAPIVisit(e, n1882Nora)
			if p["openapi"].Doc["from"] != "the API server" || e.requests() != 1 {
				t.Errorf("RED: %d requests, and the page got %v", e.requests(), p["openapi"])
			}
			if _, ok := e.held(n1882Nora); ok || key != "" {
				t.Errorf("RED: what the API server said was stored (%v) or has a key (%q)", ok, key)
			}
			if !watched {
				i1126WaitFor(t, 20*time.Second, "RED: snowplow to watch both types from now on, and a later visit to be stored", func() bool {
					_, key := openAPIVisit(e, n1882Nora)
					return key != ""
				})
			}
		})
	}
}

func TestOpenAPI_E_AVersionThatNobodyServes(t *testing.T) {
	e := openAPISetup(t)
	e.docs(map[string]string{"openapi": openAPIDoc})
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	p, key := openAPIVisit(e, n1882Nora)
	errs, _ := p["openapi"].Error.([]any)
	if len(errs) != 1 || p["openapi"].Doc != nil {
		t.Fatalf("RED: a version that does not exist reads as %v", p["openapi"])
	}
	if st, _ := errs[0].(map[string]any); st["code"] != float64(http.StatusNotFound) || st["status"] != "Failure" {
		t.Errorf("RED: the errorKey entry is %v", errs[0])
	}
	if key == "" || e.requests() != 0 {
		t.Fatalf("RED: the key is %q, after %d requests", key, e.requests())
	}
	frames := e.refresh(n1882Nora)
	openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "a"})
	for end := time.After(15 * time.Second); ; {
		select {
		case <-frames:
			if p, _ = openAPIVisit(e, n1882Nora); len(openAPIFields(p["openapi"])) == 1 {
				return
			}
		case <-end:
			t.Fatalf("RED: the open tab was not told that the version is there; it shows %v", p["openapi"])
		}
	}
}
