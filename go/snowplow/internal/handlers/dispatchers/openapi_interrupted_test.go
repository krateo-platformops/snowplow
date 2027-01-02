package dispatchers

// openapi_interrupted_test.go: more arms of openapi_answer_test.go.
//
//	F   a watch breaks and comes back: the stored page stays, says that it may be old, and
//	    is renewed; for the OpenAPI document and for /apis/<group>
//	G   the same path at another server, named by an endpointRef, is that server's
//	H   the right to the path is taken away from somebody whose page is stored

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestOpenAPI_F_AWatchBreaksAndComesBack(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		broken     schema.GroupVersionResource
	}{
		{"the_document_and_the_CRDs", openAPIDoc, n1882CRDs},
		{"the_document_and_the_APIServices", openAPIDoc, n1882APIs},
		{"the_group_and_the_APIServices", d1896Group, n1882APIs},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := openAPISetup(t)
			cache.ResetImpersonationCapabilityForTest() // as it is installed: a refresh reads as its person
			t.Cleanup(cache.ResetImpersonationCapabilityForTest)
			t.Cleanup(cache.SetImpersonationAvailableForTest(true))
			cache.SetImpersonationReviewer(func(context.Context, string, string, string) (bool, error) { return true, nil })
			object := func(value string) {
				e.apply(n1882Agents, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "kagent.dev/v1alpha2", "kind": "Agent",
					"metadata": map[string]any{"namespace": "team", "name": "one"}, "spec": map[string]any{"before": value}}})
			}
			openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "before"})
			e.api("kagent.dev", "v1alpha2", "true", 100)
			e.set(e.served, n1882Agents, true)
			e.set(e.listed, n1882Agents, true)
			object("first")
			e.docs(map[string]string{"one": "/apis/kagent.dev/v1alpha2/namespaces/team/agents/one", "doc": tc.path}, "Accept: application/json")
			e.watch(n1882CRDs, n1882APIs, h1RAGVR, n1882Agents)
			if _, key := openAPIVisit(e, n1882Nora); key == "" || key != e.key(n1882Nora) {
				t.Fatalf("SETUP: the page is not stored: key %q", key)
			}
			key, frames := e.key(n1882Nora), e.refresh(n1882Nora)
			held := func(when string) map[string]d1896Part {
				t.Helper()
				p, ok := e.held(n1882Nora)
				if !ok {
					t.Fatalf("RED: %s threw the stored page away (%d requests)", when, e.requests())
				}
				return p
			}

			e.set(e.refused, tc.broken, true)
			e.endWatch(tc.broken)
			i1126WaitFor(t, 20*time.Second, "SETUP: the broken watch to be noticed", func() bool { return !e.rw.IsServable(tc.broken) })
			object("second")
			i1126WaitFor(t, 20*time.Second, "SETUP: the renewal by the refresher to end", func() bool {
				_, ok := e.held(n1882Nora)
				_, _, stale := cache.KnownStale(key)
				return !ok || stale
			})
			held("the refresher's renewal")

			// A visit gets the stored page, with its key, and starts a renewal as its person.
			p, got := openAPIVisit(e, n1882Nora)
			if got != key || !strings.Contains(fmt.Sprint(p["one"].Doc["spec"]), "first") || p["doc"].Doc == nil {
				t.Errorf("RED: while the watch is broken a visit gets the key %q, the object %v and a document: %v", got, p["one"].Doc["spec"], p["doc"].Doc != nil)
			}
			i1126WaitFor(t, 20*time.Second, "SETUP: the renewal by the person to end", func() bool {
				_, ok := e.held(n1882Nora)
				return !ok || demandRevalidationsRunning.Load() == 0 && cache.StaleRetryHolds(key, cache.StaleRetryDemand)
			})
			held("the person's renewal")

			// Both have failed: the page says that it may be old.
			i1126WaitFor(t, 30*time.Second, "RED: the page to say that it may be old", func() bool {
				held("a later renewal")
				return strings.HasSuffix(openAPIDigest(e, n1882Nora), readAsOldSuffix)
			})
			if n := e.requests(); n != 0 {
				t.Errorf("RED: %d renewals asked the API server for what they can't store", n)
			}

			// The CRD changes as well, and the watch comes back.
			openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "after"})
			e.set(e.refused, tc.broken, false)
			for len(frames) > 0 { // those that asked the tab to read, and that it may be old
				<-frames
			}
			told := false
			i1126WaitFor(t, 120*time.Second, "RED: the page to be renewed after the watch came back", func() bool {
				e.rw.MarkWatchRecovered(tc.broken) // as the confirmation pass does every 30 s once the type is listed again
				select {
				case <-frames:
					told = true
				default:
				}
				p := held("the recovery")
				return told && strings.Contains(fmt.Sprint(p["one"].Doc["spec"]), "second") &&
					(tc.path != openAPIDoc || reflect.DeepEqual(openAPIFields(p["doc"]), []string{"after"}))
			})
			if _, got := openAPIVisit(e, n1882Nora); got != key || strings.HasSuffix(openAPIDigest(e, n1882Nora), readAsOldSuffix) {
				t.Errorf("RED: after the recovery the page has the key %q, and its digest is %q", got, openAPIDigest(e, n1882Nora))
			}
		})
	}
}

// openAPIDigest is the digest of the page that one request of id gets.
func openAPIDigest(e *d1896Env, id ident681) string {
	e.t.Helper()
	return openAPIRequest(e, id).Header().Get(RefreshDigestHeader)
}

func TestOpenAPI_G_TheSamePathAtAnotherServer(t *testing.T) {
	e := openAPISetup(t)
	var asked atomic.Int64
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"openapi":"3.0.0","from":"another server","path":%q}`, r.URL.Path)
	}))
	t.Cleanup(remote.Close)
	e.secret("remote-openapi", remote.URL)
	openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "a"})
	e.api("kagent.dev", "v1alpha2", "true", 100)
	e.docs(map[string]string{"doc": openAPIDoc})
	stage := e.ra.Object["spec"].(map[string]any)["api"].([]any)[0].(map[string]any)
	stage["endpointRef"] = map[string]any{"name": "remote-openapi", "namespace": n1882AuthnNS}
	e.apply(h1RAGVR, e.ra)
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	for visit := int64(1); visit <= 2; visit++ {
		p, key := openAPIVisit(e, n1882Nora)
		if p["doc"].Doc["from"] != "another server" || p["doc"].Doc["path"] != openAPIDoc || asked.Load() != visit || e.requests() != 0 {
			t.Errorf("RED: visit %d: the document is from %v; the other server was asked %d times, this cluster's %d (path %v, error %v)",
				visit, p["doc"].Doc["from"], asked.Load(), e.requests(), p["doc"].Doc["path"], p["doc"].Error)
		}
		if _, ok := e.held(n1882Nora); ok || key != "" {
			t.Errorf("RED: another server's document was stored (%v) or has a key (%q)", ok, key)
		}
	}
}

func TestOpenAPI_H_TheRightIsTakenAway(t *testing.T) {
	e := openAPISetup(t)
	openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": "a"})
	e.api("kagent.dev", "v1alpha2", "true", 100)
	e.docs(map[string]string{"doc": openAPIDoc})
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	if p, key := openAPIVisit(e, n1882Nora); key == "" || len(openAPIFields(p["doc"])) != 1 {
		t.Fatalf("SETUP: the page is not stored: key %q, the fields %v, error %v", key, openAPIFields(p["doc"]), p["doc"].Error)
	}
	before := e.key(n1882Nora)
	// Nora keeps the RESTAction, and /apis.
	(&c681Env{dyn: e.dyn}).update(t, c681CRGVR, c681CR("r1882-named",
		rbacv1.PolicyRule{APIGroups: []string{h1RAGVR.Group}, Resources: []string{h1RAGVR.Resource}, Verbs: []string{"get", "list"}},
		rbacv1.PolicyRule{NonResourceURLs: []string{"/apis", "/apis/*"}, Verbs: []string{"get"}}))
	i1126WaitFor(t, 20*time.Second, "SETUP: the right to be gone", func() bool { return !d1896May(n1882Nora, openAPIDoc) })
	i1126WaitFor(t, 20*time.Second, "RED: the person without the right to have another key", func() bool { return e.key(n1882Nora) != before })
	p, key := openAPIVisit(e, n1882Nora)
	if p["doc"].Doc != nil || !strings.Contains(fmt.Sprint(p["doc"].Error), "Forbidden") || e.requests() != 1 || key != "" {
		t.Errorf("RED: the right is gone, and the person got a document: %v, the error %v, with %d requests and the key %q", p["doc"].Doc != nil, p["doc"].Error, e.requests(), key)
	}
}
