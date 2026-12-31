package api

// type_read_1334_test.go: which informer a stage's read starts, and when
// (internal/cache/type_read.go).
//
//	S1  a caller who may read the type: before the request goes out, as before
//	S2  a caller the apiserver refuses: none
//	S3  a caller snowplow's RBAC evaluation doesn't know, whom the apiserver
//	    answers: after the answer
//	S4  a list snowplow reads for every caller (userAccessFilter): also when the
//	    plan is empty and nothing was sent
//	S5  a caller's request on an internal credential that impersonates the caller
//	    asks for no other type of the group
//	S6  a path that names a group and no type yet: a caller's request notes the
//	    group only if a type of it is registered
//	S7  the type is removed while its read is under way: not registered again
//	S8  a caller snowplow's RBAC evaluation doesn't know gets a 404: registered if
//	    discovery lists the type, so that the 404 is the object's
//	S9  the same caller's named read on snowplow's credential isn't sent, so no 404
//	    comes back from there

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

// gadgets1334 is a discovery that serves the version, with gadgets or without.
type gadgets1334 bool

func (listed gadgets1334) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	l := &metav1.APIResourceList{GroupVersion: gv}
	if listed {
		l.APIResources = []metav1.APIResource{{Name: g375Gadgets.Resource, Kind: "Gadget", Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"}}}
	}
	return l, nil
}

func TestIssue1334_S8_ANotFound(t *testing.T) {
	const path = "/apis/gadgets.krateo.io/v1/namespaces/team-a/gadgets/x"
	for _, listed := range []bool{true, false} {
		t.Run(fmt.Sprintf("listed=%v", listed), func(t *testing.T) {
			w := newWorld1883(t)
			cache.Global().RemoveResourceType(g375Gadgets)
			cache.ResetResourceVerbsMemoForTest()
			t.Cleanup(cache.ResetResourceVerbsMemoForTest)
			cache.Global().SetDiscoveryClient(gadgets1334(listed))
			if listed { // what the watch of the CRDs, which the 404 starts, finds
				if _, err := w.dyn.Resource(crds375).Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
					"metadata": map[string]any{"name": g375Gadgets.Resource + "." + g375Gadgets.Group},
					"spec": map[string]any{"group": g375Gadgets.Group, "names": map[string]any{"plural": g375Gadgets.Resource, "kind": "Gadget"},
						"versions": []any{map[string]any{"name": g375Gadgets.Version, "served": true}}},
					"status": map[string]any{"conditions": []any{map[string]any{"type": "Established", "status": "True"}}},
				}}, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			var atRequest atomic.Bool
			w.api = func(rw http.ResponseWriter, _ *http.Request) {
				atRequest.Store(cache.Global().IsRegistered(g375Gadgets))
				if !listed { // as for a type nobody serves
					rw.Header().Set("Content-Type", "text/plain; charset=utf-8")
					rw.WriteHeader(http.StatusNotFound)
					_, _ = fmt.Fprintln(rw, "404 page not found")
					return
				}
				rw.WriteHeader(http.StatusNotFound)
				_, _ = fmt.Fprint(rw, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","reason":"NotFound","code":404,`+
					`"message":"gadgets.gadgets.krateo.io \"x\" not found","details":{"name":"x","group":"gadgets.krateo.io","kind":"gadgets"}}`)
			}
			w.resolve(u1883None, "L1_1334_s8", nil, list1883("src", path))
			if len(w.dialed()) == 0 || atRequest.Load() {
				t.Fatalf("PRE: %d requests, the type registered before: %v", len(w.dialed()), atRequest.Load())
			}
			if got := cache.Global().IsRegistered(g375Gadgets); got != listed {
				t.Errorf("RED: after the 404 the type is registered: %v, want %v", got, listed)
			}
		})
	}
}

func TestIssue1334_S9_ANamedReadForACallerWithoutTheRight(t *testing.T) {
	w := newWorld1883(t)
	cache.Global().RemoveResourceType(g375Gadgets)
	resetInternalClientCacheForTest()
	t.Cleanup(resetInternalClientCacheForTest)
	rc := &rest.Config{Host: w.url, Impersonate: rest.ImpersonationConfig{UserName: u1883None}}
	ctx := cache.WithInternalEndpoint(ctxWithUser(u1883None), &endpoints.Endpoint{ServerURL: w.url})
	ctx = cache.WithImpersonatedDial(cache.WithInternalRESTConfig(ctx, rc))
	denied := deniedCount711()
	Resolve(ctx, ResolveOptions{RC: rc, Items: []*templates.API{list1883("src", "/apis/gadgets.krateo.io/v1/namespaces/team-a/gadgets/x")},
		RESTActionNamespace: "krateo-system", RESTActionName: "ra1334"})
	if deniedCount711() == denied {
		t.Error("RED: the rules didn't refuse the read before it was sent")
	}
	if n := len(w.dialed()); n != 0 {
		t.Errorf("RED: %d requests, want 0", n)
	}
	if cache.Global().IsRegistered(g375Gadgets) {
		t.Error("RED: the type is registered")
	}
}

func TestIssue1334_S_WhichReadStartsTheInformer(t *testing.T) {
	answer := func(rw http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(rw, `{"apiVersion":"gadgets.krateo.io/v1","kind":"GadgetList","items":[]}`)
	}
	for _, c := range []struct {
		name             string
		user             string
		answers          bool
		atRequest, after bool
	}{
		{"S1-may-read", u375, true, true, true},
		{"S2-refused", u1883None, false, false, false},
		{"S3-only-the-apiserver-knows", u1883None, true, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld1883(t)
			cache.Global().RemoveResourceType(g375Gadgets)
			var asked, atRequest atomic.Bool
			w.api = func(rw http.ResponseWriter, r *http.Request) {
				if asked.CompareAndSwap(false, true) {
					atRequest.Store(cache.Global().IsRegistered(g375Gadgets))
				}
				if c.answers {
					answer(rw, r)
					return
				}
				forbid1883(rw, r)
			}
			// A Table: only the apiserver answers it, whoever asks.
			s := list1883("src", p1883Gadgets)
			s.Headers = []string{"Accept: application/json;as=Table;g=meta.k8s.io;v=v1"}
			w.resolve(c.user, "L1_1334_"+c.name, nil, s)
			if !asked.Load() {
				t.Fatal("PRE: the apiserver was not asked")
			}
			if got := atRequest.Load(); got != c.atRequest {
				t.Errorf("RED: when the request arrived the type was registered: %v, want %v", got, c.atRequest)
			}
			if got := cache.Global().IsRegistered(g375Gadgets); got != c.after {
				t.Errorf("RED: after the answer the type is registered: %v, want %v", got, c.after)
			}
		})
	}
}

func TestIssue1334_S4_AnEmptyPlanOfAListReadForEveryCaller(t *testing.T) {
	for _, filtered := range []bool{true, false} {
		t.Run(fmt.Sprintf("userAccessFilter=%v", filtered), func(t *testing.T) {
			w := newWorld1883(t)
			cache.Global().RemoveResourceType(g375Gadgets)
			s := iter1883("tgt", p1883Gadgets, ".vals", "")
			if filtered {
				t.Cleanup(SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
					return &endpoints.Endpoint{ServerURL: "http://test.invalid", Token: "sa"}, nil
				}))
				s.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "list", Group: g375Gadgets.Group, Resource: g375Gadgets.Resource, NamespaceFrom: ".metadata.namespace"}
			}
			w.resolve(u1883None, "L1_1334_s4", map[string]any{"vals": []any{}}, s)
			if n := w.dialed(); len(n) != 0 {
				t.Fatalf("PRE: the plan was not empty: %v", n)
			}
			if got := cache.Global().IsRegistered(g375Gadgets); got != filtered {
				t.Errorf("RED: the type is registered: %v, want %v", got, filtered)
			}
		})
	}
}

func TestIssue1334_S6_AGroupWithoutAType(t *testing.T) {
	newWorld1883(t)
	cache.ResetNavigationDiscoveredGroupsForTest()
	t.Cleanup(cache.ResetNavigationDiscoveredGroupsForTest)
	stage := func(group string) []httpcall.RequestOptions {
		return []httpcall.RequestOptions{{RequestInfo: httpcall.RequestInfo{Path: "/apis/" + group + "/${.v}/things", Verb: ptr.To(http.MethodGet)}}}
	}
	for i := 0; i < 100; i++ {
		lazyRegisterInnerCallPaths(ctxWithUser(u375), slog.Default(), stage(fmt.Sprintf("g%d.example", i)))
	}
	if got := cache.NavigationDiscoveredGroupsSnapshot(); len(got) != 0 {
		t.Errorf("RED: a caller's request noted %d groups by name alone", len(got))
	}
	lazyRegisterInnerCallPaths(ctxWithUser(u375), slog.Default(), stage(f1WidgetsGVR.Group))
	if !cache.IsNavigationDiscoveredGroup(f1WidgetsGVR.Group) {
		t.Errorf("RED: the group of a registered type is not noted")
	}
	lazyRegisterInnerCallPaths(cache.WithBackgroundResolve(ctxWithUser(u375)), slog.Default(), stage("own.example"))
	if !cache.IsNavigationDiscoveredGroup("own.example") {
		t.Errorf("RED: snowplow's own work no longer notes a group by name")
	}
}

func TestIssue1334_S7_TheTypeIsRemovedMeanwhile(t *testing.T) {
	w := newWorld1883(t)
	w.api = func(rw http.ResponseWriter, _ *http.Request) {
		cache.Global().RemoveResourceType(g375Gadgets)
		_, _ = fmt.Fprint(rw, `{"apiVersion":"gadgets.krateo.io/v1","kind":"GadgetList","items":[]}`)
	}
	if _, synced := cache.Global().EnsureResourceType(g375Gadgets); synced != nil {
		<-synced
	}
	s := list1883("src", p1883Gadgets)
	s.Headers = []string{"Accept: application/json;as=Table;g=meta.k8s.io;v=v1"}
	w.resolve(u375, "L1_1334_s7", nil, s)
	if len(w.dialed()) == 0 {
		t.Fatal("PRE: the apiserver was not asked")
	}
	if cache.Global().IsRegistered(g375Gadgets) {
		t.Error("RED: the answer to a read from before the removal registered the type again")
	}
}

func TestIssue1334_S5_ACallersRequestDiscoversNoGroup(t *testing.T) {
	newWorld1883(t)
	asked := 0
	prev := discoverGroupResourcesFn
	discoverGroupResourcesFn = func(context.Context, *rest.Config, string) (int, error) { asked++; return 0, nil }
	t.Cleanup(func() { discoverGroupResourcesFn = prev })
	opts := []httpcall.RequestOptions{{RequestInfo: httpcall.RequestInfo{Path: p1883Gadgets, Verb: ptr.To(http.MethodGet)}}}
	own := cache.WithInternalRESTConfig(ctxWithUser(u375), &rest.Config{Host: "https://apiserver.example"})
	for _, c := range []struct {
		name string
		ctx  context.Context
		want int
	}{
		{"the caller, impersonated", cache.WithImpersonatedDial(own), 0},
		{"snowplow's own work", own, 1},
		{"a background refresh as the caller", cache.WithBackgroundResolve(cache.WithImpersonatedDial(own)), 1},
	} {
		cache.Global().RemoveResourceType(g375Gadgets)
		asked = 0
		lazyRegisterInnerCallPaths(c.ctx, slog.Default(), opts)
		if asked != c.want {
			t.Errorf("RED: %s: %d group discoveries, want %d", c.name, asked, c.want)
		}
		if !cache.Global().IsRegistered(g375Gadgets) {
			t.Errorf("RED: %s: the type itself is not registered", c.name)
		}
	}
}
