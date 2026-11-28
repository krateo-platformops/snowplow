// narrow_603_nested_test.go — #603 step 2, nested resolves: a REAL two-level
// resolve (an outer RESTAction whose resolve:true stage runs ResolveNestedCall,
// which resolves an inner RESTAction under the same L1 key) commits the inner
// resolve's list edge once, at the outermost finish, so an untracked read before
// OR after the nested resolve widens it.
package dispatchers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

// n603Put is the key's terminal accepted Put: a real gen-guarded store write,
// the one point that decides every list edge of the key (cache.NarrowScope).
func n603Put(t *testing.T, ctx context.Context, key string) {
	t.Helper()
	c := cache.ResolvedCache()
	if !c.PutResolvedIfGen(ctx, fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{}`)}, c.CaptureGen(key)) {
		t.Fatalf("setup: the Put of %s was not accepted", key)
	}
}

const n603Path = "/apis/templates.krateo.io/v1/namespaces/%s/restactions"

func n603Inner(ns, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "templates.krateo.io/v1",
		"kind":       "RESTAction",
		"metadata":   map[string]any{"namespace": ns, "name": name},
		"spec": map[string]any{
			"api": []any{map[string]any{
				"name":   "iw",
				"path":   fmt.Sprintf(n603Path, ns),
				"verb":   "GET",
				"filter": `[.iw.items[] | {name: .metadata.name}]`,
			}},
		},
	}}
}

func n603Run(t *testing.T, key string, order string) string {
	t.Helper()
	const ns, name, user = "krateo-system", "inner-restaction", "n603-user"
	newNestedCallWatcherWithInner(t, ns, name, n603Inner(ns, name), nestedCallRoleBinding(ns, user))
	restactionsapi.RegisterNestedCallResolver(ResolveNestedCall)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"rows":[1]}`)
	}))
	t.Cleanup(srv.Close)

	nest := &templates.API{
		Name:    "nest",
		Path:    fmt.Sprintf(n603Path, ns) + "/" + name,
		Verb:    ptr.To(http.MethodGet),
		Resolve: ptr.To(true),
		Filter:  ptr.To(".nest"),
	}
	ext := func(id string) *templates.API {
		return &templates.API{Name: id, Path: "/ext", Verb: ptr.To(http.MethodGet), Filter: ptr.To("." + id)}
	}
	var items []*templates.API
	switch order {
	case "control":
		items = []*templates.API{nest}
	case "after": // the untracked read comes after the nested resolve
		e := ext("zext")
		e.DependsOn = &templates.Dependency{Name: "nest"}
		items = []*templates.API{nest, e}
	case "before": // ... before it
		nest.DependsOn = &templates.Dependency{Name: "aext"}
		items = []*templates.API{ext("aext"), nest}
	}
	ctx := xcontext.BuildContext(cache.WithL1KeyContext(context.Background(), key),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: user}))
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: srv.URL})
	ctx = cache.WithInternalRESTConfig(ctx, &rest.Config{Host: srv.URL}) // the nested resolve needs one (no in-cluster config in a test)
	dict := restactionsapi.Resolve(ctx, restactionsapi.ResolveOptions{
		RC: &rest.Config{}, Items: items,
		RESTActionNamespace: ns, RESTActionName: "outer",
	})
	if _, ok := dict["nest"]; !ok {
		t.Fatalf("setup: the nested stage produced nothing: %v", dict)
	}
	dk := cache.DepKey{GVR: nestedCallInnerGVR, Namespace: ns, Name: "*"}
	if got := cache.ListInterestStateForTest(key, dk); strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("an edge was narrowed BEFORE the key's Put: %q", got)
	}
	n603Put(t, ctx, key)
	return cache.ListInterestStateForTest(key, dk)
}

func TestNarrow603_Nested_UntrackedReadOnEitherSideOfTheNestedResolveWidensItsEdge(t *testing.T) {
	if got := n603Run(t, "n603-nested-control", "control"); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("control: a clean two-level resolve must narrow the inner list edge, got %q", got)
	}
	for _, order := range []string{"after", "before"} {
		if got := n603Run(t, "n603-nested-"+order, order); got != "all" {
			t.Fatalf("RED (%s): an untracked read %s the nested resolve must widen the inner list edge, got %q", order, order, got)
		}
	}
}
