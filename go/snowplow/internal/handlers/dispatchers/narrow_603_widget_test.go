// narrow_603_widget_test.go — #603 step 2, one scope per L1 key: a widget cell
// resolves several RESTActions under ONE key through apiref.Resolve (the call
// the widget dispatcher makes). A clean informer-served RESTAction narrows its
// list edge; an RESTAction of the same key that reads an untracked input (an
// external endpoint) makes the cell not a function of its tracked inputs, so
// the first one's edge must widen, whichever finishes first.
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
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

func n603ExtRA(ns, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "templates.krateo.io/v1",
		"kind":       "RESTAction",
		"metadata":   map[string]any{"namespace": ns, "name": name},
		"spec": map[string]any{
			"api": []any{map[string]any{"name": "ext", "path": "/ext", "verb": "GET", "filter": ".ext"}},
		},
	}}
}

// n603Widget resolves the named RESTActions in order under one widget key
// and returns the clean RESTAction's list edge state.
func n603Widget(t *testing.T, key string, order ...string) string {
	t.Helper()
	const ns, user = "krateo-system", "n603-user"
	newNestedCallWatcherWithInners(t,
		[]*unstructured.Unstructured{n603Inner(ns, "ra-clean"), n603Inner(ns, "ra-clean-2"), n603ExtRA(ns, "ra-ext")},
		nestedCallRoleBinding(ns, user))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"rows":[1]}`)
	}))
	t.Cleanup(srv.Close)

	ctx := xcontext.BuildContext(cache.WithL1KeyContext(context.Background(), key),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: user}))
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: srv.URL})
	ctx = cache.WithInternalRESTConfig(ctx, &rest.Config{Host: srv.URL})
	for _, name := range order {
		_, err := apiref.Resolve(ctx, apiref.ResolveOptions{
			RC: &rest.Config{Host: srv.URL},
			ApiRef: templates.ObjectReference{
				Reference:  templates.Reference{Name: name, Namespace: ns},
				Resource:   nestedCallInnerGVR.Resource,
				APIVersion: nestedCallInnerGVR.Group + "/" + nestedCallInnerGVR.Version,
			},
		})
		if err != nil {
			t.Fatalf("setup: apiref.Resolve(%s): %v", name, err)
		}
	}
	dk := cache.DepKey{GVR: nestedCallInnerGVR, Namespace: ns, Name: "*"}
	if got := cache.ListInterestStateForTest(key, dk); strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("an edge was narrowed BEFORE the key's Put: %q", got)
	}
	n603Put(t, ctx, key)
	return cache.ListInterestStateForTest(key, dk)
}

func TestNarrow603_Widget_AnUntrackedRESTActionOfTheKeyWidensTheCleanOnesEdge(t *testing.T) {
	if got := n603Widget(t, "n603-widget-control", "ra-clean", "ra-clean-2"); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("control: two clean RESTActions under one key must narrow, got %q", got)
	}
	if got := n603Widget(t, "n603-widget-ext-second", "ra-clean", "ra-ext"); got != "all" {
		t.Fatalf("RED: an external RESTAction resolved AFTER the clean one must widen its edge, got %q", got)
	}
	if got := n603Widget(t, "n603-widget-ext-first", "ra-ext", "ra-clean"); got != "all" {
		t.Fatalf("RED: an external RESTAction resolved BEFORE the clean one must widen its edge, got %q", got)
	}
}
