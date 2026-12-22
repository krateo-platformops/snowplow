package dispatchers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

// #1889: a widget whose RESTAction cannot be converted answers an error, on the
// customer's /call and on a background refresh, and nothing of it is stored. The
// real handlers, widgets.Resolve and store.
func TestIssue1889_AWidgetOverAnInvalidRESTActionIsAnErrorAndIsNotStored(t *testing.T) {
	ra := func(name string, spec map[string]any) *unstructured.Unstructured {
		u := h643RA(name, "")
		u.Object["spec"] = spec
		return u
	}
	widget := func(name, raName string) *unstructured.Unstructured {
		w := h643Widget(name, raName)
		w.Object["spec"].(map[string]any)["widgetDataTemplate"] = []any{
			map[string]any{"forPath": "title", "expression": "${ .title }"},
		}
		return w
	}
	env := h643Setup(t, h643Opts{cohorts: 1, walk: true, objs: []*unstructured.Unstructured{
		ra("valid-1889", map[string]any{"filter": `{"title": "from-the-restaction"}`}),
		// The filter converts, the stages do not.
		ra("invalid-1889", map[string]any{"filter": `{"title": "from-the-restaction"}`, "api": "not a list"}),
		widget("valid-w-1889", "valid-1889"),
		widget("invalid-w-1889", "invalid-1889"),
	}})
	widgetsResolveFn = widgets.Resolve // h643Setup's cleanup restores the seam

	ep := endpoints.Endpoint{ServerURL: env.ep.srv.URL, Token: "tok"}
	rc := &rest.Config{Host: ep.ServerURL}
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: "h643-user", Groups: []string{"h643-g0"}}),
		xcontext.WithUserConfig(ep))
	call := func(name string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/call?apiVersion="+h643WidgetGVR.Group+"/"+h643WidgetGVR.Version+
			"&resource="+h643WidgetGVR.Resource+"&namespace="+h643NS+"&name="+name, nil).WithContext(ctx)
		(&widgetsHandler{authnNS: h643AuthnNS, saRC: rc}).ServeHTTP(rec, req)
		return rec
	}
	refresh := func(name string) ([]byte, error) {
		rctx := cache.WithInternalRESTConfig(cache.WithInternalEndpoint(ctx, &ep), rc)
		return resolveOnceProd(rctx, cache.ResolvedKeyInputs{CacheEntryClass: "widgets",
			Group: h643WidgetGVR.Group, Version: h643WidgetGVR.Version, Resource: h643WidgetGVR.Resource,
			Namespace: h643NS, Name: name, PerPage: -1, Page: -1})
	}

	if rec := call("invalid-w-1889"); rec.Code != http.StatusInternalServerError {
		t.Errorf("/call answered %d, want 500: %s", rec.Code, rec.Body)
	}
	if n := cache.ResolvedCache().Stats().Entries; n != 0 {
		t.Errorf("/call stored %d entries", n)
	}
	if body, err := refresh("invalid-w-1889"); err == nil {
		t.Errorf("a refresh answered %s", body)
	}

	// Controls: the same widget over a valid RESTAction is answered, stored and
	// refreshed, so nothing else in this setup makes the arms above pass.
	const title = `"title":"from-the-restaction"`
	if rec := call("valid-w-1889"); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), title) {
		t.Fatalf("control: /call answered %d: %s", rec.Code, rec.Body)
	}
	if n := cache.ResolvedCache().Stats().Entries; n == 0 {
		t.Fatal("control: the valid widget was not stored")
	}
	if body, err := refresh("valid-w-1889"); err != nil || !strings.Contains(string(body), title) {
		t.Fatalf("control: a refresh answered %s, %v", body, err)
	}
}
