// nested_call_widget_kind_1795_test.go — #1795: the in-process nested resolve
// (ResolveNestedCall) must resolve a REAL widget kind the way that kind's own
// /call does.
//
// Real widget kinds are served by group widgets.templates.krateo.io under their
// own plurals (panels, buttons, tables, ...); no widget kind has the resource
// "widgets". The /call dispatcher routes every kind of that group to the widget
// handler. These arms seed a real Panel (widgets.templates.krateo.io/v1beta1
// panels) in a cache=on watcher and drive the REAL objects.Get + RBAC gate +
// widgets.Resolve; only the widget's apiRef data source and the CRD status
// validation are stood in (widgets.SetResolveApiRefForTest /
// SetValidateObjectStatusForTest), so whether the widget resolver runs at all
// is observable (apiRef calls) and its output is distinguishable from the raw
// CR (status.widgetData carries the apiRef value).
//
//   - the nested resolve of a panel returns the RESOLVED widget envelope;
//   - an inline panel child's `rendered` equals that panel's own /call body;
//   - control: a non-widget object (a ConfigMap) still comes back raw, and the
//     widget resolver never runs for it;
//   - a nested widget that declares spec.identityContext renders the requester's
//     own name, so no cell that two users of one binding set share stores it: not
//     the outer RESTAction's, not that of a widget built on it, not its full list
//     (controls: without the declaration they share each of them);
//   - an inline child sees only the parent's extras it declares itself (#1793);
//   - the nested widget resolve gets the REST config its own /call gets.
package dispatchers

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	idynamic "github.com/krateo-platformops/snowplow/internal/dynamic"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

var (
	w1795PanelGVR     = schema.GroupVersionResource{Group: "widgets.templates.krateo.io", Version: "v1beta1", Resource: "panels"}
	w1795ConfigMapGVR = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
)

const (
	w1795NS        = "krateo-system"
	w1795Panel     = "detail-panel"
	w1795ConfigMap = "plain-config"
	w1795User      = "viewer-1795"
	// w1795ResolvedTitle is what the stood-in apiRef returns; only a RESOLVED
	// panel carries it (in status.widgetData.title). The raw CR never does.
	w1795ResolvedTitle = "from-apiref-1795"
)

func w1795PanelCR() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": w1795PanelGVR.Group + "/" + w1795PanelGVR.Version,
		"kind":       "Panel",
		"metadata":   map[string]any{"name": w1795Panel, "namespace": w1795NS},
		"spec": map[string]any{
			"apiRef":             map[string]any{"name": "panel-source", "namespace": w1795NS},
			"widgetData":         map[string]any{"title": "static"},
			"widgetDataTemplate": []any{map[string]any{"forPath": "title", "expression": "${ .sourceTitle }"}},
		},
	}}
}

func w1795ConfigMapCR() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata":   map[string]any{"name": w1795ConfigMap, "namespace": w1795NS},
		"data":       map[string]any{"k": "v"},
	}}
}

// w1795Setup seeds a cache=on watcher with the Panel, the ConfigMap and a
// ClusterRole(+Binding) granting w1795User get/list on both, and stands in the
// widget apiRef + status validation. It returns the apiRef call counter: a
// non-zero count is proof the widget resolver ran. edit changes the Panel's spec.
func w1795Setup(t *testing.T, edit ...func(spec map[string]any)) *atomic.Int64 {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(func() {
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
	})

	var apiRefCalls atomic.Int64
	t.Cleanup(widgets.SetResolveApiRefForTest(func(context.Context, widgets.ResolveOptions) (map[string]any, error) {
		apiRefCalls.Add(1)
		return map[string]any{"sourceTitle": w1795ResolvedTitle}, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))

	panel := w1795PanelCR()
	for _, f := range edit {
		f(panel.Object["spec"].(map[string]any))
	}
	rule := []rbacv1.PolicyRule{
		{APIGroups: []string{w1795PanelGVR.Group}, Resources: []string{w1795PanelGVR.Resource}, Verbs: []string{"get", "list"}},
		{APIGroups: []string{""}, Resources: []string{w1795ConfigMapGVR.Resource}, Verbs: []string{"get", "list"}},
	}
	seed := []k8sruntime.Object{
		&rbacv1.ClusterRole{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
			ObjectMeta: metav1.ObjectMeta{Name: "w1795-reader"}, Rules: rule,
		},
		&rbacv1.ClusterRoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "w1795-bind", UID: types.UID("uid-w1795")},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: w1795User}},
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "w1795-reader"},
		},
		panel,
		w1795ConfigMapCR(),
	}
	scheme := k8sruntime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	listKinds := map[schema.GroupVersionResource]string{
		w1795PanelGVR:     "PanelList",
		w1795ConfigMapGVR: "ConfigMapList",
		// The widget handler watches the apiRef RESTAction's type.
		{Group: "templates.krateo.io", Version: "v1", Resource: "restactions"}:               "RESTActionList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:               "RoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, seed...)
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	t.Cleanup(func() { rw.Stop() })
	for _, gvr := range []schema.GroupVersionResource{w1795PanelGVR, w1795ConfigMapGVR} {
		_, syncCh := rw.EnsureResourceType(gvr)
		select {
		case <-syncCh:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s informer did not sync", gvr)
		}
	}
	syncCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(syncCtx, 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync: %v", err)
	}
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	if err := rw.WaitInitialRBACPublishForTest(5 * time.Second); err != nil {
		t.Fatalf("RBAC publish: %v", err)
	}
	cache.RebuildRBACSnapshotForTest(rw)
	return &apiRefCalls
}

// w1795Ctx is a per-user request context as the widget handler sees it: the
// identity plus the user's apiserver endpoint (a widget resolve reads it), and
// the parent's L1 key when there is one.
func w1795Ctx(t *testing.T, parentKey string) context.Context {
	t.Helper()
	ctx := inlineTestCtx(t, w1795User, parentKey)
	return xcontext.BuildContext(ctx,
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "http://test.invalid"}))
}

func w1795Ref(gvr schema.GroupVersionResource, name string) templates.ObjectReference {
	return templates.ObjectReference{
		Reference:  templates.Reference{Name: name, Namespace: w1795NS},
		Resource:   gvr.Resource,
		APIVersion: schema.GroupVersion{Group: gvr.Group, Version: gvr.Version}.String(),
	}
}

func w1795CallPath(gvr schema.GroupVersionResource, name string) string {
	return "/call?resource=" + gvr.Resource +
		"&apiVersion=" + schema.GroupVersion{Group: gvr.Group, Version: gvr.Version}.String() +
		"&namespace=" + w1795NS + "&name=" + name
}

func w1795Decode(t *testing.T, b []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("decode %q: %v", b, err)
	}
	return m
}

// The nested resolve of a real widget kind (panels) must take the widget arm:
// the widget resolver runs and the envelope carries the resolved widgetData.
func TestIssue1795_NestedResolve_RealWidgetKindIsResolved(t *testing.T) {
	calls := w1795Setup(t)
	ctx := w1795Ctx(t, "")

	b, err := ResolveNestedCall(ctx, w1795Ref(w1795PanelGVR, w1795Panel), -1, -1, nil)
	if err != nil {
		t.Fatalf("ResolveNestedCall(panels): %v", err)
	}
	got := w1795Decode(t, b)
	title, _, _ := unstructured.NestedString(got, "status", "widgetData", "title")
	if calls.Load() == 0 || title != w1795ResolvedTitle {
		t.Fatalf("#1795 RED: the nested resolve of a %s did not run the widget resolver (apiRef calls=%d, status.widgetData.title=%q, want %q) — it returned the raw CR: %s",
			w1795PanelGVR, calls.Load(), title, w1795ResolvedTitle, b)
	}
}

// An inline panel child is embedded as the body its OWN /call serves: the
// REAL widget handler, through the REAL fetch + gate + resolve.
func TestIssue1795_InlineWidgetChild_RenderedEqualsItsOwnCallBody(t *testing.T) {
	w1795Setup(t)

	// The child's own /call, served by the widget handler.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", w1795CallPath(w1795PanelGVR, w1795Panel), nil).
		WithContext(xcontext.BuildContext(context.Background(),
			xcontext.WithUserInfo(jwtutil.UserInfo{Username: w1795User}),
			xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "http://test.invalid"})))
	Widgets().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("setup: the panel's own /call = %d, body %s", rec.Code, rec.Body.String())
	}
	own := w1795Decode(t, rec.Body.Bytes())
	if title, _, _ := unstructured.NestedString(own, "status", "widgetData", "title"); title != w1795ResolvedTitle {
		t.Fatalf("setup: the panel's own /call is not resolved (title %q): %s", title, rec.Body.String())
	}

	parent := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": w1795PanelGVR.Group + "/" + w1795PanelGVR.Version,
		"kind":       "Panel",
		"metadata":   map[string]any{"namespace": w1795NS, "name": "parent-panel"},
		"status": map[string]any{"resourcesRefs": map[string]any{"items": []any{map[string]any{
			"id": "child", "path": w1795CallPath(w1795PanelGVR, w1795Panel),
			"verb": "GET", "allowed": true, "inline": true,
		}}}},
	}}
	if n := embedInlineChildren(w1795Ctx(t, "parent-L1-key"), slog.Default(), parent, -1, -1, nil); n != 1 {
		t.Fatalf("embedded %d children, want 1", n)
	}
	rendered, _ := firstItem(t, parent)["rendered"].(map[string]any)
	if !reflect.DeepEqual(rendered, own) {
		rb, _ := json.Marshal(rendered)
		t.Fatalf("#1795 RED: the inline %s child's rendered body differs from its own /call body\nrendered: %s\nown /call: %s",
			w1795PanelGVR, rb, rec.Body.String())
	}
}

// Control: a non-widget object is still returned raw by the nested resolve,
// and the widget resolver never runs for it.
func TestIssue1795_NestedResolve_NonWidgetObjectStaysRaw(t *testing.T) {
	calls := w1795Setup(t)
	ctx := w1795Ctx(t, "")

	b, err := ResolveNestedCall(ctx, w1795Ref(w1795ConfigMapGVR, w1795ConfigMap), -1, -1, nil)
	if err != nil {
		t.Fatalf("ResolveNestedCall(configmaps): %v", err)
	}
	got := w1795Decode(t, b)
	if calls.Load() != 0 {
		t.Fatalf("the widget resolver ran %d times for a ConfigMap", calls.Load())
	}
	if v, _, _ := unstructured.NestedString(got, "data", "k"); v != "v" || got["kind"] != "ConfigMap" {
		t.Fatalf("a ConfigMap must come back as the raw object; got %s", b)
	}
	if _, has := got["status"]; has {
		t.Fatalf("a ConfigMap came back with a status it does not have: %s", b)
	}
}

// w1795IdentityFixture is a cluster two requesters share: the group a1Group may
// read RESTActions and Panels, and carol and dave hold nothing else, so they
// derive ONE key for every object.
//
//	whoami       a Panel whose title is the requester's username when it declares
//	             identityContext, "nobody" when it does not;
//	outer        a RESTAction whose resolve:true stage reaches whoami; its rows
//	             carry whoami's title, windowed by .slice when a page is asked;
//	page-widget  a Panel whose apiRef is outer; its title is its first row's.
//
// Everything is real except the CRD-status validation. It returns the count of
// whoami's resolves.
func w1795IdentityFixture(t *testing.T, declared bool) *atomic.Int64 {
	t.Helper()
	panel := func(name string, spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version, "kind": "Panel",
			"metadata": map[string]any{"name": name, "namespace": h1NS}, "spec": spec,
		}}
	}
	title := func(expr string) map[string]any {
		return map[string]any{"widgetData": map[string]any{"title": "static"},
			"widgetDataTemplate": []any{map[string]any{"forPath": "title", "expression": expr}}}
	}
	whoami, page := title(`${ .username // "nobody" }`), title(`${ .rows[0].who }`)
	if declared {
		whoami["identityContext"] = []any{"username"}
	}
	page["apiRef"] = map[string]any{"name": "outer", "namespace": h1NS}
	a1ExtraSeed = []k8sruntime.Object{
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "templates.krateo.io/v1", "kind": "RESTAction",
			"metadata": map[string]any{"name": "outer", "namespace": h1NS},
			"spec": map[string]any{
				"api": []any{map[string]any{"name": "who", "verb": "GET", "resolve": true,
					"path": "/apis/" + h1WidgetGVR.Group + "/" + h1WidgetGVR.Version + "/namespaces/" + h1NS + "/" + h1WidgetGVR.Resource + "/whoami"}},
				"filter": `.who.status.widgetData.title as $w | [range(0; 4) | {n: ., who: $w}] as $all
| {rows: (if .slice then $all[.slice.offset:(.slice.offset + .slice.perPage)] else $all end)}`,
			},
		}},
		panel("whoami", whoami), panel("page-widget", page),
	}
	t.Cleanup(func() { a1ExtraSeed = nil })
	a1BuildTwoTenantWatcher(t)
	for _, gvr := range []schema.GroupVersionResource{h1RAGVR, h1WidgetGVR} {
		if _, ch := cache.Global().EnsureResourceType(gvr); ch != nil {
			select {
			case <-ch:
			case <-time.After(5 * time.Second):
				t.Fatalf("%s informer did not sync", gvr)
			}
		}
	}
	restactionsapi.RegisterNestedCallResolver(ResolveNestedCall)
	var builds atomic.Int64
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(_ context.Context, _ *rest.Config, obj map[string]any) error {
		if widgets.GetName(obj) == "whoami" {
			builds.Add(1)
		}
		return nil
	}))
	return &builds
}

// w1795Cells is the number of stored cells of one class.
func w1795Cells(class string) int {
	n := 0
	for _, k := range cache.ResolvedCache().KeysForTest() {
		if e, ok := cache.ResolvedCache().GetNoTouch(k); ok && e != nil && e.Inputs != nil && e.Inputs.CacheEntryClass == class {
			n++
		}
	}
	return n
}

// w1795MemberCtx is a request of a member of a1Group (user "" = a group-only
// identity, as the seed's group representative is).
func w1795MemberCtx(user string) context.Context {
	ep := endpoints.Endpoint{ServerURL: "http://test.invalid"}
	return cache.WithInternalEndpoint(xcontext.BuildContext(a1UserCtx(user), xcontext.WithUserConfig(ep)), &ep)
}

// SECURITY. Two users of one binding set make the same call, and its answer holds
// what whoami renders. They derive one key, so a stored answer would show the
// first user's name to the second. The assertion is on the bytes the second user
// gets, for every cell the answer passes through:
//
//   - the RESTAction itself;
//   - a widget built on it;
//   - the same widget paginated, the second user on another page: that page would be
//     a slice of the stored full list, whatever the widget's own cell does.
//
// The control of each is the same call where whoami declares no identity: there
// the cells ARE stored and the second user costs no resolve of whoami, which
// proves that the two users share them.
//
// Mutation: drop the mark in resolveNested's widget arm: dave is served "carol".
func TestIssue1795_NestedWidgetRenderingTheRequester_IsNotServedToAnother(t *testing.T) {
	ra, widget := w1795CallPath(h1RAGVR, "outer"), w1795CallPath(h1WidgetGVR, "page-widget")
	raTitle, widgetTitle := []string{"status", "rows"}, []string{"status", "widgetData", "title"}
	for _, shape := range []struct {
		name          string
		first, second string
		at            []string
		cells         []string // the classes the control stores
	}{
		{"a RESTAction", ra, ra, raTitle, []string{"restactions"}},
		{"a widget built on it", widget, widget, widgetTitle, []string{"widgets"}},
		{"the widget's full list", widget + "&page=1&perPage=2", widget + "&page=2&perPage=2", widgetTitle,
			[]string{"widgets", cache.CacheEntryClassRAFullList}},
	} {
		for _, declared := range []bool{false, true} {
			name := shape.name + ", identityContext declared"
			if !declared {
				name = shape.name + ", control"
			}
			t.Run(name, func(t *testing.T) {
				builds := w1795IdentityFixture(t, declared)
				external := cache.ExternalSkippedPut()
				who := func(user, path string) string {
					t.Helper()
					rec := httptest.NewRecorder()
					req := httptest.NewRequest("GET", path, nil).WithContext(w1795MemberCtx(user))
					if shape.at[len(shape.at)-1] == "rows" {
						(&restActionHandler{authnNS: h1NS, saRC: &rest.Config{}}).ServeHTTP(rec, req)
					} else {
						(&widgetsHandler{authnNS: h1NS, saRC: &rest.Config{}}).ServeHTTP(rec, req)
					}
					if rec.Code != 200 {
						t.Fatalf("%s: /call = %d %s", user, rec.Code, rec.Body.String())
					}
					v, _, _ := unstructured.NestedFieldNoCopy(w1795Decode(t, rec.Body.Bytes()), shape.at...)
					if rows, ok := v.([]any); ok && len(rows) > 0 {
						v = rows[0].(map[string]any)["who"]
					}
					got, _ := v.(string)
					return got
				}
				wantCarol, wantDave := "nobody", "nobody"
				if declared {
					wantCarol, wantDave = "carol", "dave"
				}
				if got := who("carol", shape.first); got != wantCarol {
					t.Fatalf("SETUP: carol gets %q, want %q", got, wantCarol)
				}
				before := builds.Load()
				if got := who("dave", shape.second); got != wantDave {
					t.Fatalf("#1795 RED: dave gets %q, want %q: a shared cell held the first user's name", got, wantDave)
				}
				if d := builds.Load() - before; !declared && d != 0 {
					t.Fatalf("CONTROL: dave's call resolved whoami %d times, want 0: the two users do not share the cell, so this proves nothing", d)
				}
				for _, class := range []string{"restactions", "widgets", cache.CacheEntryClassRAFullList} {
					stored := w1795Cells(class)
					if declared && stored != 0 {
						t.Errorf("#1795 RED: %d %s cells stored with an identity in them", stored, class)
					}
					if !declared && slices.Contains(shape.cells, class) && stored == 0 {
						t.Errorf("CONTROL: no %s cell was stored", class)
					}
				}
				if d := cache.ExternalSkippedPut() - external; d != 0 {
					t.Errorf("%d answers counted as skipped for an external endpoint; nothing external was called", d)
				}
			})
		}
	}
}

// Which nested resolves mark the outer cell as not storable. A RESTAction stage
// does for a widget that DECLARES identity, whether or not this requester has a
// username to render. An inline-embedding parent does not: its key folds the
// username and groups itself (inlineParentIdentityForKey); that is read from the
// parent's spec, as the key reads it.
func TestIssue1795_NestedIdentityMarksOnlyACellThatDoesNotFoldIt(t *testing.T) {
	marked := func(t *testing.T, ctx context.Context, resolve func(context.Context)) bool {
		t.Helper()
		ctx, sink := cache.WithExternalTouchedSink(ctx)
		resolve(ctx)
		if n := sink.Count(); n != 0 {
			t.Errorf("%d external touches recorded; nothing external was called", n)
		}
		return sink.RequesterIdentity()
	}
	stage := func(t *testing.T) func(context.Context) {
		return func(ctx context.Context) {
			if _, err := ResolveNestedCall(ctx, w1795Ref(h1WidgetGVR, "whoami"), -1, -1, nil); err != nil {
				t.Fatalf("ResolveNestedCall: %v", err)
			}
		}
	}
	inline := func(t *testing.T, declaredInSpec bool) func(context.Context) {
		return func(ctx context.Context) {
			parent := parentWithInlineRef(h1NS, "unused", true, true)
			item := parent.Object["status"].(map[string]any)["resourcesRefs"].(map[string]any)["items"].([]any)[0].(map[string]any)
			item["path"] = w1795CallPath(h1WidgetGVR, "whoami")
			if declaredInSpec {
				parent.Object["spec"] = map[string]any{"resourcesRefs": map[string]any{"items": []any{
					map[string]any{"id": "child", "verb": "GET", "inline": true}}}}
			}
			if n := embedInlineChildren(ctx, slog.Default(), parent, -1, -1, nil); n != 1 {
				t.Fatalf("embedded %d children, want 1", n)
			}
		}
	}

	t.Run("identityContext declared", func(t *testing.T) {
		w1795IdentityFixture(t, true)
		if !marked(t, w1795MemberCtx("carol"), stage(t)) {
			t.Error("a stage's nested widget did not mark the outer cell")
		}
		if !marked(t, w1795MemberCtx(""), stage(t)) {
			t.Error("the same for a requester without a username: not marked")
		}
		if marked(t, w1795MemberCtx("carol"), inline(t, true)) {
			t.Error("an inline child marked a parent that is keyed per user")
		}
		if !marked(t, w1795MemberCtx("carol"), inline(t, false)) {
			t.Error("an inline child did not mark a parent whose key does not see it")
		}
	})
	t.Run("no identityContext", func(t *testing.T) {
		w1795IdentityFixture(t, false)
		if marked(t, w1795MemberCtx("carol"), stage(t)) {
			t.Error("a stage's nested widget without identity marked the outer cell")
		}
	})
}

// The assumption a hit on a stored full list rests on (apiref/ra_full_list.go,
// the fast path): it does not repeat that the list was narrowed for, or holds a
// verdict of, one binding set. That only matters for the identity-free
// widgetContent cell, and a widget whose body holds data of its apiRef RESTAction
// must never use that cell. Such data gets into a body in two ways, a value of
// widgetDataTemplate and a ref of resourcesRefsTemplate; the routing rule
// (isRBACSensitiveApiRefWidget) has one half for each. Real widgets.Resolve, real
// routing rule.
//
// Mutation: drop either half of the rule: the row of that template fails.
func TestIssue1795_ABodyWithRESTActionDataNeverUsesTheSharedCell(t *testing.T) {
	const data = "one-binding-sets-rows"
	w1795Setup(t) // the RBAC snapshot a ref's `allowed` is read from
	t.Cleanup(widgets.SetResolveApiRefForTest(func(context.Context, widgets.ResolveOptions) (map[string]any, error) {
		return map[string]any{"rows": data, "title": data, "items": []any{map[string]any{"name": data}}}, nil
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))
	for _, c := range []struct {
		name     string
		field    string // the spec field that holds template
		template map[string]any
		holds    bool
	}{
		{"apiRef and widgetDataTemplate", "widgetDataTemplate",
			map[string]any{"forPath": "title", "expression": "${ .rows }"}, true},
		{"apiRef and resourcesRefsTemplate", "resourcesRefsTemplate",
			map[string]any{"iterator": "${ .items }", "template": map[string]any{
				"id": "row", "apiVersion": "v1", "resource": "configmaps", "namespace": w1795NS, "name": "${ .name }", "verb": "GET"}}, true},
		{"apiRef alone", "", nil, false},
	} {
		cr := w1795PanelCR()
		spec := cr.Object["spec"].(map[string]any)
		delete(spec, "widgetDataTemplate")
		if c.template != nil {
			spec[c.field] = []any{c.template}
		}
		shared := !isRBACSensitiveApiRefWidget(cr.Object)
		res, err := widgets.Resolve(w1795Ctx(t, ""), widgets.ResolveOptions{In: cr, RC: &rest.Config{}, PerPage: -1, Page: -1})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		b, _ := json.Marshal(res.Object["status"])
		holds := strings.Contains(string(b), data)
		if holds != c.holds {
			t.Fatalf("SETUP %s: the body holds RESTAction data = %v, want %v: %s", c.name, holds, c.holds, b)
		}
		if holds && shared {
			t.Fatalf("%s: the body holds RESTAction data and goes to the identity-free cell; a full-list hit must then repeat its marks", c.name)
		}
	}
}

// #1793 for a WIDGET inline child: it gets the parent's kept extras and sees only
// the ones its own spec.keyExtras declares, as its own /call would.
func TestIssue1795_InlineWidgetChild_SeesOnlyTheExtrasItDeclares(t *testing.T) {
	w1795Setup(t, func(spec map[string]any) {
		spec["keyExtras"] = []any{"y"}
		spec["widgetDataTemplate"] = []any{map[string]any{"forPath": "title",
			"expression": `${ (.x // "none") + "/" + (.y // "none") }`}}
	})
	parent := parentWithInlineRef(w1795NS, "unused", true, true)
	parent.Object["status"].(map[string]any)["resourcesRefs"].(map[string]any)["items"].([]any)[0].(map[string]any)["path"] =
		w1795CallPath(w1795PanelGVR, w1795Panel)
	if n := embedInlineChildren(w1795Ctx(t, "parent-L1-key"), slog.Default(), parent, -1, -1,
		map[string]any{"x": "not-declared-by-the-child", "y": "declared"}); n != 1 {
		t.Fatalf("embedded %d children, want 1", n)
	}
	rendered, _ := firstItem(t, parent)["rendered"].(map[string]any)
	if title, _, _ := unstructured.NestedString(rendered, "status", "widgetData", "title"); title != "none/declared" {
		t.Fatalf("the child's title = %q, want %q", title, "none/declared")
	}
}

// The nested widget resolve gets the REST config the widget's own /call gets:
// snowplow's ServiceAccount config on a live request, the internal driver's when
// the ctx carries one. With the cache off nothing else can supply it (no process
// config is installed), and the CRD-status validation fails without it.
//
// Mutation: pass rcFromCtx alone: the live arm sees nil.
func TestIssue1795_NestedWidgetGetsTheRESTConfigOfItsOwnCall(t *testing.T) {
	w1795Setup(t)
	sa, internal := &rest.Config{Host: "http://sa.invalid"}, &rest.Config{Host: "http://internal.invalid"}
	t.Cleanup(idynamic.SetServiceAccountRESTConfigForTest(sa))
	var got *rest.Config
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(_ context.Context, rc *rest.Config, _ map[string]any) error {
		got = rc
		return nil
	}))
	for _, c := range []struct {
		name string
		ctx  context.Context
		want *rest.Config
	}{
		{"live request", w1795Ctx(t, ""), sa},
		{"internal driver", cache.WithInternalRESTConfig(w1795Ctx(t, ""), internal), internal},
	} {
		got = nil
		if _, err := ResolveNestedCall(c.ctx, w1795Ref(w1795PanelGVR, w1795Panel), -1, -1, nil); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got != c.want {
			t.Errorf("%s: the widget resolve got config %v, want %v", c.name, got, c.want)
		}
	}
}
