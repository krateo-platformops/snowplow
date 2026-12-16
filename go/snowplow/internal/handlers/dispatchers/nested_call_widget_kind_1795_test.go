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
//     widget resolver never runs for it.
package dispatchers

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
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
// non-zero count is proof the widget resolver ran.
func w1795Setup(t *testing.T) *atomic.Int64 {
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
		w1795PanelCR(),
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
