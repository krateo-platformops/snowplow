package dispatchers

// stored_page_1334_bench_test.go — #1334: what a request with page and perPage costs
// when its answer is stored: the real handler, key, store and informers; the read of
// the widget itself and the right to it are fakes. It needs nothing that decides
// whether an object pages, so it also runs on a commit from before that.
//
//	table               a table of 3 templates over a RESTAction that pages
//	table-20-templates  the same with 20 templates
//	20-templates-fixed  the 20 templates over a RESTAction that doesn't page: every
//	                    text of both is read to the end
//
// Run: go test -tags unit -run '^$' -bench Issue1334_StoredPage ./internal/handlers/dispatchers/

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// The filter of a table's RESTAction: sorted rows of a few columns, then one page.
const b1334Rows = `[ .items.items[]?
  | { name: .metadata.name, namespace: .metadata.namespace, kind: .kind, uid: .metadata.uid,
      created: .metadata.creationTimestamp,
      ready: ((.status.conditions // []) | map(select(.type == "Ready")) | (.[0].status // "Unknown")),
      reason: ((.status.conditions // []) | map(select(.type == "Ready")) | (.[0].reason // "")),
      labels: ((.metadata.labels // {}) | to_entries | map(.key + "=" + .value) | join(", ")) } ]
| sort_by(.created) | reverse`

const b1334Paged = `(` + b1334Rows + `) as $all | (.slice // {offset: 0, perPage: ($all | length)}) as $s
| { rows: $all[$s.offset:($s.offset + $s.perPage)], total: ($all | length) }`

const b1334Fixed = `(` + b1334Rows + `) as $all | { rows: $all, total: ($all | length) }`

func b1334RESTAction(filter string) *unstructured.Unstructured {
	stages := []any{
		map[string]any{
			"name":            "ns",
			"path":            "/api/v1/namespaces",
			"verb":            "GET",
			"headers":         []any{"Accept: application/json"},
			"filter":          "[.ns.items[] | {name: .metadata.name}]",
			"continueOnError": true,
			"errorKey":        "nsError",
		},
		map[string]any{
			"name":             "items",
			"dependsOn":        map[string]any{"name": "ns", "iterator": ".ns"},
			"path":             `${ "/apis/composition.krateo.io/v1/namespaces/" + .name + "/compositions" }`,
			"verb":             "GET",
			"headers":          []any{"Accept: application/json"},
			"userAccessFilter": map[string]any{"verb": "list", "group": "composition.krateo.io", "resource": "compositions", "namespaceFrom": ".metadata.namespace"},
			"continueOnError":  true,
			"errorKey":         "itemsError",
		},
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1RAGVR.Group + "/" + h1RAGVR.Version,
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": "rows", "namespace": "demo", "uid": "uid-rows", "resourceVersion": "11"},
		"spec":       map[string]any{"filter": filter, "api": stages},
	}}
}

func b1334Widget(templates int) *unstructured.Unstructured {
	data := make([]any, templates)
	for i := range data {
		expression := fmt.Sprintf(`${ [ .rows[]? | { key: .uid, title: (.name // "-"), text: (if .ready == "True" then "ready %d" else (.reason // "unknown") end) } ] }`, i)
		data[i] = map[string]any{"forPath": fmt.Sprintf("columns[%d].value", i), "expression": expression}
	}
	ref := map[string]any{
		"id":         `${ "open-" + .uid }`,
		"name":       "${ .name }",
		"namespace":  "${ .namespace }",
		"resource":   "compositions",
		"apiVersion": "composition.krateo.io/v1",
		"verb":       "GET",
	}
	spec := map[string]any{
		"apiRef":                map[string]any{"name": "rows", "namespace": "demo"},
		"widgetData":            map[string]any{"title": "Compositions", "pageSize": int64(10)},
		"widgetDataTemplate":    data,
		"resourcesRefsTemplate": []any{map[string]any{"iterator": "${ .rows }", "template": ref}},
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": widgetParityGVR.Group + "/" + widgetParityGVR.Version,
		"kind":       "Panel",
		"metadata":   map[string]any{"name": "panel-1", "namespace": "demo", "uid": "uid-panel-1", "resourceVersion": "12"},
		"spec":       spec,
	}}
}

// b1334Watch holds the widget and the RESTAction in memory, and userA's rights.
func b1334Watch(b *testing.B, objs ...runtime.Object) *cache.ResourceWatcher {
	b.Helper()
	b.Setenv("CACHE_ENABLED", "true")
	b.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	b.Cleanup(cache.ResetResolvedCacheForTest)
	cache.ResetDepsForTest()
	b.Cleanup(cache.ResetDepsForTest)
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	rbac := func(resource string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: rbacv1.GroupName, Version: "v1", Resource: resource}
	}
	seed := append([]runtime.Object{
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "panel-reader"}, Rules: []rbacv1.PolicyRule{{
			Verbs: []string{"get", "list"}, APIGroups: []string{widgetParityGVR.Group}, Resources: []string{widgetParityGVR.Resource}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "a-bind", UID: "uid-A"},
			Subjects: []rbacv1.Subject{{Kind: "User", Name: "userA"}},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "panel-reader"}},
	}, objs...)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		rbac("clusterrolebindings"): "ClusterRoleBindingList",
		rbac("clusterroles"):        "ClusterRoleList",
		rbac("rolebindings"):        "RoleBindingList",
		rbac("roles"):               "RoleList",
		widgetParityGVR:             "PanelList",
		h1RAGVR:                     "RESTActionList",
	}, seed...)
	ctx, cancel := context.WithCancel(context.Background())
	rw, err := cache.NewResourceWatcher(ctx, dyn)
	if err != nil {
		cancel()
		b.Fatal(err)
	}
	prev := cache.Global()
	b.Cleanup(func() {
		rw.Stop()
		cancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})
	rw.EnsureResourceType(widgetParityGVR)
	rw.EnsureResourceType(h1RAGVR)
	if err := rw.WaitForCacheSync(ctx, 10*time.Second); err != nil {
		b.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); !rw.IsServable(widgetParityGVR) || !rw.IsServable(h1RAGVR); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			b.Fatal("SETUP: the informers aren't ready")
		}
	}
	rw.WaitQuietForTest(b)
	cache.RebuildRBACSnapshotForTest(rw)
	cache.SetGlobal(rw)
	return rw
}

func BenchmarkIssue1334_StoredPage(b *testing.B) {
	quiet := slog.New(slog.DiscardHandler)
	was := slog.Default()
	slog.SetDefault(quiet)
	defer slog.SetDefault(was)
	for _, c := range []struct {
		name, filter string
		templates    int
	}{
		{"table", b1334Paged, 3},
		{"table-20-templates", b1334Paged, 20},
		{"20-templates-fixed", b1334Fixed, 20},
	} {
		b.Run(c.name, func(b *testing.B) {
			rw := b1334Watch(b, b1334Widget(c.templates), b1334RESTAction(c.filter))
			ctx := xcontext.BuildContext(context.Background(), xcontext.WithLogger(quiet),
				xcontext.WithUserInfo(jwtutil.UserInfo{Username: "userA"}))
			widget, ok := rw.GetObject(ctx, widgetParityGVR, "demo", "panel-1")
			if !ok {
				b.Fatal("SETUP: the widget isn't in memory")
			}
			if _, ok := rw.GetObject(ctx, h1RAGVR, "demo", "rows"); !ok {
				b.Fatal("SETUP: the RESTAction isn't in memory")
			}
			defer setFetchObjectForTest(func(*http.Request) objects.Result {
				return objects.Result{GVR: widgetParityGVR, Unstructured: widget}
			})()
			defer setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })()
			resolves := 0
			defer setWidgetsResolveForTest(func(context.Context, widgets.ResolveOptions) (*widgets.Widget, error) {
				resolves++
				return widget.DeepCopy(), nil
			})()
			coords := panelCoords(classWidgets, nil)
			coords.PerPage, coords.Page = 10, 2
			key, ok := DeriveSubscriptionKey(ctx, coords)
			inputs, okInputs := deriveSubscriptionKeyInputsForTest(ctx, coords)
			if !ok || !okInputs {
				b.Fatal("SETUP: no key")
			}
			putFixture(cache.ResolvedCache(), key, &cache.ResolvedEntry{Inputs: inputs,
				RawJSON: []byte(`{"status":{"widgetData":{"title":"stored"},"resourcesRefs":{"items":[]}}}`)})
			h := Widgets()
			call := func() *httptest.ResponseRecorder {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call?perPage=10&page=2", nil).WithContext(ctx))
				return rec
			}
			if rec := call(); resolves != 0 || !strings.Contains(rec.Body.String(), `"stored"`) {
				b.Fatalf("SETUP: the stored answer isn't served: %d %s", rec.Code, rec.Body.String())
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				call()
			}
			b.StopTimer()
			if resolves != 0 {
				b.Fatalf("%d calls weren't answered from the store", resolves)
			}
		})
	}
}
