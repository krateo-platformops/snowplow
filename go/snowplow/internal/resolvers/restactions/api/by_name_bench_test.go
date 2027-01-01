// by_name_bench_test.go: the watcher of by_name_test.go and the time of a list
// that asks for one metadata.name. This file uses only names that were there before
// the lookup, so the same file measures the code before it.
package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

const (
	byNameAll  = "by-name-everywhere" // may list everything
	byNameTeam = "by-name-one-team"   // may list in team-a only
	byNameOne  = "by-name-one-name"   // may list the objects called n1, everywhere
)

var (
	byNameWidgets = f1WidgetsGVR
	byNameBoards  = schema.GroupVersionResource{Group: "widgets.krateo.io", Version: "v1", Resource: "boards"} // cluster-scoped
)

func byNameObj(kind, ns, name string, labels map[string]any, size int) *unstructured.Unstructured {
	md := map[string]any{"name": name}
	if ns != "" {
		md["namespace"] = ns
	}
	if len(labels) > 0 {
		md["labels"] = labels
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.krateo.io/v1", "kind": kind, "metadata": md,
		"spec": map[string]any{"of": ns + "/" + name, "text": strings.Repeat("x", size)},
	}}
}

// byNameWatcher is a synced watcher over objs (widgets and boards) with the three
// users, published as the global one.
func byNameWatcher(tb testing.TB, objs []runtime.Object) *cache.ResourceWatcher {
	tb.Helper()
	tb.Setenv("CACHE_ENABLED", "true")
	tb.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	tb.Cleanup(func() {
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
	})
	const rbacGroup = "rbac.authorization.k8s.io"
	tm := func(kind string) metav1.TypeMeta { return metav1.TypeMeta{APIVersion: rbacGroup + "/v1", Kind: kind} }
	rule := func(names ...string) []rbacv1.PolicyRule {
		return []rbacv1.PolicyRule{{APIGroups: []string{"widgets.krateo.io"}, Resources: []string{"widgets", "boards"},
			Verbs: []string{"list"}, ResourceNames: names}}
	}
	user := func(n string) []rbacv1.Subject {
		return []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacGroup, Name: n}}
	}
	ref := func(n string) rbacv1.RoleRef {
		return rbacv1.RoleRef{APIGroup: rbacGroup, Kind: "ClusterRole", Name: n}
	}
	seed := []runtime.Object{
		&rbacv1.ClusterRole{TypeMeta: tm("ClusterRole"), ObjectMeta: metav1.ObjectMeta{Name: "by-name-list"}, Rules: rule()},
		&rbacv1.ClusterRole{TypeMeta: tm("ClusterRole"), ObjectMeta: metav1.ObjectMeta{Name: "by-name-list-n1"}, Rules: rule("n1")},
		&rbacv1.ClusterRoleBinding{TypeMeta: tm("ClusterRoleBinding"), ObjectMeta: metav1.ObjectMeta{Name: "by-name-all"},
			Subjects: user(byNameAll), RoleRef: ref("by-name-list")},
		&rbacv1.ClusterRoleBinding{TypeMeta: tm("ClusterRoleBinding"), ObjectMeta: metav1.ObjectMeta{Name: "by-name-one"},
			Subjects: user(byNameOne), RoleRef: ref("by-name-list-n1")},
		&rbacv1.RoleBinding{TypeMeta: tm("RoleBinding"), ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "by-name-team"},
			Subjects: user(byNameTeam), RoleRef: ref("by-name-list")},
	}
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	rw, err := cache.NewResourceWatcher(context.Background(), dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme,
		map[schema.GroupVersionResource]string{
			byNameWidgets: "WidgetList",
			byNameBoards:  "BoardList",
			{Group: rbacGroup, Version: "v1", Resource: "roles"}:               "RoleList",
			{Group: rbacGroup, Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
			{Group: rbacGroup, Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
			{Group: rbacGroup, Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
		}, append(seed, objs...)...))
	if err != nil || rw == nil {
		tb.Fatalf("NewResourceWatcher: rw=%v err=%v", rw, err)
	}
	tb.Cleanup(rw.Stop)
	for _, gvr := range []schema.GroupVersionResource{byNameWidgets, byNameBoards} {
		_, syncCh := rw.EnsureResourceType(gvr)
		if syncCh == nil {
			continue
		}
		select {
		case <-syncCh:
		case <-time.After(3 * time.Minute):
			tb.Fatalf("the informer of %s did not sync", gvr)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := rw.WaitForCacheSync(ctx, time.Minute); err != nil {
		tb.Fatalf("WaitForCacheSync: %v", err)
	}
	waitOwnRBACPublish(tb, rw)
	cache.SetGlobal(rw)
	tb.Cleanup(func() { cache.SetGlobal(nil) })
	return rw
}

// byNameMany is n widgets in 20 namespaces, each with a name of its own.
func byNameMany(n, size int) []runtime.Object {
	out := make([]runtime.Object, n)
	for i := range out {
		out[i] = byNameObj("Widget", fmt.Sprintf("team-%02d", i%20), fmt.Sprintf("widget-%05d", i), nil, size)
	}
	return out
}

// byNameCtx is a request of user that logs nowhere: a context without a logger writes
// every check of rights to stderr, in the middle of the figures.
func byNameCtx(user string) context.Context {
	return withSlogLogger(i1049Ctx(user), slog.New(slog.DiscardHandler))
}

const byNameManyPath = q618ClusterPath + "?fieldSelector=metadata.name%3Dwidget-00007"

func BenchmarkByName(b *testing.B) {
	for _, n := range []int{400, 50000} {
		b.Run(fmt.Sprintf("objects=%d", n), func(b *testing.B) {
			byNameWatcher(b, byNameMany(n, 1000))
			call := buildCall(http.MethodGet, byNameManyPath)
			for _, way := range []struct {
				name string
				ctx  context.Context
			}{
				{"person", byNameCtx(byNameAll)},
				{"shared-part", cache.WithApistageContentResolve(byNameCtx(byNameAll))},
			} {
				b.Run(way.name, func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						raw, served, _, err := dispatchViaInformer(way.ctx, call)
						if err != nil || !served || !strings.Contains(string(raw), "widget-00007") {
							b.Fatalf("served=%v err=%v", served, err)
						}
					}
				})
			}
		})
	}
}
