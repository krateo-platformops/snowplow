package metrics

// watch_quiet_otlp_test.go: how many types' watches are quiet is on OTLP, as one more state
// of snowplow_informer_servable, through the real registration.

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestWatchQuietReachesOTLP(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	rights := func(resource string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: resource}
	}
	ctx, cancel := context.WithCancel(context.Background())
	rw, err := cache.NewResourceWatcher(ctx, dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			rights("roles"): "RoleList", rights("rolebindings"): "RoleBindingList",
			rights("clusterroles"): "ClusterRoleList", rights("clusterrolebindings"): "ClusterRoleBindingList",
		}))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	prev := cache.Global()
	cache.SetGlobal(rw)
	t.Cleanup(func() { rw.Stop(); cancel(); cache.SetGlobal(prev) })

	want := func(what string, n int64) {
		t.Helper()
		for _, p := range pointsFor(flatten(collectViaRealCallback(t, "deadbeef")), "snowplow_informer_servable") {
			if p.attrs["state"] == "watch_quiet" {
				if p.value != n {
					t.Fatalf("%s: watch_quiet = %d, want %d", what, p.value, n)
				}
				return
			}
		}
		t.Fatalf("%s: no series with state=watch_quiet", what)
	}
	gvr := schema.GroupVersionResource{Group: "signs.krateo.io", Version: "v1", Resource: "panels"}
	want("all are heard", 0)
	cache.SetWatchQuietForTest(gvr, true)
	want("one is quiet", 1)
	cache.SetWatchQuietForTest(gvr, false)
	want("it is heard again", 0)
}
