package main

import (
	"bytes"
	"context"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// The copy of an account for its audit record comes from the watch a read of the
// accounts starts. Without one there is no copy, and nothing is asked for it.
func TestCachedAccount(t *testing.T) {
	account := func(name string, spec any) *unstructured.Unstructured {
		o := map[string]any{"apiVersion": "basic.authn.krateo.io/v1alpha1", "kind": "User",
			"metadata": map[string]any{"name": name, "namespace": "team-a", "uid": "uid-" + name, "resourceVersion": "7", "generation": int64(3)}}
		if spec != nil {
			o["spec"] = spec
		}
		return &unstructured.Unstructured{Object: o}
	}
	seed := []runtime.Object{
		account("one", map[string]any{"displayName": "One", "groups": []any{"b", "a"}, "passwordRef": map[string]any{"name": "s"}}),
		account("none", map[string]any{"displayName": "None"}),
		account("odd", map[string]any{"groups": "a"}),
		account("bare", nil),
	}
	gvr := schema.GroupVersionResource{Group: audit.AccountAPIGroup, Version: "v1alpha1", Resource: audit.AccountResource}
	t.Setenv("CACHE_ENABLED", "true")
	cache.ResetRBACSubGenForTest()
	t.Cleanup(cache.ResetRBACSubGenForTest)
	cache.ResetBindingsByGVRIndexForTest()
	t.Cleanup(cache.ResetBindingsByGVRIndexForTest)
	kinds := i1362ListKinds()
	kinds[gvr] = "UserList"
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), kinds, seed...)
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil || rw == nil {
		t.Fatalf("SETUP: %v, %v", rw, err)
	}
	t.Cleanup(rw.Stop)
	if err := rw.WaitForCacheSync(context.Background(), 10*time.Second); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	prev := cache.Global()
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(prev) })
	read := func(version, name string) *audit.AccountCopy {
		return handlers.CachedAccount(context.Background(), version, "team-a", name)
	}

	asked := func() (n int) {
		for _, a := range dyn.Actions() {
			if a.GetResource() == gvr && a.GetVerb() != "watch" {
				n++
			}
		}
		return n
	}
	if got := read("v1alpha1", "one"); got != nil || asked() != 0 {
		t.Errorf("RED: no watch yet: %+v, %d requests", got, asked())
	}
	rw.EnsureResourceType(gvr)
	for end := time.Now().Add(time.Minute); !rw.IsServable(gvr); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("SETUP: the watch of the accounts never answered")
		}
	}
	before := asked()
	for _, c := range []struct {
		version, name string
		want          *audit.AccountCopy
	}{
		{"v1alpha1", "one", &audit.AccountCopy{UID: "uid-one", ResourceVersion: "7", Generation: 3, Groups: []string{"b", "a"}}},
		{"v1alpha1", "none", &audit.AccountCopy{UID: "uid-none", ResourceVersion: "7", Generation: 3}},
		{"v1alpha1", "odd", nil},
		{"v1alpha1", "bare", nil},
		{"v1alpha1", "gone", nil},
		{"v1", "one", nil},
	} {
		if got := read(c.version, c.name); !reflect.DeepEqual(got, c.want) {
			t.Errorf("RED: %s %s: %+v, want %+v", c.version, c.name, got, c.want)
		}
	}
	if n := asked() - before; n != 0 {
		t.Errorf("RED: %d requests were made for the copies", n)
	}
	cache.SetGlobal(nil)
	if got := read("v1alpha1", "one"); got != nil {
		t.Errorf("RED: no cache: %+v", got)
	}
}

// Without the reader every record would say that the groups before are not known, and
// nothing else would be wrong.
func TestCachedAccount_MainInstallsIt(t *testing.T) {
	src, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(src, []byte("\n\t\taudit.SetAccountReader(handlers.CachedAccount)\n")) {
		t.Error("RED: main does not install the reader of the accounts")
	}
}
