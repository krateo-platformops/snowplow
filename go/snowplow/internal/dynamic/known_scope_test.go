package dynamic

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// coreDiscovery is fakeCachedDiscovery with core types.
type coreDiscovery struct{ fakeCachedDiscovery }

func (f *coreDiscovery) ServerGroups() (*metav1.APIGroupList, error) {
	_, _ = f.fakeCachedDiscovery.ServerGroups() // counted
	v1 := metav1.GroupVersionForDiscovery{Version: "v1", GroupVersion: "v1"}
	return &metav1.APIGroupList{Groups: []metav1.APIGroup{{Versions: []metav1.GroupVersionForDiscovery{v1}, PreferredVersion: v1}}}, nil
}

func (f *coreDiscovery) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	_, _ = f.fakeCachedDiscovery.ServerResourcesForGroupVersion(gv) // counted
	return &metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
		{Name: "configmaps", Namespaced: true, Kind: "ConfigMap"}, {Name: "namespaces", Kind: "Namespace"}, {Name: "namespaces/status", Kind: "Namespace"}}}, nil
}

func (f *coreDiscovery) requests() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.groupsCalls + f.resourceCalls
}

// KnownScopeForGVR says what the mapper holds and never asks: not before the
// mapper has read anything, not for a type it does not have, not after a CRD
// event dropped what it had.
func TestKnownScopeForGVR_NeverAsks(t *testing.T) {
	fake := &coreDiscovery{}
	installFakeCachedDiscovery(t, fake)
	core := func(resource string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Version: "v1", Resource: resource}
	}
	is := func(when, resource string, namespaced, known bool) {
		t.Helper()
		before := fake.requests()
		if n, k := KnownScopeForGVR(core(resource)); n != namespaced || k != known {
			t.Errorf("RED: %s: %s: namespaced %v, known %v, want %v, %v", when, resource, n, k, namespaced, known)
		}
		if n := fake.requests() - before; n != 0 {
			t.Errorf("RED: %s: %s: %d discovery requests, want none", when, resource, n)
		}
	}
	is("no mapper", "configmaps", false, false)
	mapper, err := sharedSAMapper(&rest.Config{Host: "https://discovery.example"})
	if err != nil {
		t.Fatal(err)
	}
	is("nothing read yet", "configmaps", false, false)

	read := func() {
		t.Helper()
		if namespaced, err := ScopeForGVR(mapper, core("configmaps")); err != nil || !namespaced {
			t.Fatalf("SETUP: the mapper says %v, %v", namespaced, err)
		}
	}
	read()
	if fake.requests() == 0 {
		t.Fatal("SETUP: the mapper asked nothing, so the fake counts nothing")
	}
	is("read", "configmaps", true, true)
	is("read", "namespaces", false, true)
	is("read", "things", false, false)

	InvalidateSADiscovery()
	is("dropped", "configmaps", false, false)
	read()
	is("read again", "configmaps", true, true)
}
