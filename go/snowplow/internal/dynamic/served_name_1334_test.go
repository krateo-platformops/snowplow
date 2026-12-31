package dynamic

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
)

// namesDiscovery serves two versions of one group; the second can fail.
type namesDiscovery struct {
	fakeCachedDiscovery
	broken error
}

func (f *namesDiscovery) ServerGroups() (*metav1.APIGroupList, error) {
	_, _ = f.fakeCachedDiscovery.ServerGroups() // counted
	v1 := metav1.GroupVersionForDiscovery{Version: "v1", GroupVersion: "g.example/v1"}
	v2 := metav1.GroupVersionForDiscovery{Version: "v2", GroupVersion: "g.example/v2"}
	return &metav1.APIGroupList{Groups: []metav1.APIGroup{{Name: "g.example", Versions: []metav1.GroupVersionForDiscovery{v1, v2}, PreferredVersion: v1}}}, nil
}

func (f *namesDiscovery) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	_, _ = f.fakeCachedDiscovery.ServerResourcesForGroupVersion(gv) // counted
	if gv == "g.example/v2" && f.broken != nil {
		return nil, f.broken
	}
	return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{
		{Name: "things", SingularName: "thing", Namespaced: true, Kind: "Thing"},
		// Its plural is the singular of the next one: the plural wins.
		{Name: "part", SingularName: "piece", Namespaced: true, Kind: "Piece"},
		{Name: "parts", SingularName: "part", Namespaced: true, Kind: "Part"},
	}}, nil
}

// ServedName says what the memory of the mapper says of a name, and never asks.
func TestIssue1334_ServedName(t *testing.T) {
	for _, broken := range []error{nil, errors.New("not now")} {
		fake := &namesDiscovery{broken: broken}
		installFakeCachedDiscovery(t, fake)
		in := func(version, resource string) schema.GroupVersionResource {
			return schema.GroupVersionResource{Group: "g.example", Version: version, Resource: resource}
		}
		is := func(when string, gvr schema.GroupVersionResource, resource string, listed, known bool) {
			t.Helper()
			before := fake.groupsCallCount()
			as, l, k := ServedName(gvr)
			if want := gvr.GroupVersion().WithResource(resource); as != want || l != listed || k != known {
				t.Errorf("RED: broken=%v: %s: %v is %v, listed %v, known %v; want %v, %v, %v", broken, when, gvr, as, l, k, want, listed, known)
			}
			if fake.groupsCallCount() != before {
				t.Errorf("RED: %s: discovery was asked", when)
			}
		}
		is("no mapper", in("v1", "things"), "things", false, false)
		mapper, err := sharedSAMapper(&rest.Config{Host: "https://discovery.example"})
		if err != nil {
			t.Fatal(err)
		}
		is("nothing read yet", in("v1", "things"), "things", false, false)
		if _, err := ScopeForGVR(mapper, in("v1", "things")); err != nil {
			t.Fatalf("SETUP: %v", err)
		}
		is("the plural", in("v1", "things"), "things", true, true)
		is("the singular", in("v1", "thing"), "things", true, true)
		is("another case", in("v1", "Things"), "things", true, true)
		is("a plural that is a singular too", in("v1", "part"), "part", true, true)
		is("not served", in("v1", "nothings"), "nothings", false, true)
		is("a version nobody serves", in("v3", "things"), "things", false, true)
		is("a version that could not be read", in("v2", "things"), "things", broken == nil, broken == nil)
		InvalidateSADiscovery()
		is("dropped", in("v1", "things"), "things", false, false)
	}
}

// A read as named goes out for exactly the type it names and asks no discovery.
func TestIssue1334_AsNamedAsksNoDiscovery(t *testing.T) {
	fake := &namesDiscovery{}
	installFakeCachedDiscovery(t, fake)
	cli, err := SharedSADiscoveryClient(&rest.Config{Host: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // nothing has to be sent
	gvr := schema.GroupVersionResource{Group: "g.example", Version: "v1", Resource: "thing"}
	var sent schema.GroupVersionResource
	if _, err := cli.Get(ctx, "x", Options{Namespace: "ns", GVR: gvr, AsNamed: true, Sent: &sent}); err == nil {
		t.Fatal("SETUP: nothing listens there")
	}
	if sent != gvr || fake.groupsCallCount() != 0 {
		t.Errorf("RED: as named: sent for %v after %d discovery requests, want %v after none", sent, fake.groupsCallCount(), gvr)
	}
	if _, err := cli.Get(ctx, "x", Options{Namespace: "ns", GVR: gvr, Sent: &sent}); err == nil {
		t.Fatal("SETUP: nothing listens there")
	}
	if sent.Resource != "things" || fake.groupsCallCount() == 0 {
		t.Errorf("CONTROL: through the mapper: sent for %v after %d discovery requests, want things after some", sent, fake.groupsCallCount())
	}
	bad := gvr
	bad.Resource = "../things"
	if _, err := cli.Get(ctx, "x", Options{Namespace: "ns", GVR: bad, AsNamed: true}); err == nil || errors.Is(err, context.Canceled) {
		t.Errorf("RED: a name that is no path segment was sent: %v", err)
	}
}

var _ discovery.DiscoveryInterface = (*namesDiscovery)(nil)
