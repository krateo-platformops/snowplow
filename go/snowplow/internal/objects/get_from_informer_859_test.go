package objects

// get_from_informer_859_test.go — #859 B1: GetFromInformer is the background
// seed's read of one object. It must (a) apply the same serve strips as
// objects.Get's informer path, (b) hand back a private copy (a resolver
// mutates it; the shared informer-store object must stay intact), (c) answer
// Unknown, never reaching an apiserver, when the cache is off, the watcher is
// in passthrough, or the GVR has no synced informer, and (d) answer Absent
// for a synced informer that does not hold the object.

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

// heldUnstrippedWatcher stands a servable informer slot holding the object as a
// plain Unstructured with last-applied-configuration and managedFields still on
// it (the production transform strips both at ingest, and stores a decode-on-
// read bytes slot, so only this shape lets a test see the serve strip and the
// shared pointer), and installs it as the global watcher.
func heldUnstrippedWatcher(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	held := newServeTestObject("default", "alpha", "marker-alpha")
	rw, err := cache.NewServableWatcherHoldingForTest(serveTestGVR, held)
	if err != nil {
		t.Fatalf("watcher: %v", err)
	}
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	return held
}

func TestGetFromInformer_ServeStripsAreApplied(t *testing.T) {
	held := heldUnstrippedWatcher(t)

	got, st := GetFromInformer(serveTestGVR, "default", "alpha")
	if st != cache.ObjectPresent || got == nil {
		t.Fatalf("want Present with an object, got state=%d obj=%v", st, got)
	}
	if _, has := got.GetAnnotations()[lastAppliedConfigAnnotation]; has {
		t.Fatalf("last-applied-configuration must be stripped, as objects.Get's informer path does")
	}
	if got.GetAnnotations()["keep.me/annotation"] != "preserved" {
		t.Fatalf("other annotations must be kept, got %v", got.GetAnnotations())
	}
	if len(got.GetManagedFields()) != 0 {
		t.Fatalf("managedFields must be stripped, got %v", got.GetManagedFields())
	}
	if m, _, _ := unstructured.NestedString(got.Object, "spec", "marker"); m != "marker-alpha" {
		t.Fatalf("spec must be intact, got marker %q", m)
	}
	// Same helper, same result on the same input as objects.Get's informer path.
	ref := held.DeepCopy()
	stripForServe(ref)
	if !reflect.DeepEqual(ref.Object, got.Object) {
		t.Fatalf("GetFromInformer's object differs from the objects.Get strip of the same store object")
	}
}

func TestGetFromInformer_ReturnsAPrivateCopy(t *testing.T) {
	held := heldUnstrippedWatcher(t)

	got, st := GetFromInformer(serveTestGVR, "default", "alpha")
	if st != cache.ObjectPresent || got == nil {
		t.Fatalf("want Present, got state=%d", st)
	}
	if got == held {
		t.Fatalf("returned the shared informer-store pointer: DeepCopy missing")
	}
	// What a resolver does to its input.
	_ = unstructured.SetNestedField(got.Object, "resolved", "spec", "marker")
	got.SetAnnotations(map[string]string{"mutated": "yes"})
	got.SetName("mutated")

	// The indexer's own object is untouched, the strips included.
	if held.GetName() != "alpha" {
		t.Fatalf("informer object renamed through the returned copy: %q", held.GetName())
	}
	if m, _, _ := unstructured.NestedString(held.Object, "spec", "marker"); m != "marker-alpha" {
		t.Fatalf("informer object's spec changed through the returned copy: %q", m)
	}
	if _, has := held.GetAnnotations()[lastAppliedConfigAnnotation]; !has {
		t.Fatalf("informer object lost last-applied-configuration: the serve strip ran on the shared object")
	}
	if len(held.GetManagedFields()) == 0 {
		t.Fatalf("informer object lost managedFields: the serve strip ran on the shared object")
	}
	if held.GetAnnotations()["mutated"] != "" {
		t.Fatalf("informer object annotations changed through the returned copy")
	}
}

func TestGetFromInformer_AbsentForASyncedInformerWithoutTheObject(t *testing.T) {
	heldUnstrippedWatcher(t)

	got, st := GetFromInformer(serveTestGVR, "default", "never-existed")
	if st != cache.ObjectAbsent || got != nil {
		t.Fatalf("want Absent and no object, got state=%d obj=%v", st, got)
	}
}

func TestGetFromInformer_UnknownWithoutAServableInformer(t *testing.T) {
	t.Run("cache disabled", func(t *testing.T) {
		heldUnstrippedWatcher(t)
		t.Setenv("CACHE_ENABLED", "false")
		if got, st := GetFromInformer(serveTestGVR, "default", "alpha"); st != cache.ObjectUnknown || got != nil {
			t.Fatalf("want Unknown, got state=%d obj=%v", st, got)
		}
	})

	t.Run("passthrough watcher", func(t *testing.T) {
		// Built under CACHE_ENABLED=false (passthrough mode), then the env is
		// flipped so only the watcher's own passthrough answer is under test.
		t.Setenv("CACHE_ENABLED", "false")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(serveTestScheme(), serveTestListKinds(),
			newServeTestObject("default", "alpha", "m"))
		rw, err := cache.NewResourceWatcher(context.Background(), dyn)
		if err != nil {
			t.Fatalf("NewResourceWatcher: %v", err)
		}
		t.Cleanup(rw.Stop)
		if !rw.IsPassthrough() {
			t.Fatalf("expected passthrough mode")
		}
		t.Setenv("CACHE_ENABLED", "true")
		cache.SetGlobal(rw)
		t.Cleanup(func() { cache.SetGlobal(nil) })

		if got, st := GetFromInformer(serveTestGVR, "default", "alpha"); st != cache.ObjectUnknown || got != nil {
			t.Fatalf("want Unknown, got state=%d obj=%v", st, got)
		}
	})

	t.Run("gvr without a synced informer", func(t *testing.T) {
		heldUnstrippedWatcher(t)
		other := schema.GroupVersionResource{Group: "nope.example.io", Version: "v1", Resource: "nopes"}
		if got, st := GetFromInformer(other, "default", "alpha"); st != cache.ObjectUnknown || got != nil {
			t.Fatalf("want Unknown, got state=%d obj=%v", st, got)
		}
	})

	t.Run("registered gvr never started", func(t *testing.T) {
		t.Setenv("CACHE_ENABLED", "true")
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(serveTestScheme(), serveTestListKinds())
		rw, err := cache.NewResourceWatcher(context.Background(), dyn)
		if err != nil {
			t.Fatalf("NewResourceWatcher: %v", err)
		}
		t.Cleanup(func() { rw.Stop(); time.Sleep(50 * time.Millisecond) })
		cache.SetGlobal(rw)
		t.Cleanup(func() { cache.SetGlobal(nil) })
		if got, st := GetFromInformer(serveTestGVR, "default", "alpha"); st != cache.ObjectUnknown || got != nil {
			t.Fatalf("want Unknown, got state=%d obj=%v", st, got)
		}
	})
}
