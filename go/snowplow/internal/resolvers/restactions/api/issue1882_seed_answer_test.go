package api

// issue1882_seed_answer_test.go — #1882: the prewarm seed's question "is this type not
// served?" (#1858) gets the same answer as a stage, from what snowplow watches, and asks
// discovery only when that says nothing.

import (
	"context"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

func TestIssue1882_TheSeedReadsTheSameAnswer(t *testing.T) {
	crds := schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	apis := schema.GroupVersionResource{Group: "apiregistration.k8s.io", Version: "v1", Resource: "apiservices"}
	crd := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": gvr1858.Resource + "." + gvr1858.Group},
		"spec": map[string]any{"group": gvr1858.Group, "names": map[string]any{"plural": gvr1858.Resource, "kind": "Agent"},
			"versions": []any{map[string]any{"name": gvr1858.Version, "served": true}}},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "Established", "status": "True"}}}}}

	for _, tc := range []struct {
		name      string
		watched   bool
		objects   []runtime.Object
		notServed bool
		reads     int64
	}{
		{"not installed", true, nil, true, 0},
		{"installed, the object is missing", true, []runtime.Object{crd}, false, 0},
		{"not watched: discovery is asked", false, nil, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newWatcher677(t) // the environment and the RBAC list kinds; replaced just below
			resetPlurals1858(t)
			kinds := dispatchTestListKinds()
			kinds[crds], kinds[apis] = "CustomResourceDefinitionList", "APIServiceList"
			rw, err := cache.NewResourceWatcher(context.Background(),
				dynamicfake.NewSimpleDynamicClientWithCustomListKinds(dispatchTestScheme(), kinds, tc.objects...))
			if err != nil {
				t.Fatalf("NewResourceWatcher: %v", err)
			}
			t.Cleanup(rw.Stop)
			cache.SetGlobal(rw)
			if tc.watched {
				for _, gvr := range []schema.GroupVersionResource{crds, apis} {
					rw.EnsureResourceType(gvr)
					for end := time.Now().Add(10 * time.Second); !rw.IsServable(gvr); time.Sleep(5 * time.Millisecond) {
						if time.Now().After(end) {
							t.Fatalf("SETUP: %s is not watched", gvr.Resource)
						}
					}
				}
			}
			rc, reads := discoveryFake(t, "/apis/agents.example.io/v1alpha2", 404, notFoundStatus1858)
			failed := notServedCandidateOf(rc, gvr1858, readNotFound1858())
			if got := NotServedAnswer(context.Background(), failed); got != tc.notServed {
				t.Errorf("RED #1882: not served = %v, want %v", got, tc.notServed)
			}
			if n := reads.Load(); n != tc.reads {
				t.Errorf("RED #1882: discovery was asked %d times, want %d", n, tc.reads)
			}
		})
	}
}
