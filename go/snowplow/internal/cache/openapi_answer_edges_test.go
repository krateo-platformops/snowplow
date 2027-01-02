package cache

// openapi_answer_edges_test.go: a change that comes while a key has lost its edges, and what
// many CRDs in one version cost.

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// A page is being computed from the old CRD, and another request for the same page ends
// without storing and takes the page's edges away. The CRD changes just then. The page is
// stored before the event is worked on, and must be marked by it: no later event comes.
func TestOpenAPIAnswer_AChangeWhileTheEdgesAreAway(t *testing.T) {
	gv := schema.GroupVersion{Group: "kagent.dev", Version: "v1"}
	for _, tc := range []struct {
		name   string
		others func(d *DepTracker)
	}{
		{"nobody asks for anything of the CRD", func(*DepTracker) {}},
		{"somebody asks whether its type is installed", func(d *DepTracker) {
			d.RecordInstall(context.Background(), "other", answer1882Type)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			CompleteRBACSnapshotForTest(t)
			d, crd := openAPIReset(t)
			store := newResolvedCache(1_000, 1<<30, time.Hour)
			d.SetStore(store)
			marks := 0
			d.SetRefreshHook(func(key string, _ schema.GroupVersionResource) {
				if key == "page" {
					marks++
				}
			})
			tc.others(d)
			base := openAPIEdit(func(map[string]any) {})
			changed := openAPIEdit(func(o map[string]any) { openAPIVersion(o, 0)["schema"] = openAPISchema("a") })

			// 1. Request A notes its dependency and reads the old CRD.
			a := WithL1KeyContext(context.Background(), "page")
			gen := store.CaptureGen("page")
			d.RecordOpenAPI(a, "page", gv)
			// 2. Request B for the same page ends without storing.
			b := WithL1KeyContext(context.Background(), "page")
			d.RecordOpenAPI(b, "page", gv)
			d.ReleaseUnstored(b, "page")
			if openAPIAsked(crdGVR, crd) {
				t.Fatal("SETUP: request B left the edges of the page")
			}
			// 3. The CRD changes. Its event waits in the queue.
			moved := installAnswerMoved(crdGVR, crd, base, changed)
			// 4. A is stored, and its edges are back.
			if !store.putIfGen(a, "page", &ResolvedEntry{RawJSON: []byte(`{"from":"the old CRD"}`)}, gen) {
				t.Fatal("SETUP: request A was not stored")
			}
			if !openAPIAsked(crdGVR, crd) || marks != 0 {
				t.Fatalf("SETUP: the page's edges are back: %v, and it has %d marks", openAPIAsked(crdGVR, crd), marks)
			}
			// 5. The event is worked on.
			d.onObjectEventMasked(crdGVR, "", crd, objExists, nil, moved)
			if marks == 0 {
				t.Errorf("RED: the stored page is made from the old CRD, and the change gave it no mark")
			}
		})
	}
}

// costCRD is a CRD as the informer stores it, with 50 fields; last is the name of one of them.
func costCRD(t *testing.T, i int, last string) (name string, stored any) {
	t.Helper()
	props := map[string]any{last: map[string]any{"type": "string"}}
	for f := range 49 {
		props[fmt.Sprintf("field%d", f)] = map[string]any{"type": "string", "description": strings.Repeat("what it is for ", 5), "default": "x"}
	}
	plural, kind := fmt.Sprintf("things%d", i), fmt.Sprintf("Thing%d", i)
	names := map[string]any{"plural": plural, "singular": strings.ToLower(kind), "kind": kind, "listKind": kind + "List"}
	name = plural + ".cost.example.com"
	o, err := newBytesObject(&unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "metadata": map[string]any{"name": name},
		"spec": map[string]any{"group": "cost.example.com", "scope": "Namespaced", "names": names,
			"versions": []any{map[string]any{"name": "v1", "served": true, "storage": true,
				"subresources": map[string]any{"status": map[string]any{}},
				"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "properties": map[string]any{
					"spec": map[string]any{"type": "object", "properties": props}}}}}}},
		"status": map[string]any{"acceptedNames": names, "conditions": []any{
			map[string]any{"type": "NamesAccepted", "status": "True"}, map[string]any{"type": "Established", "status": "True"}}}}})
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	return name, o
}

// Each CRD of one version changes once, one after the other, and a page reads the document
// after each change. That every read has the change is the verdict. What it costs is written
// down, without a mark, and for many CRDs only where SNOWPLOW_OPENAPI_COST is set: it takes
// minutes.
func TestOpenAPIAnswer_WhatManyCRDsCost(t *testing.T) {
	sizes := []int{3}
	if os.Getenv("SNOWPLOW_OPENAPI_COST") != "" {
		sizes = []int{20, 300}
	}
	gv := schema.GroupVersion{Group: "cost.example.com", Version: "v1"}
	for _, n := range sizes {
		d, _ := openAPIReset(t)
		d.RecordOpenAPI(t.Context(), "page", gv)
		objs, crds := map[string]any{}, map[string]*installFact{}
		read := func(name string) {
			fact, ok := factOfObject(crdGVR, name, objs[name])
			if !ok {
				t.Fatalf("SETUP: %s can't be read", name)
			}
			crds[name] = fact
		}
		for i := range n {
			name, o := costCRD(t, i, "before")
			objs[name] = o
			read(name)
		}
		began := time.Now()
		first, state := openAPIDocumentOf(t.Context(), gv, crds)
		once := time.Since(began)
		if state != Installed {
			t.Fatalf("RED: %d CRDs give no document", n)
		}
		var handler, build, longest time.Duration
		var start, end runtime.MemStats
		runtime.ReadMemStats(&start)
		for i := range n {
			field := fmt.Sprintf("changedIn%d", i)
			name, o := costCRD(t, i, field)
			began = time.Now()
			moved := installAnswerMoved(crdGVR, name, objs[name], o) // what the informer's handler does
			handler += time.Since(began)
			if got := takeOpenAPICoordinates(name, moved); !reflect.DeepEqual(got, []string{"v1.cost.example.com"}) {
				t.Fatalf("RED: the change of %s changed the documents %v", name, got)
			}
			objs[name] = o
			read(name)
			began = time.Now()
			raw, state := openAPIDocumentOf(t.Context(), gv, crds)
			took := time.Since(began)
			build, longest = build+took, max(longest, took)
			if state != Installed || !bytes.Contains(raw, []byte(`"`+field+`"`)) {
				t.Fatalf("RED: the document does not have the change of %s", name)
			}
		}
		runtime.ReadMemStats(&end)
		per := func(all time.Duration) time.Duration {
			return (all / time.Duration(n)).Round(10 * time.Microsecond)
		}
		t.Logf("RUN openapi cost: %d CRDs of 50 fields in one version, each changed once: the document has %d KiB, the first build took %s; per change %s in the handler and %s for the build (longest %s), %d KiB allocated; all builds together %s",
			n, len(first)>>10, once.Round(10*time.Microsecond), per(handler), per(build), longest.Round(10*time.Microsecond), (end.TotalAlloc-start.TotalAlloc)/uint64(n)>>10, build.Round(time.Millisecond))
	}
}
