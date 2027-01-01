package dispatchers

// live_widget_testing_859_test.go — #859: the seed reads a widget from the live
// informer (liveWidget), so a hermetic test that seeds a widget must put that
// widget where the read finds it. liveWidgetReadFn is answered here from a
// process-wide fake informer store first, and from the real informer
// (objects.GetFromInformer, the production read) when the store holds nothing
// for the coordinate, so a harness that stands a real watcher up keeps using
// it. A test that needs a coordinate to be GONE deletes it from the store AND
// must not have it in a real informer.

import (
	"sync"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type fakeInformerStore struct {
	mu     sync.Mutex
	m      map[string]*unstructured.Unstructured
	absent map[string]bool // coordinates the fake reports ObjectAbsent for
	reads  int
}

var fakeInformer = &fakeInformerStore{m: map[string]*unstructured.Unstructured{}, absent: map[string]bool{}}

func init() {
	liveWidgetReadFn = fakeInformer.read
	liveWidgetLookFn = fakeInformer.look
}

func (f *fakeInformerStore) read(gvr schema.GroupVersionResource, ns, name string) (*unstructured.Unstructured, cache.ObjectPresence) {
	f.mu.Lock()
	f.reads++
	k := navWidgetCoordKey(gvr, ns, name)
	w, ok := f.m[k]
	gone := f.absent[k]
	f.mu.Unlock()
	if gone {
		return nil, cache.ObjectAbsent
	}
	if ok {
		return w.DeepCopy(), cache.ObjectPresent
	}
	return objects.GetFromInformer(gvr, ns, name)
}

// look is read as production's look is: without a copy.
func (f *fakeInformerStore) look(gvr schema.GroupVersionResource, ns, name string) (*unstructured.Unstructured, cache.ObjectPresence) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := navWidgetCoordKey(gvr, ns, name)
	if f.absent[k] {
		return nil, cache.ObjectAbsent
	}
	if w, ok := f.m[k]; ok {
		return w, cache.ObjectPresent
	}
	return cache.Global().LiveObject(gvr, ns, name)
}

// putLive makes w the object the informer holds for its coordinate (a CR edit
// is putLive again with the new object).
func putLive(gvr schema.GroupVersionResource, w *unstructured.Unstructured) {
	fakeInformer.mu.Lock()
	k := navWidgetCoordKey(gvr, w.GetNamespace(), w.GetName())
	fakeInformer.m[k] = w.DeepCopy()
	delete(fakeInformer.absent, k)
	fakeInformer.mu.Unlock()
}

// deleteLive makes the fake informer a servable one that no longer holds the
// coordinate.
func deleteLive(gvr schema.GroupVersionResource, ns, name string) {
	fakeInformer.mu.Lock()
	k := navWidgetCoordKey(gvr, ns, name)
	delete(fakeInformer.m, k)
	fakeInformer.absent[k] = true
	fakeInformer.mu.Unlock()
}

// liveEntry is what the walk harvests for w, with w live in the fake informer:
// the coordinate entry a seed resolves by reading the object back.
func liveEntry(w *unstructured.Unstructured, gvr schema.GroupVersionResource, pg prewarmPagination) navWidgetEntry {
	putLive(gvr, w)
	return navWidgetEntry{GVR: gvr, Namespace: w.GetNamespace(), Name: w.GetName(), Pagination: pg}
}

// liveObj is the widget the fake informer holds for an entry's coordinate.
func liveObj(e navWidgetEntry) *unstructured.Unstructured {
	w, _ := fakeInformer.read(e.GVR, e.Namespace, e.Name)
	if w == nil {
		w = &unstructured.Unstructured{Object: map[string]any{}}
	}
	return w
}

// harvestEntry harvests the coordinate an entry names (the entry is already
// live in the fake informer: liveEntry put it there).
func harvestEntry(h *navWidgetHarvester, e navWidgetEntry) {
	w := &unstructured.Unstructured{}
	w.SetNamespace(e.Namespace)
	w.SetName(e.Name)
	h.harvestNavWidget(w, e.GVR, e.Pagination)
}

// harvestLive is harvestNavWidget with the widget live in the fake informer.
func harvestLive(h *navWidgetHarvester, w *unstructured.Unstructured, gvr schema.GroupVersionResource, pg prewarmPagination) {
	putLive(gvr, w)
	h.harvestNavWidget(w, gvr, pg)
}
