package cache

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ObjectPresence is what one informer-indexer read can say about an object.
type ObjectPresence uint8

const (
	// ObjectUnknown: the indexer is not authoritative for the GVR (nil or
	// passthrough watcher, not registered, not synced, watch broken, type
	// unconfirmed), or the slot cannot be rendered faithfully. Nothing is
	// known about the object; callers must act neither on a presence nor on an
	// absence.
	ObjectUnknown ObjectPresence = iota
	// ObjectPresent: the informer is servable and its indexer holds the object.
	ObjectPresent
	// ObjectAbsent: the informer is servable and its indexer does not hold the
	// object. This is the same fact the dep tracker's GONE verdict derives
	// (probeObjectState == objAbsent).
	ObjectAbsent
)

// LiveObject reads (gvr, namespace, name) from the in-process informer
// indexer, in one rw.mu hold, and returns it with the presence verdict. The
// object may be the shared informer-store pointer (a stored Unstructured is
// returned as is, as GetObject does): the caller must DeepCopy before it
// mutates or retains it.
//
// It is the background paths' counterpart of GetObject and shares its gate
// (servableLocked) and its slot renderer, with two differences: an absent
// object is reported as ObjectAbsent rather than as a miss, and a GVR that is
// not servable is reported as ObjectUnknown rather than as a miss. It NEVER
// reaches the apiserver: passthrough mode (where GetObject would issue a live
// GET) answers ObjectUnknown, as probeObjectState does.
//
// The returned object is NOT stripped; objects.GetFromInformer copies and
// applies the serve strips so the background read and the customer read agree.
func (rw *ResourceWatcher) LiveObject(gvr schema.GroupVersionResource, namespace, name string) (*unstructured.Unstructured, ObjectPresence) {
	if rw == nil || rw.mode == modePassthrough {
		return nil, ObjectUnknown
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	gi, ok := rw.servableLocked(gvr)
	if !ok {
		return nil, ObjectUnknown
	}
	key := name
	if namespace != "" {
		key = namespace + "/" + name
	}
	obj, exists, err := gi.Informer().GetIndexer().GetByKey(key)
	if err != nil {
		return nil, ObjectUnknown
	}
	if !exists {
		return nil, ObjectAbsent
	}
	uns, ok := storeItemToUnstructured(obj)
	if !ok {
		return nil, ObjectUnknown
	}
	return uns, ObjectPresent
}
