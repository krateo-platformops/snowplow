// gone_type.go: the content copies of a type that is known to be gone leave the store.
//
// A content copy is refreshed from its type's informer. Once the type is taken away, the
// informer is too: no refresh of the copy can succeed, and no reader takes it any more
// (ContentTypeChanged). Without a rule for it the copy was tried again until its budget was
// used up, and again in every pass of the reaper (#316) while it counted as read lately.
//
// GONE is what snowplow found out itself: the CRD was deleted, or the CRD no longer serves
// the version (OnResourceTypeRemoved). A refused LIST, a discovery that failed or came back
// incomplete, or a broken watch do not say it, and such copies keep their retries. The next
// event of a CRD that serves the version ends it. So does an informer that can answer: then
// the type is there, whoever serves it now.
//
// WHERE THEY LEAVE. Taking the type away marks everything that depends on it, its copies
// too. The refresher drops such a copy when its turn comes, instead of refreshing it. That
// is the one place every way leads to: the mark, a retry that waits, the reaper's pass. A
// type that is back by then keeps its copies, which are refreshed as always. The answers
// built from the copy are marked on their own, by their own dependency on the type.
//
// NO COPY COMES BACK (PutContentIfGen). A fill that read the informer before the type went
// is not stored after it. If the type goes while the fill is being stored, the fill or
// OnResourceTypeRemoved marks the copy: the type is noted as gone before its sequence moves,
// and the fill compares the sequence once more after recording its dependency.
package cache

import (
	"context"
	"log/slog"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// typesServed notes that a CRD serves these types: none of them is gone.
func (d *DepTracker) typesServed(served []schema.GroupVersionResource) {
	if d == nil {
		return
	}
	for _, gvr := range served {
		d.goneTypes.Delete(gvr)
	}
}

// contentTypeGone reports whether in names a content copy whose type is known to be gone.
// Takes the watcher's lock: not to be called with the store's lock held.
func contentTypeGone(in *ResolvedKeyInputs) bool {
	if in == nil || in.CacheEntryClass != CacheEntryClassApistage {
		return false
	}
	gvr := schema.GroupVersionResource{Group: in.Group, Version: in.Version, Resource: in.Resource}
	_, gone := Deps().goneTypes.Load(gvr)
	return gone && !Global().IsServable(gvr)
}

// dropContentOfGoneType removes key's cell if it is still e and a content copy of a type
// that is gone. Its dependency records, its mark and its list cell go with it
// (removeElementLocked).
func (c *ResolvedCacheStore) dropContentOfGoneType(ctx context.Context, key string, e *ResolvedEntry) bool {
	if c == nil || e == nil || !contentTypeGone(e.Inputs) {
		return false
	}
	c.mu.Lock()
	el, ok := c.index[key]
	if !ok || el.Value.(*lruItem).entry != e {
		c.mu.Unlock()
		return false
	}
	c.removeElementLocked(el, absenceEvicted)
	c.mu.Unlock()
	slog.DebugContext(ctx, "cache.content_of_gone_type_dropped",
		slog.String("subsystem", "cache"),
		slog.String("key_hash", key),
	)
	return true
}
