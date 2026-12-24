// shared_list_read.go — #2018: one read of a list in all namespaces, on behalf of
// calls that each read one namespace of it.
//
// The resolve depends on the namespaces it named, not on the whole list. Its own edges
// say so already (they are recorded per call). But a content read also leaves the
// coordinate it read on the resolve's sink, and the check after the Put compares every
// coordinate on the sink: with the whole list there, a write in ANY namespace during the
// resolve would refresh the cell. So the shared read gets a sink of its own, not chained
// to the resolve's, and NoteFor carries over what the resolve must know, for the one
// namespace a call reads:
//
//   - the coordinate, so a write in it during the resolve is seen after the Put;
//   - the age of the copy that was read (#1928), so a write since that copy is seen too;
//   - the cell that was served (#643);
//   - that the type cannot be watched (#1921): what the resolve stores is then untracked.

package cache

import (
	"context"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// SharedListRead is what one shared read left on its own sink.
type SharedListRead struct{ sink *depGenSink }

// BeginSharedListRead returns the context the shared read runs under. What the read
// starts from there (a content fill, its Put) is guarded as under any other resolve.
func BeginSharedListRead(ctx context.Context) (context.Context, *SharedListRead) {
	s := &depGenSink{startSeq: depEventSeq.Load()}
	return context.WithValue(ctx, ctxKeyDepGenSink, s), &SharedListRead{sink: s}
}

// NoteFor notes on ctx's resolve, and on those around it, that it used the objects of
// namespace out of the shared read of gvr. Call it when the read is over. Nothing is
// noted for a dry run.
func (r *SharedListRead) NoteFor(ctx context.Context, gvr schema.GroupVersionResource, namespace string) {
	if r == nil || Inert(ctx) {
		return
	}
	whole := DepKey{GVR: gvr, Name: listWildcard}
	part := DepKey{GVR: gvr, Namespace: namespace, Name: listWildcard}
	r.sink.mu.Lock()
	asOf, aged := r.sink.asOf[whole]
	served := append([]ServedCell(nil), r.sink.served...)
	r.sink.mu.Unlock()
	unwatched := r.sink.edgeDropped.Load()

	for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
		s.mu.Lock()
		s.addDepLocked(part)
		s.mu.Unlock()
		if unwatched {
			s.edgeDropped.Store(true)
		}
	}
	if aged {
		noteCopyAge(ctx, part, asOf)
	}
	for _, c := range served {
		noteServedCellBody(ctx, c.Key, c.PutSeq, c.BodySeq, part)
	}
}
