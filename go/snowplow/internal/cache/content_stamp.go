// content_stamp.go — #765 option A: the content stamp.
//
// THE COST IT REMOVES (#606 run 8, architect-623 on #765). Every refresher
// re-resolve whose trigger set held a content cell's GVR discarded that shared,
// identity-free cell and re-filled it (apistageContentServe's R1 content-shield,
// forceContentMiss). N dependent cells refreshed after ONE change therefore meant
// up to N re-fills of the same list — at 50K objects ~3.4 s each, about 2.3 of
// the ~3.2 busy cores in run 8's no-load window.
//
// THE RULE. The R1 shield exists so that a refreshed cell is never derived from
// a snapshot OLDER than the change that triggered its refresh. A content cell
// therefore carries the dep-event seq its read started at (ResolvedEntry.
// ContentAsOf — the fill flight's #375 content-sink startSeq), and a refresher
// re-resolve carries the dep-event seq at its dequeue (RefreshTriggerAsOf). The
// cell is re-filled only when it might be older than a trigger it consumed;
// otherwise it is reused (ContentStampCovers).
//
// WHY THE DEQUEUE SEQ BOUNDS EVERY CONSUMED TRIGGER. A trigger GVR reaches the
// key's trigger set only through a dirty-mark (OnObjectEvent, the type-level
// handlers) or a #375 remark, and every one of them advances depEventSeq BEFORE
// the fan-out that merges the trigger (R2, Store-before-mark). The dequeue reads
// depEventSeq AFTER its LoadAndDelete of the set, so every trigger it consumed
// came from an event whose seq is ≤ that value. And R1 — the bump runs only in
// the post-indexer handler — means a read that started at seq ≥ s sees event s.
//
// Events AFTER the dequeue are not this refresh's obligation: they re-mark the
// key (another dequeue), and the outer resolve's #375 Put-check remarks a Put
// that raced them. Nothing about that changes here.
//
// EVERY READER, NOT ONLY THE REFRESHER (#1928). An answer that is stored for the first
// time after a change is never marked by that change. If it was built from a copy read
// before the change, nothing corrects it. So a request, a prewarm and a refresh that
// something else triggered take a plain copy only while its object (or list) has not
// changed since the copy was read (AcceptContentCopy). Their clock is the start of the
// resolve that stored the copy, which every write of a content copy records
// (putPreamble) and which lies before its read. It is not ContentAsOf: that one also says
// whether a refresh may keep the copy, and stays unknown for copies a refresh must
// replace. A list that follows events (list_cell.go) is brought up to date for every
// reader instead.
package cache

import (
	"context"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

type ctxKeyRefreshTriggerAsOfType struct{}

var ctxKeyRefreshTriggerAsOf = ctxKeyRefreshTriggerAsOfType{}

// withRefreshTriggerAsOf stamps the dequeue's dep-event seq on a refresher
// re-resolve ctx (#765). Set ONLY by processNext, right after the trigger set
// was consumed.
func withRefreshTriggerAsOf(ctx context.Context, seq uint64) context.Context {
	if ctx == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyRefreshTriggerAsOf, seq)
}

// RefreshTriggerAsOf returns the dep-event seq this refresher re-resolve must be
// at least as fresh as (#765): every trigger in its set came from an event at or
// before it. A ctx the refresher's dequeue did not stamp (a test, any other
// caller of WithRefreshTriggerGVR[s]) gets the CURRENT seq — later, so stricter:
// it can only cause a re-fill the stamp would have avoided, never a reuse it
// would have refused.
func RefreshTriggerAsOf(ctx context.Context) uint64 {
	if ctx != nil {
		if v, ok := ctx.Value(ctxKeyRefreshTriggerAsOf).(uint64); ok {
			return v
		}
	}
	return depEventSeq.Load()
}

// ContentStampCovers reports whether a content cell whose read started at dep-event
// seq asOf may serve a refresher re-resolve that must be fresh as of need, for the
// cell's own coordinate (gvr, namespace, name; name "" = the LIST). True iff asOf is
// known (non-zero) and either
//
//	(a) asOf >= need — the read started after every trigger the refresh consumed
//	    was indexed; or
//	(b) the coordinate saw NO event since asOf — its bucket (or, cold, its GVR
//	    floor: the #375 fix-ii test the Put-check and the #710 join rule use) has
//	    not moved, and no type-level event on the GVR happened since asOf (a
//	    listOnly type event leaves a GET cell's bucket untouched).
//
// asOf == 0 means "unknown" (a cell no fill leader stored): never covered, the
// pre-#765 forced re-fill. Uniform over every GVR — no resource special case.
func ContentStampCovers(gvr schema.GroupVersionResource, namespace, name string, asOf, need uint64) bool {
	if asOf == 0 {
		return false
	}
	if asOf >= need {
		return true
	}
	if ContentCoordinateMovedSince(gvr, namespace, name, asOf) {
		return false
	}
	return Deps().gvrLastTypeBumpSeq(gvr) <= asOf
}

// AcceptContentCopy reports whether a plain content copy still holds what its object (gvr,
// namespace, name; name "" = the list) is now: nothing has changed since the resolve that
// stored it began. A copy that recorded no beginning is not accepted.
//
// An accepted copy sets the floor its reader's own write is checked against (NoteContentAsOf).
func AcceptContentCopy(ctx context.Context, e *ResolvedEntry, gvr schema.GroupVersionResource, namespace, name string) bool {
	if e == nil || !e.hasResolveStart || ContentCoordinateMovedSince(gvr, namespace, name, e.resolveStart) ||
		ContentTypeChanged(e, gvr) {
		return false
	}
	NoteContentAsOf(ctx, gvr, namespace, name, e.resolveStart)
	return true
}

// ContentTypeChanged reports whether e's type went away, or came, after the resolve that
// stored e began. For a type that went away e is no input for anybody, also not for a
// customer who may be shown an old copy that is about to be replaced (#710): its refresh is
// answered from the type's informer, which is gone, so the replacement never comes (#1921).
func ContentTypeChanged(e *ResolvedEntry, gvr schema.GroupVersionResource) bool {
	return e != nil && Deps().gvrLastTypeBumpSeq(gvr) > e.resolveStart
}

// NoteContentAsOf tells the resolves of ctx that what they read for (gvr, namespace,
// name) is as old as asOf, although they began later. Their write is then refreshed after
// any event since asOf, not only after one since their own beginning (depGenSink.asOf).
//
// It matters for the moment in which an event has its number and has not reached its
// object's bucket yet (bumpCoordinateGen). A resolve that begins then has the event's own
// number as its beginning: it can still accept a copy from before the event, and its write
// would not count the event as later.
func NoteContentAsOf(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string, asOf uint64) {
	if name == "" {
		name = listWildcard
	}
	noteCopyAge(ctx, DepKey{GVR: gvr, Namespace: namespace, Name: name}, asOf)
}

func noteCopyAge(ctx context.Context, dk DepKey, asOf uint64) {
	for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
		s.mu.Lock()
		if cur, ok := s.asOf[dk]; !ok || asOf < cur {
			if s.asOf == nil {
				s.asOf = make(map[DepKey]uint64, 1)
			}
			s.asOf[dk] = asOf
		}
		s.mu.Unlock()
	}
}

// CopyAges is how old the copies were that a resolve was built from, for those of its
// dependencies whose copy was read before the resolve began (NoteContentAsOf). A resolve
// memo keeps it with the answer: the answer's own stamp says only when the resolve began.
// Immutable; nil means none.
type CopyAges struct {
	deps []DepKey
	asOf []uint64
}

// CopyAgesFromContext collects the ages noted on ctx's resolve for deps that lie before
// stamp. deps are the answer's own; the resolve around it may have noted others.
func CopyAgesFromContext(ctx context.Context, deps []DepKey, stamp uint64) *CopyAges {
	s := depGenSinkFromContext(ctx)
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var a *CopyAges
	for _, dk := range deps {
		if asOf, ok := s.asOf[dk]; ok && asOf < stamp {
			if a == nil {
				a = &CopyAges{}
			}
			a.deps, a.asOf = append(a.deps, dk), append(a.asOf, asOf)
		}
	}
	return a
}

// moved reports whether one of the dependencies has changed since its copy was read.
func (a *CopyAges) moved() bool {
	if a == nil {
		return false
	}
	for i, dk := range a.deps {
		if Deps().depMovedSince(dk, a.asOf[i]) {
			return true
		}
	}
	return false
}

// replay notes the ages on the resolves of ctx, which take the answer over.
func (a *CopyAges) replay(ctx context.Context) {
	if a == nil {
		return
	}
	for i, dk := range a.deps {
		noteCopyAge(ctx, dk, a.asOf[i])
	}
}

// gvrLastTypeBumpSeq returns the seq of the last type-level event on gvr, 0 when
// none (#765).
func (d *DepTracker) gvrLastTypeBumpSeq(gvr schema.GroupVersionResource) uint64 {
	if d == nil {
		return 0
	}
	if v, ok := d.gvrLastTypeBump.Load(gvr); ok {
		return v.(*atomic.Uint64).Load()
	}
	return 0
}
