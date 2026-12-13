package cache

// unserved_group_answer.go — #1817: a read of a resource at an API
// group/version the apiserver does not serve is answered, not dialled, and the
// answer is re-resolved when the group/version appears.
//
// THE ANSWER. The apiserver answers a path no API it serves handles with a 404
// ("the server could not find the requested resource"). That is a fact about
// the cluster, not a transient failure: every dial of it until the
// group/version is served gets the same answer. AnswerUnservedGroup is the
// decision the stage resolver reads before it dials. It holds only on a FRESH,
// SUCCESSFUL ServerGroups list (read within servedGroupsMemoTTL, and not
// invalidated since) that does not serve the path's group, or serves the group
// only at other versions. Anything else is uncertainty, and uncertainty is
// never absence: the core group, a discovery client without ServerGroups, no
// list yet, a list that aged out (even when its re-read failed: #119 keeps
// reading it, this answer does not), a group listed without versions — the
// read is dialled as before.
//
// NEVER WAITS. The decision reads the published list and returns. When that
// list is not fresh it starts the one discovery read (joining the read in
// flight, if any) and answers "dial". So a dispatch never waits on discovery,
// and a discovery brownout never queues dispatches behind it (review B1).
//
// THE RE-RESOLVE. The resolver records an answer it actually used
// (NoteUnservedAnswer, after the requester's authorization); the stage's
// dependency edge on the GVR was recorded before its dispatch. Every
// successful discovery read takes the answers whose group/version it now
// serves out of the registry and dirty-marks every cell with an edge on them
// (DepTracker.OnResourceTypeServed) — whatever made it appear: a CRD the
// bridge saw, an APIService, anything else. The marks run on the discovery
// read's own goroutine, never on a resolver's (review N2). Discovery is read:
//
//   - by any decision or #119 check that finds the list not fresh;
//   - by the CRD lifecycle bridge, which invalidates the list before it runs
//     discovery and then observes it (InvalidateServedGroupsMemo,
//     ObserveServedGroups);
//   - by the discovery refresher (RefreshDiscovery), at boot and then on its
//     existing cadence while any answer is held — so a group that appears with
//     no CRD event and no reader still reaches the cells that hold its 404.
//
// An answer noted after the read that serves its group already drained the
// registry (the decision used an older list) starts one more read, which
// takes it at once. Its Put is then re-marked by the #375 guard (the type
// bump moves the GVR's floor), or its stored cell is marked.
//
// THE REGISTRY holds one entry per resource (GVR) whose not-served answer a
// resolve recorded for an allowed read; a deny or an undecided authorization
// records nothing. An entry leaves when its group/version is served. It holds
// no identity. It is not bounded by the RESTAction definitions: a templated
// path can name any group, so the entries are bounded by the distinct
// unserved GVRs that authorized reads named since they last appeared.

import (
	"context"
	"log/slog"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// unservedAnswered is the registry. Guarded by unservedMu, under which a
// successful discovery read is also published and drained, so a noted answer
// and a read are ordered: the read either drains it, or was published first
// and the note sees the group served.
var unservedAnswered = map[schema.GroupVersionResource]struct{}{}

// AnswerUnservedGroup reports whether a read of gvr is answered by the
// apiserver's "not served" 404 without a dial: the cache is on, gvr's group is
// not the core group, and a fresh, successful ServerGroups list does not serve
// gvr's group/version. It registers nothing (NoteUnservedAnswer does, once the
// answer is used) and never waits: a list that is not fresh starts the one
// discovery read and answers false.
//
// #443 / review N1: an inert (dry-run) resolve only reads the published list:
// it starts no discovery read, so it refreshes, drains and marks nothing.
func AnswerUnservedGroup(ctx context.Context, gvr schema.GroupVersionResource) bool {
	if gvr.Group == "" || Disabled() {
		return false
	}
	lister, ok := globalServedGroupsLister()
	if !ok {
		return false
	}
	if v := servedView.Load(); v.fresh() {
		return !v.serves(gvr.Group, gvr.Version)
	}
	if !Inert(ctx) {
		startServedGroupsRead(lister)
	}
	return false
}

// NoteUnservedAnswer registers gvr as answered "not served" by a resolve that
// recorded the answer, so the group/version's appearance dirty-marks it. A
// no-op for an inert resolve (it stores no cell to re-resolve).
func NoteUnservedAnswer(ctx context.Context, gvr schema.GroupVersionResource) {
	if Inert(ctx) || gvr.Group == "" {
		return
	}
	lister, ok := globalServedGroupsLister()
	if !ok {
		return
	}
	unservedMu.Lock()
	unservedAnswered[gvr] = struct{}{}
	v := servedView.Load()
	appearedSince := v != nil && v.serves(gvr.Group, gvr.Version)
	unservedMu.Unlock()
	if appearedSince {
		// The read that serves it was published before this note: one more
		// read takes the entry and marks it (on its own goroutine).
		startServedGroupsRead(lister)
	}
}

// InvalidateServedGroupsMemo makes the published list not fresh (it is kept,
// so #119 still reads it when its re-read fails): the next decision answers
// "dial" and starts a read, the next #119 check waits for a read started after
// this call. The CRD lifecycle bridge calls it before discovery, so neither the
// #119 registration gate nor an absence answer reads a list older than the CRD
// event.
func InvalidateServedGroupsMemo() {
	servedGen.Add(1)
}

// ObserveServedGroups re-reads ServerGroups now when an absence answer is
// held (or no list was ever read), waits for the read, and for the dirty-marks
// of the answers it found served. A no-op, with no discovery call, otherwise.
// Called by the CRD lifecycle bridge.
func ObserveServedGroups() {
	lister, ok := globalServedGroupsLister()
	if !ok {
		return
	}
	observeServedGroups(lister)
}

// observeServedGroups is ObserveServedGroups with the lister given; the
// discovery refresher calls it with its own client.
func observeServedGroups(lister serverGroupsLister) {
	unservedMu.Lock()
	held := len(unservedAnswered) > 0
	unservedMu.Unlock()
	if !held && servedView.Load() != nil {
		return
	}
	awaitServedGroupsRead(lister, servedGen.Load(), true)
}

// takeServedAnswersLocked removes from the registry, and returns, every GVR
// whose group/version v serves. Caller holds unservedMu.
func takeServedAnswersLocked(v *servedGroupsView) []schema.GroupVersionResource {
	var out []schema.GroupVersionResource
	for gvr := range unservedAnswered {
		if v.serves(gvr.Group, gvr.Version) {
			out = append(out, gvr)
			delete(unservedAnswered, gvr)
		}
	}
	return out
}

// markGroupsServed dirty-marks every cell with an edge on each GVR. Runs on the
// discovery read's goroutine with no lock held: the mark fan-out takes the dep
// tracker's own locks.
func markGroupsServed(gvrs []schema.GroupVersionResource) {
	for _, gvr := range gvrs {
		marked := Deps().OnResourceTypeServed(gvr)
		slog.Info("cache.discovery.unserved_answer_served",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.Int("l1_keys_dirty_marked", marked),
			slog.String("effect", "#1817: the resource is served now; every cell that held the apiserver's "+
				"not-served 404 for it is dirty-marked and re-resolves"),
		)
	}
}

// globalServedGroupsLister is the process watcher's discovery client as a
// ServerGroups lister: false with the cache off or passthrough, no watcher, or
// a discovery client without ServerGroups (fail-safe open).
func globalServedGroupsLister() (serverGroupsLister, bool) {
	rw := Global()
	if rw == nil || rw.mode == modePassthrough {
		return nil, false
	}
	rw.mu.RLock()
	disco := rw.disco
	rw.mu.RUnlock()
	lister, ok := disco.(serverGroupsLister)
	if !ok || lister == nil {
		return nil, false
	}
	return lister, true
}
