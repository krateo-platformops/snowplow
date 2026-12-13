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
// SUCCESSFUL discovery list (read within servedGroupsMemoTTL, and not
// invalidated since) that reports its failed versions and does not serve the
// path's group, or serves the group only at other versions with none of its
// versions failed. Anything else is uncertainty, and uncertainty is never
// absence: the core group, a discovery client without ServerGroups, no list
// yet, a list that aged out (even when its re-read failed: #119 keeps reading
// it, this answer does not), a group listed without versions, a list that
// cannot report failed versions (ServerGroups only), a group with a failed
// version (#1819 review SF1: aggregated discovery leaves a Stale version — its
// backend down, the apiserver answers 503 — out of the group's versions; see
// servedGroupsFailuresLister), a list the server sent in the legacy
// (unaggregated) format, which reports no failed version (round 3 SF-B), and
// a version the apiserver serves through a CRD the bridge has seen (round 3
// SF-A, round 4 SF-1/N-1: served in the CRD's spec, and its status says
// NamesAccepted or Established, the apiserver's own test before it serves a
// CRD; discovery lists the CRD only once Established, from its own queue, so
// the list can say "absent" after the apiserver serves it:
// crdDiscovery.apiserverServes) — the read is dialled as before. A CRD the
// apiserver does not serve (not accepted yet, or never: a names conflict)
// leaves the answer to the list: the apiserver answers it 404 too, and it is
// not dialled again and again.
//
// THIS DECISION NEVER WAITS. It reads the published list and returns. When
// that list is not fresh it starts the one discovery read and answers "dial";
// it starts one only if no read is in flight and none started within
// servedGroupsMemoTTL under the current generation (#1819 review SF2), so a
// failing discovery is not re-read once per decision. What a dispatch waited
// for before #1817 (the #119 registration's discovery wait, which still reads
// on every call that finds the list stale; a cluster-scope GET's scope
// lookup) is unchanged.
//
// THE RE-RESOLVE. The resolver notes an answer it actually used
// (NoteUnservedAnswer, after the requester's authorization) in the resolve's
// definite-answer sink, and the verdict-gated write that stores a cell
// holding it registers it for that cell's key (registerStoredUnserved,
// #1819 review round 6 SF-2); the stage's dependency edge on the GVR was
// recorded before its dispatch. Two signals
// take answers out of the registry and dirty-mark every cell with an edge on
// them (DepTracker.OnResourceTypeServed):
//
//   - a CRD event with which the apiserver starts serving a version (#1819
//     review round 4 SF-1): the status UPDATE that sets NamesAccepted or
//     Established, or an ADD that already carries it, or a spec UPDATE that
//     serves one more version. The CRD bridge records it
//     (recordServingVersions) and marks its held answers at once
//     (markAnswersNowServed), on a goroutine of its own; no discovery read
//     and no timer. Their re-resolve is dialled (the version is no longer
//     absent: apiserverServes), and a dialled 404 is not stored;
//   - every successful discovery read, for the answers whose group/version
//     it now serves — whatever made it appear: a CRD, an APIService,
//     anything else. The marks run on the discovery read's own goroutine,
//     never on a resolver's, and nothing else waits for them (#1819 review
//     round 3 SF-D).
//
// Discovery is read:
//
//   - by any decision or #119 check that finds the list not fresh;
//   - by the CRD lifecycle bridge, on a spec-changing event, which invalidates
//     the list before it runs discovery and then observes it
//     (InvalidateServedGroupsMemo, ObserveServedGroups) — without waiting and
//     without the prune below: the serial CRD worker goes on;
//   - by the discovery refresher (RefreshDiscovery), at boot and then on its
//     existing cadence while any answer is held — so a group that appears with
//     no CRD event and no reader still reaches the cells that hold its 404.
//     It does not wait either: its confirm pass runs while the read does.
//
// An answer registered after the read that serves its group was published, or
// after the CRD event that made the apiserver serve it (the decision came
// before either), is marked at once, on a goroutine of its own, and not held;
// concurrent late registrations of one resource share that goroutine
// (unservedLateMarks). The registration runs after the cell is stored, so
// the mark reaches the stored cell.
//
// THE REGISTRY holds one entry per resource (GVR) whose not-served answer a
// cell may hold, and only while one may (#1819 review N3, N6):
//
//   - an answer is registered only when a cell holding it is stored, and only
//     for a stored cell that holds an edge on the resource (a dirty-mark
//     reaches a cell through that edge, so without one there is nothing to
//     re-resolve). The Put-gate admits an answer only into an identity-bound
//     cell (DenialOnly), so an identity-free cell never registers one, and an
//     identity-bound cell always does, whatever identity the dial ran as
//     (#1819 review round 6 SF-2; it replaces the dispatch-ctx test of N3);
//   - an entry leaves when its group/version is served, or when no cell holds
//     an edge on its resource any more (the cell was evicted or re-resolved
//     without it): the refresher's observation drops it (pruneUnservedAnswers)
//     before it decides whether to read discovery. Only the refresher prunes
//     (#1819 review round 4 N-4): an entry no cell needs costs, until its
//     next tick, at most a discovery read a CRD event starts for it.
//
// An entry holds no identity. There is no cap: the entries are bounded by the
// resources cells hold edges on.

import (
	"context"
	"log/slog"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// unservedAnswered is the registry: each resource with the sequence of its
// last note (unservedNoteSeq), so a prune does not drop an entry noted after
// it looked at the edges. Guarded by unservedMu, under which a successful
// discovery read is also published and drained, so a noted answer and a read
// are ordered: the read either drains it, or was published first and the note
// sees the group served.
var (
	unservedAnswered = map[schema.GroupVersionResource]uint64{}
	unservedNoteSeq  uint64
	// unservedLateMarks holds the resources a late registration is marking
	// now (registerUnservedAnswer). A later late registration of the same
	// resource joins that mark instead of repeating its two forward-index
	// scans: its resolve
	// began before the decision that read the older list, which was before
	// the serving list was published, which was before the mark's goroutine
	// started — so the mark's type bump lands after that resolve began, and
	// the #375 guard re-marks its Put. Guarded by unservedMu.
	unservedLateMarks = map[schema.GroupVersionResource]struct{}{}
)

// AnswerUnservedGroup reports whether a read of gvr is answered by the
// apiserver's "not served" 404 without a dial: the cache is on, gvr's group is
// not the core group, and a fresh, successful discovery list that reports its
// failed versions does not serve gvr's group/version and has no failed version
// in gvr's group, and the apiserver does not serve gvr through a CRD the
// bridge has seen. It registers nothing (the write that stores a cell holding
// the answer does: registerStoredUnserved) and never waits: a list that is not fresh starts the one
// discovery read (spaced by servedGroupsMemoTTL) and answers false.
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
		return v.absent(gvr.Group, gvr.Version) && !crdDiscoverySingleton().apiserverServes(gvr)
	}
	if !Inert(ctx) {
		kickServedGroupsRead(lister)
	}
	return false
}

// NoteUnservedAnswer records that the resolve on ctx answered gvr "not
// served" without a dial: in the resolve's per-identity definite-answer sink,
// beside the bump that lets the Put-gate admit the cell (DenialOnly). It
// registers nothing itself (#1819 review round 6 SF-2): the gated write that
// stores a cell registers the answers its verdict carries
// (registerStoredUnserved). A no-op for an inert resolve (it stores no cell).
func NoteUnservedAnswer(ctx context.Context, gvr schema.GroupVersionResource) {
	if Inert(ctx) || gvr.Group == "" {
		return
	}
	PerIdentityForbiddenSinkFromContext(ctx).noteUnserved(gvr)
}

// registerStoredUnserved registers, for the cell key just stored, every "not
// served" answer its verdict carries. Only a denial-only store carries any,
// and the Put-gate admits one only into an identity-bound cell: so an answer
// is registered exactly when a cell that can be re-resolved holds it, whatever
// identity the dispatch ran as (#1819 review round 6 SF-2). Called by the
// verdict-gated writes (put_gated.go, ra_full_list_store.go) after they stored.
func registerStoredUnserved(v PutVerdict, key string) {
	if v.unserved == nil {
		return
	}
	for _, gvr := range v.unserved.gvrs {
		registerUnservedAnswer(key, gvr)
	}
}

// registerUnservedAnswer registers gvr as answered "not served" in the cell
// key, so the group/version's appearance dirty-marks it. A no-op with the
// cache off or passthrough, and for a key that holds no edge on gvr. When the
// published list already serves gvr, or the apiserver already serves it
// through a CRD (the read's or the CRD event's marks ran before this cell was
// stored), the cell is marked at once (on a goroutine of its own) and nothing
// is held (concurrent late registrations of one resource share one mark). One
// registry write under unservedMu; no scan of the registry.
func registerUnservedAnswer(key string, gvr schema.GroupVersionResource) {
	if gvr.Group == "" {
		return
	}
	if _, ok := globalServedGroupsLister(); !ok {
		return
	}
	if !Deps().keyHoldsEdgeOn(key, gvr) {
		return
	}
	unservedMu.Lock()
	if v := servedView.Load(); (v != nil && v.serves(gvr.Group, gvr.Version)) || crdDiscoverySingleton().apiserverServes(gvr) {
		// The read that serves it was published before this registration, or
		// the CRD event's record was stored before it (that event's
		// markAnswersNowServed takes unservedMu after the store, so it either
		// took this entry or this registration sees the record).
		_, marking := unservedLateMarks[gvr]
		if !marking {
			unservedLateMarks[gvr] = struct{}{}
		}
		unservedMu.Unlock()
		if !marking {
			goMark(func() { markLateNote(gvr) })
		}
		return
	}
	unservedNoteSeq++
	unservedAnswered[gvr] = unservedNoteSeq
	unservedMu.Unlock()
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

// ObserveServedGroups re-reads discovery when an absence answer is held (or
// no list was ever read): the read delivers the dirty-marks of the answers it
// finds served. A no-op, with no discovery call, otherwise. It never waits
// (#1819 review round 3 SF-D) and does not prune (round 4 N-4: it runs on the
// serial CRD worker; the refresher's tick prunes). Called by the CRD
// lifecycle bridge.
func ObserveServedGroups() {
	lister, ok := globalServedGroupsLister()
	if !ok {
		return
	}
	requestReadIfHeld(lister)
}

// observeServedGroups is the discovery refresher's observation, with its own
// client: it first drops the entries no cell needs (pruneUnservedAnswers),
// then reads as ObserveServedGroups does.
func observeServedGroups(lister serverGroupsLister) {
	pruneUnservedAnswers()
	requestReadIfHeld(lister)
}

// requestReadIfHeld requests a read under the current generation
// (requestServedGroupsRead: join, queue one more, or start) when an answer is
// held or no list was ever read, and returns.
//
// Not waiting loses nothing: the read publishes the list and delivers its
// marks on its own goroutine whoever started it, a caller that needs the list
// itself (#119) waits on its own, and a read in flight under an older
// generation is followed by one under the current one.
func requestReadIfHeld(lister serverGroupsLister) {
	unservedMu.Lock()
	held := len(unservedAnswered) > 0
	unservedMu.Unlock()
	if !held && servedView.Load() != nil {
		return
	}
	requestServedGroupsRead(lister)
}

// pruneUnservedAnswers drops every entry whose resource no cell holds an edge
// on (#1819 review N6). The edges are looked up with no lock held (one pass
// over the dependency index), and an entry noted again meanwhile is kept.
func pruneUnservedAnswers() {
	unservedMu.Lock()
	if len(unservedAnswered) == 0 {
		unservedMu.Unlock()
		return
	}
	seen := make(map[schema.GroupVersionResource]uint64, len(unservedAnswered))
	for gvr, seq := range unservedAnswered {
		seen[gvr] = seq
	}
	unservedMu.Unlock()
	held := Deps().gvrsWithEdges(seen)
	if h := pruneEdgeLookupHook.Load(); h != nil {
		(*h)()
	}
	unservedMu.Lock()
	for gvr, seq := range seen {
		if _, ok := held[gvr]; !ok && unservedAnswered[gvr] == seq {
			delete(unservedAnswered, gvr)
		}
	}
	unservedMu.Unlock()
}

// pruneEdgeLookupHook is a test seam (nil in production): it runs between the
// prune's edge lookup and its delete phase.
var pruneEdgeLookupHook atomic.Pointer[func()]

// markLateNote marks one late-noted resource, then lets the next late note of
// it start its own mark.
func markLateNote(gvr schema.GroupVersionResource) {
	markGroupsServed([]schema.GroupVersionResource{gvr})
	unservedMu.Lock()
	delete(unservedLateMarks, gvr)
	unservedMu.Unlock()
}

// markAnswersNowServed takes the held answers for the resources the apiserver
// started serving through a CRD (the CRD bridge, on the worker; #1819 review
// round 4 SF-1) and dirty-marks their cells on a goroutine of its own, so the
// worker does not run the mark's index scans. Each answer is taken once.
func markAnswersNowServed(gvrs []schema.GroupVersionResource) {
	var taken []schema.GroupVersionResource
	unservedMu.Lock()
	for _, gvr := range gvrs {
		if _, held := unservedAnswered[gvr]; held {
			delete(unservedAnswered, gvr)
			taken = append(taken, gvr)
		}
	}
	unservedMu.Unlock()
	if len(taken) > 0 {
		goMark(func() { markGroupsServed(taken) })
	}
}

// unservedMarksInFlight counts the mark goroutines started by goMark and not
// finished, so a test reset can wait for them (waitUnservedMarksDone, from
// ResetDepsForTest and waitServedGroupsReadsDone) before it resets the
// dependency tracker they mark. Production only counts: nothing waits on it.
var unservedMarksInFlight atomic.Int64

// goMark runs a dirty-mark on a goroutine of its own, counted in
// unservedMarksInFlight. The count drops when the mark returns, panic
// included.
func goMark(mark func()) {
	unservedMarksInFlight.Add(1)
	go func() {
		defer unservedMarksInFlight.Add(-1)
		mark()
	}()
}

// takeServedAnswersLocked removes from the registry, and returns, every GVR
// whose group/version v serves. Caller holds unservedMu; it runs on the
// discovery read's goroutine.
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

// markGroupsServed dirty-marks every cell with an edge on each GVR. Runs off
// the resolver path with no lock held: the mark fan-out takes the dep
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
