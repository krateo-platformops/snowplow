package cache

// unserved_group_answer.go — #1817: a read of a resource in an API group the
// apiserver does not serve is answered, not dialled, and the answer is
// re-resolved when the group appears.
//
// THE ANSWER. The apiserver answers a path no API it serves handles with a 404
// ("the server could not find the requested resource"). That is a fact about
// the cluster, not a transient failure: every dial of it until the group is
// served gets the same answer. AnswerUnservedGroup is the decision the stage
// resolver reads before it dials. It holds only when a SUCCESSFUL ServerGroups
// lacks the group — the #119 three-state rule (groupAuthoritativelyAbsent):
// the core group, a discovery client without ServerGroups, a failed or empty
// ServerGroups all answer false, and the read is dialled as before.
// Uncertainty is never absence.
//
// THE RE-RESOLVE. A stage that took the answer recorded its dependency edge on
// the GVR before it asked (the resolver records every stage's edge before any
// dispatch), and AnswerUnservedGroup registers the GVR here. Whenever the
// served-group set is re-read and serves a registered group — whatever made it
// appear: a CRD the bridge saw, an APIService, anything else — the GVR leaves
// the registry and every cell with an edge on it is dirty-marked
// (DepTracker.OnResourceTypeServed), so its next resolve dials the now-served
// resource. The set is re-read by:
//
//   - any reader past the memo's age (servedGroupsMemoTTL, #119's own refresh);
//   - the CRD lifecycle bridge, which invalidates the memo before it runs
//     discovery and then observes the set (InvalidateServedGroupsMemo,
//     ObserveServedGroups);
//   - the discovery refresher (RefreshDiscovery), which observes the set on its
//     existing cadence while any answer is registered — so a group that appears
//     with no CRD event and no reader still reaches the cells that hold its 404.
//
// The registry is bounded by the GVRs stage paths name; an entry leaves when its
// group is served. It holds no identity.

import (
	"context"
	"log/slog"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// unservedAnswered is the registry: group → the GVRs answered "not served" in
// it. Guarded by servedGroupsMu, the lock the served-group set itself is read
// and refreshed under, so a registration and a refresh are ordered: a refresh
// either precedes the decision (which then reads the group served and answers
// nothing) or follows the registration (and marks it).
var unservedAnswered = map[string]map[schema.GroupVersionResource]struct{}{}

// AnswerUnservedGroup reports whether a read of gvr is answered by the
// apiserver's "not served" 404 without a dial: the cache is on, gvr's group is
// not the core group, and a successful ServerGroups does not list it. On true,
// gvr is registered so the group's appearance dirty-marks the answer. Never
// dials the resource; reads ServerGroups at most once per memo window.
//
// #443: an inert (dry-run) resolve gets the same answer, since it is a read of a
// cluster fact, but registers nothing: it stores no cell, so there is no answer
// to re-resolve, and it leaves no registry entry behind. The marks a memo
// refresh delivers here are still fired under the flag. They belong to answers
// other resolves stored, and the refresh has already taken them out of the
// registry, so withholding them would lose them.
func AnswerUnservedGroup(ctx context.Context, gvr schema.GroupVersionResource) bool {
	if gvr.Group == "" || Disabled() {
		return false
	}
	lister, ok := globalServedGroupsLister()
	if !ok {
		return false
	}
	servedGroupsMu.Lock()
	set, ok, appeared := servedGroupsSnapshotLocked(lister, false)
	absent := false
	if ok {
		if _, served := set[gvr.Group]; !served {
			absent = true
		}
	}
	if absent && !Inert(ctx) {
		byGVR := unservedAnswered[gvr.Group]
		if byGVR == nil {
			byGVR = map[schema.GroupVersionResource]struct{}{}
			unservedAnswered[gvr.Group] = byGVR
		}
		byGVR[gvr] = struct{}{}
	}
	servedGroupsMu.Unlock()
	markGroupsServed(appeared)
	return absent
}

// InvalidateServedGroupsMemo ages the served-group memo out (the set is kept,
// so a failing re-read still answers from it): the next reader re-reads
// ServerGroups. The CRD lifecycle bridge calls it before discovery, so neither
// the #119 registration gate nor an absence answer reads a set older than the
// CRD event.
func InvalidateServedGroupsMemo() {
	servedGroupsMu.Lock()
	servedGroupsFetchedAt = time.Time{}
	servedGroupsMu.Unlock()
}

// ObserveServedGroups re-reads ServerGroups now when an absence answer is
// registered, and dirty-marks the answers whose group is served. A no-op (no
// discovery call) when none is registered. Called by the discovery refresher
// and the CRD lifecycle bridge.
func ObserveServedGroups() {
	lister, ok := globalServedGroupsLister()
	if !ok {
		return
	}
	observeServedGroups(lister)
}

func observeServedGroups(lister serverGroupsLister) {
	servedGroupsMu.Lock()
	if len(unservedAnswered) == 0 {
		servedGroupsMu.Unlock()
		return
	}
	_, _, appeared := servedGroupsSnapshotLocked(lister, true)
	servedGroupsMu.Unlock()
	markGroupsServed(appeared)
}

// takeServedAnswersLocked removes from the registry, and returns, every GVR
// whose group set serves. Caller holds servedGroupsMu.
func takeServedAnswersLocked(set map[string]struct{}) []schema.GroupVersionResource {
	var out []schema.GroupVersionResource
	for group, byGVR := range unservedAnswered {
		if _, served := set[group]; !served {
			continue
		}
		for gvr := range byGVR {
			out = append(out, gvr)
		}
		delete(unservedAnswered, group)
	}
	return out
}

// markGroupsServed dirty-marks every cell with an edge on each GVR. Runs with
// no lock held: the mark fan-out takes the dep tracker's own locks.
func markGroupsServed(gvrs []schema.GroupVersionResource) {
	for _, gvr := range gvrs {
		marked := Deps().OnResourceTypeServed(gvr)
		slog.Info("cache.discovery.unserved_answer_served",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.Int("l1_keys_dirty_marked", marked),
			slog.String("effect", "#1817: the group is served now; every cell that held the apiserver's "+
				"not-served 404 for this resource is dirty-marked and re-resolves"),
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
