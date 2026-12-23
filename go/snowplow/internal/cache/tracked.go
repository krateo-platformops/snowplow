package cache

import "sync/atomic"

// tracked.go — #1724: change-driven expiry. A TRACKED entry is one whose
// freshness is guaranteed by dependency tracking, so it leaves the store only
// through memory eviction (the LRU sweep) or invalidation, never on a timer.
//
// WHAT "TRACKED" READS. Only the entry's own record, never a widget, page or
// resource list:
//
//   - it carries no bound of its own: TTLOverride == 0. Every per-entry bound is
//     a deliberate stopgap for an input no edge covers (the catalog-unservable
//     backstop, the external-TTL widget). The UAF 300 s cap was such a stopgap
//     until #1654 removed it: a per-identity UAF cell with a complete depSet is
//     now TRACKED and change-driven (listed-object edges mark it dirty; caller
//     RBAC changes rotate its key via BindingUID/RBACSubGen), so keep-warm skips
//     it;
//   - it is not ExternalTTL (an external endpoint no edge can invalidate);
//   - its key has a recorded dependency set with at least one edge, and no edge
//     of it was dropped at DEPS_MAX_RECORDS (depSet.incomplete);
//   - its resolve read no version that its CRD had dropped (#1921): snowplow does
//     not watch such a version, so no event can ever mark that edge;
//   - its key is not refresh-suppressed (the refresher permanently skips it, so
//     nothing replaces its body);
//   - it is not KNOWN-STALE (#547: its last refresh failed, so its dependencies
//     are not refreshing it). It keeps the untracked bounds exactly as before
//     #1724, which preserves #547's premise, and becomes tracked again when an
//     accepted Put clears the stamp;
//   - the dependency event pipeline is not degraded (DepEventsDegraded): with
//     the dep-event worker down for good, or a GVR's sync channel unallocated,
//     NO cell is being refreshed by its dependencies.
//
// The Put-gate already refuses a declared write, an external touch and a stage
// error (put_verdict.go), so a stored entry that fails none of the four tests
// above read every input through a recorded edge, or through its KEY: a list the
// identity was refused has no edge (#1883, restactions/api/read_edges.go). The
// refusal is a function of the requester's RBAC class, which the key folds, so a
// change of rights moves the requester to another key.
//
// An UNTRACKED entry keeps exactly today's bounds: the store TTL (or its own
// override) and the max entry age.

// depEventsDegraded is the process-wide state "dependency events are not
// reaching the refresher": the dep-event worker stayed down past its re-spawn
// cap, or a GVR's ADD handler found no sync channel. While it is set no entry
// is tracked, so every cell keeps its TTL and max entry age as before #1724.
// It is set, never cleared, in production (a restart clears it); tests clear it
// through the dep-watch reset.
var depEventsDegraded atomic.Bool

// DepEventsDegraded reports depEventsDegraded (published as the stat
// dep_events_degraded; healthy 0).
func DepEventsDegraded() bool { return depEventsDegraded.Load() }

// EntryTracked reports whether the entry stored under key is tracked. Nil-safe;
// lock-free (sync.Map loads only), so it is safe under the store lock, like the
// other tracker calls removeElementLocked makes.
func EntryTracked(key string, entry *ResolvedEntry) bool {
	if entry == nil || key == "" {
		return false
	}
	if entry.TTLOverride > 0 || entry.ExternalTTL || entry.edgesDropped {
		return false
	}
	if depEventsDegraded.Load() {
		return false
	}
	if _, suppressed := RefreshSuppressedReason(key); suppressed {
		return false
	}
	if _, ok := knownStaleStamp(key); ok {
		return false
	}
	return Deps().keyDepsComplete(key)
}

// MarkKeyUntrackedForTest marks key's recorded dependency set incomplete, the
// state an edge dropped at DEPS_MAX_RECORDS leaves, so a test of the UNTRACKED
// bounds (the TTL, the max entry age, the re-mint window, the keep-warm age
// skip) can keep a cell that has edges on them. Production never calls it.
func MarkKeyUntrackedForTest(key string) {
	if dsI, ok := Deps().reverse.Load(key); ok {
		dsI.(*depSet).incomplete.Store(true)
	}
}
