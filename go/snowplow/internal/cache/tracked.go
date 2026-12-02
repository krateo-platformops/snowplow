package cache

// tracked.go — #1724: change-driven expiry. A TRACKED entry is one whose
// freshness is guaranteed by dependency tracking, so it leaves the store only
// through memory eviction (the LRU sweep) or invalidation, never on a timer.
//
// WHAT "TRACKED" READS. Only the entry's own record, never a widget, page or
// resource list:
//
//   - it carries no bound of its own: TTLOverride == 0. Every per-entry bound is
//     a deliberate stopgap for an input no edge covers (the UAF cap, the
//     catalog-unservable backstop, the external-TTL widget);
//   - it is not ExternalTTL (an external endpoint no edge can invalidate);
//   - its key has a recorded dependency set with at least one edge, and no edge
//     of it was dropped at DEPS_MAX_RECORDS (depSet.incomplete);
//   - its key is not refresh-suppressed (the refresher permanently skips it, so
//     nothing replaces its body).
//
// The Put-gate already refuses a declared write, an external touch and a stage
// error (put_verdict.go), so a stored entry that fails none of the four tests
// above read every input through a recorded edge.
//
// An UNTRACKED entry keeps exactly today's bounds: the store TTL (or its own
// override) and the max entry age.

// EntryTracked reports whether the entry stored under key is tracked. Nil-safe;
// lock-free (sync.Map loads only), so it is safe under the store lock, like the
// other tracker calls removeElementLocked makes.
func EntryTracked(key string, entry *ResolvedEntry) bool {
	if entry == nil || key == "" {
		return false
	}
	if entry.TTLOverride > 0 || entry.ExternalTTL {
		return false
	}
	if _, suppressed := RefreshSuppressedReason(key); suppressed {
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
