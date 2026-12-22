// prewarm_boot_convergence.go — the re-walk re-enqueue bound: #105, made ONE
// rule for every pass kind and measured on the FAILING set by #1858.
//
// THE #105 DEFECT. A DETERMINISTIC seed failure (a jq-eval error on a portal
// RA: non-apierror, non-ctx) falls through classifySeedErr's fail-loud default
// to seedFailOperational, and the pass tail enqueued a boot re-walk for it. Each
// re-walk failed identically and enqueued the next: unbounded across passes.
// #105 bounded it: stop after bootMaxNoProgressPasses consecutive re-walks that
// made no forward progress, then emit prewarm.engine.boot.converged_with_skips.
//
// THE #1858 DEFECTS (reproduced; issue #1858 findings).
//  1. Only the BOOT scope obeyed the bound. A keep-warm or gvr-discovered pass
//     with ≥1 operational failure enqueued a boot scope unconditionally, and the
//     boot's state was torn down when its series converged, so every new trigger
//     (each served CRD version a roll adds, each keep-warm tick) started a fresh
//     series of re-walks for the same unchanged failure.
//  2. Progress was measured partly on the SEEDED key set ("grew"). A cohort key
//     rotation (an RBAC binding ADD: #253, an ADD never skips) Puts the healthy
//     cells under NEW keys, so the set grew every pass and the bound never
//     tripped while the failing unit failed identically (arm B4: 25/25 passes).
//
// THE RULE (one, for every pass kind that reaches the seed tail: boot,
// gvr-discovered, keep-warm). A SERIES is the run of passes since the last
// clean full walk. Within it the engine holds two monotone sets of seed UNITS
// (kind/namespace/name, cohort-free: the identity the failure lines name):
//
//	failedEver — every unit that failed operationally in the series;
//	healed     — every unit of failedEver later seen ANSWERED (attempted, and
//	             no operational failure for any cohort) in the series.
//
// A pass makes PROGRESS iff the failing set gave new information:
//   - a unit fails for the first time in the series (its retries start), or
//   - a unit that failed earlier in the series is answered for the first time
//     in the series (the failing set shrank / a failing unit now succeeds).
//
// Nothing else is progress: not new or rotated cache keys, not a Put count, not
// work on unrelated units. consecutiveNoProgressPasses counts the passes since
// the last progress; a pass with operational failures re-enqueues the boot
// re-walk only while it is below bootMaxNoProgressPasses. The pass that reaches
// the bound logs converged_with_skips once; later no-progress passes of the same
// series (the next trigger's pass, for one) re-enqueue nothing and log nothing.
//
// BOUNDED BY CONSTRUCTION. Every progress pass grows failedEver or healed; both
// only grow within a series and are bounded by the number of units U. So a
// series has at most 2·U progress passes, each followed by fewer than
// bootMaxNoProgressPasses re-enqueuing passes, whatever the failures do: a unit
// that fails, heals and fails again (or two units that take turns) buys its
// retries once per series, not once per flip.
//
// WHEN A SERIES ENDS. A FULL WALK (boot or gvr-discovered: every current unit
// is attempted) with no operational failure ends it: the sets are emptied and a
// later failure starts a new series with its full retries. A keep-warm pass
// sweeps a prefix of the cohorts, so a clean keep-warm pass says nothing about
// the units it did not visit; it records its heals but does not end the series.
// A config-vars redrive (a new nav topology) also ends it
// (clearBootConvergenceState). A ctx-cut pass never reaches the tail and does
// not touch the state (its F.4 resume reuses it).
//
// ENGINE-LIVED, ONE SERIES PER ENGINE. The state is keyed by the boot scope's
// key — the scope every pass kind's tail re-enqueues — and processScope installs
// it on every scope kind. It carries the engine handle so the re-enqueue
// targets the engine that owns the pass (the process singleton in production; a
// local test engine under a falsifier's real worker). A pass no engine owns
// (seedScopeYielding called directly) is the first pass of its own series.

package dispatchers

import (
	"context"
	"sort"
	"sync"
)

// bootMaxNoProgressPasses is the #105 re-enqueue bound: after this many
// CONSECUTIVE passes that made no progress on the failing set, the tail stops
// re-enqueueing the boot re-walk (converges with skips). A const, no env knob.
// The pass on which a unit first fails is progress (its retries start), so a
// deterministic failer costs that pass plus bootMaxNoProgressPasses re-walks:
// the first re-walk (no progress, 1 < 2) still re-enqueues, the second (2) stops.
const bootMaxNoProgressPasses = 2

// ctxKeyBootConvergenceType is the typed context key for the engine-lived
// convergence state. Distinct unexported type — no cross-package raw-string-key
// collision.
type ctxKeyBootConvergenceType struct{}

var ctxKeyBootConvergence = ctxKeyBootConvergenceType{}

// bootConvergenceState is the engine-lived re-walk series (see the file
// header). Guarded by mu: production runs one engine worker, but the state is
// shared by every scope kind, so it never relies on that.
type bootConvergenceState struct {
	mu sync.Mutex

	failedEver                  map[string]struct{}
	healed                      map[string]struct{}
	consecutiveNoProgressPasses int

	engine *prewarmEngine
}

// newBootConvergenceState builds an empty series for engine e.
func newBootConvergenceState(e *prewarmEngine) *bootConvergenceState {
	return &bootConvergenceState{
		failedEver: map[string]struct{}{},
		healed:     map[string]struct{}{},
		engine:     e,
	}
}

// withBootConvergenceState returns a child context carrying st. Installed by
// processScope on every scope kind.
func withBootConvergenceState(ctx context.Context, st *bootConvergenceState) context.Context {
	if ctx == nil || st == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyBootConvergence, st)
}

// bootConvergenceStateFromContext returns the *bootConvergenceState on ctx, or
// nil when none is present (a pass no engine owns).
func bootConvergenceStateFromContext(ctx context.Context) *bootConvergenceState {
	if ctx == nil {
		return nil
	}
	st, _ := ctx.Value(ctxKeyBootConvergence).(*bootConvergenceState)
	return st
}

// evaluatePass applies the rule (file header) after a pass that reached its
// clean tail. failed is the pass's set of units that failed operationally for
// ≥1 cohort; answered the set of units attempted with no operational failure
// for ≥1 cohort (a unit can be in both: answered for one cohort, failed for
// another — it is then still failing). fullWalk is true for a boot or
// gvr-discovered pass. It returns:
//
//   - reEnqueue: whether the tail re-enqueues the boot re-walk. Never for a pass
//     with no operational failure.
//   - givenUp: the sorted failing units, only on the pass that reaches the
//     bound (the converged_with_skips line); nil otherwise.
//   - passes: consecutiveNoProgressPasses after this pass.
func (st *bootConvergenceState) evaluatePass(failed, answered map[string]struct{}, fullWalk bool) (reEnqueue bool, givenUp []string, passes int) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if len(failed) == 0 && fullWalk {
		// A clean full walk: the series is over.
		st.failedEver = map[string]struct{}{}
		st.healed = map[string]struct{}{}
		st.consecutiveNoProgressPasses = 0
		return false, nil, 0
	}

	progress := false
	// A unit that failed earlier in the series and is answered now, for the
	// first time in the series.
	for u := range st.failedEver {
		if _, still := failed[u]; still {
			continue
		}
		if _, ok := answered[u]; !ok {
			continue // not attempted this pass: says nothing
		}
		if _, done := st.healed[u]; done {
			continue // healed before in this series: a flip is not progress twice
		}
		st.healed[u] = struct{}{}
		progress = true
	}
	// A unit failing for the first time in the series: its retries start.
	for u := range failed {
		if _, seen := st.failedEver[u]; seen {
			continue
		}
		st.failedEver[u] = struct{}{}
		progress = true
	}

	if progress {
		st.consecutiveNoProgressPasses = 0
	} else {
		st.consecutiveNoProgressPasses++
	}
	n := st.consecutiveNoProgressPasses
	switch {
	case len(failed) == 0:
		// A clean keep-warm pass: nothing to retry; the series goes on.
		return false, nil, n
	case n < bootMaxNoProgressPasses:
		return true, nil, n
	case n == bootMaxNoProgressPasses:
		// The bound is reached on THIS pass: give up the failing units, once.
		return false, sortedKeys(failed), n
	default:
		// Already converged: an unchanged failure re-enqueues and logs nothing.
		return false, nil, n
	}
}

// sortedKeys returns m's keys in ascending order (deterministic
// given_up_targets for the converged_with_skips log).
func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
