// informer_watch_stats.go — 1.12.7 observability. Two counters for failures
// the informer layer could not previously be asked about, derived onto all
// four surfaces (expvar, OTLP, the docs guard and the C7 parity arms) from
// struct tags.
//
// WHY A NEW FAMILY. The watcher/servable layer had no stats struct at all: it
// publishes `snowplow_informer_servable` from ServableCounts' five named
// return ints, and its per-GVR detail only reaches /debug/servable. Neither
// carries a counter, so both failures below were invisible to anything but a
// log tail. Registering one tagged family here is what makes them reachable
// from a dashboard and keeps them from drifting: a stat added to the struct is
// guarded on every surface from then on (see TaggedStatFamilies).
//
// WHAT EACH ONE ANSWERS, AND WHY A LOG WAS NOT ENOUGH.
//
//   - watch_errors_total. Our reflector error handlers REPLACE client-go's
//     default, and every one of them logs only the FIRST failure — per GVR for
//     the informer handler, once until the next successful list for the
//     secrets one (#1959), and once per process for the controller-health one.
//     That is correct
//     for the log (a broken watch would otherwise flood it) but it means the
//     retry RATE is not observable anywhere: a watch failing once and a watch
//     failing every second for an hour produce the same single WARN. This
//     counts every invocation, so the rate is visible while the one-shot WARN
//     is untouched.
//
//   - confirm_retracted_total. A GVR that was CONFIRMED servable and is later
//     un-confirmed silently stops serving from the informer and falls through
//     to the apiserver. #217 took a day to characterise for exactly this
//     reason: the retraction left no trace, so the state had to be inferred
//     from its downstream effects. The grand total lives here; the per-reason
//     breakdown is a separate expvar map, because the C7 tag system has NO
//     label facility — a tag produces one scalar. See
//     ConfirmRetractedByReasonSnapshot.
package cache

import (
	"expvar"
	"sync"
	"sync/atomic"
)

// Process-scoped counters. Package-level rather than per-ResourceWatcher
// because the secrets and controller-health reflectors are singletons with no
// watcher, and an operator asking "are our watches erroring" wants one number
// for the process, not one per informer family.
var (
	watchErrorsTotal      atomic.Uint64
	confirmRetractedTotal atomic.Uint64

	// confirmRetractedByReason is the {reason} breakdown. A plain map under a
	// mutex, not a sync.Map: the label set is CLOSED and tiny (six values, all
	// compile-time constants below), and retraction is a rare control-plane
	// event, so there is no contention to design around.
	confirmRetractedMu       sync.Mutex
	confirmRetractedByReason = map[string]uint64{}

	// #217 three-state servable confirmation — the DETECTOR counter. It counts
	// each retain-on-UNKNOWN decision (a conjunct-4 re-eval where discovery was
	// unavailable/errored, so a granted confirmation was HELD rather than
	// retracted). Unlike confirmRetractedTotal — which reads-as-health during
	// the defect, dropping toward zero once transient-error retractions stop —
	// this reads NON-ZERO precisely DURING flaky discovery, so it is the real
	// detector. Incremented PER retain decision (per group/version per refresh)
	// so it carries the rate signal. {reason} is the discovery-error CLASS below.
	confirmRetainedUnknownTotal    atomic.Uint64
	confirmRetainedUnknownMu       sync.Mutex
	confirmRetainedUnknownByReason = map[string]uint64{}

	// confirmLateAbsentTotal counts the "not there" answers of discovery that were asked
	// before a newer "there" had arrived, and so did not count (#1787, applyConfirmLocked).
	confirmLateAbsentTotal atomic.Uint64
)

// Retain-on-unknown discovery-error classes (CLOSED label set — bounded
// cardinality for expvar/OTel).
const (
	retainUnknownDiscoveryError = "discovery_error" // generic ServerResourcesForGroupVersion error
	retainUnknownTimeout        = "timeout"         // apiserver timeout / unavailable / server error
	retainUnknownNilList        = "nil_list"        // no error but a nil resource list
)

// Retraction reasons. Closed set, enumerated from the two sites that can
// retract a confirmation — every value here is emitted by exactly one caller,
// so a non-zero bucket names the code path rather than a category.
const (
	// The type is no longer served by the apiserver (conjunct 4 re-evaluated
	// with discovery available). Three callers reach it.
	confirmRetractDiscoveryRefresh = "discovery_refresh" // the periodic full pass
	confirmRetractScopedConfirm    = "scoped_confirm"    // one GVR, LIST-register / apistage prime
	confirmRetractWalkConfirm      = "walk_confirm"      // the walk-registered set

	// The informer itself was torn down, taking its confirmation with it.
	// (#870 deleted "schema_relist" and "store_repair": a schema widen and a
	// store repair no longer tear the informer down — the replacement is built
	// beside it and swapped in, and the GVR keeps its confirmation.)
	confirmRetractStaleVersionPruned = "stale_version_pruned" // #219: CRD stopped serving this version
	confirmRetractCRDDeleted         = "crd_deleted"          // the CRD itself was deleted
	confirmRetractUnspecified        = "unspecified"          // a bare RemoveResourceType (tests)
	// #807: the informer's LIST/WATCH was refused with 404 and the CRD no
	// longer serves its version (unserved_version_block.go).
	confirmRetractRefusedVersionPruned = "refused_version_pruned"
)

// InformerWatchStats is the tagged family. Counters only — the servable GAUGES
// stay on snowplow_informer_servable, which is a different question (how many
// GVRs are servable right now) from these (how often did it break).
type InformerWatchStats struct {
	WatchErrorsTotal      uint64 `stat:"watch_errors_total" desc:"Reflector ListAndWatch errors across every informer family. Counts EVERY invocation; the WARN is one-shot."`
	ConfirmRetractedTotal uint64 `stat:"confirm_retracted_total" desc:"GVRs whose servability confirmation was retracted after a DEFINITE-ABSENT successful discovery (#217: transient discovery errors no longer retract). See the by-reason map for which path."`
	// #217 detector: pairs with confirm_retracted_total. retained_unknown climbing while retracted stays flat = discovery blipping + fail-open holding (working as designed, NOT an error). Reads non-zero DURING the defect.
	ConfirmRetainedUnknownTotal uint64 `stat:"confirm_retained_unknown_total" desc:"Retain-on-unknown decisions: a granted confirmation HELD because discovery was unavailable/errored (fail-open), not retracted. See the by-reason (discovery-error class) map."`
	ConfirmLateAbsentTotal      uint64 `stat:"confirm_late_absent_total" desc:"Answers of discovery that a type is not there which were asked before a newer answer said it is, and so changed nothing (#1787). Not an error: two questions overlapped, for example right after an install."`
}

// informerWatchStatsOverride is the test seam every C7 family carries, so the
// parity arms can drive distinct values through without touching production
// counters.
var informerWatchStatsOverride atomic.Pointer[InformerWatchStats]

// SetInformerWatchStatsForTest installs (or clears, with nil) a fixed snapshot.
func SetInformerWatchStatsForTest(s *InformerWatchStats) {
	informerWatchStatsOverride.Store(s)
}

// InformerWatchStatsSnapshot reads both counters coherently.
func InformerWatchStatsSnapshot() InformerWatchStats {
	if o := informerWatchStatsOverride.Load(); o != nil {
		return *o
	}
	return InformerWatchStats{
		WatchErrorsTotal:            watchErrorsTotal.Load(),
		ConfirmRetractedTotal:       confirmRetractedTotal.Load(),
		ConfirmRetainedUnknownTotal: confirmRetainedUnknownTotal.Load(),
		ConfirmLateAbsentTotal:      confirmLateAbsentTotal.Load(),
	}
}

// InformerWatchStatsByStat is the family's Values function.
func InformerWatchStatsByStat() map[string]any {
	return statsByTag(InformerWatchStatsSnapshot())
}

// recordWatchError counts one reflector error. Called from EVERY watch error
// handler, unconditionally, before whatever one-shot guard that handler uses
// to decide about logging. Takes no lock and is safe from a reflector
// goroutine holding rw.mu.
func recordWatchError() { watchErrorsTotal.Add(1) }

// recordConfirmRetracted counts one retraction of a granted confirmation.
//
// CALL IT ONLY WHEN THE GVR WAS ACTUALLY CONFIRMED. Both retraction sites
// delete unconditionally from the confirmed map, so calling this without a
// membership check would count no-ops — a GVR that was never confirmed being
// "un-confirmed" is not an event, and counting it would make the number climb
// on every ordinary teardown. Count the effect, never the invocation.
func recordConfirmRetracted(reason string) {
	confirmRetractedTotal.Add(1)
	confirmRetractedMu.Lock()
	confirmRetractedByReason[reason]++
	confirmRetractedMu.Unlock()
}

// ConfirmRetractedByReasonSnapshot returns a copy of the {reason} breakdown.
func ConfirmRetractedByReasonSnapshot() map[string]uint64 {
	confirmRetractedMu.Lock()
	defer confirmRetractedMu.Unlock()
	out := make(map[string]uint64, len(confirmRetractedByReason))
	for k, v := range confirmRetractedByReason {
		out[k] = v
	}
	return out
}

// recordConfirmRetainedUnknown counts one retain-on-unknown decision (#217).
// Unlike recordConfirmRetracted this is called PER decision (per group/version
// per refresh), NOT gated on prior membership: the rate IS the signal, and the
// retain applies whether or not the GVR was already confirmed (a GVR pending
// its first confirmation under flaky discovery is also being held-open).
func recordConfirmRetainedUnknown(reason string) {
	confirmRetainedUnknownTotal.Add(1)
	confirmRetainedUnknownMu.Lock()
	confirmRetainedUnknownByReason[reason]++
	confirmRetainedUnknownMu.Unlock()
}

// ConfirmRetainedUnknownByReasonSnapshot returns a copy of the {reason} breakdown.
func ConfirmRetainedUnknownByReasonSnapshot() map[string]uint64 {
	confirmRetainedUnknownMu.Lock()
	defer confirmRetainedUnknownMu.Unlock()
	out := make(map[string]uint64, len(confirmRetainedUnknownByReason))
	for k, v := range confirmRetainedUnknownByReason {
		out[k] = v
	}
	return out
}

// recordConfirmLateAbsent counts one "not there" that came too late to count.
func recordConfirmLateAbsent() { confirmLateAbsentTotal.Add(1) }

// ResetInformerWatchStatsForTest zeroes the counters and the breakdowns.
func ResetInformerWatchStatsForTest() {
	watchErrorsTotal.Store(0)
	confirmRetractedTotal.Store(0)
	confirmRetractedMu.Lock()
	confirmRetractedByReason = map[string]uint64{}
	confirmRetractedMu.Unlock()
	confirmRetainedUnknownTotal.Store(0)
	confirmLateAbsentTotal.Store(0)
	confirmRetainedUnknownMu.Lock()
	confirmRetainedUnknownByReason = map[string]uint64{}
	confirmRetainedUnknownMu.Unlock()
	informerWatchStatsOverride.Store(nil)
}

var informerWatchExpvarOnce sync.Once

// registerInformerWatchExpvar publishes the family plus the by-reason map.
// Guarded by sync.Once so init() and the test helper can both call it.
func registerInformerWatchExpvar() {
	informerWatchExpvarOnce.Do(func() {
		expvar.Publish("snowplow_informer_watch", expvar.Func(func() any {
			return InformerWatchStatsByStat()
		}))
		// The {reason} breakdown rides alongside rather than inside the tagged
		// family: a stat tag yields one scalar and the tag system has no label
		// facility, so a labelled counter has to be its own map. Same shape as
		// snowplow_phase1_harvest_forgotten_total.
		expvar.Publish("snowplow_informer_confirm_retracted_by_reason", expvar.Func(func() any {
			return ConfirmRetractedByReasonSnapshot()
		}))
		// #217 — the retain-on-unknown {reason} breakdown, same shape/gating.
		expvar.Publish("snowplow_informer_confirm_retained_unknown_by_reason", expvar.Func(func() any {
			return ConfirmRetainedUnknownByReasonSnapshot()
		}))
	})
}

// RegisterInformerWatchExpvarForTest exposes the publish for tests.
func RegisterInformerWatchExpvarForTest() { registerInformerWatchExpvar() }

func init() {
	if Disabled() {
		return
	}
	registerInformerWatchExpvar()
}
