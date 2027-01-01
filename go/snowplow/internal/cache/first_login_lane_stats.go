// first_login_lane_stats.go — #1718: the first-login lane's claim and
// call-side counters, derived from struct tags like every other stats family
// (stats_by_tag.go): /debug/vars and OTLP range over the same map.
//
// Closed set: no identity, class, key or resource name is ever a label; a
// stat is a bounded counter of a kind of event. The lane's own scalar counters
// (enqueued, started, completed, handed back, rejected for memory, no shell)
// stay beside the lane (dispatchers/first_login_lane.go); this family holds
// what #1718 adds.

package cache

import (
	"expvar"
	"sync"
	"sync/atomic"
	"time"
)

// FirstLoginLaneStats is the #1718 family (snowplow_first_login_lane).
type FirstLoginLaneStats struct {
	RejectedNotReady   uint64 `stat:"rejected_not_ready_total" desc:"First logins the lane refused because the pod was still booting: the boot seed reads the whole registry."`
	RejectedDuplicate  uint64 `stat:"rejected_duplicate_total" desc:"First logins of a class the lane already had queued or running."`
	LandingEmpty       uint64 `stat:"landing_empty_total" desc:"Lane jobs that ran and found no unit the class may build: the class is handed back to the engine."`
	UnitsClaimed       uint64 `stat:"units_claimed_total" desc:"Landing keys the lane registered as claimed before building them, so a /call for one waits on, or takes over, the lane's build instead of resolving it a second time."`
	UnitsBuilt         uint64 `stat:"units_built_total" desc:"Claimed landing units whose key was built by the lane (or by a seed that started the claim)."`
	UnitsPromoted      uint64 `stat:"units_promoted_total" desc:"Claimed landing units a customer /call took over and built itself before the lane started them: one builder per key, the customer never waits behind unrelated units."`
	UnitsReleasedBuilt uint64 `stat:"units_released_unbuilt_total" desc:"Claimed landing units the lane released without building: a skip rule applied, the build failed, or the lane ended first. Their waiters resolved for themselves."`
	CallJoinedClaim    uint64 `stat:"call_joined_claim_total" desc:"Customer /calls that waited on a claimed key the lane was building, then read the cell."`
	CallPromoted       uint64 `stat:"call_promoted_total" desc:"Customer /calls that arrived for a claimed key the lane had not started and built it themselves."`
	CallNoClaim        uint64 `stat:"call_no_claim_total" desc:"Customer /calls (that take part in single-flight) that found no claim on their key."`

	SharedComputed         uint64 `stat:"shared_computed_total" desc:"RESTAction answers computed for a person while the lane works on them, by the lane or by one of the person's own /calls: each one that may be passed on is computed once, and once more if the lane queues for memory while the person asks."`
	SharedWaited           uint64 `stat:"shared_waited_total" desc:"Waits for an answer that another part of the same person's first page, or another of their /calls, was computing. Counted when the wait ends, however it ends."`
	SharedWaitMS           uint64 `stat:"shared_wait_ms_total" desc:"Milliseconds that the waits of shared_waited_total took together."`
	SharedTakenOver        uint64 `stat:"shared_taken_over_total" desc:"RESTAction answers taken from another part of the same person's first page instead of computed."`
	SharedRefusedOwnToken  uint64 `stat:"shared_refused_own_token_total" desc:"Computed answers not passed on: read with the token of who asks."`
	SharedRefusedOutside   uint64 `stat:"shared_refused_outside_total" desc:"Computed answers not passed on: with data of a third party."`
	SharedRefusedSecret    uint64 `stat:"shared_refused_secret_total" desc:"Computed answers not passed on: read from a Secret."`
	SharedRefusedWrite     uint64 `stat:"shared_refused_write_total" desc:"Computed answers not passed on: the RESTAction writes."`
	SharedRefusedIdentity  uint64 `stat:"shared_refused_identity_total" desc:"Computed answers not passed on: a nested widget shows who asks."`
	SharedRefusedCircle    uint64 `stat:"shared_refused_circle_total" desc:"Computed answers not passed on, or not taken: a nested resolve in them stops, or would stop, because of the widget that asks."`
	SharedRefusedFailed    uint64 `stat:"shared_refused_failed_total" desc:"Computed answers not passed on: a step failed, or it isn't known whether one did."`
	SharedRefusedOld       uint64 `stat:"shared_refused_old_total" desc:"Computed answers not passed on: built from an answer known to be old."`
	SharedRefusedUncertain uint64 `stat:"shared_refused_uncertain_total" desc:"Computed answers not passed on: the cluster's rights were not read completely."`
	SharedRefusedChanged   uint64 `stat:"shared_refused_changed_total" desc:"Computed answers not passed on: something they were built from changed meanwhile."`
	SharedRefusedRights    uint64 `stat:"shared_refused_rights_total" desc:"Computed answers not passed on: the person's rights changed meanwhile."`
	SharedRefusedCut       uint64 `stat:"shared_refused_cut_total" desc:"Computations cut before their end: one of the parts that waited computes."`
}

// FirstLoginLaneCounter names one counter of the family.
type FirstLoginLaneCounter int

const (
	LaneRejectedNotReady FirstLoginLaneCounter = iota
	LaneRejectedDuplicate
	LaneLandingEmpty
	LaneUnitsClaimed
	LaneUnitsBuilt
	LaneUnitsPromoted
	LaneUnitsReleasedUnbuilt
	LaneCallJoinedClaim
	LaneCallPromoted
	LaneCallNoClaim
	LaneSharedComputed
	LaneSharedWaited
	LaneSharedTakenOver
	LaneSharedRefusedOwnToken
	LaneSharedRefusedOutside
	LaneSharedRefusedSecret
	LaneSharedRefusedWrite
	LaneSharedRefusedIdentity
	LaneSharedRefusedCircle
	LaneSharedRefusedFailed
	LaneSharedRefusedOld
	LaneSharedRefusedUncertain
	LaneSharedRefusedChanged
	LaneSharedRefusedRights
	LaneSharedRefusedCut
	laneCounterCount
)

var firstLoginLaneStats [laneCounterCount]atomic.Uint64

// firstLoginSharedWait is the time, in nanoseconds, of the waits that LaneSharedWaited counts.
var firstLoginSharedWait atomic.Int64

// NoteFirstLoginLane counts one event.
func NoteFirstLoginLane(c FirstLoginLaneCounter) { firstLoginLaneStats[c].Add(1) }

// noteFirstLoginSharedWait counts one wait that has ended (ShareRun.Wait).
func noteFirstLoginSharedWait(d time.Duration) {
	NoteFirstLoginLane(LaneSharedWaited)
	firstLoginSharedWait.Add(int64(d))
}

// FirstLoginLaneStatsSnapshot reads the family.
func FirstLoginLaneStatsSnapshot() FirstLoginLaneStats {
	g := func(c FirstLoginLaneCounter) uint64 { return firstLoginLaneStats[c].Load() }
	return FirstLoginLaneStats{
		RejectedNotReady:   g(LaneRejectedNotReady),
		RejectedDuplicate:  g(LaneRejectedDuplicate),
		LandingEmpty:       g(LaneLandingEmpty),
		UnitsClaimed:       g(LaneUnitsClaimed),
		UnitsBuilt:         g(LaneUnitsBuilt),
		UnitsPromoted:      g(LaneUnitsPromoted),
		UnitsReleasedBuilt: g(LaneUnitsReleasedUnbuilt),
		CallJoinedClaim:    g(LaneCallJoinedClaim),
		CallPromoted:       g(LaneCallPromoted),
		CallNoClaim:        g(LaneCallNoClaim),

		SharedComputed:         g(LaneSharedComputed),
		SharedWaited:           g(LaneSharedWaited),
		SharedWaitMS:           uint64(time.Duration(firstLoginSharedWait.Load()).Milliseconds()),
		SharedTakenOver:        g(LaneSharedTakenOver),
		SharedRefusedOwnToken:  g(LaneSharedRefusedOwnToken),
		SharedRefusedOutside:   g(LaneSharedRefusedOutside),
		SharedRefusedSecret:    g(LaneSharedRefusedSecret),
		SharedRefusedWrite:     g(LaneSharedRefusedWrite),
		SharedRefusedIdentity:  g(LaneSharedRefusedIdentity),
		SharedRefusedCircle:    g(LaneSharedRefusedCircle),
		SharedRefusedFailed:    g(LaneSharedRefusedFailed),
		SharedRefusedOld:       g(LaneSharedRefusedOld),
		SharedRefusedUncertain: g(LaneSharedRefusedUncertain),
		SharedRefusedChanged:   g(LaneSharedRefusedChanged),
		SharedRefusedRights:    g(LaneSharedRefusedRights),
		SharedRefusedCut:       g(LaneSharedRefusedCut),
	}
}

// FirstLoginLaneStatsByStat is the family as a stat -> value map.
func FirstLoginLaneStatsByStat() map[string]any { return statsByTag(FirstLoginLaneStatsSnapshot()) }

// ResetFirstLoginLaneStatsForTest zeroes the family. TEST-ONLY.
func ResetFirstLoginLaneStatsForTest() {
	for i := range firstLoginLaneStats {
		firstLoginLaneStats[i].Store(0)
	}
	firstLoginSharedWait.Store(0)
}

var firstLoginLaneExpvarOnce sync.Once

func registerFirstLoginLaneExpvar() {
	firstLoginLaneExpvarOnce.Do(func() {
		expvar.Publish("snowplow_first_login_lane", expvar.Func(func() any { return FirstLoginLaneStatsByStat() }))
	})
}

func init() {
	if Disabled() {
		return
	}
	registerFirstLoginLaneExpvar()
}
