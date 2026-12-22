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
	laneCounterCount
)

var firstLoginLaneStats [laneCounterCount]atomic.Uint64

// NoteFirstLoginLane counts one event.
func NoteFirstLoginLane(c FirstLoginLaneCounter) { firstLoginLaneStats[c].Add(1) }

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
	}
}

// FirstLoginLaneStatsByStat is the family as a stat -> value map.
func FirstLoginLaneStatsByStat() map[string]any { return statsByTag(FirstLoginLaneStatsSnapshot()) }

// ResetFirstLoginLaneStatsForTest zeroes the family. TEST-ONLY.
func ResetFirstLoginLaneStatsForTest() {
	for i := range firstLoginLaneStats {
		firstLoginLaneStats[i].Store(0)
	}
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
