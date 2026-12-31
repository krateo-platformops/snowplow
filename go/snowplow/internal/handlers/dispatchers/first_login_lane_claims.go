// first_login_lane_claims.go — #1718: the lane's claims on its landing keys.
//
// (Since #1849 a job builds its units concurrently, up to the lane's width:
// first_login_lane_units.go. A unit waiting for a slot holds an unstarted claim,
// as a unit queued behind an earlier one did, so the rules below are unchanged.)
//
// THE GAP (bench run 34). A lane job built its landing units one by one, and a
// build was visible to single-flight only once it was resolving. A customer
// /call that arrived (about 0.5 s after the Secret) while the lane was still
// resolving the Nav, or building an earlier unit, found no flight, resolved
// cold and led: the customer paid the cold build while the lane held a
// sequential chain ahead of that very key.
//
// THE RULE. Before the lane builds anything it registers every landing key it
// will build as a CLAIM in the ONE single-flight registry (build_flight.go): the
// shell's keys first (the Nav is among them), then the home page's keys once
// the Nav is known. A claim is in one of three live states:
//
//	unstarted   registered, nobody resolving. A customer /call for the key TAKES
//	            IT OVER (promotion): it builds the key itself, ends the claim,
//	            and the lane's unit finds it promoted and skips. One builder per
//	            key; the customer never waits behind unrelated units.
//	started     the lane's seed unit is past its admission and resolving. A
//	            customer /call waits for it to end, then reads the cell; it never
//	            resolves the key a second time.
//	ended       built, or released unbuilt.
//
// WHY NO WAITER CAN HANG ON A PARKED LANE. Waiting happens only on a STARTED
// claim, and a claim is started only past every park the unit has (the RBAC
// snapshot wait and the seed admission gate, in seedOneWidget), at the moment
// it begins to resolve. While the lane is parked on a gate, on the RBAC
// snapshot, or behind an earlier unit, its claims are unstarted: a customer
// promotes them instead of waiting. A started claim ends with its resolve
// (deferred), so it ends on success, error, cancellation and panic alike.
//
// RELEASE ON EVERY EXIT. run() defers releaseAll, so every exit of a lane job
// (completed, handed back, failed, ctx cancelled, panic) ends every claim it
// still holds; a unit settles its own claim as soon as it returns.
//
// KEY PARITY. A claimed key is minted by seedWidgetKey, the one derivation the
// unit's own build uses (and the customer's /call mirrors): same identity, the
// unit's walk pagination, the widget's inline extras. No second derivation.

package dispatchers

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

type laneClaim struct {
	f       *buildFlight
	settled bool
}

type laneClaims struct {
	mu       sync.Mutex
	byUnit   map[string]*laneClaim // navWidgetHarvestKey -> claim
	enqueued time.Time
	first    sync.Once
}

func newLaneClaims(enqueued time.Time) *laneClaims {
	return &laneClaims{byUnit: map[string]*laneClaim{}, enqueued: enqueued}
}

func unitClaimKey(e navWidgetEntry) string {
	return navWidgetHarvestKey(e.GVR, e.Namespace, e.Name, e.Pagination.PerPage, e.Pagination.Page)
}

// claim registers every not-yet-claimed unit's key as a claim, under the
// class's own identity. It waits for a complete RBAC snapshot first, as the
// units themselves do before they mint a key: a key minted on a half-built
// snapshot would not be the key the cell is stored under. Units the class has
// no target for, or whose key is not servable, claim nothing (the unit's own
// build skips them the same way). A key already in flight is not claimed.
func (c *laneClaims) claim(ctx context.Context, deps rePrewarmDeps, id cache.LearnedIdentity, units []navWidgetEntry) error {
	if len(units) == 0 {
		return nil
	}
	if err := cache.WaitRBACSnapshotComplete(ctx); err != nil {
		return err
	}
	for _, u := range units {
		uk := unitClaimKey(u)
		c.mu.Lock()
		_, have := c.byUnit[uk]
		c.mu.Unlock()
		if have {
			continue
		}
		if u.RESTAction {
			// #1850 — a claim is a widget key (seedWidgetKey). A RESTAction child
			// is built by the RESTAction seed, which joins or leads its own
			// key's flight (seedAwaitInFlightBuild, beginSeedBuild).
			continue
		}
		t, ok := laneTargetFor(id, u.GVR)
		if !ok {
			continue
		}
		// #859 — the key folds the widget's inline extras, read from the live
		// informer now (a pure read: the lane forgets and counts nothing). A
		// widget the informer does not hold claims nothing.
		w, live := peekLiveWidgetOK(u)
		if !live {
			continue
		}
		cctx, cancel := reseedCohortCtx(ctx, deps, t)
		key, handle, inputs, _ := seedWidgetKey(cctx, u, w, widgetPagination(cctx, u.GVR, w.Object, u.Pagination))
		cancel()
		if handle == nil || key == "" || (inputs != nil && inputs.BindingUID == "") {
			continue
		}
		f := claimBuild(key)
		if f == nil {
			continue
		}
		cache.NoteFirstLoginLane(cache.LaneUnitsClaimed)
		c.mu.Lock()
		c.byUnit[uk] = &laneClaim{f: f}
		c.mu.Unlock()
	}
	return nil
}

// settle ends the lane's interest in one unit after its build returned (err is
// the build's error): an unstarted claim is released; a promoted claim is the
// customer's (it ends it); a started one was built and ended by the unit itself.
// Idempotent per unit.
func (c *laneClaims) settle(e navWidgetEntry, err error) {
	c.mu.Lock()
	cl := c.byUnit[unitClaimKey(e)]
	if cl == nil || cl.settled {
		c.mu.Unlock()
		return
	}
	cl.settled = true
	c.mu.Unlock()
	c.count(cl.f, err)
}

func (c *laneClaims) count(f *buildFlight, err error) {
	for {
		switch f.state.Load() {
		case flightClaimed:
			if f.release() {
				cache.NoteFirstLoginLane(cache.LaneUnitsReleasedUnbuilt)
				return
			}
		case flightPromoted:
			cache.NoteFirstLoginLane(cache.LaneUnitsPromoted)
			return
		case flightBuilding:
			if err != nil {
				cache.NoteFirstLoginLane(cache.LaneUnitsReleasedUnbuilt)
				return
			}
			cache.NoteFirstLoginLane(cache.LaneUnitsBuilt)
			c.first.Do(func() { laneSecretToFirstUnit.observe(laneClock().Sub(c.enqueued)) })
			return
		default:
			return
		}
	}
}

// releaseAll ends every claim the job still holds: the one place every exit of
// a lane job passes through (deferred in run).
func (c *laneClaims) releaseAll() {
	c.mu.Lock()
	var left []*laneClaim
	for _, cl := range c.byUnit {
		if !cl.settled {
			cl.settled = true
			left = append(left, cl)
		}
	}
	c.mu.Unlock()
	for _, cl := range left {
		if cl.f.state.Load() == flightBuilding {
			continue // a build in flight ends itself (its resolve defers the end)
		}
		c.count(cl.f, context.Canceled)
	}
}

type laneClaimsCtxKey struct{}

func withLaneClaims(ctx context.Context, c *laneClaims) context.Context {
	return context.WithValue(ctx, laneClaimsCtxKey{}, c)
}

func laneClaimsFrom(ctx context.Context) *laneClaims {
	c, _ := ctx.Value(laneClaimsCtxKey{}).(*laneClaims)
	return c
}

// laneBuildUnit builds one landing unit and settles its claim, if the job holds
// one (the Nav's build and the job's units both go through it). Inside a lane
// job (#1849) the unit is built once per job, under one of the lane's unit
// slots: an asker that finds it already dispatched waits for that build.
func laneBuildUnit(ctx context.Context, deps rePrewarmDeps, req reseedRequest) error {
	if s := laneUnitSetFrom(ctx); s != nil && req.isWidget {
		return s.do(ctx, req)
	}
	return laneBuildUnitNow(ctx, deps, req)
}

// laneBuildUnitNow is the build itself: the unit's seed primitive, then its
// claim settled.
func laneBuildUnitNow(ctx context.Context, deps rePrewarmDeps, req reseedRequest) error {
	err := laneBuildFn(ctx, deps, req)
	if c := laneClaimsFrom(ctx); c != nil && req.isWidget {
		c.settle(req.widget, err)
	}
	return err
}

// laneCellObject reads the resolved widget a unit's build stored, under the
// class's own key: the Nav is read from the cell the lane (or the customer that
// took the key over) built, so the Nav is resolved ONCE, by the one builder of
// that key, and a /call for it never races a second resolve of it.
func laneCellObject(ctx context.Context, deps rePrewarmDeps, req reseedRequest) (map[string]any, bool) {
	return laneReadCell(ctx, deps, req, false)
}

// laneReadCell is laneCellObject with an optional join: with join set, a miss
// first waits for the in-flight build of the key (a customer that promoted the
// claim and is still building it) and reads the cell again, so the lane never
// resolves what a customer is already resolving. The join is bounded by the
// flight's own end and the caller's ctx; with no flight it returns at once.
func laneReadCell(ctx context.Context, deps rePrewarmDeps, req reseedRequest, join bool) (map[string]any, bool) {
	w, live := peekLiveWidgetOK(req.widget) // #859: the live widget, a pure read
	if !live {
		return nil, false
	}
	cctx, cancel := reseedCohortCtx(ctx, deps, req.identity)
	defer cancel()
	key, handle, _, _ := seedWidgetKey(cctx, req.widget, w, widgetPagination(cctx, req.widget.GVR, w.Object, req.widget.Pagination))
	if handle == nil || key == "" {
		return nil, false
	}
	if join {
		if _, ok := handle.GetNoTouch(key); !ok {
			joinBuild(ctx, key, false)
		}
	}
	entry, ok := handle.GetNoTouch(key)
	if !ok || entry == nil {
		return nil, false
	}
	raw := entry.Raw()
	if len(raw) == 0 {
		return nil, false
	}
	var obj map[string]any
	if json.Unmarshal(raw, &obj) != nil || obj == nil {
		return nil, false
	}
	return obj, true
}
