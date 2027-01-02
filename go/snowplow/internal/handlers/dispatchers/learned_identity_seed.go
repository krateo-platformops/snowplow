// learned_identity_seed.go — #262: seed LEARNED identity classes so a user
// whose binding set no representative shares is warm too.
//
// THE GAP (since #423). A resolved-output key folds the requester's FULL
// binding-set digest. The engine seeds one cell set per binding representative
// (cache.EnumeratePrewarmTargetsForGVR), so a user with one extra binding — a
// User-subject RoleBinding next to their group's — derives a key nothing ever
// seeds: cold first navigation after every restart and every rotation.
//
// THE CLASSES come from cache.LearnedIdentitiesSnapshot (authn's clientconfig
// certificates + live traffic; see cache/learned_identities.go).
//
// ONE WRAPPER over the target enumeration (enumeratePrewarmTargetsForGVRFn)
// covers every seed path — boot, keepwarm, gvr-discovered and the #258 reseed.
// #841: it keeps a representative only if some learned class has the SAME
// signature (a known requester derives its key); the others are dropped, so an
// empty registry seeds nothing. For a GVR it emits a learned class only if it is
//
//   - AUTHORISED: a binding in that GVR's bucket names one of its subjects
//     (cache.IdentityAuthorisedForGVR), and
//   - DISTINCT: its (binding-set digest, RBACSubGen over the effective groups)
//     differs from every representative's in the bucket and from every learned
//     class already emitted. Equal (digest, sub-gen) means an equal key (the
//     first-match BindingUID is a function of the binding set), so a dropped
//     class is seeded by the identity it equals: LOSSLESS dedup.
//
// Both are computed LIVE on every call from the published snapshot and index;
// nothing about the dedup is memoised (the digest itself is the key's own
// per-snapshot memo, rbac.SubjectBindingSetDigest).
//
// THE BOUND (self-adapting, no env knob). Learned classes are asked in the
// plan's order (population, then newest LastSeen), and each is admitted if it
// fits what the ones before it leave of two measured capacities. One that
// doesn't fit is passed over, and the next is asked (#841: before any unit is
// measured one class alone is admitted — its seed is the measurement — and the
// decision is re-taken):
//
//   - ENGINE: every keepwarm cycle must re-resolve every seeded unit before the
//     next one, so Σ (W_c·t_widget + R_c·t_ra) ≤ keepwarmSweepInterval −
//     (W_base·t_widget + R_base·t_ra), with t_widget / t_ra the measured mean
//     wall cost of a resolved widget / RESTAction seed unit (kept apart: an RA
//     can cost far more than an informer-served widget) and W/R the class's (or
//     the base cohorts') units of each kind in this pass. Until a unit has been
//     measured only one class is admitted, as the probe (never
//     over-commit on a guess); until an RA has been measured t_ra borrows
//     t_widget and the RA phase re-decides.
//   - MEMORY: the new classes' cells (their units · the store's measured mean
//     entry size) must fit the L1 store's own byte/entry headroom AND the
//     adaptive admission ceiling (cache.AdmissionCeiling, GOMEMLIMIT-relative).
//     Units a pass already worked through for the people of a class
//     (learnedPrepared) cost no new memory; units added since do.
//
// A class over capacity stays registered, unseeded, and counted
// (snowplow_learned_classes_unseeded_capacity).
//
// SEEDING runs under each class's OWN identity through withCohortSeedContext
// (the same seed primitives and terminal-Put guard as every cohort, so #424's
// identityClassDrift still re-derives the class at Put). Order at boot /
// gvr-discovered: the admitted classes whose nav units fit the time left before
// the readiness BACKSTOP (the first-nav latch's recorded PHASE1_TIMEOUT /
// pipGlobalTimeout deadline) seed their nav widgets right after the base nav
// widgets and BEFORE the latch fires (a learned user's first navigation is warm
// when the pod turns Ready); the remaining admitted classes seed theirs right
// after the latch, in the same order — a latch released by the backstop is a
// failed boot. Their RESTActions follow the base RA tail. Keepwarm re-seeds them
// after the base cohorts. A login or a membership change (a new class) enqueues
// the payload-free class-seed scope. The class-seed scope and the #258 reseed
// share ONE customer-yielding resident pass (enumerateResident).

package dispatchers

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/workclass"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// enumerateBasePrewarmTargetsFn is the representative enumeration the learned
// wrapper extends (a seam so a falsifier can count base calls; production
// always uses cache.EnumeratePrewarmTargetsForGVR).
var enumerateBasePrewarmTargetsFn = cache.EnumeratePrewarmTargetsForGVR

// learnedClassSignature is the identity-class signature the DISTINCT rule
// compares: (binding-set digest, RBACSubGen over the effective groups) — the
// two identity dimensions of a resolved-output key besides the first-match
// BindingUID, which is a function of the binding set. #449: derived by the
// single class derivation the keys use, rbac.IdentityClassOf.
func learnedClassSignature(username string, groups []string) string {
	return rbac.IdentityClassOf(jwtutil.UserInfo{Username: username, Groups: groups}).String()
}

// enumeratePrewarmTargetsWithLearned is THE wrapper: the representative targets
// for (gvr, verb) that some KNOWN REQUESTER matches, plus every learned class
// that is AUTHORISED for the GVR and DISTINCT from every kept representative and
// every learned class already emitted. Live on every call.
//
// #841 — A REPRESENTATIVE IS KEPT ONLY IF A KNOWN REQUESTER DERIVES ITS KEY. A
// representative is a one-binding identity; a real user's key folds their FULL
// binding set, so a representative's cells serve only a user whose signature
// equals it. The known requesters are the learned classes (the clientconfig
// certificates and live traffic, #262). A representative no learned class
// equals seeds cells no one can hit (bench run 12: 59 representatives took the
// whole 480 s readiness window and every keepwarm budget, and drew 0 hits,
// while all 310 distinct learned classes stayed unseeded). One that a learned
// class equals is kept — it seeds exactly that class's cells, and the class is
// then deduped onto it as before. An empty registry therefore seeds nothing: no
// known requester. A login adds a class, and with it its representative or its
// own target, on the next enumeration (the class-seed scope seeds both).
func enumeratePrewarmTargetsWithLearned(gvr schema.GroupVersionResource, verb string) []cache.PrewarmTarget {
	base := enumerateBasePrewarmTargetsFn(gvr, verb)
	classes := cache.LearnedIdentitiesSnapshot()
	if len(base) == 0 && len(classes) == 0 {
		return nil
	}
	// The signatures of every known requester. A class whose signature equals a
	// representative's holds that representative's binding set, so it is
	// authorised wherever the representative is: no per-GVR check is needed to
	// MATCH a representative, only to emit a class of its own.
	type sigClass struct {
		c   cache.LearnedIdentity
		sig string
	}
	// known counts, per signature, the known requesters holding it: the
	// POPULATION a target with that signature serves (#841 seed order).
	known := make(map[string]int, len(classes))
	sigs := make([]sigClass, 0, len(classes))
	for _, c := range classes {
		sig := learnedClassSignature(c.Username, c.Groups)
		known[sig]++
		sigs = append(sigs, sigClass{c: c, sig: sig})
	}
	seen := make(map[string]struct{}, len(base)+len(classes))
	out := make([]cache.PrewarmTarget, 0, len(base)+len(classes))
	unmatched := 0
	for _, t := range base {
		// #1334 — every seed resolves under snowplow's own ServiceAccount
		// transport (withCohortSeedContext). An identity the apiserver does not
		// treat as authenticated holds no credential snowplow could act for it
		// with, so it is never a seed target: snowplow acts for it only
		// impersonated, on its own request. The apiserver's group rule decides
		// (cache.Authenticated), never a name.
		if !cache.Authenticated(t.Subject.Username, t.Subject.Groups) {
			unmatched++
			continue
		}
		sig := learnedClassSignature(t.Subject.Username, t.Subject.Groups)
		pop := known[sig]
		if pop == 0 {
			unmatched++
			continue
		}
		seen[sig] = struct{}{}
		t.Population = pop
		out = append(out, t)
	}
	cache.NoteBaseTargets(len(base)-unmatched, unmatched)
	for _, sc := range sigs {
		c, sig := sc.c, sc.sig
		if _, dup := seen[sig]; dup {
			continue
		}
		// #1334 — as for a representative above.
		if !cache.Authenticated(c.Username, c.Groups) {
			continue
		}
		if !cache.IdentityAuthorisedForGVR(gvr, c.Username, c.Groups) {
			continue
		}
		seen[sig] = struct{}{}
		out = append(out, cache.PrewarmTarget{
			Subject:           cache.SubjectIdentity{Username: c.Username, Groups: c.Groups},
			GVR:               gvr,
			Verb:              verb,
			CollapsedBindings: 1,
			Learned:           true,
			Population:        known[sig],
		})
	}
	return out
}

// learnedKey is a seed target's class key.
func learnedKey(c seedTarget) string { return cache.LearnedClassKey(c.Username, c.Groups) }

// learnedUnit is one learned unit of a seed pass: the index of the seed (a
// widget or a RESTAction) it belongs to, and its target.
type learnedUnit struct {
	seed int
	c    seedTarget
}

// learnedUnitsByClass groups the learned targets of every seed by class key.
// learned[i] is seed i's learned list. Each class's units keep seed order, then
// target order: for every k, the result's k entry is exactly the sequence
//
//	for i := range learned { for _, c := range learned[i] { if learnedKey(c) == k { visit(i, c) } } }
//
// visits, with learnedKey computed once per unit instead of once per (class,
// unit) pair.
func learnedUnitsByClass(learned [][]seedTarget) map[string][]learnedUnit {
	out := map[string][]learnedUnit{}
	for i, ts := range learned {
		for _, c := range ts {
			k := learnedKey(c)
			out[k] = append(out[k], learnedUnit{seed: i, c: c})
		}
	}
	return out
}

// ── per-unit cost measurement (the engine bound's t_unit, per kind) ─────────
//
// A widget seed and a RESTAction seed cost very differently (a nav widget is
// mostly informer-served; an RA can run gojq over a large list), so the two
// means are kept apart and every class is weighted by its own unit mix. At boot
// only widgets have run when the pre-latch decision is taken; until an RA has
// been measured the RA mean falls back to the widget mean, and the post-latch
// RA decision is re-taken once the base RA tail has measured it.

type seedUnitCost struct {
	sumNs atomic.Int64
	count atomic.Int64
}

func (c *seedUnitCost) add(d time.Duration) {
	if d <= 0 {
		d = time.Nanosecond
	}
	c.sumNs.Add(int64(d))
	c.count.Add(1)
}

func (c *seedUnitCost) mean() (time.Duration, bool) {
	n := c.count.Load()
	if n <= 0 {
		return 0, false
	}
	return time.Duration(c.sumNs.Load() / n), true
}

var widgetUnitCost, raUnitCost seedUnitCost

// seedClock is the clock the learned-class bound reads: the per-unit seed cost
// (measuredSeedUnit) and the time left before the readiness backstop
// (firstNavLatch.backstopRemaining) are measured on the SAME clock. A test
// seam (deterministic cost injection, never a wall-clock margin); production
// always uses time.Now.
var seedClock = time.Now

// seedUnitMarkerKey carries a per-target flag that enterSeedUnit sets when the
// target really resolves (a fresh/age/liveness skip never reaches it).
type seedUnitMarkerKey struct{}

// measuredSeedUnit runs one seed target and, if it resolved, records its whole
// per-target wall cost (seed ctx build, key derivation, admission wait,
// resolve, terminal Put) under its kind — the cost a keepwarm cycle pays per
// seeded unit.
//
// #871 — it is also the seed work-class bracket (measurement only): every seed
// target, engine seed and reseed alike, funnels through here, so the target's
// resolve and every goroutine it starts carry snowplow_work=seed, nested inside
// the prewarm scope that runs it.
func measuredSeedUnit(ctx context.Context, isWidget bool, do func(context.Context) error) error {
	ctx, endWork := workclass.Begin(ctx, workclass.Seed)
	defer endWork()
	m := new(atomic.Bool)
	start := seedClock()
	err := do(context.WithValue(ctx, seedUnitMarkerKey{}, m))
	if m.Load() {
		d := seedClock().Sub(start)
		if isWidget {
			widgetUnitCost.add(d)
		} else {
			raUnitCost.add(d)
		}
		// #643 PR-A — the same measurement, per pass, so t_unit can be read per
		// scope kind (the process-wide means above mix every kind).
		prewarmPassStatsFromContext(ctx).addResolved(isWidget, d)
	}
	return err
}

// markSeedUnitResolved flags the enclosing measuredSeedUnit (if any).
func markSeedUnitResolved(ctx context.Context) {
	if m, ok := ctx.Value(seedUnitMarkerKey{}).(*atomic.Bool); ok {
		m.Store(true)
	}
}

// seedUnitCosts returns the per-kind costs the bound uses. ok=false until a
// unit of either kind was measured; an unmeasured kind borrows the other's
// mean (and says so in the measured flags).
func seedUnitCosts() (tWidget, tRA time.Duration, wMeasured, rMeasured, ok bool) {
	tWidget, wMeasured = widgetUnitCost.mean()
	tRA, rMeasured = raUnitCost.mean()
	switch {
	case wMeasured && rMeasured:
	case wMeasured:
		tRA = tWidget
	case rMeasured:
		tWidget = tRA
	default:
		return 0, 0, false, false, false
	}
	return tWidget, tRA, wMeasured, rMeasured, true
}

func resetSeedUnitCostForTest() {
	widgetUnitCost.sumNs.Store(0)
	widgetUnitCost.count.Store(0)
	raUnitCost.sumNs.Store(0)
	raUnitCost.count.Store(0)
}

// ── admission (the self-adapting bound) ──────────────────────────────────────

// learnedPlan is one pass's learned workload: every class with ≥1 distinct
// target (largest known population first, then newest LastSeen), its widget
// and RESTAction units, its population, and the pass's base-cohort units of
// each kind and per representative.
type learnedPlan struct {
	order  []string
	wUnits map[string]int
	rUnits map[string]int
	pop    map[string]int
	baseW  int
	baseR  int
	base   representativeUnits
}

func (p learnedPlan) units(k string) int { return p.wUnits[k] + p.rUnits[k] }

// representativeUnits counts a pass's units per representative, by its class key.
type representativeUnits map[string]*representativeCount

type representativeCount struct {
	target seedTarget
	units  int
}

func (r representativeUnits) add(k string, c seedTarget) {
	if r[k] == nil {
		r[k] = &representativeCount{target: c}
	}
	r[k].units++
}

// newLearnedPlan orders the classes present in the unit maps by POPULATION
// descending (#841: the known requesters each class's key serves — a class a
// whole team shares before a one-user class, so the bound and the readiness
// backstop cut the least-populated classes), ties by the registry's
// newest-LastSeen-first order. A class that left the registry since the
// targets were enumerated (Secret deleted / JWT expired) is not seeded.
func newLearnedPlan(wUnits, rUnits, pop map[string]int, baseW, baseR int) learnedPlan {
	p := learnedPlan{wUnits: wUnits, rUnits: rUnits, pop: pop, baseW: baseW, baseR: baseR}
	if len(wUnits) == 0 && len(rUnits) == 0 {
		return p
	}
	for _, c := range cache.LearnedIdentitiesSnapshot() {
		if k := c.Key(); wUnits[k]+rUnits[k] > 0 {
			p.order = append(p.order, k)
		}
	}
	sort.SliceStable(p.order, func(i, j int) bool { return pop[p.order[i]] > pop[p.order[j]] })
	return p
}

// learnedAdmitted is the last admission decision (class keys), read by the
// #258 reseed path so a rotation reseeds only admitted classes.
var learnedAdmitted atomic.Pointer[map[string]struct{}]

func learnedClassAdmitted(key string) bool {
	m := learnedAdmitted.Load()
	if m == nil {
		return false
	}
	_, ok := (*m)[key]
	return ok
}

// learnedDecision is the outcome of one admission, with the measured inputs.
type learnedDecision struct {
	admitted map[string]struct{}
	order    []string // admitted, in the plan's order
	// preLatch is the prefix of order whose NAV units fit the readiness
	// backstop budget (all of order when no backstop applies); the
	// rest of order seeds right after the latch fires, in the same order.
	preLatch []string
	// probe (#841) — no seed unit had been measured, so the bound admitted only
	// the first memory-feasible class: seeding it IS the measurement. The
	// caller re-takes the decision once it has seeded the probe.
	probe        bool
	bound        string // what kept out the first class not admitted: "engine" | "memory" | "none" | "probe"
	tWidget, tRA time.Duration
	budget       time.Duration // keepwarm interval − the base cohorts' cost
	used         time.Duration
}

// learnedMemoryInputs reads the memory side of the bound: the byte headroom
// (min of the L1 store's own budget and the adaptive admission ceiling), the
// entry headroom, and the store's measured mean entry size.
func learnedMemoryInputs() (memHeadroom, entryHeadroom, avgEntryBytes int64) {
	load := cache.ResolvedCache().Load() // the bodies and their dependency records (#1884)
	memHeadroom = load.MaxBytes - load.Used()
	if ceiling, unlimited := cache.AdmissionCeiling(); !unlimited && ceiling < memHeadroom {
		memHeadroom = ceiling
	}
	entryHeadroom = load.EntriesThatFit() - load.Entries
	if load.Entries > 0 {
		avgEntryBytes = load.MeanEntryBytes()
	} else {
		// Nothing measured in the store yet: the seed gate's per-unit estimate
		// (calibrated, else its conservative-high code constant).
		ceiling, unlimited := cache.AdmissionCeiling()
		avgEntryBytes = currentEstUnit(ceiling, unlimited)
	}
	if avgEntryBytes < 1 {
		avgEntryBytes = 1
	}
	return memHeadroom, entryHeadroom, avgEntryBytes
}

// preparedCells is one set of cells: how many units of it the passes worked
// through. People with the same rights share one set.
type preparedCells struct {
	units          int
	representative bool // the set of a representative's people
}

// learnedPrepared holds the cells prepared for each registered person, by class
// key: written when a unit is worked through (learnedRoom.workedThrough), dropped
// when the person leaves the registry. A decision that passes a class over doesn't
// change it, and it isn't compared with the store: a unit that failed counts, and
// so do cells that were evicted; the next keepwarm tries them again.
//
// It has no lock: only the engine's one worker reads and writes it.
var learnedPrepared = map[string]*preparedCells{}

// rightsTeam is everybody registered with the same rights, and so with the same
// cells, during one pass.
type rightsTeam struct {
	people        []string // class keys
	base, learned int      // this pass's units on a representative / of their own
	old           []*preparedCells
	held          int // the units of old
	free          int // held units of their own that no class key has used yet
	cells         *preparedCells
	done          int // learned units worked through in this pass
}

// learnedRoom is the memory side of the bound for one pass: the free bytes and
// entries and the mean size of an entry when the pass took its first decision,
// and what its decisions have given out since.
type learnedRoom struct {
	bytes, entries, avgEntryBytes int64
	used                          int64               // units given out
	paid                          map[string]struct{} // the classes given room
	order                         []string            // the plan's order at the first decision
	teams                         map[string]*rightsTeam
}

// measureLearnedRoom opens the pass's account: the free room, and who holds which
// prepared cells. It gives out nothing (decideLearnedAdmission does). A set of cells
// counts for one team: when people who shared one no longer have the same rights,
// those still on a representative keep it, else the first of them in the plan's
// order, and the others are charged like anybody new.
func measureLearnedRoom(plan learnedPlan) *learnedRoom {
	r := &learnedRoom{paid: map[string]struct{}{}, order: plan.order, teams: map[string]*rightsTeam{}}
	r.bytes, r.entries, r.avgEntryBytes = learnedMemoryInputs()
	bySig := map[string]*rightsTeam{}
	for _, c := range cache.LearnedIdentitiesSnapshot() {
		sig := learnedClassSignature(c.Username, c.Groups)
		t := bySig[sig]
		if t == nil {
			t = &rightsTeam{}
			bySig[sig] = t
		}
		k := c.Key()
		t.people = append(t.people, k)
		r.teams[k] = t
	}

	maps.DeleteFunc(learnedPrepared, func(k string, _ *preparedCells) bool { return r.teams[k] == nil })
	for _, b := range plan.base {
		if t := bySig[learnedClassSignature(b.target.Username, b.target.Groups)]; t != nil {
			t.base += b.units
		}
	}
	for _, k := range plan.order {
		if r.teams[k] == nil { // signed out since the plan was made
			r.teams[k] = &rightsTeam{}
		}
		r.teams[k].learned += plan.units(k)
	}
	// A representative's cells are always written: the bound doesn't cover them.
	// Its people get a new set; whoever left them holds nothing of the old one.
	for _, t := range bySig {
		if t.base > 0 && t.learned == 0 {
			cells := &preparedCells{units: t.base, representative: true}
			for _, p := range t.people {
				if old := learnedPrepared[p]; old != nil && old.representative {
					old.units = 0
				}
				learnedPrepared[p] = cells
			}
		}
	}
	counted := map[*preparedCells]struct{}{}
	for _, k := range plan.order {
		t := r.teams[k]
		for _, p := range t.people {
			cells := learnedPrepared[p]
			if _, gone := counted[cells]; cells == nil || gone {
				continue
			}
			counted[cells] = struct{}{}
			t.old = append(t.old, cells)
			t.held += cells.units
		}
		t.free = max(0, t.held-t.base)
	}
	return r
}

// workedThrough notes one learned unit of class k as prepared, also one that failed.
// The team's earlier cells count until all its units are worked through; from the
// first one on they are the team's alone.
func (r *learnedRoom) workedThrough(k string) {
	if r == nil || r.teams[k] == nil {
		return
	}
	t := r.teams[k]
	if t.cells == nil {
		t.cells = &preparedCells{}
		for _, cells := range t.old {
			cells.units = 0
		}
		for _, p := range t.people {
			learnedPrepared[p] = t.cells
		}
	}
	t.done++
	t.cells.units = t.base + t.done
	if t.done < t.learned {
		t.cells.units = max(t.cells.units, t.held)
	}
}

// reseeded notes the learned units among reqs as prepared.
func (r *learnedRoom) reseeded(reqs []reseedRequest) {
	for _, req := range reqs {
		if req.identity.Learned {
			r.workedThrough(learnedKey(req.identity))
		}
	}
}

// decideLearnedAdmission applies the bound to plan, in the plan's order. A class
// is admitted if it fits what the classes admitted before it leave, on both
// sides. One that doesn't fit is passed over: it takes nothing, and the classes
// after it are still asked.
//
//   - ENGINE: Σ (W_c·t_widget + R_c·t_ra) ≤ keepwarmSweepInterval −
//     (W_base·t_widget + R_base·t_ra) — every keepwarm cycle re-resolves every
//     seeded unit; until a unit has been measured only one class is admitted,
//     as the measuring probe (#841).
//   - MEMORY: a new class's cells (W_c+R_c at the store's mean entry size) fit
//     the L1 byte/entry headroom and the adaptive admission ceiling. A class
//     whose people already have prepared cells is charged only for the units it
//     has grown by, and is never refused for room. Room an earlier decision of
//     the same pass gave out stays given.
//
// preLatchBudget (hasBackstop) is the time left before the readiness backstop:
// the pre-latch prefix is the admitted classes whose NAV units fit it at
// t_widget. Publishes the decision (learnedAdmitted + the expvar stats).
func decideLearnedAdmission(plan learnedPlan, preLatchBudget time.Duration, hasBackstop bool, room *learnedRoom) learnedDecision {
	d := learnedDecision{admitted: map[string]struct{}{}, bound: "none"}
	tW, tR, wMeasured, rMeasured, measured := seedUnitCosts()
	d.tWidget, d.tRA = tW, tR
	interval := keepwarmSweepInterval()
	if measured {
		d.budget = interval - time.Duration(plan.baseW)*tW - time.Duration(plan.baseR)*tR
	}

	for _, k := range plan.order {
		cost := time.Duration(plan.wUnits[k])*tW + time.Duration(plan.rUnits[k])*tR
		if measured && d.used+cost > d.budget {
			if d.bound == "none" {
				d.bound = "engine"
			}
			continue
		}
		if _, paid := room.paid[k]; !paid {
			t, units := room.teams[k], plan.units(k)
			used := room.used + int64(max(0, units-t.free))
			if t.held == 0 && (used > room.entries || used*room.avgEntryBytes > room.bytes) {
				if d.bound == "none" {
					d.bound = "memory"
				}
				continue
			}
			room.used = used
			t.free = max(0, t.free-units)
			room.paid[k] = struct{}{}
		}
		d.used += cost
		d.admitted[k] = struct{}{}
		d.order = append(d.order, k)
		// #841 — THE MEASURING PROBE. The engine side cannot judge anything before
		// a unit has been measured, and before #841 the base cohorts always
		// measured one first. Once only the representatives a known requester
		// matches are seeded there may be none (bench run 12: every user holds ≥2
		// bindings), and "admit nothing until measured" became "never seed a
		// learned class". With nothing measured the first class that fits the
		// memory side is admitted alone, and the caller re-decides on the cost it
		// measured.
		if !measured {
			d.probe = true
			d.bound = "probe"
			break
		}
	}
	// The readiness backstop: only the nav units that fit the time left before
	// it seed pre-latch; a latch released by the backstop is a FAILED boot.
	var navUsed time.Duration
	for _, k := range d.order {
		nav := time.Duration(plan.wUnits[k]) * tW
		if hasBackstop && navUsed+nav > preLatchBudget {
			break
		}
		navUsed += nav
		d.preLatch = append(d.preLatch, k)
	}
	admitted := d.admitted
	learnedAdmitted.Store(&admitted)
	backstopUs := int64(-1)
	if hasBackstop {
		backstopUs = preLatchBudget.Microseconds()
	}
	cache.SetLearnedAdmissionStats(len(d.admitted), len(plan.order)-len(d.admitted), map[string]any{
		"bound":                 d.bound,
		"t_widget_us":           tW.Microseconds(),
		"t_ra_us":               tR.Microseconds(),
		"t_widget_measured":     wMeasured,
		"t_ra_measured":         rMeasured,
		"keepwarm_interval_us":  interval.Microseconds(),
		"base_widget_units":     plan.baseW,
		"base_ra_units":         plan.baseR,
		"budget_us":             d.budget.Microseconds(),
		"admitted_cost_us":      d.used.Microseconds(),
		"distinct_classes":      len(plan.order),
		"prelatch_budget_us":    backstopUs,
		"prelatch_classes":      len(d.preLatch),
		"prelatch_nav_cost_us":  navUsed.Microseconds(),
		"memory_headroom_bytes": room.bytes,
		"entry_headroom":        room.entries,
		"avg_entry_bytes":       room.avgEntryBytes,
	})
	if len(plan.order) == 0 {
		return d
	}
	slog.Info("prewarm.learned.admission",
		slog.String("subsystem", "cache"),
		slog.Int("distinct_classes", len(plan.order)),
		slog.Int("admitted", len(d.admitted)),
		slog.Int("prelatch", len(d.preLatch)),
		slog.String("bound", d.bound),
		slog.Int64("t_widget_us", tW.Microseconds()),
		slog.Int64("t_ra_us", tR.Microseconds()),
		slog.Bool("t_ra_measured", rMeasured),
		slog.Int64("budget_us", d.budget.Microseconds()),
		slog.Int64("admitted_cost_us", d.used.Microseconds()),
		slog.Int64("prelatch_budget_us", backstopUs),
	)
	return d
}

func resetLearnedAdmissionForTest() {
	learnedAdmitted.Store(nil)
	learnedPrepared = map[string]*preparedCells{}
}

// ── per-pass learned seeding (called from seedScopeYielding) ────────────────

// learnedPass collects one seedScopeYielding pass's learned workload, split out
// of the precomputed widget / restaction seeds so the base-cohort ranking, the
// NavOrder flat pass and the keepwarm prefix are unchanged.
type learnedPass struct {
	wUnits map[string]int
	rUnits map[string]int
	pop    map[string]int // #841: each class's known population
	base   representativeUnits
	room   *learnedRoom // nil until the pass's first decision measured it
}

func newLearnedPass() *learnedPass {
	return &learnedPass{wUnits: map[string]int{}, rUnits: map[string]int{}, pop: map[string]int{}, base: representativeUnits{}}
}

// splitLearned returns targets without the learned ones, and the learned ones.
func splitLearned(targets []seedTarget) (base, learned []seedTarget) {
	for _, c := range targets {
		if c.Learned {
			learned = append(learned, c)
		} else {
			base = append(base, c)
		}
	}
	return base, learned
}

// note counts one seed's targets: a learned one under its class, any other under
// its representative.
func (lp *learnedPass) note(targets []seedTarget, isWidget bool) {
	for _, c := range targets {
		k := learnedKey(c)
		if !c.Learned {
			lp.base.add(k, c)
			continue
		}
		if isWidget {
			lp.wUnits[k]++
		} else {
			lp.rUnits[k]++
		}
		lp.pop[k] = c.Population
	}
}

// decide applies the bound to this pass (re-taken at each phase boundary, so
// the RA phase uses the RA cost the base RA tail just measured).
//
// The order and the room are taken once per pass, at the first decision: later
// decisions ask in the same order (less whoever signed out since), and the cells
// the pass itself wrote are not charged again.
func (lp *learnedPass) decide(baseW, baseR int, preLatchBudget time.Duration, hasBackstop bool) learnedDecision {
	plan := newLearnedPlan(lp.wUnits, lp.rUnits, lp.pop, baseW, baseR)
	plan.base = lp.base
	if lp.room == nil {
		lp.room = measureLearnedRoom(plan)
	}
	registered := keySetOf(plan.order)
	plan.order = slices.DeleteFunc(slices.Clone(lp.room.order), func(k string) bool {
		_, ok := registered[k]
		return !ok
	})
	return decideLearnedAdmission(plan, preLatchBudget, hasBackstop, lp.room)
}

// navCost is one class's nav units at the measured widget cost (#442 re-check).
func (lp *learnedPass) navCost(k string, tWidget time.Duration) time.Duration {
	return time.Duration(lp.wUnits[k]) * tWidget
}

// learnedPhaseObserver is a TEST-ONLY synchronous view of the classes each boot
// / keepwarm learned phase seeds ("prelatch", "ra", "keepwarm"); nil in
// production.
var learnedPhaseObserver func(phase string, classes []string)

func noteLearnedPhase(phase string, classes []string) {
	if learnedPhaseObserver != nil {
		learnedPhaseObserver(phase, append([]string(nil), classes...))
	}
}

// ── the resident pass (class-seed scope + #258 reseed) ──────────────────────

// registerEngineLearnedClassHook subscribes the engine to new learned classes.
// The callback only enqueues the payload-free scope (coalesced); the new class
// keys wait in the registry's pending set.
func registerEngineLearnedClassHook(e *prewarmEngine) {
	cache.RegisterLearnedClassHook(func() {
		e.enqueueScope(prewarmScope{kind: scopeKindLearnedClass})
	})
}

// residentUnit is one RESIDENT unit (harvester snapshot — no walk) with its
// full, unfiltered identity target set (base + learned), in cohort-label order.
// Units of one type share the targets: they are read, never written.
type residentUnit struct {
	isWidget bool
	widget   navWidgetEntry
	ra       templatesv1.ObjectReference
	// harvested — the unit is in the harvester snapshot (the #258 reseed's
	// domain); a proactive-only RA (RBAC-reachable, never walked) is enumerated
	// only for the learned plan.
	harvested bool
	targets   []seedTarget
}

// enumerateResident walks the resident units ONCE — widgets in NavOrder, then
// RESTActions by ns/name — yielding to customers before every unit (it runs on
// every RBAC shift and every class-seed scope). withProactive adds the
// RBAC-reachable RESTActions the boot seed unions in (learned plan only). On a
// ctx cut it returns the prefix it reached.
func enumerateResident(ctx context.Context, deps rePrewarmDeps, withProactive bool) []residentUnit {
	widgetUnits := deps.navHarv.snapshot()
	sort.SliceStable(widgetUnits, func(i, j int) bool {
		if widgetUnits[i].NavOrder != widgetUnits[j].NavOrder {
			return widgetUnits[i].NavOrder < widgetUnits[j].NavOrder
		}
		return reseedWidgetNSName(widgetUnits[i]) < reseedWidgetNSName(widgetUnits[j])
	})
	raUnits := liveRestActionRefs(ctx, deps.navHarv) // #859: live apiRefs, not the harvest union
	harvested := make(map[string]struct{}, len(raUnits))
	for _, r := range raUnits {
		harvested[r.Namespace+"/"+r.Name] = struct{}{}
	}
	if withProactive && ProactiveRASeedEnabled() && deps.rw != nil {
		raUnits = unionProactiveRARefs(raUnits, deps.rw, slog.Default())
	}
	sort.SliceStable(raUnits, func(i, j int) bool {
		return raUnits[i].Namespace+"/"+raUnits[i].Name < raUnits[j].Namespace+"/"+raUnits[j].Name
	})
	targetsOf := askOncePerType(func(gvr schema.GroupVersionResource) []seedTarget {
		ts := reseedIdentityTargetsAll(gvr)
		// #453: order by the exact class key, never by the log label (a redact
		// label is per-process keyed, so it would reorder the pass per restart).
		sort.SliceStable(ts, func(i, j int) bool { return learnedKey(ts[i]) < learnedKey(ts[j]) })
		return ts
	})
	// #647: the RESTAction target-GVR lookup is identity-free discovery ("which
	// GVR does this RESTAction gate its LIST on") and must run under the SA —
	// the same identity the boot precompute uses (withPhase1SAContext). The
	// engine scope ctx carries no identity, so objects.Get's fail-closed RBAC
	// filter refused every RESTAction and every RA unit was dropped. The SA ctx
	// wraps ONLY this lookup; yields, cuts and every seed keep the engine ctx.
	raCtx := withSAIdentityContext(ctx, deps.saEP, deps.saRC)
	out := make([]residentUnit, 0, len(widgetUnits)+len(raUnits))
	for _, e := range widgetUnits {
		if ctx.Err() != nil {
			return out
		}
		engineYieldCheckpoint(ctx)
		out = append(out, residentUnit{isWidget: true, widget: e, harvested: true,
			targets: targetsOf(e.GVR)})
	}
	for _, ref := range raUnits {
		if ctx.Err() != nil {
			return out
		}
		engineYieldCheckpoint(ctx)
		targetGVR, miss := restActionTargetGVRFn(raCtx, ref)
		if miss != raTargetFound {
			recordResidentUnitDropped(miss)
			continue
		}
		_, h := harvested[ref.Namespace+"/"+ref.Name]
		out = append(out, residentUnit{ra: ref, harvested: h, targets: targetsOf(targetGVR)})
	}
	return out
}

func (u residentUnit) request(c seedTarget) reseedRequest {
	if u.isWidget {
		return reseedRequest{identity: c, isWidget: true, widget: u.widget}
	}
	return reseedRequest{identity: c, isWidget: false, ra: u.ra}
}

// residentLearnedPlan is the learned plan over the resident units plus the
// per-class reseed requests (widgets NavOrder first, then RESTActions).
type residentLearnedPlan struct {
	plan       learnedPlan
	widgetReqs map[string][]reseedRequest
	raReqs     map[string][]reseedRequest
}

func planFromResident(units []residentUnit) residentLearnedPlan {
	wUnits, rUnits, pop := map[string]int{}, map[string]int{}, map[string]int{}
	baseW, baseR := 0, 0
	base := representativeUnits{}
	rp := residentLearnedPlan{widgetReqs: map[string][]reseedRequest{}, raReqs: map[string][]reseedRequest{}}
	for _, u := range units {
		for _, c := range u.targets {
			k := learnedKey(c)
			if !c.Learned {
				base.add(k, c)
			}
			switch {
			case !c.Learned && u.isWidget:
				baseW++
			case !c.Learned:
				baseR++
			case u.isWidget:
				pop[k] = c.Population
				wUnits[k]++
				rp.widgetReqs[k] = append(rp.widgetReqs[k], u.request(c))
			default:
				pop[k] = c.Population
				rUnits[k]++
				rp.raReqs[k] = append(rp.raReqs[k], u.request(c))
			}
		}
	}
	rp.plan = newLearnedPlan(wUnits, rUnits, pop, baseW, baseR)
	rp.plan.base = base
	return rp
}

// rotatedReqsFromResident is the #258 Q1 TARGET-FILTER over a resident pass:
// the harvested (unit × identity) pairs whose folded subject rotated; a learned
// class only if the bound admits it. Order: widgets NavOrder, RESTActions by
// ns/name, identities by cohort label (unchanged from #258).
func rotatedReqsFromResident(units []residentUnit, rotated cache.RotatedSubjectSet) []reseedRequest {
	var reqs []reseedRequest
	for _, u := range units {
		if !u.harvested {
			continue
		}
		for _, c := range u.targets {
			if c.Learned && !learnedClassAdmitted(learnedKey(c)) {
				continue
			}
			if rotated.Rotated(c.Username, c.Groups) {
				reqs = append(reqs, u.request(c))
			}
		}
	}
	return reqs
}

// rePrewarmLearnedClasses is the scopeKindLearnedClass handler: seed the NEW
// classes (drained from the registry) across the resident units, NavOrder
// first, under their own identity, within the bound. Before the boot walk has
// harvested anything there is nothing resident; the boot pass reads the whole
// registry itself, so the drained classes are not lost.
func rePrewarmLearnedClasses(ctx context.Context, deps rePrewarmDeps) error {
	pending := cache.DrainPendingLearnedClasses()
	// #1646 — a class the first-login lane owns (building or built) is not
	// seeded here: dropped BEFORE the resident enumeration, so a batch the lane
	// covers costs this worker no walk. A lane that cannot finish a class clears
	// the ownership and re-merges it, so it comes back through this scope.
	for k := range pending {
		if cache.FirstLoginLaneOwns(k) {
			delete(pending, k)
		}
	}
	if len(pending) == 0 {
		return nil
	}
	units := enumerateResident(ctx, deps, true)
	if ctx.Err() != nil {
		cache.RemergePendingLearnedClasses(pending)
		return ctx.Err()
	}
	if len(units) == 0 {
		return nil
	}
	rp := planFromResident(units)
	start := time.Now()
	var reqs, reEnqueue []reseedRequest
	var room *learnedRoom // nil until the representatives below are seeded
	// run seeds one batch; after a cut every later batch is handed back whole.
	run := func(batch []reseedRequest) {
		reqs = append(reqs, batch...)
		if ctx.Err() != nil || len(reEnqueue) > 0 {
			reEnqueue = append(reEnqueue, batch...)
			return
		}
		reEnqueue = reseedTargets(ctx, deps, batch)
		room.reseeded(batch[:len(batch)-len(reEnqueue)])
	}
	learnedReqs := func(d learnedDecision, skip map[string]struct{}) []reseedRequest {
		var out []reseedRequest
		for _, k := range d.order {
			if _, isNew := pending[k]; !isNew {
				continue
			}
			if _, done := skip[k]; done {
				continue
			}
			out = append(out, rp.widgetReqs[k]...)
			out = append(out, rp.raReqs[k]...)
		}
		return out
	}
	// #841 — a new class whose signature equals a representative's is not a
	// learned target of its own (it is deduped onto the representative), and
	// the representative was not seeded while no known requester matched it.
	// Its units are this class's cells: seed them first.
	run(newlyMatchedBaseReqs(units, pending))
	room = measureLearnedRoom(rp.plan)
	d := decideLearnedAdmission(rp.plan, 0, false, room)
	var probed map[string]struct{}
	if d.probe {
		// #841 — nothing measured yet: seed the probe class, then decide on the
		// cost it measured.
		run(learnedReqs(d, nil))
		probed = keySetOf(d.order)
		d = decideLearnedAdmission(rp.plan, 0, false, room)
	}
	run(learnedReqs(d, probed))
	if ctx.Err() != nil || len(reEnqueue) > 0 {
		cache.RemergePendingLearnedClasses(pending)
		if e := prewarmEngineSingleton(); e != nil {
			e.enqueueScope(prewarmScope{kind: scopeKindLearnedClass})
		}
	}
	slog.Info("prewarm.learned.class_seed.done",
		slog.String("subsystem", "cache"),
		slog.Int("new_classes", len(pending)),
		slog.Int("admitted", len(d.admitted)),
		slog.Int("targets", len(reqs)),
		slog.Int("processed", len(reqs)-len(reEnqueue)),
		slog.Int64("elapsed_ms", time.Since(start).Milliseconds()),
	)
	return nil
}

// keySetOf is keys as a set.
func keySetOf(keys []string) map[string]struct{} {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return m
}

// newlyMatchedBaseReqs (#841) returns the resident representative targets
// whose signature is held ONLY by classes in pending (new since the last
// drain): representatives no known requester matched before, so unseeded. A
// representative an older class already matched is warm and is not re-resolved.
// Order: the resident order (widgets NavOrder, then RESTActions).
func newlyMatchedBaseReqs(units []residentUnit, pending map[string]struct{}) []reseedRequest {
	newSigs := map[string]struct{}{}
	oldSigs := map[string]struct{}{}
	for _, c := range cache.LearnedIdentitiesSnapshot() {
		sig := learnedClassSignature(c.Username, c.Groups)
		if _, isNew := pending[c.Key()]; isNew {
			newSigs[sig] = struct{}{}
		} else {
			oldSigs[sig] = struct{}{}
		}
	}
	for sig := range oldSigs {
		delete(newSigs, sig)
	}
	if len(newSigs) == 0 {
		return nil
	}
	var reqs []reseedRequest
	for _, u := range units {
		for _, c := range u.targets {
			if c.Learned {
				continue
			}
			if _, ok := newSigs[learnedClassSignature(c.Username, c.Groups)]; ok {
				reqs = append(reqs, u.request(c))
			}
		}
	}
	return reqs
}

// askOncePerType returns ask with a memory: a type it was asked about once gets
// the same answer again. Make one per pass and let it go with the pass.
//
// "For whom is this type prepared?" depends on the type alone: the binding index
// keeps its bindings per {group, resource}, whatever the namespace of the binding
// or of the unit, and a rule with resourceNames never enters it; the verb is
// always "list". New rights and new people (a sign-in) that arrive while a pass
// runs start the pass that follows (registerEngineRBACShiftHook,
// registerEngineLearnedClassHook), and that one asks anew. A sign-out starts
// none.
//
// The units of a type share the answer, so it has no spare capacity: a unit that
// appends gets a list of its own.
func askOncePerType(ask func(schema.GroupVersionResource) []seedTarget) func(schema.GroupVersionResource) []seedTarget {
	answers := map[schema.GroupVersionResource][]seedTarget{}
	return func(gvr schema.GroupVersionResource) []seedTarget {
		targets, asked := answers[gvr]
		if !asked {
			targets = slices.Clip(ask(gvr))
			answers[gvr] = targets
		}
		return targets
	}
}

// reseedIdentityTargetsAll is reseedIdentityTargets WITHOUT the admission
// filter (the class-seed scope builds its own plan).
func reseedIdentityTargetsAll(gvr schema.GroupVersionResource) []seedTarget {
	raw := enumeratePrewarmTargetsForGVRFn(gvr, "list")
	out := make([]seedTarget, 0, len(raw))
	for _, t := range raw {
		out = append(out, seedTargetFromPrewarm(t))
	}
	return out
}

func seedTargetFromPrewarm(t cache.PrewarmTarget) seedTarget {
	return seedTarget{
		BindingUID:        t.BindingUID,
		Username:          t.Subject.Username,
		Groups:            append([]string(nil), t.Subject.Groups...),
		CollapsedBindings: t.CollapsedBindings,
		Learned:           t.Learned,
		Population:        t.Population,
	}
}

// ── S2: live customer identities ─────────────────────────────────────────────

// observeLiveCaller records the /call's identity (S2) at the dispatcher
// ServeHTTP entry. Never called from the key-mint path the seeds share.
func observeLiveCaller(req *http.Request) {
	// #443 (h) — an inert (dry-run) resolve records no learned identity.
	if cache.Disabled() || req == nil || cache.Inert(req.Context()) {
		return
	}
	ui, err := xcontext.UserInfo(req.Context())
	if err != nil || ui.Username == "" {
		return
	}
	cache.ObserveLiveIdentity(ui.Username, ui.Groups, bearerExpiry(req))
}

// bearerExpiry reads the `exp` claim of the request's bearer JWT (already
// verified by the auth middleware upstream; only the expiry is read here).
// Zero when absent or unreadable.
func bearerExpiry(req *http.Request) time.Time {
	h := req.Header.Get("Authorization")
	tok, ok := strings.CutPrefix(h, "Bearer ")
	if !ok {
		return time.Time{}
	}
	parts := strings.Split(strings.TrimSpace(tok), ".")
	if len(parts) != 3 {
		return time.Time{}
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return time.Time{}
	}
	var claims struct {
		Exp float64 `json:"exp"`
	}
	if json.Unmarshal(payload, &claims) != nil || claims.Exp <= 0 {
		return time.Time{}
	}
	return time.Unix(int64(claims.Exp), 0)
}
