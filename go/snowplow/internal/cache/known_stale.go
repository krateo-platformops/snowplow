// known_stale.go — #547: the serve-side half of the KNOWN-STALE state.
//
// THE INVARIANT. A resident cell whose last refresh FAILED (declined, dropped,
// suppressed) and that no accepted Put has written since is KNOWN-STALE, and
// that fact outlives the failed refresh (dirty_window.go keeps the stamp as
// {t0, stale: <reason>}). #884 (owner ruling F5): known-stale means "the last
// refresh failed", not "the data moved since". Any accepted Put ends it, even
// one whose resolve a newer mark overtook: that newer change is an ordinary
// open window, served stale while the refresher replaces it (#710).
// This file is what the serve path does with it:
//
//   - DETECT. Every customer hit that delivers a known-stale body is counted on
//     known_stale_served_total{reason} inside ResolvedCacheStore.Get, the one
//     funnel every hit_total-counted hit goes through. The counter is bumped by
//     the very hits that deliver the stale body, so it cannot read zero while the
//     defect is happening: a user reloading a frozen card 43 times moves it by 43.
//     known_stale_resident is the gauge of cells currently in the state.
//
//   - REVALIDATE ON DEMAND (identity-bound classes). The hit still serves the
//     body — zero cold navigations — and hands the key to ONE singleflighted
//     revalidation per (key, t0) that re-runs the customer's own cold path under
//     the REQUESTER: their identity and their own credential, the read that is
//     known to work (the cold read is right where the background refresh fails —
//     #547 trace row 7). It runs DETACHED from the request (never blocks the
//     response) under a bounded deadline: DemandRevalidationDeadline, the
//     server's own write deadline, which is the longest any customer resolve may
//     run — no new knob. An accepted write closes the window as a real refresh
//     does (a dirty→fresh sample) and the cold path's own publishIfSubscribed
//     announces it over SSE. It bypasses refresh suppression (a demand is not the
//     background decline loop). If it fails (owner ruling 1, #547): the body
//     keeps being served and counted, the slot is released, and the next read or
//     change retries. Never an eviction.
//
//   - REVALIDATE IN THE BACKGROUND (the identity-free widget SHELL, owner
//     ruling): the shell is a SERVED body, so it is served instantly like a
//     per-cohort cell, and its revalidation is handed to the refresher under the
//     refresher's own identity for identity-free cells (RevalidateKnownStaleIn-
//     Background) — never resolved under the requester, never read through.
//
//   - READ THROUGH (substrate cells). An apistage content cell and the
//     identity-bound RAFullList are read AS INPUT by other resolves; a stale
//     input would be baked into a new, fresh-looking cell. A known-stale
//     substrate cell is therefore never served:
//     the reader treats it as a MISS and takes its existing fall-through (owner
//     ruling 3: one apiserver call per read while the informer is not servable).
//     Counted on known_stale_read_through_total.
//
// No TTL, no new deletion, no knob, no class or resource special case: the
// served-vs-read-through split is by the READER's role (top-level customer serve
// vs resolve input), and the reasons are the closed set below.
package cache

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// knownStaleReason is why a cell is known-stale (the closed set).
type knownStaleReason uint8

const (
	knownStaleNone knownStaleReason = iota
	// knownStaleDeclined — a refresh returned without a Put (stage error,
	// empty full, external / UAF / sensitive gate, no Put outcome).
	knownStaleDeclined
	// knownStaleDropped — the poison-pill bound gave up on the key.
	knownStaleDropped
	// knownStaleSuppressed — the dequeue was skipped: the key is suppressed
	// (a structurally-permanent decline).
	knownStaleSuppressed
	// knownStaleNotServable — the dropped refresh failed because its content
	// call was not pivot-servable (ErrContentNotServable).
	knownStaleNotServable
	knownStaleReasons
)

// KnownStaleReasons is the CLOSED `reason` attribute set of
// snowplow_resolved_cache_known_stale_served_total.
var KnownStaleReasons = []string{"declined", "dropped", "suppressed", "not_servable"}

func (r knownStaleReason) String() string {
	if r == knownStaleNone || r >= knownStaleReasons {
		return ""
	}
	return KnownStaleReasons[r-1]
}

var (
	knownStaleServed            [knownStaleReasons]atomic.Uint64
	knownStaleReadThroughTotal  atomic.Uint64
	knownStaleRevalidationFresh atomic.Uint64
	knownStaleRevalidationFail  atomic.Uint64
	// knownStaleRevalidationSkip counts reads of a known-stale cell whose key is
	// SUPPRESSED because no refresh can replace it (an unsupported kind, an
	// external-TTL cell, #1262): the revalidation is skipped and counted
	// instead (team ruling (b), #547).
	knownStaleRevalidationSkip atomic.Uint64
	// knownStaleRevalidationRerun counts the reruns an ABSORBED read earned
	// (#740), per slot of the closed set KnownStaleRevalidationSlots.
	knownStaleRevalidationRerun [revalSlotKinds]atomic.Uint64
)

// revalSlotKind indexes the two revalidation slots (#740).
type revalSlotKind uint8

const (
	revalSlotBackground revalSlotKind = iota
	revalSlotDemand
	revalSlotKinds
)

// KnownStaleRevalidationSlots is the CLOSED `slot` attribute set of
// snowplow_resolved_cache_known_stale_revalidation_rerun_total, in
// revalSlotKind order.
var KnownStaleRevalidationSlots = []string{"background", "demand"}

// KnownStaleRevalidationRerunBySlot returns the rerun counter per slot of the
// closed set (0 when never ticked).
func KnownStaleRevalidationRerunBySlot() map[string]uint64 {
	out := make(map[string]uint64, len(KnownStaleRevalidationSlots))
	for i, name := range KnownStaleRevalidationSlots {
		out[name] = knownStaleRevalidationRerun[i].Load()
	}
	return out
}

// loadKnownStaleRevalidationRerun reads the rerun counters in slot order.
func loadKnownStaleRevalidationRerun() (out [revalSlotKinds]uint64) {
	for i := range out {
		out[i] = knownStaleRevalidationRerun[i].Load()
	}
	return out
}

// revalSlot is one key's revalidation slot, held from the claim until the
// attempt settles. A read that finds it held is ABSORBED into that attempt and
// arms rerun (#740, architect ruling): the attempt may have read its inputs
// before the state that reader needs (the trace: it read the refresher
// identity's deny just before the identity recovered), and with no new change
// event nothing else would retry before the NEXT read, which on a low-traffic
// cell is unbounded. One rerun per settle with an absorbed read: driven by
// reads, never self-looping, no timer, no knob.
type revalSlot struct {
	mu       sync.Mutex
	rerun    bool // a read was absorbed into the attempt in flight
	released bool // the slot left the map; an absorber claims a fresh one
	// claim orders the slot against dequeues (#1232): a dequeue that began its
	// work before the slot was claimed did not run its attempt, and does not
	// settle it.
	claim uint64
	// done is closed when the slot is released (#740): a stale-retry attempt
	// that joined an attempt in flight waits on it.
	done chan struct{}
}

func newRevalSlot() *revalSlot {
	return &revalSlot{done: make(chan struct{}), claim: revalClaims.Add(1)}
}

// revalClaims numbers revalidation slot claims, process-wide (#1232).
var revalClaims atomic.Uint64

// revalClaimsSoFar is the claim number a dequeue records when it begins its
// work: a slot numbered above it was claimed afterwards.
func revalClaimsSoFar() uint64 { return revalClaims.Load() }

// anyClaim settles a slot whatever its claim number: the demand path settles
// the slot of the attempt it ran itself.
const anyClaim = ^uint64(0)

// revalSlotDone returns the done channel of key's slot in m, if one is held.
func revalSlotDone(m *sync.Map, key string) (<-chan struct{}, bool) {
	v, ok := m.Load(key)
	if !ok {
		return nil, false
	}
	return v.(*revalSlot).done, true
}

// claimRevalSlot claims key's slot in m, or, when one is held, arms its rerun:
// the read is absorbed. true: claimed (the caller starts the attempt).
func claimRevalSlot(m *sync.Map, key string) bool {
	for {
		v, loaded := m.LoadOrStore(key, newRevalSlot())
		if !loaded {
			return true
		}
		s := v.(*revalSlot)
		s.mu.Lock()
		if s.released {
			// Settled between the Load and the lock: the slot is gone, so this
			// read starts an attempt of its own rather than arming a dead slot.
			s.mu.Unlock()
			continue
		}
		s.rerun = true
		s.mu.Unlock()
		return false
	}
}

// settleRevalSlot ends one attempt on key's slot in m. rerun: a read was absorbed
// into it, the attempt may rerun (mayRerun) and key is still known-stale, so the
// flag is cleared, the slot STAYS claimed (a read during the rerun arms it again)
// and the caller re-runs at once. Otherwise the slot is released. held: there
// was a slot to settle. #884 — a demand attempt whose Put was accepted may not
// rerun: that attempt is the successful refresh.
func settleRevalSlot(m *sync.Map, key string, mayRerun bool, claimedBy uint64) (held, rerun bool) {
	v, ok := m.Load(key)
	if !ok {
		return false, false
	}
	s := v.(*revalSlot)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.claim > claimedBy {
		// #1232 — claimed after the settling dequeue began its work: that
		// dequeue did not run this slot's attempt. The claim enqueued its key,
		// so the dequeue that does run it settles it.
		return false, false
	}
	if s.rerun && mayRerun {
		if _, _, still := KnownStale(key); still {
			s.rerun = false
			return true, true
		}
	}
	s.released = true
	m.CompareAndDelete(key, s)
	close(s.done)
	return true, false
}

// knownStaleStamp returns key's stamp when it is known-stale.
func knownStaleStamp(key string) (*dirtyStamp, bool) {
	r := refresherPeek()
	if r == nil || key == "" {
		return nil, false
	}
	v, ok := r.dirty.Load(key)
	if !ok {
		return nil, false
	}
	s := v.(*dirtyStamp)
	if s.stale == knownStaleNone {
		return nil, false
	}
	return s, true
}

// KnownStale reports whether key is known-stale: the start of its stale window
// and the reason.
func KnownStale(key string) (t0 time.Time, reason string, ok bool) {
	s, ok := knownStaleStamp(key)
	if !ok {
		return time.Time{}, "", false
	}
	return s.t0, s.stale.String(), true
}

// KnownStaleReadThrough is the substrate readers' gate (apistage content and
// the RAFullList; never the served widget shell): true means key is known-stale and the
// reader must take its MISS fall-through instead of reading the cell. Counted.
func KnownStaleReadThrough(key string) bool {
	if _, ok := knownStaleStamp(key); !ok {
		return false
	}
	knownStaleReadThroughTotal.Add(1)
	return true
}

// noteKnownStaleServe counts one customer hit on a known-stale stamp.
func noteKnownStaleServe(s *dirtyStamp) {
	if s == nil || s.stale == knownStaleNone || s.stale >= knownStaleReasons {
		return
	}
	knownStaleServed[s.stale].Add(1)
}

// loadKnownStaleServed reads the served counters in KnownStaleReasons order.
func loadKnownStaleServed() (out [knownStaleReasons - 1]uint64) {
	for i := range out {
		out[i] = knownStaleServed[i+1].Load()
	}
	return out
}

// knownStaleResident counts the cells currently known-stale (a gauge; bounded
// by the resident key set, which bounds the dirty map).
func knownStaleResident() uint64 {
	r := refresherPeek()
	if r == nil {
		return 0
	}
	var n uint64
	r.dirty.Range(func(_, v any) bool {
		if v.(*dirtyStamp).stale != knownStaleNone {
			n++
		}
		return true
	})
	return n
}

// KnownStaleServedByReason returns the served counter per reason of the closed
// set (0 when never ticked).
func KnownStaleServedByReason() map[string]uint64 {
	out := make(map[string]uint64, len(KnownStaleReasons))
	for i, name := range KnownStaleReasons {
		out[name] = knownStaleServed[i+1].Load()
	}
	return out
}

// --- demand revalidation --------------------------------------------------

// demandInflight holds the one in-flight demand revalidation per key (value: its
// *revalSlot). Bounded by the known-stale key set.
var demandInflight sync.Map

type ctxKeyDemandRevalidationType struct{}

var ctxKeyDemandRevalidation = ctxKeyDemandRevalidationType{}

// ClaimDemandRevalidation claims key's single revalidation slot for the stale
// generation t0. false: one is already in flight — this read is absorbed into it
// and earns it one rerun (#740) — or, team ruling (b), the key is suppressed for
// a structurally-permanent reason, so no revalidation can succeed: that skip is
// counted (known_stale_revalidation_skipped_total).
func ClaimDemandRevalidation(key string, t0 time.Time) bool {
	if key == "" {
		return false
	}
	if _, suppressed := RefreshSuppressedReason(key); suppressed {
		knownStaleRevalidationSkip.Add(1)
		return false
	}
	return claimRevalSlot(&demandInflight, key)
}

// bgRevalidationInflight holds the one queued background revalidation per
// identity-free key (RevalidateKnownStaleInBackground); released when the
// refresher's dequeue of that key settles.
var bgRevalidationInflight sync.Map

// RevalidateKnownStaleInBackground is the identity-free twin of the demand
// revalidation (owner ruling, #547): a known-stale SHARED widget shell is SERVED
// instantly and revalidated in the background by the refresher, under the
// refresher's own identity for identity-free cells (the SA) — never under the
// requester, whose identity is not the cell's. One queued revalidation per key;
// a read that finds it queued is absorbed and earns it one rerun (#740); a
// suppression skips it (counted). Never blocks.
func RevalidateKnownStaleInBackground(key string) {
	_, _, ok := KnownStale(key)
	if !ok {
		return
	}
	if _, suppressed := RefreshSuppressedReason(key); suppressed {
		knownStaleRevalidationSkip.Add(1)
		return
	}
	// KnownStale already proved a refresher exists (the stamp lives on it); Peek,
	// never construct one on a serve path (the C1 N1 off-path lesson).
	r := refresherPeek()
	if r == nil {
		return
	}
	if !claimRevalSlot(&bgRevalidationInflight, key) {
		return
	}
	r.enqueueRevalidation(key)
}

// knownStaleRetryState is a #547 cell's chain predicate: still known-stale and
// not suppressed (stale), and resident.
func knownStaleRetryState(key string) (stale, resident bool) {
	if c := ResolvedCache(); c == nil || !c.Has(key) {
		return false, false
	}
	if _, suppressed := RefreshSuppressedReason(key); suppressed {
		return false, true
	}
	_, _, ks := KnownStale(key)
	return ks, true
}

// enqueueRevalidation queues key's background revalidation on its own tier.
func (r *refresher) enqueueRevalidation(key string) {
	askedAgain(key, true, func() {
		if _, isCL := r.clusterListKeys.Load(key); isCL {
			r.enqueueClusterList(key)
		} else {
			r.enqueue(key)
		}
	})
}

// settleBackgroundRevalidation settles key's background revalidation slot and
// counts the attempt's outcome (fresh: the key is no longer known-stale). Called
// by the refresher once a dequeue of key has settled. A read absorbed into the
// attempt while the key is still known-stale earns one rerun (#740): the slot
// stays claimed and the key is re-queued at once — the workqueue re-adds it
// after this dequeue's Done.
//
// #1232 — claimedBy is the claim number the dequeue recorded when it began its
// work. A slot claimed after that belongs to a later dequeue, and is left to it.
func settleBackgroundRevalidation(key string, claimedBy uint64) {
	held, rerun := settleRevalSlot(&bgRevalidationInflight, key, true, claimedBy)
	if !held {
		return
	}
	_, _, still := KnownStale(key)
	if still {
		knownStaleRevalidationFail.Add(1)
	} else {
		knownStaleRevalidationFresh.Add(1)
	}
	if !rerun {
		return // #740: a failed one has its chain (retryWhileWatched)
	}
	knownStaleRevalidationRerun[revalSlotBackground].Add(1)
	if r := refresherPeek(); r != nil {
		r.enqueueRevalidation(key)
	}
}

// DemandRevalidationsInFlight is the number of demand revalidations currently
// claimed (each one holds its key's slot until its settle runs, after the
// re-entered handler has returned). Bounded by the known-stale key set.
func DemandRevalidationsInFlight() int {
	n := 0
	demandInflight.Range(func(_, _ any) bool { n++; return true })
	return n
}

// BackgroundRevalidationsInFlight is the number of background revalidations
// currently queued or running (each holds its key's slot until the refresher's
// dequeue of that key settles). Bounded by the known-stale key set.
func BackgroundRevalidationsInFlight() int {
	n := 0
	bgRevalidationInflight.Range(func(_, _ any) bool { n++; return true })
	return n
}

// DemandRevalidationFromContext reports whether ctx is a demand revalidation
// (the re-entered customer cold path), and of which key.
func DemandRevalidationFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	k, ok := ctx.Value(ctxKeyDemandRevalidation).(string)
	return k, ok
}

// DemandRevalidationDeadline bounds one demand revalidation: the server's write
// deadline (the store's #189 tombstone window, which main.go sets from the
// http.Server WriteTimeout — the longest a customer resolve may run). The
// default applies when the window is unset or disabled.
func DemandRevalidationDeadline() time.Duration {
	if c := ResolvedCache(); c != nil {
		c.mu.Lock()
		d := c.tombstoneTTL
		c.mu.Unlock()
		if d > 0 {
			return d
		}
	}
	return time.Duration(defaultResolvedCacheTombstoneTTLSeconds) * time.Second
}

// BeginDemandRevalidation marks ctx as one demand revalidation attempt of key
// (its slot claimed with ClaimDemandRevalidation for t0) and installs the
// write-outcome sink the customer Put reports into (PutIfGen → NoteRefreshWrite).
// settle MUST be called once the attempt returns: it counts the outcome and
// settles the slot. The known-stale state itself is ended by the write, through
// the same rule as any other accepted Put (endKnownStaleOnPut). Fresh reports
// whether the write was ACCEPTED (#884, owner ruling F5: the revalidation
// settles on an accepted Put — a remark of it means only that the data moved
// again, which leaves an ordinary open window the refresher replaces, never a
// failed revalidation). rerun (#740): a read was absorbed into this attempt, its
// Put was NOT accepted and key is still known-stale — the slot STAYS claimed and
// the caller runs one more attempt at once, beginning it with another
// BeginDemandRevalidation; otherwise the slot is released.
func BeginDemandRevalidation(ctx context.Context, key string, t0 time.Time) (context.Context, func() DemandSettle) {
	ctx, o := withRefreshOutcome(ctx, key)
	ctx = context.WithValue(ctx, ctxKeyDemandRevalidation, key)
	var once sync.Once
	var out DemandSettle
	return ctx, func() DemandSettle {
		once.Do(func() {
			accepted := o.accepted.Load()
			if accepted {
				knownStaleRevalidationFresh.Add(1)
				out.Fresh = true
			} else {
				knownStaleRevalidationFail.Add(1)
			}
			out.Refused = o.refused.Load()
			_, out.Rerun = settleRevalSlot(&demandInflight, key, !accepted, anyClaim)
			if out.Rerun {
				knownStaleRevalidationRerun[revalSlotDemand].Add(1)
			}
		})
		return out
	}
}

// DemandSettle is one demand attempt's settle: Fresh (an accepted write, #884),
// Rerun (#740: an absorbed read earned one more attempt; the slot stays
// claimed) and Refused (the Put was refused because the generation moved: a
// TRANSIENT failure for the viewer-gated chain, Q4).
type DemandSettle struct{ Fresh, Rerun, Refused bool }

// DemandSlotDone returns the done channel of key's demand slot, if one is held:
// a stale-retry attempt that found the slot held waits on it (#740).
func DemandSlotDone(key string) (<-chan struct{}, bool) { return revalSlotDone(&demandInflight, key) }

// KnownStaleRetryState is the #547 cells' viewer-gated chain predicate (#740):
// still known-stale and not suppressed, and resident.
func KnownStaleRetryState(key string) (stale, resident bool) { return knownStaleRetryState(key) }

// knownStaleEnd is what an accepted Put did to key's KNOWN-STALE state
// (endKnownStaleOnPut). The Put site acts on it once c.mu is released.
type knownStaleEnd struct {
	t0 time.Time
	// sample: the window closed (the resolve began at or after its latest
	// mark); t0 starts the dirty→fresh sample to record.
	sample bool
	// reopened (#884): the known-stale flag ended, but a mark newer than the
	// resolve's start keeps the window OPEN at rest, as an ordinary dirty
	// window that the refresher must replace (#710 stale-then-replace).
	reopened bool
	// renewed: the answer said that it may be old, because everybody who can renew it had
	// tried in vain, and this Put ends that (failed_renewal.go). It ends with the state,
	// so also by a write made from a part known to be old: what is read then no longer
	// says it, and the page must be told.
	renewed bool
}

// afterUnlock records the sample of a closed window and hands a re-opened one
// to the refresher. Called after c.mu is released: the sample feeds the OTLP
// histogram hook, and an enqueue must never run under the store lock.
//
// announced: the Put has a frame of its own, because it changed the bytes and its caller
// publishes that (put_outcome.go). Then the pages are told of the end by that frame.
func (e knownStaleEnd) afterUnlock(key string, announced bool) {
	if e.renewed && !announced {
		tellRenewal(key, true)
	}
	if e.sample {
		sampleFreshAfterPut(e.t0)
	}
	if e.reopened {
		refreshReopenedWindow(key)
	}
}

// endKnownStaleOnPut ends key's KNOWN-STALE state on an ACCEPTED Put (#547;
// #884 owner ruling F5: known-stale means "the last refresh FAILED", not "the
// data moved since"). An accepted Put is a refresh that succeeded, whichever
// carrier wrote it — a demand revalidation, a substrate read-through refill
// (apistage content MISS, the RAFullList live resolve), a seed or keep-warm
// re-Put, the refresher's own terminal re-Put — so the flag ends here. ctx must
// carry the resolve's #375 dep-gen sink (its startSeq is the resolve-entry
// epoch); a Put with no sink proves nothing and ends nothing. The store's Put
// methods call it INSIDE the critical section that publishes the body (#734),
// so a reader that sees the new body also sees the state ended: before #734 an
// in-flight stamp kept its flag until the refresher dequeue settled, and a
// reader in that gap counted a known-stale serve of the fresh body, started a
// demand revalidation of it, or read a fresh substrate cell through as a MISS.
// Only sync.Map operations: safe under c.mu.
//
// What happens to the WINDOW depends on whether the data moved after the
// resolve began (a mark whose seq is past the Put's startSeq):
//
//   - An IN-FLIGHT stamp keeps its window for now: only the flag ends. A refresh
//     that succeeds classifies and samples the window by its own outcome (a mark
//     during the resolve is its `next`, already re-queued). One that FAILS closes
//     it if this resolve saw the latest mark (startSeq ≥ seq), as at rest, and
//     was given nothing that was known to be old (dirtyStamp.covered). Otherwise
//     the window goes on as it did.
//   - A stamp at rest whose latest mark the resolve saw (startSeq ≥ seq) is
//     closed: the window ends, and the result carries the t0 whose dirty→fresh
//     sample the caller records once c.mu is released.
//   - A stamp at rest with a NEWER mark (startSeq < seq) stays an ORDINARY open
//     window from the same t0, so dirty→fresh still measures from the first
//     mark: the body is served stale (stale_served, never known_stale_served)
//     while the refresher replaces it (#710). The result says reopened and the
//     Put site enqueues the key: the newer mark may be the one the failed
//     refresh already consumed, and an ordinary window always has its refresh
//     pending.
//
// WHY covered CLOSES NOTHING TOO EARLY. It says of the STORED body that its
// resolve began at or after the latest mark, and holds only while that is so: a
// mark that comes later takes it back, whatever its seq, and so does a write over
// it whose resolve began earlier or can not say when. The #375 remark of a write
// is a mark. A write of an earlier generation is refused and never gets here, and
// an eviction takes the stamp along.
//
// One resolve can begin after the latest mark and still lack its change: it was
// given a KNOWN-STALE content cell at once (staleDerived), and no remark tells. So
// such a write never covers, and takes covered back, the rule of replaces
// (stale_push.go). AT REST it closes the window all the same: nothing is in flight,
// and its debt refill replaces it. An open window there would send the key to the
// refresher after every such write, and where the refresher is refused, back to
// KNOWN-STALE, although nothing had changed.
//
// Before #884 a newer mark kept the cell KNOWN-STALE through the Put. At ≥ 10
// edits/s every resolve of a hot cell overlaps a mark, so the state never
// ended: every customer read started a demand revalidation (a full re-resolve)
// and its #740 rerun, and the CPU queue made every customer wait (bench run 15).
//
// Called before the Put's #375 remark: a dep that moved during the resolve also
// re-marks the key through the ordinary mark.
func endKnownStaleOnPut(ctx context.Context, key string, staleDerived bool) knownStaleEnd {
	r := refresherPeek()
	if r == nil || key == "" {
		return knownStaleEnd{}
	}
	start, proves := DepGenStartSeqFromContext(ctx)
	upToDate := func(s *dirtyStamp) bool { return proves && start >= s.seq && !staleDerived }
	for {
		cur, ok := r.dirty.Load(key)
		if !ok {
			return knownStaleEnd{}
		}
		s := cur.(*dirtyStamp)
		if s.stale == knownStaleNone {
			if s.covered.IsZero() || upToDate(s) {
				return knownStaleEnd{}
			}
			// The body that covered the window is replaced by one that may be older.
			if r.dirty.CompareAndSwap(key, cur, &dirtyStamp{t0: s.t0, inflight: s.inflight, next: s.next, seq: s.seq, began: s.began}) {
				return knownStaleEnd{}
			}
			continue
		}
		if !proves {
			return knownStaleEnd{}
		}
		if s.inflight {
			var covered time.Time
			if upToDate(s) {
				covered = windowNow()
			}
			if r.dirty.CompareAndSwap(key, cur, &dirtyStamp{t0: s.t0, inflight: true, next: s.next, seq: s.seq, began: s.began, covered: covered}) {
				noteStaleRetryCellChanged(key) // #740 — a healed cell's chain ends
				return knownStaleEnd{renewed: s.failing()}
			}
			continue
		}
		if start < s.seq {
			// #884 — a newer mark: an ordinary open window, t0 kept.
			if r.dirty.CompareAndSwap(key, cur, &dirtyStamp{t0: s.t0, seq: s.seq}) {
				noteStaleRetryCellChanged(key) // #740 — the known-stale chain ends
				return knownStaleEnd{reopened: true, renewed: s.failing()}
			}
			continue
		}
		if r.dirty.CompareAndDelete(key, cur) {
			noteStaleRetryCellChanged(key) // #740 — a healed cell's chain ends
			return knownStaleEnd{t0: s.t0, sample: true, renewed: s.failing()}
		}
	}
}

// refreshReopenedWindow hands a window an accepted Put re-opened (#884) to the
// refresher through the ordinary mark path (residency, trigger set, viewed
// tier) — the hook a #375 remark uses. The workqueue coalesces it with a
// refresh the newer mark already queued.
//
// RACE (reviewer, #886 finding 2). The CAS that re-opens the window runs under
// c.mu; this enqueue runs after the unlock. A refresher dequeue of key in that
// gap already settles the re-opened window, so this enqueue then opens (through
// onDirtyMark's markDirty) at most ONE spurious window per re-open, at most a
// few microseconds wide in where it starts, closed by the refresh it queues. It
// is the same property a #375 remark has (its enqueue also follows the Put's
// unlock), and it over-reports staleness, never under-reports it.
func refreshReopenedWindow(key string) {
	Deps().enqueueRemark(key, nil)
}

// sampleFreshAfterPut records the dirty→fresh sample of a window an accepted Put
// closed (endKnownStaleOnPut). Called after c.mu is released: the sample feeds
// the OTLP histogram hook.
func sampleFreshAfterPut(t0 time.Time) {
	if r := refresherPeek(); r != nil {
		r.sampleFresh(t0)
	}
}

// AddKnownStaleServedForTest moves the served counter of one reason of the
// closed set through its production atomic, so a cross-package arm can prove
// the OTLP mirror reads the LIVE counter. false: not a reason of the set.
// Production callers MUST NOT use this.
func AddKnownStaleServedForTest(reason string, n uint64) bool {
	for i, name := range KnownStaleReasons {
		if name == reason {
			knownStaleServed[i+1].Add(n)
			return true
		}
	}
	return false
}

// AddKnownStaleRevalidationRerunForTest moves the rerun counter of one slot of
// the closed set through its production atomic, so a cross-package arm can
// prove the OTLP mirror reads the LIVE counter. false: not a slot of the set.
// Production callers MUST NOT use this.
func AddKnownStaleRevalidationRerunForTest(slot string, n uint64) bool {
	for i, name := range KnownStaleRevalidationSlots {
		if name == slot {
			knownStaleRevalidationRerun[i].Add(n)
			return true
		}
	}
	return false
}

// resetKnownStaleForTest clears the package counters and slots.
func resetKnownStaleForTest() {
	for i := range knownStaleServed {
		knownStaleServed[i].Store(0)
	}
	knownStaleReadThroughTotal.Store(0)
	knownStaleRevalidationFresh.Store(0)
	knownStaleRevalidationFail.Store(0)
	knownStaleRevalidationSkip.Store(0)
	for i := range knownStaleRevalidationRerun {
		knownStaleRevalidationRerun[i].Store(0)
	}
	demandInflight.Range(func(k, _ any) bool { demandInflight.Delete(k); return true })
	bgRevalidationInflight.Range(func(k, _ any) bool { bgRevalidationInflight.Delete(k); return true })
}
