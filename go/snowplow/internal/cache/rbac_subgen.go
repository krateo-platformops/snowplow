// rbac_subgen.go — #118 (c) DURABLE fix: per-subject RBAC sub-generation.
//
// THE DEFECT (docs/118-uaf-rbac-stale-read-design-2026-07-22.md §root-cause):
// the resolved-cache key folds one dispatch-authorizing BindingUID and NO RBAC
// generation, while a userAccessFilter stage re-evaluates RBAC per object per
// per-object-namespace — a dependency the key never sees. An out-of-band RBAC
// grant/revoke bumps RBACGen + rebuilds the snapshot but evicts ZERO resolved
// cells, so a user's own now-stale UAF view is served until the cell leaves
// cache. (d) capped the WINDOW; (c) fixes the KEY.
//
// THE FIX: a PER-SUBJECT sub-generation counter that bumps ONLY when THAT
// subject's effective bindings change, folded into the cache key. Blast radius =
// exactly the users whose OWN bindings changed — a composition-install binding
// for tenant-X bumps only tenant-X's subjects, leaving every other user's cells
// hot (this is what makes (c) survive the 50K install storm that global RBACGen
// (option a) dies in).
//
// WHY per-SUBJECT, not global (option a) — the 50K install storm creates RBAC
// bindings continuously; a global gen would rotate the WHOLE identity-bound key
// space on every one, keeping L1 permanently cold. Per-subject bounds the herd
// to the change (design §fix-options (c) vs (a)).
//
// GROUP-GRANT CRUX (C-118-2): a binding can grant via a GROUP the requesting
// user is in. RBACSubGenForSubject therefore folds over the counter of EVERY
// subject the requester matches bindings through — its matched-subject set
// (SubjectMatcher, match_subject.go; #1443), the set the evaluator itself
// matches with — so a grant/revoke through any of them moves the requester's
// effective sub-gen. Folding only the user counter is BLIND to group grants
// (the RED arm); folding only the PRESENTED groups was blind to the groups a
// ServiceAccount holds without presenting them (#1443).
//
// CONCURRENCY: a sync.Map[subjectKey]*atomic.Uint64. Bumps come from the RBAC
// informer hooks (onBindingAdd/Update/Delete, single informer goroutine but the
// atomic makes it race-safe regardless); reads are lock-free on the hot /call
// path (LoadOrStore is amortized-O(1), the atomic Load is wait-free) — mirrors
// RBACGen's single-atomic-load discipline, just sharded per subject. No new
// informer, no per-request binding-set walk (the design's feasibility guardrail):
// the bump reuses the subjects the onBinding* hooks ALREADY have in hand
// (subjectsFromRBAC(o.Subjects)); the reader does O(user's group count) map
// reads.

package cache

import (
	"strings"
	"sync"
	"sync/atomic"
)

// rbacSubGen holds the per-subject sub-generation counters. Keyed by subjectKey
// (the SAME comparable {Kind,Name,Namespace} the binding indexes use), value is
// a *atomic.Uint64 so a bump and a read never lock. A subject absent from the
// map reads as 0 (never granted/revoked yet) — the zero value is correct.
var rbacSubGen sync.Map // subjectKey -> *atomic.Uint64

// #247 KEY-ROTATION VANTAGE: rbacSubGen is unexported and per-subject, so the
// only published RBAC counter (snowplow_rbac_publish_seq / RBACGen) is GLOBAL —
// one bump per snapshot publish, saying nothing about WHOSE key rotated. The two
// counters below close that hole from the surface the rotation happens on.
//
// WHAT NEITHER OF THEM CLOSES — the bound is a CHAIN, and each link can hold
// while the next one fails:
//
//	publish_seq → bumps_total → minting events → resident excess
//
// publish_seq does not say whose key rotated. bumps_total does not say whether a
// rotation ever MINTED anything: a bump on an idle subject rotates that
// subject's key and mints nothing until traffic next arrives — the cost lands as
// a cold miss on that user's next request, which no counter here observes.
// Reading any link as if it were the last one is the error these counters exist
// to stop, and it is the error the original 40.7% analysis made by reading
// publish_seq as a rotation rate.
//
// The arrows are NECESSITY, NOT an ordering by size — do not rewrite them as
// `>=`. Each link is required for the next and sufficient for none, so the ZERO
// propagates forward (no publishes ⇒ no bumps ⇒ no RBAC-caused mints) while a
// large number propagates forward not at all. The necessity is structural:
// raiseTakenSubGens has exactly one production caller, rebuildRBACSnapshot
// immediately after rbacSnap.Store (rbac_snapshot.go), and nothing else in
// production raises a counter. Magnitudes order NEITHER way: one publish moves its
// whole subject set, so bumps_total routinely exceeds publish_seq, while a rebuild
// that moves nobody advances publish_seq alone.
//
// NOT an identity-scoped limitation. /debug/apistage is a GLOBAL residency dump
// — DebugApistage calls RangeMetadata, which walks the whole store with no
// requester predicate (the body is hash-only because CELLS are per-identity, but
// the enumeration is not). So a capture cannot hide rotation happening on some
// other tenant's subjects; it can only fail to show rotation that has not minted
// yet. An earlier draft of this comment claimed the opposite and was wrong.
//
// Both are process-lifetime monotonic and read only by the metrics surfaces;
// nothing on the /call path reads them, and subGenValue (the hot read side)
// is untouched.
var (
	// rbacSubGenBumps counts CUMULATIVE per-subject sub-generation bumps —
	// one per (subject, bump) pair, so a publish flushing 40 subjects adds 40.
	// Answers "is the key rotating at all, and how fast".
	rbacSubGenBumps atomic.Uint64

	// rbacSubGenSubjects counts DISTINCT subjects that have ever had a
	// counter created, i.e. the size of rbacSubGen. Answers "over how wide a
	// blast radius". rbacSubGenBumps alone cannot tell 12,000 bumps on 3
	// subjects (a hot loop on one tenant) from 12,000 bumps on 12,000
	// subjects (a fleet-wide rotation) — and that shape is exactly what the
	// per-subject design exists to bound.
	//
	// HIGH-WATER MARK, NOT A RATE. subGenCounterFor LoadOrStores an entry that
	// is NEVER removed, so this only ever ratchets up and then SATURATES: once
	// the first broad storm has touched the subject population, the delta over
	// any window is ~0 forever — in a healthy cluster and a sick one alike. Do
	// not chart it as a rate and do not read a flat line as "quiet"; a flat
	// line is the expected steady state. Its meaning is the one-time
	// denominator for rbacSubGenBumps, nothing more.
	rbacSubGenSubjects atomic.Uint64
)

// RBACSubGenBumpsTotal returns the cumulative count of per-subject
// sub-generation bumps since process start. Monotonic.
//
// READING THE ZERO: 0 means no subject's sub-generation has ever moved — no
// identity-bound L1 key has rotated for an RBAC reason. That reading is only
// admissible because a LIVENESS arm has shown the counter can move through the
// production path: TestSubGenSkip_GenuineSubjectEditStillBumps drives the real
// onBindingUpdate hook with a genuine subject-set edit, flushes the pending
// set, and fails if this stays 0; TestSubGenSkip_AddAndDeleteStillBumpUncondi-
// tionally does the same through onBindingAdd and onBindingDelete. Without
// such an arm a zero would mean "not looking", not "not rotating" — and the
// other two counters in this workstream do NOT yet have one (see
// rbacSubGenSubjects here, and bindingNoopUpdates in
// rbac_binding_noop_counters.go).
//
// #253 MOVED THE LIVENESS ARM, AND NARROWED ONLY THE BINDING-UPDATE LEG. The
// old arm was TestBindingNoopCounters_BumpsStillFireOnEveryNoop, which proved
// liveness through a RELIST no-op — valid only while every binding UPDATE
// bumped unconditionally. It no longer does: a binding UPDATE whose uid,
// subject set and roleRef are all unchanged records nothing
// (bindings_by_gvr_delta.go). That changes what this TOTAL can tell you about
// binding UPDATEs and nothing else: the total still moves on binding ADD/DELETE,
// on every role-path bump (#257 skips only rules-equal role UPDATEs) and on
// ServiceAccount churn. So a 0 here still means only "no identity-bound key has
// rotated for an RBAC reason" — it is NOT evidence that every binding event
// carried a real change. To judge #253, read the binding_update bucket of
// snowplow_rbac_subgen_bumps_by_source_total against
// snowplow_rbac_binding_semantic_noop_updates_total, which keeps climbing on
// exactly the traffic that no longer rotates a key.
func RBACSubGenBumpsTotal() uint64 { return rbacSubGenBumps.Load() }

// RBACSubGenSubjectsTracked returns the number of DISTINCT subjects that have a
// sub-generation counter — the blast radius denominator for
// RBACSubGenBumpsTotal.
//
// READING THE ZERO — AND THE FLAT LINE: monotone and SATURATING, because
// counters are never removed (see rbacSubGenSubjects). 0 means no subject has
// ever been touched; a value that stops moving means the subject population has
// been covered, NOT that RBAC went quiet. Healthy and broken read the same here
// over any window after the first storm, so never derive a rate from it —
// rbacSubGenBumps is the rate, this is its denominator.
func RBACSubGenSubjectsTracked() uint64 { return rbacSubGenSubjects.Load() }

// subGenCounterFor returns the (creating if absent) atomic counter for subj.
// LoadOrStore is the single amortized-O(1) map op; the returned pointer is
// stable for the process lifetime so a bump and a concurrent read share it.
//
// The distinct-subject counter is incremented ONLY on the branch that genuinely
// stored: the Load fast path above never creates an entry, and LoadOrStore's
// loaded=true means a concurrent racer won the store for this subject — counting
// either would over-report the blast radius.
func subGenCounterFor(subj subjectKey) *atomic.Uint64 {
	if v, ok := rbacSubGen.Load(subj); ok {
		return v.(*atomic.Uint64)
	}
	v, loaded := rbacSubGen.LoadOrStore(subj, new(atomic.Uint64))
	if !loaded {
		rbacSubGenSubjects.Add(1)
	}
	return v.(*atomic.Uint64)
}

// rbacStateClock (#1439) numbers the RBAC states that rotate a key. It ticks
// once per flush that bumps at least one subject (BumpSubjectSubGens) and once
// for the #682 boot-window epoch (rotateIfRBACEventSeenPreBuild), and the tick's
// value is written into every counter that event moves. A counter therefore
// holds the NUMBER OF THE LAST STATE CHANGE THAT TOUCHED ITS SUBJECT, and one
// value is written by one event only.
//
// WHY A CLOCK AND NOT A COUNT. Before #1439 each bump added 1 and an identity's
// sub-generation was the SUM of its counters. A sum says how many times
// something changed, not which state the identity is in, so two identities with
// one binding set and different histories reached the same value at different
// times: one whose own counter stood at 2 (a binding granted then revoked) held
// (digest, 2) before two rules edits of a shared role; one whose own counter was
// 0 held (digest, 2) after them. The second derived the first's pre-edit key and
// was served its pre-edit body (TestIssue1439_ClassValueNamesOneRBACState).
var rbacStateClock atomic.Uint64

// nextRBACState ticks the state clock and returns the new state's number.
func nextRBACState() uint64 { return rbacStateClock.Add(1) }

// raiseSubGenTo moves c up to state. It never lowers c: the clock only rises,
// so a concurrent writer that already stored a later state keeps it.
func raiseSubGenTo(c *atomic.Uint64, state uint64) {
	for {
		cur := c.Load()
		if cur >= state || c.CompareAndSwap(cur, state) {
			return
		}
	}
}

// foldSubGen folds one more counter into an identity's sub-generation: the
// LATER of the two states. See RBACSubGenForSubject for why it is not a sum.
func foldSubGen(acc, counter uint64) uint64 {
	return max(acc, counter)
}

// BumpSubjectSubGens moves the sub-generation of each subject whose effective
// RBAC just changed to ONE new state of the state clock. A publish does the same
// in two steps (stampRotation, then raiseTakenSubGens), for every subject it moves:
// both sides of a binding subject edit, every subject of every binding that
// references an edited role. All of them get the same number — they changed
// together, in the state that publish made live.
//
// The new state is above every value any counter holds, so every bumped
// subject's counter changes, and with it the key of every identity that folds
// it. An empty set ticks nothing.
func BumpSubjectSubGens(subjects []subjectKey) {
	if len(subjects) == 0 {
		return
	}
	state := nextRBACState()
	raiseSubjectsTo(subjects, state)
}

// raiseSubjectsTo writes one state into the counter of each subject and counts
// one bump for each.
func raiseSubjectsTo(subjects []subjectKey, state uint64) {
	for _, s := range subjects {
		raiseSubGenTo(subGenCounterFor(s), state)
	}
	// One atomic add for the whole batch, not one per element — the counter is
	// a cumulative total, so len(subjects) is the exact delta. Sequenced AFTER
	// the loop so the published total never claims work that has not landed.
	rbacSubGenBumps.Add(uint64(len(subjects)))
}

// RBACSubGenForSubject returns the requesting identity's EFFECTIVE RBAC
// sub-generation: the number of the last RBAC state change that touched the
// identity — the LATEST state over the counters of its matched-subject set
// (SubjectMatcher.Visit: the User counter, every presented Group's, the
// apiserver's implicit group's and, when the username is a ServiceAccount, the
// two ServiceAccount groups' and the SA counter) and the #682 boot-window
// epoch. Any of those subjects' bump writes a state above all of them, so the
// folded key rotates on a grant/revoke through every subject the evaluator can
// match the requester by — the C-118-2 group-grant crux. Lock-free (a handful of atomic
// Loads). O(len(groups)) map reads on the hot path; a user has O(10) groups
// (design INFERRED bound, pinned by the herd arm). Returns 0 for an identity
// none of whose subjects has ever been touched (correct: nothing changed → no
// key rotation).
//
// #1439 — WHY THE LATEST STATE NAMES ONE RBAC STATE, AND UNDER WHICH CONDITION.
// Take two identities that hold one binding set and read the same value v, at
// any two times outside a binding event's window (the snapshot holds the binding
// change and the bump it owes is not written yet, see rbac_subgen_pending.go; the
// binding set itself is read from the snapshot and has moved). Neither has had a
// FOLDED subject bumped after state v. A rules change, create or delete of a role moves every subject of every
// binding that names the role in the snapshot that brings the change, in the same
// Store (rbac_role_rotation.go), and a binding
// re-pointed at other subjects, or to another role, bumps both sides. So the
// roles behind the binding set are exactly those of state v for both — the
// same verdicts — PROVIDED THAT, for every binding in the set:
//
//	(a) every subject through which the binding matches the identity is one
//	    this function folds, and
//	(b) the binding is in the snapshot the rebuild compares.
//
// Where (a) or (b) fails, a verdict can move with no bump of a folded subject,
// and the identity keeps its old class. It can then be served a pre-change
// cell: its own, or one that ANOTHER identity with the same binding set stored
// under that class before the change. The guarantee above does not hold for it
// in either direction.
//
// (a) holds since #1443, by the shared matcher and its parity arms: the fold
// below reads the counters of SubjectMatcher.Visit, the one enumeration the
// evaluator matches bindings with (see "THE FOLDED SUBJECTS ARE THE MATCHED
// SUBJECTS" below), and TestIssue1443_FoldRotatedAndMatchAgree /
// TestIssue1443_MatchIsMembershipOfTheVisitedSet pin that the two agree for
// every requester shape. Before it, a
// ServiceAccount matched through its two ServiceAccount groups, or through a
// User-kind subject naming its username, was matched by a subject the fold did
// not read.
//
// (b) holds by construction: the binding set in question IS that of the snapshot,
// and the subjects are read from the same object. Until the comparison the role
// handlers looked the bindings up in the bindings index, which had to hold every
// one of them at every moment (#1449, #1458). A binding whose role is absent names
// it all the same, so the role's create reaches its subjects.
//
// With the sum this fold used before, equal values meant only an equal NUMBER
// of changes. Both halves are needed: a sum of clock values collides (states 3
// and 4 add up to state 7), and the latest of per-subject counts collides (2
// and 2).
//
// THE SNAPSHOT IS LOADED FIRST. A publish carries its rotation in the snapshot and
// raises the counters after it, before the next publish. So whichever snapshot
// this function loads, the counters it reads afterwards hold every rotation of the
// publishes before it, and the snapshot holds its own: the result is never older
// than the rights of that snapshot. The other way round it could read the counters
// before publish n raised them and then load snapshot n+1, which no longer
// carries n's rotation.
//
// #1443 — THE FOLDED SUBJECTS ARE THE MATCHED SUBJECTS. The counters read here
// are those of SubjectMatcher.Visit, the one enumeration the evaluator matches
// bindings with, in the (Kind, Name, Namespace) form a binding event bumps
// (subjectsFromRBAC). A ServiceAccount username therefore folds its User
// counter (a User-kind subject naming it), the two ServiceAccount groups'
// counters (held whether presented or not) and its ServiceAccount counter.
// groups is the caller's EFFECTIVE group set (WithAuthenticatedGroup), which is
// what gives the empty-username seed representative system:authenticated.
func RBACSubGenForSubject(username string, groups []string) uint64 {
	snap := rbacSnap.Load() // before any counter, see above
	// #682 — the process-wide boot-window epoch is one more state of the same
	// clock (rbac_subgen_epoch.go).
	gen := rbacSubGenEpochState.Load()
	NewSubjectMatcher(username, groups).Visit(func(ms MatchedSubject) bool {
		gen = foldSubGen(gen, foldSubGen(subGenValue(ms.key()), snap.rotationOf(ms.key())))
		return true
	})
	return gen
}

// subGenValue reads a subject's counter WITHOUT creating it — an untouched
// subject reads 0 (no map entry, no allocation). Keeping the read side
// allocation-free means a /call for a never-granted-since-boot identity does not
// grow the map.
func subGenValue(subj subjectKey) uint64 {
	if v, ok := rbacSubGen.Load(subj); ok {
		return v.(*atomic.Uint64).Load()
	}
	return 0
}

// subjectKind constants — the rbacv1.Subject.Kind string values, named here so
// the reader's subjectKey construction cannot drift from subjectsFromRBAC's.
const (
	subjectKindUser           = "User"
	subjectKindGroup          = "Group"
	subjectKindServiceAccount = "ServiceAccount"
)

// serviceAccountUsernamePrefix is the canonical prefix a ServiceAccount presents
// as its username on the request (system:serviceaccount:<ns>:<name>).
const serviceAccountUsernamePrefix = "system:serviceaccount:"

// ParseServiceAccountUsername splits a canonical ServiceAccount username
// (system:serviceaccount:<ns>:<name>) into (namespace, name); ok=false for any
// other username. The ONE parser of that form: the shared matcher
// (SubjectMatcher) and rbac.IsServiceAccountUsername both read it, so "is this
// requester a ServiceAccount" has one answer (#1443).
func ParseServiceAccountUsername(username string) (namespace, name string, ok bool) {
	rest, found := strings.CutPrefix(username, serviceAccountUsernamePrefix)
	if !found {
		return "", "", false
	}
	ns, nm, hasColon := strings.Cut(rest, ":")
	if !hasColon || ns == "" || nm == "" {
		return "", "", false
	}
	return ns, nm, true
}

// ResetRBACSubGenForTest clears all per-subject counters AND the two published
// observability counters. TEST-ONLY — production never resets (the counters are
// monotonic for the process lifetime).
//
// The observability counters are reset HERE rather than behind a separate
// helper: rbacSubGenSubjects is defined as "distinct subjects that have a
// counter", so emptying the map without zeroing it would leave the published
// gauge permanently over-reporting for every later test in the package.
func ResetRBACSubGenForTest() {
	rbacSubGen.Range(func(k, _ any) bool {
		rbacSubGen.Delete(k)
		return true
	})
	rbacSubGenBumps.Store(0)
	rbacSubGenSubjects.Store(0)
	rbacStateClock.Store(0)
	resetRBACSubGenEpochForTest()
	dropRotationForTest()
}
