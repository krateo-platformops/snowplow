// resolved.go — Tag 0.30.7 binding: in-process L1 resolved-output cache
// (bounded LRU + byte-budget + time-to-live only).
//
// Per implementation plan §"Tag 0.30.7 — What's implemented":
//
//   - Bounded LRU over `(restaction_path|widget_path, user_identity,
//     query_hash)`. Entry count cap (default 100 000) AND byte-budget
//     cap (default 2 GB). Eviction is single least-recently-used — no
//     complex sweep machinery (Q-L1-BUDGET / audit guidance).
//   - Invalidation in this sub-ship: time-to-live only. DELETE-driven
//     invalidation lands at 0.30.8 per feedback_l1_invalidation_delete_only.md.
//
// Layering rule (project_redis_removal.md): the cache subsystem stays
// removable via CACHE_ENABLED. When `Disabled()` is true the resolver
// cache is never instantiated; dispatchers take the exact 0.30.6 path.
// Even with CACHE_ENABLED=true, RESOLVED_CACHE_ENABLED=false bypasses
// the L1 layer while keeping the rest of cache=on alive (typed-RBAC
// indexer, informer factory, EvaluateRBAC gate).
//
// Sub-ship A (0.30.7) does NOT add:
//   - DELETE-driven eviction (0.30.8).
//   - Dependency tracking (0.30.8).
//   - Refresher (0.30.8).
//   - Per-class queueing (0.30.11).
// Per the plan, none of these are sneaked in here.

package cache

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/krateo-platformops/snowplow/internal/workclass"
)

// Resolver-cache env knobs (defaults match chart-0.30.7 spec).
const (
	envResolvedCacheEnabled    = "RESOLVED_CACHE_ENABLED"
	envResolvedCacheMaxEntries = "RESOLVED_CACHE_MAX_ENTRIES"
	envResolvedCacheMaxBytes   = "RESOLVED_CACHE_MAX_BYTES"
	envResolvedCacheTTLSeconds = "RESOLVED_CACHE_TTL_SECONDS"
	// 1.12.6 C5 (design §7) — bounded entry LIFETIME, distinct from the TTL.
	// The TTL is measured from the last Put and a refresh re-Put resets it,
	// so an entry the refresher keeps re-Putting never expires: a wrong
	// refresh (stale body, missed edge) can be served for the life of the
	// pod. BornAt is the FIRST Put under the key and survives every re-Put;
	// Get evicts when now-BornAt exceeds this. String-typed; "0" disables.
	envResolvedCacheMaxEntryAgeSeconds = "RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS"
	envResolvedCacheSummaryEvery       = "RESOLVED_CACHE_SUMMARY_EVERY_SECONDS"

	// envCatalogUnservableTTLSeconds is the R1 Layer 2 (#36) bounded
	// staleness backstop. When > 0, an apistage entry stored while its
	// underlying GVR informer is NOT servable (registered-but-not-synced /
	// watch-broken / unconfirmed) gets this SHORT per-entry TTL instead of
	// the standard RESOLVED_CACHE_TTL_SECONDS, so a degraded / not-fully-
	// resolved catalog entry self-corrects within the bound EVEN IF a
	// dirty-mark / refresh-ordering gap is ever missed. This is a
	// bounded-staleness floor, NOT a flag-park: the dirty-mark + refresher
	// remain the primary invalidation; this is the safety net that caps the
	// worst case. Default 0 = DISABLED (the per-entry override is purely
	// additive; with it unset, entries use the standard TTL exactly as
	// before). Operators set it via the chart value.
	envCatalogUnservableTTLSeconds = "CATALOG_UNSERVABLE_TTL_SECONDS"

	// envResolvedCacheMaxResidentBytes is the Ship 4a (0.30.198) byte
	// budget for the PINNED resident region — the eviction-protected cells
	// (expensive prewarmed RAFullList full-list caches). Resident bytes are
	// accounted SEPARATELY from the transient LRU byte budget
	// (RESOLVED_CACHE_MAX_BYTES) and are SKIPPED by the LRU sweep.
	//
	// This is the Ship 4a memory KILL-SWITCH (per the coordinator's
	// single-flag directive — NO new boolean feature flag): it is a TUNABLE
	// byte cap, consistent with RESOLVED_CACHE_MAX_BYTES. Setting it to 0
	// DISABLES pinning — every cell that would otherwise be pinned is stored
	// TRANSIENT instead (LRU-evictable), so the resident region exerts zero
	// memory pressure. A positive value is a hard ceiling: a Put that would
	// push resident bytes past it is stored TRANSIENT (un-pinned) rather
	// than evicting another pinned cell, so a runaway pin set degrades to
	// LRU rather than OOMing the pod.
	//
	// 4a itself is gated entirely under CACHE_ENABLED (ResolvedCacheEnabled);
	// there is NO 4a-specific boolean. Removability comes from the layer's
	// clean code separation (the raFullList class + apiRef Get/Put + this
	// resident region are wholesale-deletable per project_caching_is_provisional),
	// not from a runtime toggle.
	envResolvedCacheMaxResidentBytes = "RESOLVED_CACHE_MAX_RESIDENT_BYTES"

	// envWidgetContentL1Enabled is the Ship G (0.30.16x) opt-in gate for
	// the identity-free widget content L1 layer. Default ON — the layer
	// is the actual zero-cold ship per Diego's 2026-05-21 framing; flag-
	// off it bypasses the upper layer and the dispatcher takes the
	// pre-Ship-G per-user widget L1 path. It is gated UNDER
	// ResolvedCacheEnabled() (the widget content L1 reuses the resolved
	// store + refresher).
	envWidgetContentL1Enabled = "WIDGET_CONTENT_L1_ENABLED"

	defaultResolvedCacheMaxEntries          = 100_000
	defaultResolvedCacheMaxBytes            = int64(2) * 1024 * 1024 * 1024 // 2 GiB
	defaultResolvedCacheTTLSeconds          = 3600
	defaultResolvedCacheMaxEntryAgeSeconds  = 86400 // 24h — the design's signed number
	defaultResolvedCacheSummaryEverySeconds = 300   // 5 min aggregate INFO line

	// defaultResolvedCacheTombstoneTTLSeconds — #189. The window a removed key's
	// bumped generation stays comparable, so an in-flight resolve's tail PutIfGen
	// is refused when a DELETE landed during it. It must cover the longest
	// possible in-flight resolve = the server request WRITE DEADLINE. This
	// default TRACKS main.writeTimeout (300s); the production path OVERWRITES it
	// from the actual writeTimeout via SetTombstoneTTL, so the bound self-adapts
	// with no new env knob (feedback_self_adapt_no_magic_env_knobs). 0 disables.
	defaultResolvedCacheTombstoneTTLSeconds = 300

	// defaultResolvedCacheMaxResidentBytes — Ship 4a (0.30.198). The
	// resident region holds the EXPENSIVE prewarmed RAFullList cells
	// (e.g. admin's full compositions-panels list — ~18 MiB at 49K panels,
	// per feedback_zero_cold_navigations_hard_requirement). The expensive
	// cohorts are FEW + stable (broad-RBAC admin-class cohorts), so the
	// resident set is O(few-cohorts × ~tens-of-MiB). 512 MiB holds ~28 such
	// 18 MiB cells with headroom; it is INSIDE the 24 GiB pod / GOMEMLIMIT
	// envelope and is a SEPARATE budget from the 2 GiB transient LRU. The
	// value is the design-time floor; the tester re-derives it empirically
	// from the per-cohort envelope cost × expensive-cohort count under the
	// real cluster (feedback_capacity_caps_empirical_per_entry_cost) before
	// the default is finalised.
	defaultResolvedCacheMaxResidentBytes = int64(512) * 1024 * 1024 // 512 MiB
)

// CacheEntryClassApistage is the ResolvedKeyInputs.CacheEntryClass
// discriminant for a per-api-stage L1 entry (Ship E, 0.30.116). The
// resolved-output store, the dep-tracker, the LRU/TTL machinery, and
// ComputeKey are all reused verbatim — "apistage" is just a third
// granularity of L1 key, not a new cache. The refresher's resolve-once
// seam branches on it to re-run a single stage rather than a whole
// RESTAction.
//
// NOTE the STRING VALUE is unchanged ("apistage"): it is hashed into the
// cache key (ComputeKey) and is the refresher registry key — rotating it
// would invalidate every in-flight entry. The 0.30.118 rename touches the
// Go const IDENTIFIER only.
const CacheEntryClassApistage = "apistage"

// CacheEntryClassWidgetContent is the ResolvedKeyInputs.CacheEntryClass
// discriminant for Ship G (0.30.16x) — the identity-free widget content
// L1 layer. Sibling to CacheEntryClassApistage, one tier UP: caches the
// resolved widget envelope (not the per-K8s-call envelope) keyed on
// (gvr, ns, name, perPage, page, extras) — Username + Groups OMITTED.
//
// The resolved widget envelope is identity-invariant EXCEPT for the
// per-item `status.resourcesRefs.items[].allowed` boolean — set by
// rbac.UserCan under whichever identity resolved it. The walker
// populates this layer under the SA identity (so the stored flags are
// SA-evaluated, typically all-true for navigation widgets); the
// serve-time gate (gateWidgetEnvelope, dispatchers/widgets.go) OVERWRITES
// every `allowed` flag per-request via rbac.UserCan under the request
// identity before serialisation. The cached body is the SHELL; the body
// that leaves the pod is per-user — same architectural property F1's
// apistage class introduced, applied one tier up.
//
// The string VALUE "widgetContent" is load-bearing: it is hashed into
// the cache key (ComputeKey) AND used as the refresher registry key.
// Rotating it would invalidate every in-flight entry.
const CacheEntryClassWidgetContent = "widgetContent"

// CacheEntryClassRAFullList is the ResolvedKeyInputs.CacheEntryClass
// discriminant for Ship 4a (0.30.198) — the page-INDEPENDENT RESTAction
// full-result-list cache. Sibling to apistage / widgetContent. It caches
// the RA's OWN resolved Status map (apiref/resolve.go's ra.Status) resolved
// UNPAGINATED (PerPage=0/Page=0 → no `.slice` injected → the RA's output jq
// `.slice.perPage // ($sorted|length)` returns the FULL sorted set).
//
// The cell is keyed by the RA's identity (its gvr/ns/name), the per-layer
// binding (BindingUID — identity-bound, same as restactions/widgets), and
// the NON-slice Extras, with PerPage/Page FORCED to 0 (page-independent).
// Every paginated /call that matches on non-slice inputs and differs ONLY
// in slice (page/perPage) SHARES this one cell; the per-/call page is then
// applied as a cheap Go-slice at serve time (see ra_full_list_slice.go).
// Widgets that feed the same RA under the same per-layer binding share the
// SAME cell — the chokepoint dedupe across widgets.
//
// IDENTITY-BOUND (NOT identity-free): RA output is RBAC-narrowed (the
// userAccessFilter `namespaces` stage), so two binding-classes can see
// different rows. ComputeKey therefore folds BindingUID for this class
// exactly as it does for restactions/widgets. The per-request RBAC gate
// (UAF narrowing) is UNTOUCHED — this cell sits ABOVE it, keyed
// per-binding, never cross-binding (design §3.3, raFullList row).
//
// The string VALUE "raFullList" is load-bearing: it is hashed into the
// cache key (ComputeKey) AND used as the refresher registry key. Rotating
// it would invalidate every in-flight entry.
const CacheEntryClassRAFullList = "raFullList"

// ResolvedEntry is the L1 cache value. The pre-encoded JSON bytes are
// what we hand back on a hit; storing the encoded form (rather than the
// runtime *RESTAction / *Widget object) avoids racey shared-state on
// the hit path — readers get an immutable []byte slice.
//
// Sub-ship B (0.30.8) populates the Inputs field so the refresher can
// re-invoke the resolver on UPDATE/PATCH events. RawJSON + CreatedAt
// remain unchanged from sub-ship A.
type ResolvedEntry struct {
	RawJSON   []byte    // pre-encoded resolver output, ready to write
	CreatedAt time.Time // for TTL eviction (reset by every Put, refresh re-Puts included)

	// RefreshCost — #1570: how long the refresh that wrote this entry took, from
	// the refresher worker's start of it (after the customer yield and the rate
	// floor: the #1070 refresh-cycle start) to its accepted terminal Put
	// (replaceIfGenRefresh). It is the cell's own rate floor (refresher.rateFloor):
	// the cell is not re-resolved again until this long after CreatedAt. Zero for
	// every entry no timed refresh wrote (a customer read, the seed, a direct
	// refill): no floor, so that cell's first refresh runs at once and measures it.
	RefreshCost time.Duration

	// BornAt — 1.12.6 C5 (design §7): when the FIRST entry under this key
	// was Put. Put inherits it from the entry it replaces, so unlike
	// CreatedAt it is NOT reset by a refresh re-Put; Get evicts an entry
	// older than RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS (evict_max_age_total)
	// and the next traffic re-resolves it from scratch. This is the
	// bounded-lifetime backstop for a wrong refresh: no L1 cell can be
	// served for longer than the max age without a cold re-resolve. Zero on
	// a first Put means "now"; a non-zero value on a first Put is honoured
	// (tests, and any future caller that knows the real birth).
	BornAt time.Time

	// SeededAtBoot marks an entry written by the Phase-1 boot seed
	// (seedOneWidget / seedOneRestaction Put), as opposed to a real
	// user-/call resolve. #130 F3 seed-attribution observable: the
	// resolved_cache.lookup hit path reads this to tag hit_source
	// "seed" vs "traffic" and increment hits_seed_attributable, so
	// "did the boot seed warm this cell" is answerable without forensics.
	// Boolean provenance ONLY — carries no per-user data, so it is
	// leak-safe. A refresher/traffic re-Put of the same key overwrites the
	// entry with SeededAtBoot=false (the natural zero value), correctly
	// re-classifying the cell as traffic-warmed once real traffic replaces
	// the seed. Purely additive: legacy entries default false = "traffic".
	//
	// #507 — IT IS ALSO HALF OF warmLocked, which makes it a capability and not
	// just a label: stamping it true makes a cell test WARM even though no
	// customer has ever read it. Only the BOOT seed may do that. The
	// post-readyz seed modes (keepwarm, gvr-discovered, #258 rbac-shift) write
	// through the same two primitives but carry the RESIDENT cell's flag through
	// instead of stamping it (dispatchers.seedProvenanceForMode), because the
	// keepwarm sweep re-Puts resident cells on a cadence and a stamp there
	// defeated #496's warmth gate indefinitely.
	SeededAtBoot bool

	// StaleDerived (#710 PR-2b, metadata only) marks a customer cell whose
	// resolve was served at least one KNOWN-STALE content cell as input (the
	// D2 stale serve: "show then replace", owner ruling 1). Its debt refill
	// re-resolves and replaces it, pushing the armed tab; a re-Put by any path
	// starts a fresh entry without the flag.
	StaleDerived bool

	// resolveStart (#1198) is where the resolve that produced this body began on
	// the dep-event sequence (its #375 startSeq), and hasResolveStart whether it
	// had one. Set by every Put (putPreamble) before the entry is published. It
	// lets a stale serve that opens after this Put ask the cell what the Put could
	// not tell it (replaces, stale_push.go).
	resolveStart    uint64
	hasResolveStart bool
	// edgesDropped (#1724) — the resolve that produced this body read a version nobody
	// watches any more (#1921; depGenSink.edgeDropped, copied by putPreamble). Such an
	// entry is untracked for its whole life.
	edgesDropped bool
	// unreadLists (#1883) — the lists the resolve that produced this body names
	// and does not depend on: refused to its identity, or never asked for
	// (unread_lists.go; copied by putPreamble). Counted, never served.
	unreadLists []DepKey
	// olderCopies, of a full list, are the stored answers that it was cut from as they are and
	// that may have missed a change when it was stored (marks_check.go; copied by putPreamble).
	// Counted, never served.
	olderCopies []marksCopy

	// SeedOrigin (#841, metadata only) is the seed class whose seed INSERTED
	// this cell — SeedOriginBase / SeedOriginLearned — or "" for a cell traffic
	// or the refresher created. It belongs to the key's lineage like BornAt:
	// putCoreLocked's replace-in-place keeps the prior entry's origin whatever
	// the re-Put carries. Never read by warmLocked, a key or a log line; it
	// feeds snowplow_prewarm_seed_origin only (seed_origin.go).
	SeedOrigin string

	// StageOutcomes (#904; every resolving class since #1319) is the
	// X-Snowplow-Stage-Outcomes value of the resolve that produced RawJSON, so
	// an L1 hit answers with the same header as the cold resolve did: a
	// RESTAction cell's own stages, a widget cell's apiRef RESTAction's stages,
	// a RESTAction full list's (replayed to the widget sliced from it). ""
	// means every stage succeeded (a RESTAction header is then [], a widget
	// carries none), which is the only outcome most stored cells can have: a
	// cell is stored only when no stage failed, or when every failure is certain
	// (#681 DenialOnly: a per-identity denial, a read not sent for its path). Stage
	// names and reason codes
	// only, never identity or data.
	StageOutcomes string

	// Inputs is the canonical key-input bundle the entry was resolved
	// from. The refresher uses it to drive a re-resolve when an
	// UPDATE/PATCH event fires for any of this entry's dep tuples.
	// Nil-safe: a missing Inputs (e.g., legacy 0.30.7 entries during a
	// rolling restart) skips refresh but still serves TTL+LRU correctly.
	Inputs *ResolvedKeyInputs

	// ContentAsOf — #765 option A, the content stamp: for an identity-free apistage
	// content cell stored by a fill leader, the dep-event seq its data read started
	// at (the fill flight's #375 content-sink startSeq). A refresher re-resolve reuses
	// the cell instead of re-filling it when ContentStampCovers says the read is not
	// older than the change that triggered the refresh. 0 = unknown (every other
	// producer): the refresher re-fills, as before #765. Set before the Put, never
	// mutated after; in-memory only, so it never outlives the process whose
	// depEventSeq it counts.
	ContentAsOf uint64

	// Items / ItemsAPIVersion / ItemsKind — Ship 0.30.121 R3 — the
	// pre-parsed LIST envelope for a CacheEntryClassApistage CONTENT
	// entry. F1's content-gate (gateListEnvelope) re-unmarshalled the
	// stored RawJSON envelope on EVERY content-Get-hit to run
	// filterListByRBAC over the items — the ~1.73 GiB double-unmarshal.
	// R3 parses the envelope's items ONCE at the content-entry Put site
	// and stores them here; the content-gate then runs filterListByRBAC
	// directly over Items and skips the unmarshal. Output is byte-
	// identical by construction (same parse -> filter -> marshalAsList
	// pipeline; only the unmarshal TIMING moves from per-hit to per-Put).
	//
	// Populated ONLY for CacheEntryClassApistage LIST content entries
	// (name=="" — a collection). Nil for restactions/widgets entries and
	// for apistage GET-by-name entries (gateGetEnvelope is left as-is).
	// A nil Items means "no pre-parse — gate via the RawJSON unmarshal
	// path" so the field is purely additive and back-compatible.
	Items           []*unstructured.Unstructured
	ItemsAPIVersion string
	ItemsKind       string

	// itemsLazy is the #578 LAZY form of the three fields above: the same
	// pre-parsed envelope, materialised on FIRST SERVE instead of at Put.
	//
	// WHY THE TIMING MOVED AGAIN. R3 moved the parse from per-Get-hit to
	// per-Put because Puts << Gets in steady state. That premise does not
	// hold for a cell the refresher keeps rebuilding: measured on krateo-057
	// with the portal IDLE for 38 minutes, every one of 3,876 entries had
	// lastRead 2,300-2,500s while the refresher completed 33.7 refreshes/s —
	// so the per-Put parse ran continuously for cells NOBODY read, and
	// parseListEnvelope was 27.6% of a 30s CPU profile on a pod pinned at
	// 98.75% of its CPU limit with zero users.
	//
	// Lazy is never worse than either placement: nothing is parsed while a
	// cell goes unread, and a read pays exactly one parse per refresh
	// generation (the field is only ever written on a fresh entry, so a
	// rebuilt cell starts empty again and re-materialises on demand).
	//
	// ATOMIC POINTER FOR THE READ, ONE PARSE PER ENTRY (#883 F3). Reads of a
	// published value are lock-free on the serve path. The FIRST materialisation
	// runs exactly once: itemsParseMu admits one parser, and every concurrent
	// first reader waits on it and then returns the value that parser published.
	// Before #883 a concurrent double-parse was tolerated as "harmless" (the CAS
	// kept one tree and dropped the rest); bench run 15 measured what that costs
	// on a 50K-item list — N first readers ran N full parses at once, and that
	// burst was the 1.12.54 OOM kill. A waiter is never slower than running its
	// own parse: the parse it waits on started first. The published maps are
	// still built privately by the one parser (stripManagedFields runs before
	// any serve aliases them), the invariant the eager path depends on.
	itemsLazy    atomic.Pointer[lazyListItems]
	itemsParseMu sync.Mutex

	// listCell — #854: an ANCHORED apistage LIST content cell keeps its items
	// incrementally (list_cell.go). Such an entry has no RawJSON and no Items;
	// readers take a generation through ListCell().Snapshot, and every body
	// reader goes through Raw() / RawLen(). Set only by NewListCellEntry.
	listCell *ListCell

	// Ship 0.30.242 H.c-layered Phase 2 step 2a (commit subsequent to
	// 1d93d02): the previous `CohortGates atomic.Pointer[CohortGateMemoStore]`
	// field — Ship GMC / 0.30.174's per-(content-entry × cohort) memo of
	// filterListByRBAC's kept-name set — is REMOVED. Under H.c-layered the
	// apistage cell is RBAC-narrowed AT POPULATE TIME by the specific
	// binding that authorised it (design §3.4); the per-cohort gate-memo
	// is no longer needed because every cohort sharing this binding sees
	// the SAME items. The CohortGateMemoStore type, NewCohortGateMemoStore
	// constructor, and CohortGateMemoStoreLoadOrInit accessor were deleted
	// alongside the field source file (cohort_gate_memo_store.go) in commit
	// 1d93d02. The serve-time `apistage` filtering call site in
	// internal/resolvers/restactions/api/apistage.go:586 is migrated in
	// Phase 2b to serveParsedListEnvelope (a direct cell-items serve — no
	// per-cohort filter).

	// Pinned — Ship 4a (0.30.198) — marks the entry as RESIDENT: it lives
	// in a separate byte budget (maxResidentBytes) and is SKIPPED by the
	// transient LRU eviction sweep (evictUntilUnderCapsLocked). Set true
	// ONLY for EXPENSIVE prewarmed RAFullList cells (measured-cost
	// predicate — resolve wall-ms or envelope bytes over a threshold), so
	// admin's first compositions-page visit hits a warm cell rather than a
	// thrash-evicted seed (the prior cold-nav failure mode —
	// feedback_zero_cold_navigations_hard_requirement). A pinned entry is
	// still TTL- and DELETE-evictable; only LRU pressure spares it. The
	// refresher re-pins (Pinned=true) on every re-resolve so a dirty-mark
	// never demotes a pinned cell to transient.
	//
	// Read/written ONLY under ResolvedCacheStore.mu (it participates in the
	// resident byte accounting). The field is set on the *ResolvedEntry
	// before Put; Put reads it under mu to decide resident vs transient
	// accounting.
	Pinned bool

	// contentVersion — #406: content version of a RAFullList entry (0 for every
	// other class), stamped under mu by raLayerCommitLocked as the entry is stored:
	// the resident prior's version when the bytes are identical, a new one otherwise.
	// Widgets that Go-slice the entry carry it to their Put (ra_full_list_layers.go).
	// Written only under mu before the entry is readable; never mutated after.
	contentVersion uint64

	// digest — #1324: the memoised ContentDigest of the entry's body (Raw()),
	// computed on first use (the first armed response that stamps
	// X-Snowplow-Refresh-Digest, or the first /refreshes arm that compares
	// against it) and published once (content_digest.go). A pure function of
	// the immutable body, so every racer computes the same value.
	digest atomic.Pointer[string]

	// recentHitters — #444: the last few DISTINCT identities (username + groups,
	// nothing else) that were served this cell on a customer hit, most recent
	// first, at most recentHittersCap. The refresher draws a replacement
	// representative from them when the recorded one has drifted out of the
	// cell's RBAC class (every candidate is re-verified against the key's class
	// before use, so a stale tuple can never be promoted). In-memory only: never
	// logged, never exported, never part of ResolvedEntryMeta (#262 redaction
	// rules). Copy-on-write behind an atomic pointer, so noting a hit takes no
	// store lock; putCoreLocked carries it across a replace-in-place.
	recentHitters atomic.Pointer[[]HitterIdentity]

	// servedViews — #1430: the digests of what each identity is served from
	// this cell when it is gated per requester, keyed by every input of the
	// gate (served_view_memo.go). It belongs to the cell's ANSWER: putCoreLocked
	// carries it across a replace-in-place and the first read for an entry with
	// another answer drops it. Digests only, never a body; in-memory only,
	// never logged, exported or copied into ResolvedEntryMeta.
	servedViews atomic.Pointer[servedViewMemo]

	// TTLOverride — R1 Layer 2 (#36) bounded-staleness backstop. When > 0,
	// THIS entry expires after TTLOverride instead of the store's standard
	// ttl. Set to the short CATALOG_UNSERVABLE_TTL_SECONDS when an apistage
	// entry is stored while its GVR informer is not servable, so a degraded
	// catalog entry self-evicts within the bound even if a dirty-mark is
	// missed. Zero means "use the store's standard ttl" (the default for
	// every healthy entry) — purely additive. Read in Get's TTL check;
	// also folded into the metadata ttl-remaining projection. Set before
	// Put; not mutated after.
	TTLOverride time.Duration

	// ExternalTTL — external-widget bounded-TTL cache (Option A,
	// 2026-07-10). Set true ONLY on the external-TTL Put branch
	// (widgets.go, the `krateo.io/external-cache-ttl-seconds` opt-in).
	// Marks a bounded-staleness external entry that has NO dep edges and
	// therefore MUST NOT arm a /refreshes subscription. It is read on the
	// HIT-serve path to SUPPRESS the X-Snowplow-Refresh-Key header (the
	// browser-side arming trigger) — the one runtime signal the HIT path
	// has that the entry is external-TTL, since the context-scoped
	// ExternalTouchedSink is gone by then (it lives only for the duration
	// of a resolve, and a HIT does no resolve).
	//
	// Zero value (false) = a normal entry → today's behavior byte-
	// identical (C4): the header stamps exactly as before. In-memory cache
	// state ONLY — never wire-encoded (not part of RawJSON), so a rolling
	// restart or feature-off deploy simply loses the marker and the entry
	// TTL-evicts / re-resolves as a plain entry. Set before Put; not
	// mutated after.
	ExternalTTL bool
}

// ResolvedKeyInputs is the canonical key-input bundle. The exact set
// of fields is binding: any change shifts the key space and instantly
// invalidates every in-flight cached entry — bump the constant
// resolvedKeyVersion below as part of any such change so the salt
// guarantees clean separation across rolling restarts.
//
// Ship A.3 / 0.30.179 — Username + Groups REMOVED. The identity-bound
// classes (restactions, widgets) keyed on BindingSetHash, a uint64 hash
// of the cohort's RBAC binding-pointer-set.
//
// Ship 0.30.242 H.c-layered (Phase 2 step 2a) — BindingSetHash REPLACED
// with BindingUID string. The L1 cell key now carries the metadata.uid
// of the FIRST-MATCH binding that authorised THIS layer's access for
// the request's identity. Per-binding sharing (finer granularity than
// per-cohort): two users granted by the SAME binding share the cell;
// the same user with different bindings authorising different layers
// gets different cells per layer (the per-binding granularity advantage
// over v3, design §1.2).
//
// HG-178.6 falsifier: no `Username string` + `Groups []string` literal
// columns survive in ResolvedKeyInputs for restactions/widgets.
// AtRiskClass is the #261 serve-time-detector MARK computed at KEY-MINT (as a
// byproduct of the mint-time EvaluateRBAC key-derivation call + a bindings_by_gvr
// index query) and carried on ResolvedKeyInputs so the L1 hit-site merely READS
// it — never re-evaluates RBAC or the index at hit (pm load-bearing #4). It
// records WHY a served cell is at risk for the bounded self-stale-leak class
// (a BindingUID identity key that can rotate with no sub-gen bump). Observability
// only; the keying fix is v7-deferred.
type AtRiskClass int

const (
	// AtRiskNone (0/default) — the mint found no at-risk carrier for this cell.
	AtRiskNone AtRiskClass = iota
	// AtRiskImplicitGroup — #261 case-2: the mint-time first-permitting binding's
	// winning subject matched only through an implicit group (an RBAC fact from
	// EvaluateRBAC's WinningSubjectClassOut).
	AtRiskImplicitGroup
)

type ResolvedKeyInputs struct {
	// CacheEntryClass is the entry-class discriminant — one of the string
	// values "restactions", "widgets", "apistage", "widgetContent", or
	// "raFullList". (Renamed from HandlerKind in 0.30.118; the string
	// VALUES are unchanged — they are hashed into the key and used as
	// refresher registry keys.)
	CacheEntryClass string
	Group           string // dispatched CR's GVR Group
	Version         string // dispatched CR's GVR Version
	Resource        string // dispatched CR's GVR Resource
	Namespace       string // dispatched CR namespace
	Name            string // dispatched CR name

	// BindingUID — Ship 0.30.242 H.c-layered — the per-layer first-match
	// binding identity that authorised this cell's access for the
	// request's identity. Replaces the v3 BindingSetHash uint64 cohort
	// hash with a finer-grained per-binding string identity:
	//
	//   ""            — anonymous / no permit / no snapshot (cache=off / pre-ready)
	//   "C:<uid>"     — ClusterRoleBinding match
	//   "R:<ns>/<uid>" — RoleBinding match (ns prefix carries scope)
	//
	// Folded into ComputeKey for every class EXCEPT widgetContent. The
	// "C:" / "R:" prefixes keep CRB and RB UIDs from aliasing; the
	// "R:<ns>/" prefix on RBs also carries namespace scope into the
	// identifier directly (defensive — apiserver does not reuse UIDs
	// across namespaces, but the prefix shape makes that invariant
	// machine-readable from the BindingUID alone).
	//
	// SOT for derivation: cache.BindingUIDFromCRB / BindingUIDFromRB in
	// internal/cache/match_subject.go (the lint-allowlisted derivation
	// site — design §4.3).
	BindingUID string

	// SubjectBindingSet — #423. The digest of EVERY binding (CRB + RB, every
	// namespace) whose subjects match the requester — rbac.SubjectBindingSetDigest.
	// Folded into ComputeKey for every identity-bound class (everything except
	// widgetContent), right after BindingUID.
	//
	// WHY: BindingUID names only the FIRST binding granting the dispatched CR's
	// GET. Two users co-bound by it shared one cell even when one held an extra
	// binding that changed what the RESTAction's own steps could read; the hit
	// path serves RawJSON verbatim, so the other was served data their RBAC
	// denies (#423). Every verdict EvaluateRBAC can return is a function of the
	// requester's matching-binding set, so equal sets ⇒ byte-identical output
	// and the sharing below is sound; a different set ⇒ a different key.
	//
	// Every mint site of an identity-bound key MUST set it — dispatchCacheLookupKey
	// (restactions + widgets, customer AND prewarm seed) and the apiref
	// seedFullListRAKey (raFullList). The refresher re-derives its key from the
	// carried Inputs, so it inherits the field.
	SubjectBindingSet string

	// RepresentativeUsername + RepresentativeGroups — Ship A.3 / 0.30.179
	// Option A; KEPT in H.c-layered. The L1 cell is per-binding (keyed by
	// BindingUID), but the REFRESHER must re-resolve under a CONCRETE
	// identity (a request runs as a single user; objects.Get + RBAC
	// narrowing need a username + groups). The first writer's identity is
	// recorded here as the representative tuple for re-resolve.
	//
	// CORRECTNESS: every member of the equivalence class authorised by
	// the same BindingUID resolves to BYTE-IDENTICAL output (per-binding
	// sharing is the equivalence-class invariant — feedback_l1_per_user_
	// keyed_never_cohort.md compliant because per-binding sharing IS the
	// equivalence class for users granted by the same binding). The
	// representative is therefore EQUIVALENT to any other binding-class
	// member at resolve time. If the binding is deleted, the cell is
	// dirty-marked by BindingUID; the next /call MISSes, the seed
	// reseeds under a fresh representative — no stale-identity risk.
	//
	// EXCLUDED FROM COMPUTEKEY. These fields are bookkeeping carried on
	// ResolvedEntry.Inputs, NOT key material. Two members writing the
	// same cell must NOT shift the cell's identity by name; ComputeKey
	// skips them entirely.
	RepresentativeUsername string
	RepresentativeGroups   []string

	PerPage int
	Page    int
	Extras  map[string]any

	// Stage is set ONLY for CacheEntryClass=="apistage" entries (Ship E,
	// 0.30.116). It carries the per-stage discriminator string —
	// stage id + O5 canonical filter-hash + a hash of the stage's
	// effective dict input (its dependsOn predecessor output). Empty
	// for "restactions"/"widgets" entries, so ComputeKey is
	// byte-identical to 0.30.115 for every non-apistage key (a
	// pre-existing entry's key does not shift). The api-stage resolver
	// builds the Stage value; ComputeKey only folds it into the hash.
	Stage string

	// Query — #618. The CANONICAL query string of an apistage content call
	// (labelSelector / metadata.name|namespace fieldSelector, re-rendered and
	// sorted by the api package's planListQuery). Empty for every call without
	// a query and for every non-apistage class. It is content-determining: a
	// selector LIST and the unselected LIST on the same (gvr, ns) return
	// different items, so ComputeKey folds it (only when non-empty — see
	// ComputeKey), and the refresher rebuilds the call path from it so a
	// re-dispatch re-applies the same selector.
	Query string

	// HasUAF — true when the resolved cell holds a userAccessFilter-narrowed
	// body: the RESTAction declares the stage, or the resolve's UAFTouchedSink
	// observed a refilter. Stamped at every Put site that can write such a body
	// and CARRIED on ResolvedEntry.Inputs so the refresher re-Put (which has only
	// the stored Inputs, not the CR) keeps it. It selects NO TTL (#1651 removed
	// the #118 (d) short cap); it drives the identity-free-class Put decline and
	// the cached-UAF acceptance counter.
	//
	// EXCLUDED FROM COMPUTEKEY. Like RepresentativeUsername/Groups above, this
	// is bookkeeping carried on Inputs, NOT key material — ComputeKey does not
	// hash it, so it does NOT shift the key space.
	HasUAF bool

	// RBACSubGen — #118 (c) DURABLE fix. The requesting identity's EFFECTIVE
	// per-subject RBAC sub-generation (RBACSubGenForSubject over the user +
	// groups (+ SA) counters), FOLDED INTO ComputeKey for every identity-bound
	// class (like BindingUID; EXCLUDED for widgetContent, which is identity-free).
	// A grant/revoke that touches this user's OWN bindings bumps a subject
	// counter → this term changes → new key → cold miss → fresh resolve → fresh
	// UAF refilter. Blast radius = only users whose own bindings changed (herd-
	// proportional; survives the 50K install storm that global RBACGen dies in).
	// Stamped by dispatchCacheLookupKey (helpers.go) from the RBACSubGenForSubject
	// reader for EVERY caller that derives a key through it — the dispatch /
	// subscription serve path AND the seed (seedOneRestaction / seedOneWidget
	// derive their Put key with dispatchCacheLookupKey under the cohort identity),
	// so a seed cell's key equals the serve key: there is no RBACSubGen==0 seed
	// class. What #118 (c)-v2 GAP-3 left open was REACHABILITY, not keying: after
	// a rotation moves a subject's sub-gen, its new key is cold until something
	// re-seeds it. #258 closes that edge: the RBAC-shift hook (flushPendingSubGenBumps
	// → notifyRBACShift) re-seeds the rotated subjects' resident cohorts under
	// their new sub-gen. UNLIKE HasUAF this IS folded into ComputeKey →
	// resolvedKeyVersion (v4→v5→v6 across (c) and (c)-v2).
	//
	// #682 — RBACSubGenForSubject also folds the process-wide boot-window epoch
	// (rbac_subgen_epoch.go; since #1439 the fold is the latest state of the
	// RBAC state clock, not a sum). That is a term of THIS existing dimension,
	// not a new identity input: no key-format change, no resolvedKeyVersion bump, and
	// identity-free classes (which do not fold RBACSubGen) never rotate on it.
	RBACSubGen uint64

	// AtRiskClass — #261 serve-time-detector MARK-AT-MINT. Computed by
	// dispatchCacheLookupKey as a byproduct of the SAME EvaluateRBAC call that
	// derives BindingUID (case-2 via WinningSubjectClassOut), so the L1
	// hit-site READS this mark and bumps the detector counter WITHOUT
	// re-evaluating RBAC at hit (pm load-bearing #4). (The case-3 class, a
	// binding skipped at the index build, was retired with that skip, #1449.)
	//
	// EXCLUDED FROM COMPUTEKEY. Like RepresentativeUsername/Groups and HasUAF
	// above, this is bookkeeping carried on the derived inputs, NOT key material
	// — ComputeKey does not hash it, so adding it does NOT shift the key space
	// (no resolvedKeyVersion bump) and a cell keeps the SAME key.
	AtRiskClass AtRiskClass

	// RequestExtras — #1793. The REQUEST part of Extras: the request's extras
	// filtered to the widget's declared spec.keyExtras, with no inline
	// (apiRef.extras / resourcesRefsTemplateExtras) values and no injected
	// identity. Extras is the whole key material; this is what the widget's
	// resolve input was built from, so the refresher resolves with exactly it and
	// a refresh renders the body a dispatcher request renders.
	//
	// EXCLUDED FROM COMPUTEKEY. Bookkeeping like AtRiskClass: it is a subset of
	// Extras (already folded), so no key moves and no resolvedKeyVersion bump.
	RequestExtras map[string]any
}

// resolvedKeyVersion is folded into every key hash so a key-schema
// change forces a clean break across rolling pods. Bump on any change
// to ResolvedKeyInputs fields or the key-encoding logic.
//
// NOT bumped for Ship E's Stage field: ComputeKey folds Stage in only
// when it is non-empty (see ComputeKey), so every "restactions" /
// "widgets" key — Stage=="" — hashes byte-identically to v1. A version
// bump would needlessly rotate the whole key space on the 0.30.116
// rolling restart for zero correctness gain.
//
// Ship A.3 / 0.30.179 — BUMPED v1 → v2. The identity field shape
// changed (Username + Groups removed; BindingSetHash added) so every
// pre-0.30.179 key is structurally different from a fresh key for
// the SAME cohort. The salt rotation forces a clean break across the
// rolling restart: pre-v2 entries never serve as v2 hits (AC-178.3).
//
// Ship 1 / 0.30.195 — BUMPED v2 → v3. BindingSetHash now hashes the
// binding's immutable metadata.uid instead of its pointer address
// (rbac_cohort_gen.go — collectCohortBindingIDs / fnv64aIdentities). The
// hash VALUE for the same logical cohort differs from the v2 pointer-set
// value, so a pre-0.30.195 (pointer-keyed) L1 entry MUST NOT be served as
// the new UID-keyed entry for the same cohort. The salt rotation forces a
// clean rolling key break: pre-v3 entries never serve as v3 hits.
//
// Ship 0.30.242 H.c-layered (Phase 2 step 2a) — BUMPED v3 → v4. The
// identity field changed from BindingSetHash uint64 (cohort hash over
// the matched binding-set) to BindingUID string (first-match per-layer
// binding identity). The ComputeKey body fold rotates from a uint64
// LittleEndian encoding to a UTF-8 string write — pre-v4 keys are
// structurally different from v4 keys for the SAME logical access. The
// salt rotation forces a clean rolling key break: pre-v4 (cohort-keyed)
// entries never serve as v4 (per-binding-keyed) hits.
//
// Additionally, the v3-v4 fold also drops the apistage exclusion: under
// v3 the apistage cell was identity-free at the ComputeKey level (the
// per-cohort gate-memo filtered items at serve time); under v4 the
// apistage cell folds BindingUID like every other identity-bound class.
// The cohort-gate-memo apparatus is deleted (design §3.4). Pre-v4
// apistage entries CANNOT serve as v4 hits even under the same identity
// because the v3 key did not encode identity.
// Ship #118 (c) — BUMPED v4 → v5. ComputeKey now folds RBACSubGen (the
// requesting identity's per-subject RBAC sub-generation) alongside BindingUID
// for every identity-bound class. A pre-v5 cell's key did not encode the
// sub-gen, so it is structurally different from a v5 key for the SAME access;
// the salt rotation forces a clean rolling key break — no pre-fix (RBAC-blind)
// entry serves as a post-fix hit across the restart (C-118-7).
//
// Ship #118 (c)-v2 — BUMPED v5 → v6. The RBACSubGen FIELD SHAPE is unchanged
// (still uint64), but its TIMELINE changed: (c) v1 (v5) bumped the sub-gen
// SYNCHRONOUSLY on the RBAC delta event; (c)-v2 defers the bump to
// snapshot-publish (rbac_subgen_pending.go, GAP-2). For a subject mid-
// transition at the rolling-restart boundary, the SAME logical access can map
// to a different sub-gen under the two regimes → a v5 cell could be served as
// a v6 hit and re-pin the very staleness this fix removes. The salt rotation
// forces every pod to treat pre-v6 cells as non-hits — a clean cross-regime
// break, identical rationale to v3→v4 and v4→v5.
// #423 — BUMPED v6 → v7. ComputeKey now folds SubjectBindingSet (the digest of
// every binding matching the requester) for every identity-bound class. A v6
// cell was keyed by the first-match BindingUID alone and could be SHARED by two
// users whose step-level RBAC differs — exactly the cross-identity serve #423
// removes — so no v6 cell may serve as a v7 hit. The salt rotation makes every
// pre-v7 cell unreachable on rollout; the prewarm seed re-mints under v7 before
// readyz admits traffic (readyz gates on prewarm complete).
// #435 — BUMPED v7 → v8. The raFullList key now folds RBACSubGen (stamped by
// apiref.seedFullListRAKey, the single raFullList key builder; it was 0 for that
// class before). A v7 raFullList cell was blind to a Role-rules edit and to a
// grant-then-revoke inside its resolve, so no v7 cell may serve as a v8 hit.
//
// NOT bumped for #1871 (requestSameAsInline): only the key of a widget request
// whose declared extra equals an inline extra of the same name moves (owner
// decision, 2026-12-22). Every other key keeps its bytes, and the old key of that
// one combination still names a correct cell: the request without the extra.
const resolvedKeyVersion = "v8"

// ResolvedCacheStore is the L1 resolved-output cache: a bounded LRU
// guarded by a single mutex with a per-entry byte budget. Constructed
// lazily by ResolvedCache(); never read or written without holding mu.
//
// Exported only so dispatchers and tests can take a handle; production
// code MUST go through cache.ResolvedCache() rather than instantiating
// stores directly.
type ResolvedCacheStore struct {
	mu sync.Mutex

	// depStrip removes every dep edge recorded for an L1 key. 1.12.7 F6a strips
	// edges inside deleteForDep, under the same mutex hold as the index delete,
	// and it must strip them from the tracker this store is actually wired to
	// rather than from the process singleton — a non-singleton tracker (every
	// hermetic fixture) would otherwise have its records left behind.
	//
	// A HOOK, NOT A TRACKER POINTER (architect review, 1.12.7). Holding a
	// *DepTracker here would make this a second field describing the same
	// relationship DepTracker.store already describes, and invite the question
	// of which one owns which. A callback has no ownership to reason about, and
	// it is the idiom every other seam of this kind in this package uses
	// (SetRefreshHook, RegisterGVRDiscoveredHook, publishEvictionFn).
	//
	// nil until DepTracker.SetStore installs it, in which case the singleton is
	// the correct fallback: nothing else can hold edges for a store no tracker
	// has claimed. See stripDepEdges.
	depStrip atomic.Pointer[depStripFn]

	// register connects the store with the wired dep tracker (register_weight.go): the
	// tracker learns of every stored key, with its CacheEntryClass, so a dirty-mark is
	// attributed to its entry class from the dep edge itself, with no store read on the
	// mark path (#479 1b / #603 PR-0); and the store reads what the records of its
	// entries weigh. nil until DepTracker.SetStore installs it.
	register atomic.Pointer[registerHooks]

	// clock (#930) is the store's time source: every instant the store stamps on
	// a cell (CreatedAt, BornAt, lastRead) and every age it compares against a
	// bound (TTL, maxEntryAge, the #378 re-mint window, the #316 refresh lead)
	// is read from it, so ONE clock decides a cell's whole lifetime. nil reads
	// time.Now, which is all production ever uses. A test installs a virtual
	// clock to drive the reaper and the lazy bounds through exact instants
	// instead of sleeping through real ones (issue378_remint_test.go F4a).
	// Pure work-duration measurements (the batch hold timers) stay on the real
	// clock: they time this process, not a cell.
	clock atomic.Pointer[func() time.Time]

	// LRU eviction order: front = most-recently-used.
	order *list.List
	// layers — #406: the raKey <-> widget consumer index (ra_full_list_layers.go).
	// Updated under mu (lock order mu → layers.mu).
	layers raLayerIndex

	// Lookup index. Value is *list.Element whose Value is *lruItem.
	index map[string]*list.Element

	maxEntries int
	maxBytes   int64
	ttl        time.Duration

	curBytes int64

	// #1887 — watched_cells.go. tell: the watched keys the running critical section
	// evicted (unlockAndTell). evictSubscribedTotal counts those evicted for memory;
	// roomRefusedTotal counts writes not stored because their own cell was the one
	// that had to go.
	tell                 []string
	evictSubscribedTotal atomic.Uint64
	roomRefusedTotal     atomic.Uint64
	// written: the answers the running critical section stored (marks_check.go, unlockAndTell).
	written []marksWrite
	// evictedFor counts the evictions for memory by the limit that asked (reportMemory).
	evictedFor evictedFor
	// memoryFull is what the walk reported last (reportMemory).
	memoryFull memoryReport

	// Ship 4a (0.30.198) — PINNED resident region. maxResidentBytes is the
	// separate byte budget for entries with ResolvedEntry.Pinned==true;
	// curResidentBytes tracks the live resident weight. Resident entries are
	// SKIPPED by evictUntilUnderCapsLocked (the transient LRU sweep) and are
	// NOT counted in curBytes — the two budgets are independent. A
	// maxResidentBytes of 0 DISABLES pinning (Put stores everything
	// transient). residentEntries is the live resident entry count, surfaced
	// in Stats for the prewarm-coverage falsifier.
	maxResidentBytes int64
	curResidentBytes int64
	residentEntries  int

	// 1.12.6 C5 — bounded entry lifetime measured from ResolvedEntry.BornAt
	// (see the field). 0 disables. Read once at construction.
	maxEntryAge time.Duration

	// Falsifier counters (atomic; safe to read without mu).
	hitTotal         atomic.Uint64
	missTotal        atomic.Uint64
	evictLRUTotal    atomic.Uint64
	evictTTLTotal    atomic.Uint64
	evictMaxAgeTotal atomic.Uint64 // 1.12.6 C5: evictions past maxEntryAge (Get-lazy + #248 reaper)
	evictDeleteTotal atomic.Uint64 // 0.30.8: DELETE-event-driven evictions
	storeTotal       atomic.Uint64
	// #444: identity-bound cells the refresher evicted because no in-class
	// representative could be found to refresh them (a cold, correct refill
	// instead of a stale cell until the TTL).
	evictNoRepresentativeTotal atomic.Uint64
	// #1255: cells evicted because a later resolve of their key proved it can
	// no longer be stored (EvictOnPermanentDecline / EvictUnstorable).
	evictUnstorableTotal atomic.Uint64
	// #1265: live absence-ledger records forgotten for room (absence_ledger.go).
	absenceOverwrites atomic.Uint64

	// #248 — resident cells carrying a live refreshSuppressed marker, recomputed
	// on every reaper walk (startResolvedCacheSummary tick). This is a GAUGE, not
	// a monotonic counter: it reads non-zero DURING the decline-freeze (the ~143
	// UAF-declined-and-never-refreshed cells) and distinguishes them from
	// never-yet-refreshed cells (not suppressed). A during-defect detector.
	suppressedResidentGauge atomic.Uint64

	// #315-warm C4 detector — resident WARM cells (read within TTL OR seeded)
	// that are ALSO past maxEntryAge, recomputed on every reaper walk. A GAUGE:
	// the AT-RISK population that #315's cold-evict deliberately does NOT reap
	// (evicting a warm cell would manufacture a cold nav, C3) and that #316's
	// refresh keeps fresh but does NOT re-mint under a new key. Its age-triggered
	// re-mint is the DEFERRED C5 sibling of #258's reseed. Framed as the #261
	// T1/T3 AT-RISK population (off-zero => a warm cell is outliving the cap
	// without a from-scratch re-mint), NOT a confirmed-leak count.
	warmPastMaxAgeGauge atomic.Uint64

	// #376 — resident WARM cells split by warmth SOURCE, recomputed on the same
	// reaper walk as the gauges above (where `warm` is already evaluated per cell).
	// warmSeededGauge = SeededAtBoot cells; warmLastReadGauge = cells warm via a
	// read-within-TTL lastRead and NOT seeded. The decomposition makes #376
	// observable: once GetNoTouch stops internal reads from stamping lastRead, the
	// lastRead bucket on an unbrowsed cluster collapses toward ~0 while the seeded
	// bucket holds. GAUGES (up/down), recomputed every tick, not monotonic totals.
	warmSeededGauge   atomic.Uint64
	warmLastReadGauge atomic.Uint64

	// #378 — the warm-cell cap detectors. A maxAge / TTL eviction of a WARM cell
	// (warmLocked: seeded, or read within the TTL) on the CUSTOMER read path is a
	// cold navigation the working set did not deserve; evictMaxAgeWarmCustomerTotal
	// is the owner's P5 trigger (non-zero after P1 on an exercised pod = re-mint
	// did not cover the cell). The internal twin counts the same evict on the
	// GetNoTouch path (the refresher dequeue / seed sweeps), which no customer saw.
	// Monotonic; evict_max_age_total / evict_ttl_total are unchanged supersets.
	evictMaxAgeWarmCustomerTotal atomic.Uint64
	evictMaxAgeWarmInternalTotal atomic.Uint64
	evictTTLWarmCustomerTotal    atomic.Uint64
	// #378 — the SCOPE gauge: the oldest BornAt age (whole seconds) over the
	// WARM cells of the last reaper walk, 0 when none. A zero detector reading is
	// evidence only once this exceeds maxEntryAge − remintLead (the window was
	// exercised on this pod).
	oldestWarmBornAgeGauge atomic.Uint64
	// #378 — accepted refresher-terminal writes that RE-MINTED (reset BornAt);
	// remintByClass splits it over the closed RemintClasses set.
	remintTotal   atomic.Uint64
	remintByClass [len(RemintClasses)]atomic.Uint64
	// #496 — in-window refreshes the warmth gate REFUSED to re-mint because the
	// cell was cold. This exists because remint_total alone cannot answer "is the
	// gate working": after #496 a zero remint_total is the NORMAL reading on a
	// lightly-browsed pod (nothing is customer-warm), so zero no longer
	// distinguishes "the carrier is inert" (the #378 FAIL it used to mean) from
	// "there was correctly nothing to re-mint". Read as a PAIR:
	//   remint_total > 0                     → the carrier works
	//   refused > 0                          → the gate is doing its job, and
	//                                          those cells are now reclaimable
	//   both 0 on a pod past maxAge − L      → the window is not being reached
	//                                          at all (the real inert case)
	// Monotonic. A cell refused here is left to the reaper's cold-evict, which is
	// precisely the #259 / #191 bound this issue restored.
	remintRefusedColdTotal atomic.Uint64
	// #506/#538 — proactive enqueues the DEADLINE trigger produced that the TTL
	// trigger would NOT have (deadlineApproaching && !ttlApproaching, see
	// reapPastMaxEntryAge). The marginal contribution, deliberately, not every
	// enqueue in the lead window: the latter would mostly re-count TTL-driven work
	// and so could not answer "is this trigger doing anything".
	//
	// Read it WITH remint_total. This counter is the ENQUEUE (an intent); the
	// re-mint is the EFFECT, several hops later behind the refresher's dedup,
	// backoff, yield and every decline gate. So:
	//   this > 0, remint_total rising → the trigger reaches the terminal
	//   this > 0, remint_total flat   → enqueues are being produced but dropped
	//                                   or declined before the re-mint; the
	//                                   refresher's own counters say which
	//   this == 0 on a pod whose oldest_warm_born_age_seconds has passed
	//                                   maxEntryAge − remintLead → the trigger is
	//                                   genuinely inert
	// Below that scope threshold a zero means only that no cell has entered its
	// lead window yet, which is NOT health — the same scope rule
	// oldestWarmBornAgeGauge carries for the warm-evict detectors.
	remintDeadlineEnqueuedTotal atomic.Uint64
	// #506/#538 — the DENOMINATOR for remint_deadline_enqueued_total: resident WARM
	// cells whose BIRTH age is inside the lead window, recomputed each reaper walk.
	// A GAUGE (a population), not a counter.
	//
	// WHY IT HAD TO EXIST. The documented scope rule for the warm-evict detectors is
	// `oldest_warm_born_age_seconds > maxEntryAge − remintLead`, but that gauge is a
	// MAX: it says at least one warm cell is in the band, never how many. Nothing
	// published the count, so a zero on the enqueue counter could not be told apart
	// from "nothing was eligible" — a zero that reads as health. With this, the pair
	// is readable: eligible > 0 ∧ enqueued == 0 is a DEFECT; eligible == 0 is simply
	// unmeasured.
	//
	// It deliberately does NOT apply the per-key jitter: the jitter decides WHICH
	// pass within the window a cell fires on, so including it would make this the
	// eligible-this-pass set rather than the population, and the denominator would
	// shrink by ~the jitter fraction for no reason.
	warmInLeadWindowGauge atomic.Uint64

	// #1724 change-driven expiry instruments (the paired-throughput bench's
	// inputs). Resident entries/bytes are entries/bytes; memory evictions are
	// evict_lru_total (cold cause evicted_memory).
	//
	// trackedResidentGauge: resident TRACKED cells at the last reaper walk (a
	// GAUGE). untrackedIncompleteGauge: resident cells that read a version
	// nobody watches (#1921) and so kept the TTL (a GAUGE). missedMarkHealedTotal: refreshes
	// the walk enqueued for a tracked cell whose dependency moved after its body
	// was resolved with no dirty window open: a dirty-mark that was missed, found
	// from state. orphanDropTotal: cells dropped at a key-rotating RBAC event
	// because no identity known to the cell derives its key any more.
	// refreshUnreadSincePutTotal: refresher dequeues of a cell no customer has
	// read since its last Put, the work an orphan or an unread cell costs.
	trackedResidentGauge       atomic.Uint64
	untrackedIncompleteGauge   atomic.Uint64
	unneededListEdgeGauge      atomic.Uint64 // #1883: resident cells holding an edge to a list they do not depend on (unread_lists.go)
	missedMarkHealedTotal      atomic.Uint64
	orphanDropTotal            atomic.Uint64
	refreshUnreadSincePutTotal atomic.Uint64

	// #1724 P2 — the reconcile audit's CURSOR over residency (cursorKeys /
	// cursorPos, guarded by mu; see RangeMetadataCursor). The gauges publish its
	// position and the size of the snapshot it walks, and cycles counts completed
	// passes, so a bench reads "has every resident cell been audited, and how
	// long does a pass take" from state.
	cursorKeys        []string
	cursorPos         int
	cursorPosGauge    atomic.Uint64
	cursorSizeGauge   atomic.Uint64
	cursorCyclesTotal atomic.Uint64

	// #354 P3 (E, B3) — warm cells whose key carries a page (Page>0 ||
	// PerPage>0) or request extras, per identity-bound class, recomputed on the
	// reaper walk (sizes #477). Index: b3Restactions, b3Widgets, b3RAFullList.
	warmKeyedPageGauge   [b3Classes]atomic.Uint64
	warmKeyedExtrasGauge [b3Classes]atomic.Uint64

	// #354 P3 (C) — customer hits on a cell whose invalidation→fresh window is
	// open (dirty-marked, not yet freshly re-Put), and the max age of such a
	// serve (ms, windowed like the refresher's p95). Bumped in Get off c.mu.
	staleServedTotal atomic.Uint64
	staleServedAge   *windowedQuantile

	// #316 — proactive refreshes ENQUEUED by the read-independent pass (a warm,
	// approaching-TTL cell handed to the existing refresher). Monotonic counter,
	// the pass's falsifier readout: non-zero DURING a missed-dirty-mark defect
	// (the pass is catching cells the dirty-mark hook missed), zero if the pass
	// is dead. Counts ENQUEUES (the refresher's own dedup/rate-floor collapses
	// them into far fewer re-resolves — completed_total).
	proactiveRefreshTotal atomic.Uint64

	// #189 generation-guarded Put. Each key carries a generation (lruItem.gen);
	// every removal funnel (removeElementLocked + deleteForDep) bumps it into a
	// tombstone here, so PutIfGen refuses a stale in-flight write carrying a
	// pre-removal generation and a DELETE-evicted body is never resurrected. All
	// three fields are guarded by mu.
	tombstones map[string]tombstone
	// absences — #1265: why a key has no cell (absence_ledger.go). Guarded by mu.
	absences         absenceLedger
	tombstoneTTL     time.Duration // comparable window for a bumped gen = the request write deadline (self-adapting; 0 disables the guard)
	tombstoneSweepAt time.Time

	// putRefusedGenerationMovedTotal counts PutIfGen refusals (the generation
	// moved between capture and write). Atomic; safe to read without mu.
	putRefusedGenerationMovedTotal atomic.Uint64

	// serveMissedRotationAtriskImplicitGroup counts serve-time L1 HITs of a cell
	// whose serve-time first-permitting binding's WINNING subject matched only
	// through an IMPLICIT group — system:authenticated, or a synthetic
	// system:serviceaccounts[:ns] group (#261 case-2, the RBAC-fact carrier).
	// When the detector was written the key fold read only the requester's
	// PRESENTED groups, so a grant/revoke through such a binding rotated no key.
	// Since #424 (system:authenticated) and #1443 (the ServiceAccount groups) the
	// fold reads every subject the evaluator matches with (SubjectMatcher), so
	// such a change now rotates the key: the counter no longer marks a rotation
	// gap, it says how the served request was permitted.
	// Bumped HIT-GATED ONLY from the restactions serve hit-site, off a MARK the
	// key-mint stamped (never re-evaluated at hit). It was never a
	// confirmed-stale-leak count: off-zero means a cell permitted through an
	// implicit group was served, never "N leaks"; zero means none was (matches
	// the 057 baseline). Atomic; safe to read without mu.
	serveMissedRotationAtriskImplicitGroup atomic.Uint64

	// Ship E (0.30.116) api-stage counters. apistageStoreTotal counts
	// Put()s of an "apistage"-kind entry; apistageEvictTotal counts
	// evictions (LRU/TTL/DELETE) of one. apistage_evict_pressure in the
	// summary line is the evict/store ratio — the O6 budget signal: a
	// high ratio means the maxEntries/maxBytes budget is too small for
	// the N-identities × M-stages cardinality and the api-stage entries
	// are churning rather than being reused. The store classifies via
	// entry.Inputs.CacheEntryClass, so the opaque key string never needs a
	// per-kind tag.
	apistageStoreTotal atomic.Uint64
	apistageEvictTotal atomic.Uint64

	// Ship G (0.30.16x) widget-content counters. widgetContentStoreTotal
	// counts Put()s of a "widgetContent"-kind entry (the identity-free
	// widget envelope cached by Phase 1's F2 walker as a free side-effect
	// of widgets.Resolve); widgetContentEvictTotal counts evictions
	// (LRU/TTL/DELETE) of one. widget_content_evict_pressure in the
	// summary line is the evict/store ratio — same shape as the apistage
	// counters. Classified off entry.Inputs.CacheEntryClass.
	widgetContentStoreTotal atomic.Uint64
	widgetContentEvictTotal atomic.Uint64

	// Ship 4a (0.30.198) raFullList + resident-region counters.
	// raFullListStoreTotal counts Put()s of a "raFullList"-kind entry;
	// raFullListEvictTotal counts evictions of one (TTL/DELETE — a pinned
	// raFullList is never LRU-evicted; an un-pinned one can be).
	// residentPinTotal counts Put()s that landed in the resident region
	// (Pinned honoured); residentDemoteTotal counts Put()s that REQUESTED a
	// pin but were stored transient instead (maxResidentBytes==0 or the
	// resident budget would overflow) — the kill-switch / degrade signal.
	raFullListStoreTotal atomic.Uint64
	raFullListEvictTotal atomic.Uint64
	residentPinTotal     atomic.Uint64
	residentDemoteTotal  atomic.Uint64
}

type lruItem struct {
	key   string
	entry *ResolvedEntry
	bytes int64
	// putSeq — #643: this cell's Put identity, from one process-wide monotonic
	// sequence, re-stamped by EVERY accepted Put (both putCoreLocked branches).
	// A served-cell note records it; a later Put (or the cell's removal) makes
	// it differ, which is how a declined-external mark learns the input it was
	// taken from was re-Put.
	putSeq uint64
	// extrasHash is HashExtras(entry.Inputs.Extras), computed ONCE per Put
	// (off the lock) and projected O(1) by metaForItemLocked (#247
	// instrument). It is derived state about THIS item's entry and must be
	// written wherever entry is written — both Put branches, the
	// replace-in-place one included. A replace that updates entry but not
	// extrasHash would project the PRIOR extras identity against the NEW
	// body, which is a silently wrong attribution rather than a missing one;
	// TestResolvedMeta_ExtrasHashTracksReplaceInPlace is the arm that reds
	// for it.
	//
	// WHY NOT COMPUTE IT IN THE WALK. RangeMetadata holds c.mu for the entire
	// iteration. HashExtras is a json.Marshal per extras key plus a SHA-256;
	// paying it per entry at max_entries (100K) would hold the store mutex
	// for hundreds of milliseconds and stall every /call — the same reason
	// BodySHA256 is single-key-only. Moving the cost to Put makes the
	// projection O(1) and puts the hash on the write path instead.
	//
	// THE PUT RATE, SOURCED — AND IT HAS TWO REGIMES. Quote whichever one
	// answers the question being asked; neither is a capacity bound and
	// neither should be re-used as one.
	//
	// STEADY STATE: snowplow_resolved_cache.store_total = 6,118,601 over
	// ~34 h uptime = 49.99 Puts/s (preroll-237/vars.json, the #247 capture).
	// A measured rate on one pod at one workload.
	//
	// BOOT: this hash is ALSO paid per boot-seed Put, on the path that gates
	// /readyz — a burst regime the steady-state figure does not describe, and
	// the regime that matters for readiness. Recorded because a capacity
	// number that silently answers a different question than the reader's is
	// worse than no number (PM H4).
	//
	// WHY BOOT EXPOSURE STAYS SMALL ANYWAY: HashExtras short-circuits to "e0"
	// on an empty map (see HashExtras below), so a seed Put with nil or empty
	// extras costs a length check — no marshal, no SHA-256. The restactions
	// seed path passes nil extras outright (phase1_pip_seed.go:902, :911).
	// Real invocations are bounded by the widgets share carrying non-empty
	// extras, NOT by phase1_bindingset_seed_resolves_total, which counts seed
	// units rather than hashes.
	//
	// The steady-state figure reads low against
	// snowplow_refresher_completed_total = 36,599,293 (299/s); the two are
	// reconciled, not in conflict. store_total counts PUTS, completed_total
	// counts refresher COMPLETIONS, and
	// snowplow_refresher_skipped_no_entry_total = 33,629,860 — 91.9% of
	// completions — never find an entry and so never Put. Completions that
	// could Put are 2,969,433 (24.3/s); customer and seed Puts make up the
	// rest of the 50/s.
	//
	// CONCURRENCY. Written under c.mu in both Put branches, read under c.mu
	// in metaForItemLocked — the same discipline as key/entry/bytes, which is
	// why it lives on lruItem (store-internal) rather than on ResolvedEntry.
	// The decisive reason for that choice is STRUCTURAL, not stylistic: Get
	// hands a *ResolvedEntry out to callers, so derived state parked there
	// would be readable OUTSIDE c.mu and a race would only surface if some
	// test happened to read it concurrently. An lruItem is never handed out,
	// so the lock discipline holds by construction instead of by test
	// coverage. Covered by
	// TestResolvedMeta_ExtrasHashRaceUnderConcurrentPutAndWalk under -race.
	extrasHash string

	// #189 — the per-key generation the gen-guarded Put (PutIfGen) checks
	// against. Bumped into a tombstone by every removal funnel so a stale
	// in-flight Put carrying a pre-removal generation is refused. Written
	// wherever entry is (both putCoreLocked branches). Guarded by c.mu.
	gen uint64

	// #315/#316 — the per-RESIDENCY read-recency stamp: the wall-clock time of
	// the last Get HIT on this key. It is the WARM/COLD discriminator the two
	// read-independent passes need and neither BornAt (key lifetime) nor
	// CreatedAt (body age) supplies: a cell can be within both bounds yet never
	// SERVED (a boot-seed the frontend never navigated to), or past a bound yet
	// hot. WARM = (lastRead within the store TTL) OR entry.SeededAtBoot; COLD =
	// neither. #315 evicts COLD past-maxEntryAge cells (no future lazy Get to
	// evict them, so no cold-nav cost); a WARM one is NEVER evicted (C3) and is
	// refreshed by #316 instead.
	//
	// WHY lruItem, NOT ResolvedEntry — the SAME structural argument as
	// extrasHash above: Get hands *ResolvedEntry out to callers, so a mutable
	// field there would be read OUTSIDE c.mu; an lruItem is never handed out, so
	// the lock discipline (written on the Get-HIT path, read in metaForItemLocked,
	// both under c.mu) holds by construction rather than by test coverage. It
	// also rides putCoreLocked's replace-in-place for free: a refresh re-Put
	// REUSES the lruItem, so a refreshed warm cell stays warm with no explicit
	// inherit (unlike BornAt, which is copied entry→entry at :1442). Zero when
	// never read; a boot-seed carries warmth via SeededAtBoot until real traffic
	// stamps a read here. Covered under -race by the reaper/walk concurrency arm.
	lastRead time.Time
	// seedHitSeen (#841) — a customer has hit this seed-inserted cell at least
	// once (snowplow_prewarm_seed_origin cells_hit). Written and read under c.mu
	// on the Get-HIT path; like lastRead it rides a replace-in-place.
	seedHitSeen bool
}

var (
	resolvedCacheInstance *ResolvedCacheStore
	resolvedCacheOnce     sync.Once
	resolvedCacheStarted  atomic.Bool

	// #206 quiescence — the summary goroutine started by
	// startResolvedCacheSummary is a reader of the Deps() package globals
	// (it calls Deps().Stats() each tick) and of the resolved-cache
	// singleton. Test resets of those globals (ResetDepsForTest and
	// resetResolvedCacheForTest) MUST stop+JOIN it first, exactly as
	// ResetDepsForTest already joins the dep-watcher and the dep-event
	// worker — the OTHER Deps() readers — before it writes. These fields
	// give the join a stop signal and something to wait on. Production
	// never closes the channel, so the goroutine keeps the same
	// process-lifetime contract it always had; only the test reset path
	// stops it. Guarded by the mutex so the WaitGroup.Add at start is
	// ordered before the Wait at stop and the channel is published
	// race-free.
	resolvedCacheSummaryMu   sync.Mutex
	resolvedCacheSummaryStop chan struct{}
	resolvedCacheSummaryWG   sync.WaitGroup

	// resolvedCachePublished mirrors resolvedCacheInstance as a
	// race-free, NON-CONSTRUCTING handle (1.12.4 §7b). Observability
	// readers — the expvar closure and the OTLP observable callback —
	// must not be able to bring the singleton into existence, because
	// ResolvedCache() also wires the dep tracker and starts the summary
	// goroutine. A metrics scrape creating a cache is a side effect no
	// telemetry surface should have.
	//
	// Written exactly once, inside resolvedCacheOnce.Do, immediately
	// after the instance is fully configured; read with Load() from any
	// goroutine. Reading resolvedCacheInstance directly instead would be
	// a data race against that same Do.
	resolvedCachePublished atomic.Pointer[ResolvedCacheStore]
)

// ResolvedCacheEnabled reports whether the L1 resolved-output cache is
// active. Two gates must both be true:
//  1. CACHE_ENABLED=true (entire cache subsystem). Anything else and we
//     are in pure 0.25.x parity mode; the resolver runs on every call.
//  2. RESOLVED_CACHE_ENABLED!=false (per-feature toggle). Defaults to
//     true when CACHE_ENABLED=true; explicit "false"/"0"/"no" disables.
//
// This split lets cache=on serve EvaluateRBAC + the typed-RBAC indexer
// while leaving L1 disabled for back-out scenarios.
func ResolvedCacheEnabled() bool {
	if Disabled() {
		return false
	}
	switch os.Getenv(envResolvedCacheEnabled) {
	case "false", "0", "no":
		return false
	default:
		return true
	}
}

// ApistageL1Enabled reports whether the Ship E (0.30.116) per-api-stage
// L1 key-swap is active. On iff ResolvedCacheEnabled(), i.e. both master
// gates hold:
//  1. CACHE_ENABLED=true        — the whole cache subsystem (Disabled()).
//  2. RESOLVED_CACHE_ENABLED!=false — the resolved-output L1 store +
//     refresher, which the api-stage entry reuses verbatim.
//
// Folded into the master gate per #57 (project_single_cache_flag_direction)
// — the api-stage L1 is a working, load-bearing, RBAC-sensitive identity-
// free cache that ran =true everywhere in production, so it is now in the
// same class as PrewarmEnabled: implicit-on under the cache subsystem with
// no per-feature env flag. With RESOLVED_CACHE_ENABLED=false (or the whole
// subsystem off via CACHE_ENABLED) the RESTAction resolver runs byte-
// identical to 0.30.115 — no per-stage Get/Put, no api-stage L1 key
// (AC-E1, now re-anchored to RESOLVED_CACHE_ENABLED=false).
func ApistageL1Enabled() bool {
	return ResolvedCacheEnabled()
}

// WidgetContentL1Enabled reports whether the Ship G (0.30.16x) identity-
// free widget content L1 layer is opted in. TWO gates, all must hold:
//  1. CACHE_ENABLED=true            — the whole cache subsystem
//     (Disabled()).
//  2. RESOLVED_CACHE_ENABLED!=false — the resolved-output L1 store +
//     refresher, which the widget content entry reuses verbatim.
//  3. WIDGET_CONTENT_L1_ENABLED!="false" — the per-feature toggle.
//     Defaults to true; explicit "false"/"0"/"no" disables.
//
// Default ON when the cache subsystem itself is on, mirroring
// ResolvedCacheEnabled. When CACHE_ENABLED=false the entire path is
// skipped (cleanly removable per project_caching_is_provisional).
// WIDGET_CONTENT_L1_ENABLED=false bypasses ONLY this upper layer; the
// per-user widget L1 + apistage L1 (if enabled) keep serving — same
// "AC-G.6" fine-grained toggle pattern as ApistageL1Enabled.
func WidgetContentL1Enabled() bool {
	if !ResolvedCacheEnabled() {
		return false
	}
	switch os.Getenv(envWidgetContentL1Enabled) {
	case "false", "0", "no":
		return false
	default:
		return true
	}
}

// ResolvedCache returns the singleton resolved-output cache, lazily
// initialising it on first use. Returns nil when ResolvedCacheEnabled()
// is false — callers MUST nil-check.
func ResolvedCache() *ResolvedCacheStore {
	if !ResolvedCacheEnabled() {
		return nil
	}
	resolvedCacheOnce.Do(func() {
		resolvedCacheInstance = newResolvedCache(
			intFromEnv(envResolvedCacheMaxEntries, defaultResolvedCacheMaxEntries),
			int64BytesFromEnv(envResolvedCacheMaxBytes, defaultResolvedCacheMaxBytes),
			time.Duration(intFromEnv(envResolvedCacheTTLSeconds, defaultResolvedCacheTTLSeconds))*time.Second,
		)
		// Ship 4a (0.30.198) — wire the resident-region budget. A 0 value is
		// VALID and explicitly DISABLES pinning (kill-switch), so it is read
		// directly rather than through newResolvedCache's positive-default
		// guard. int64BytesFromEnv (#278-C) returns the default only when the
		// var is unset, unparseable, or NEGATIVE; an explicit "0" disables
		// pinning and is preserved (its range contract accepts 0). Parse-
		// reject and negative now emit a WARN — the #154 silent-512MiB-
		// truncation case is now operator-visible, and scientific notation
		// (e.g. "5e8") parses via the ParseFloat fallback.
		resolvedCacheInstance.maxResidentBytes = int64BytesFromEnv(
			envResolvedCacheMaxResidentBytes, defaultResolvedCacheMaxResidentBytes)
		// 1.12.6 C5 — the bounded entry lifetime. An explicit "0" DISABLES
		// it and is preserved; unset/unparseable/negative → the default.
		resolvedCacheInstance.maxEntryAge = maxEntryAgeFromEnv()
		// 0.30.8: wire the cache into the dep tracker so OnDelete can
		// evict and so any eviction path (LRU/TTL/DELETE) calls
		// Deps().RemoveL1Key to keep dep records and L1 entries
		// in lock-step.
		Deps().SetStore(resolvedCacheInstance)
		startResolvedCacheSummary(resolvedCacheInstance)
		// 1.12.4 §7b — publish the non-constructing observability handle
		// LAST, so a reader that sees it also sees a fully-configured
		// store (maxResidentBytes set, dep tracker wired).
		resolvedCachePublished.Store(resolvedCacheInstance)
	})
	return resolvedCacheInstance
}

// newResolvedCache constructs a fresh cache. Exported for tests; in
// production the singleton path goes through ResolvedCache().
// now is the store clock (see ResolvedCacheStore.clock).
func (c *ResolvedCacheStore) now() time.Time {
	if f := c.clock.Load(); f != nil {
		return (*f)()
	}
	return time.Now()
}

// Now reads the store clock. Every age of a stamp this store made on a cell
// (CreatedAt, BornAt) is Now() minus that stamp, wherever it is decided — the
// keep-warm age-skip and the /debug views read it here, never time.Now, so one
// clock decides a cell's age in and out of the store (#930). Nil-safe.
func (c *ResolvedCacheStore) Now() time.Time {
	if c == nil {
		return time.Now()
	}
	return c.now()
}

// SetClockForTest installs now as the store clock (nil: time.Now) and returns
// the restore. TEST-ONLY: production never calls it.
func (c *ResolvedCacheStore) SetClockForTest(now func() time.Time) (restore func()) {
	prev := c.clock.Load()
	if now == nil {
		c.clock.Store(nil)
	} else {
		c.clock.Store(&now)
	}
	return func() { c.clock.Store(prev) }
}

func newResolvedCache(maxEntries int, maxBytes int64, ttl time.Duration) *ResolvedCacheStore {
	if maxEntries <= 0 {
		maxEntries = defaultResolvedCacheMaxEntries
	}
	if maxBytes <= 0 {
		maxBytes = defaultResolvedCacheMaxBytes
	}
	if ttl <= 0 {
		ttl = time.Duration(defaultResolvedCacheTTLSeconds) * time.Second
	}
	return &ResolvedCacheStore{
		order:      list.New(),
		index:      map[string]*list.Element{},
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		ttl:        ttl,
		// 1.12.6 C5 — default the bounded lifetime; the production
		// singleton OVERWRITES it from the env (where "0" disables).
		maxEntryAge: time.Duration(defaultResolvedCacheMaxEntryAgeSeconds) * time.Second,
		// Ship 4a (0.30.198) — default the resident budget so test
		// construction has pinning available. The production singleton path
		// OVERWRITES this from RESOLVED_CACHE_MAX_RESIDENT_BYTES (where an
		// explicit 0 disables pinning). Tests that exercise pin behaviour set
		// the field directly.
		maxResidentBytes: defaultResolvedCacheMaxResidentBytes,
		// #189 — gen-guard state. Default the tombstone window to the
		// design-time write-deadline (production OVERWRITES via SetTombstoneTTL).
		tombstones:   map[string]tombstone{},
		tombstoneTTL: time.Duration(defaultResolvedCacheTombstoneTTLSeconds) * time.Second,
		// #354 P3 — max only (no quantile) over ~one OTLP export interval.
		staleServedAge: newWindowedQuantile(metricExportInterval(), false),
	}
}

// IsResolvedKey reports whether s has the form of a ComputeKey result: 64 characters,
// 0-9 and a-f. It says nothing about whose key it is, or whether it is one.
func IsResolvedKey(s string) bool {
	return len(s) == hex.EncodedLen(sha256.Size) && strings.Trim(s, "0123456789abcdef") == ""
}

// ComputeKey produces the canonical cache key for the supplied inputs.
// The output is a hex-encoded SHA-256 over a versioned, sorted byte
// representation of every field; tests cover stability + sensitivity.
func ComputeKey(in ResolvedKeyInputs) string {
	h := sha256.New()
	// version prefix — any future schema bump rotates the entire key
	// space on rolling restart.
	h.Write([]byte(resolvedKeyVersion))
	h.Write([]byte{0})
	h.Write([]byte(in.CacheEntryClass))
	h.Write([]byte{0})
	h.Write([]byte(in.Group))
	h.Write([]byte{0})
	h.Write([]byte(in.Version))
	h.Write([]byte{0})
	h.Write([]byte(in.Resource))
	h.Write([]byte{0})
	h.Write([]byte(in.Namespace))
	h.Write([]byte{0})
	h.Write([]byte(in.Name))
	h.Write([]byte{0})

	// Identity. An identity-bound class (restactions, widgets, raFullList) folds
	// the dimensions SetIdentity wrote: the first-match BindingUID that
	// authorised this layer's GET (Ship 0.30.242), the requester's full
	// matching-binding-set digest (#423) and the per-subject RBAC sub-generation
	// (#118 (c)). Together they name the requester's RBAC class, so two users
	// share a cell only when every RBAC verdict their resolve can reach is equal.
	//
	// An identity-free class (IdentityFreeClasses, identity_class.go) holds
	// content shared across users and re-gated per requester at serve time; its
	// key never folds a caller's identity, whatever the inputs carry. widgetContent
	// writes no identity segment (Ship G); apistage writes the all-zero segment
	// its content cells have always been keyed with (#449 — see identity_class.go
	// for why apistage is identity-free and why its encoding is kept).
	//
	// This is a per-CLASS key shape, NOT a per-resource switch
	// (feedback_no_special_cases).
	if !IsIdentityFreeClass(in.CacheEntryClass) {
		writeIdentitySegment(h, in.BindingUID, in.SubjectBindingSet, in.RBACSubGen)
	} else if identityFreeClasses[in.CacheEntryClass] == zeroIdentitySegment {
		writeIdentitySegment(h, "", "", 0)
	}

	h.Write([]byte(strconv.Itoa(in.PerPage)))
	h.Write([]byte{0})
	h.Write([]byte(strconv.Itoa(in.Page)))
	h.Write([]byte{0})

	// Stage (Ship E, 0.30.116): folded in ONLY when non-empty. An empty
	// Stage writes nothing — so a "restactions"/"widgets" key (Stage=="")
	// hashes byte-identically to the pre-0.30.116 encoding and no
	// in-flight entry's key shifts. The non-empty branch writes a
	// sentinel byte (0x01) before the value so an api-stage key can
	// never collide with a hypothetical extras-only key that happened to
	// produce the same trailing bytes.
	if in.Stage != "" {
		h.Write([]byte{0x01})
		h.Write([]byte(in.Stage))
		h.Write([]byte{0})
	}

	// Query (#618): folded in ONLY when non-empty, behind its own sentinel
	// (0x02), exactly like Stage. An empty Query writes nothing, so every key
	// minted before #618 — and every unselected call's key after it — hashes
	// byte-identically and resolvedKeyVersion does not move. A selector call
	// therefore can never share a cell with the unselected call on the same
	// (gvr, ns, name): the 0x02 byte is in one pre-image and not the other.
	if in.Query != "" {
		h.Write([]byte{0x02})
		h.Write([]byte(in.Query))
		h.Write([]byte{0})
	}

	// Extras: canonicalise via sorted-key JSON. We deliberately use
	// json.Marshal on a SORTED-KEY surrogate instead of MarshalIndent
	// to keep the byte count tight; the surrogate is built by
	// canonicaliseExtras below.
	if len(in.Extras) > 0 {
		if buf, err := canonicaliseExtras(in.Extras); err == nil {
			h.Write(buf)
		} else {
			// On marshal failure (cyclic / non-JSON value), fall
			// back to a deterministic-but-pessimistic dump of
			// fmt.Sprintf so the key still varies with content.
			h.Write([]byte(fmt.Sprintf("%v", in.Extras)))
		}
	}
	h.Write([]byte{0})

	return hex.EncodeToString(h.Sum(nil))
}

// HashExtras returns a stable, order-independent hash of a JSON-native extras
// map — the SAME canonicalisation ComputeKey folds into the L1 key (single
// derivation site via canonicaliseExtras, so the F4 seed-resolve memo's notion
// of "same effective extras" cannot drift from the L1 key's). Empty/nil map →
// the fixed sentinel "e0" (never empty, so an empty-extras key segment is
// unambiguous). Used by the apiref seam to build the SeedResolveMemo key's
// extras component; keeping the canonicalisation here means a future extras
// schema change updates memo + L1 key together.
func HashExtras(m map[string]any) string {
	if len(m) == 0 {
		return "e0"
	}
	buf, err := canonicaliseExtras(m)
	if err != nil {
		// Deterministic-but-pessimistic fallback — mirrors ComputeKey's
		// marshal-failure branch so a cyclic/non-JSON value still varies the
		// key rather than colliding.
		buf = []byte(fmt.Sprintf("%v", m))
	}
	sum := sha256.Sum256(buf)
	return hex.EncodeToString(sum[:])
}

// canonicaliseExtras emits a sorted-key JSON encoding of m. Nested
// maps are recursively canonicalised; everything else round-trips
// through json.Marshal as-is.
func canonicaliseExtras(m map[string]any) ([]byte, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var out []byte
	out = append(out, '{')
	for i, k := range keys {
		if i > 0 {
			out = append(out, ',')
		}
		kb, err := json.Marshal(k)
		if err != nil {
			return nil, err
		}
		out = append(out, kb...)
		out = append(out, ':')
		vb, err := canonicaliseExtrasValue(m[k])
		if err != nil {
			return nil, err
		}
		out = append(out, vb...)
	}
	out = append(out, '}')
	return out, nil
}

// canonicaliseExtrasValue is the canonical form of one extras value: a map is
// canonicalised recursively, a requestSameAsInline (#1871) is its value followed
// by a raw byte JSON cannot contain, anything else is its json.Marshal.
func canonicaliseExtrasValue(v any) ([]byte, error) {
	switch t := v.(type) {
	case map[string]any:
		return canonicaliseExtras(t)
	case requestSameAsInline:
		vb, err := canonicaliseExtrasValue(t.value)
		if err != nil {
			return nil, err
		}
		return append(vb, sameAsInlineMark), nil
	default:
		return json.Marshal(v)
	}
}

// effectiveTTLLocked returns the TTL governing this entry's expiry: the
// per-entry TTLOverride when positive (R1 Layer 2 #36 bounded-staleness
// backstop), else the store's standard ttl. Callers MUST hold c.mu.
func (c *ResolvedCacheStore) effectiveTTLLocked(entry *ResolvedEntry) time.Duration {
	if entry != nil && entry.TTLOverride > 0 {
		// Honour the shorter of the two so the backstop can only TIGHTEN the
		// bound, never extend an entry past the store's standard ttl.
		if c.ttl <= 0 || entry.TTLOverride < c.ttl {
			return entry.TTLOverride
		}
	}
	return c.ttl
}

// Get returns the cached entry for key, or (nil, false). A TTL-expired entry is
// treated as a miss and is dropped during the same call so memory pressure is
// bounded. On a HIT it stamps the CUSTOMER read-recency (lastRead), moves the LRU
// front and bumps hitTotal — the customer-warmth effects. GetNoTouch is the
// internal, non-stamping twin.
func (c *ResolvedCacheStore) Get(key string) (*ResolvedEntry, bool) {
	entry, res := c.GetReportingMiss(key)
	return entry, res.Miss == LookupHit
}

// LookupMiss is what one Get found under its key (#1265 P0): a live cell
// (LookupHit), or why it returned nothing.
//
// SCOPE: it is what THIS lookup saw. A cell already gone before it (an LRU or
// DELETE eviction, a declined Put, a cell never stored, or a TTL / max-age
// expiry that an earlier read or the reaper already removed) reads
// LookupAbsent. Only a cell this lookup itself finds past a bound reads
// LookupExpiredTTL or LookupPastMaxAge.
//
// #1265 — a cell that left EARLIER is now remembered, boundedly, by the absence
// ledger (absence_ledger.go): such a lookup reads LookupEvicted, LookupDeclined,
// LookupExpiredTTL or LookupPastMaxAge. LookupAbsent is a key with no record:
// never stored (or its record was forgotten at the ledger's bound).
type LookupMiss uint8

const (
	// LookupAbsent — no cell under the key. It is the zero value, so a
	// LookupMiss nobody set (a default, a stub) never reads as a hit.
	LookupAbsent LookupMiss = iota
	// LookupHit — a live cell was found and is returned.
	LookupHit
	// LookupExpiredTTL — the cell was past its TTL (its TTLOverride, else the
	// store TTL) and this lookup evicted it.
	LookupExpiredTTL
	// LookupPastMaxAge — the cell was past the max entry age (#378) and this
	// lookup evicted it.
	LookupPastMaxAge
	// LookupEvicted — #1265: the cell was removed by the store before this
	// lookup: the LRU capacity sweep, or an invalidation (a DELETE of an input,
	// an unrefreshable or stale-derived terminal). Read from the absence ledger.
	LookupEvicted
	// LookupDeclined — #1265: the resolve that would have stored this key's cell
	// was refused by a Put gate (or the cell was evicted as unstorable). Read from
	// the absence ledger.
	LookupDeclined
	// LookupEvictedMemory — #1724: the cell was removed by the LRU capacity
	// sweep under memory pressure (the byte or entry cap). It is split from
	// LookupEvicted, which is now an invalidation only (a DELETE of an input, an
	// unrefreshable or stale-derived terminal, a rotated-key orphan drop).
	LookupEvictedMemory
)

// GetReportingMiss is Get plus what the lookup found (LookupMiss). Get is
// exactly this call with the reason folded to a bool: the same lookup, the same
// customer-warmth effects and the same miss accounting.
func (c *ResolvedCacheStore) GetReportingMiss(key string) (*ResolvedEntry, LookupResult) {
	entry, miss := c.getCore(key, true)
	if miss.Miss == LookupHit {
		// #354 P3 (C) — counted AFTER c.mu is released (getCore's deferred unlock). Get is
		// the one funnel every hit_total-counted hit goes through
		// (TestIssue354_P3_StaleServeNoteCoversEveryCountedHit), so a stale serve
		// is counted on exactly the hit_total population.
		c.noteServeWhileDirty(miss.dirty)
	} else {
		miss.tellTooOld(key)
	}
	return entry, miss
}

// noteServeWhileDirty counts a customer hit on a cell whose invalidation→fresh
// window is open (#354 P3): s is the mark the hit's own lookup read (#1972), nil on
// a clean cell.
// #547 — a hit on a KNOWN-STALE stamp (a refresh of this window already ended
// without a Put) is also counted on known_stale_served_total{reason}: the hit
// delivers a body the system knows is stale.
func (c *ResolvedCacheStore) noteServeWhileDirty(s *dirtyStamp) {
	if s == nil {
		return
	}
	c.staleServedTotal.Add(1)
	c.staleServedAge.observe(float64(windowNow().Sub(s.t0).Milliseconds()))
	noteKnownStaleServe(s)
}

// GetNoTouch is the INTERNAL read path (#376): identical to Get — same lazy TTL +
// maxAge evicts (correctness; arch's #315/#316 guard — keep the evicts) and same
// miss-side accounting — EXCEPT on a HIT it does NOT MoveToFront, does NOT stamp
// lastRead, and does NOT bump hitTotal. Internal readers (the depWatch
// isSelfRepresentation probe deps.go, and the refresher dequeue refresher.go) must
// not fake #315/#316 warmth (lastRead IS the WARM signal) nor inflate the customer
// hit_total — only real customer traffic does (Get). Keeping the lazy evicts makes
// it the prompt orphan backstop at maxAge (a customer-cold cell an internal read
// touches past maxAge is still evicted, not stranded to the reaper tick).
func (c *ResolvedCacheStore) GetNoTouch(key string) (*ResolvedEntry, bool) {
	entry, res := c.getCore(key, false)
	if res.Miss == LookupHit {
		return entry, true
	}
	res.tellTooOld(key)
	return entry, false
}

// getCore is the shared body of Get (touch=true) and GetNoTouch (touch=false). The
// lookup and the lazy TTL/maxAge evicts (including their evict counters) are
// IDENTICAL on both paths; touch gates the three hit-side customer-warmth effects
// AND the miss accounting, so a GetNoTouch read is fully metric-neutral — it never
// inflates hit_total NOR miss_total (freshness-audit: full metric neutrality for
// internal reads). One implementation so the evict discipline can never drift.
//
// A caller that gets no hit calls tellTooOld on the result. It cannot be done here: the
// pages are told only after c.mu is released, and a hit should pay nothing for it.
func (c *ResolvedCacheStore) getCore(key string, touch bool) (*ResolvedEntry, LookupResult) {
	if c == nil {
		return nil, LookupResult{Miss: LookupAbsent}
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	el, ok := c.index[key]
	if !ok {
		if touch {
			c.missTotal.Add(1)
		}
		return nil, c.absences.resultLocked(key) // #1265: why it is absent
	}
	item := el.Value.(*lruItem)
	// #315/#316 — one time reference for both bound checks AND the lastRead
	// stamp below, so the read-recency signal is exactly the instant the two
	// lazy bounds are evaluated against (no second time.Now, no new lock).
	now := c.now()
	// R1 Layer 2 (#36): a per-entry TTLOverride (the short
	// CATALOG_UNSERVABLE_TTL_SECONDS set on entries stored while their GVR
	// was not servable) takes precedence over the store's standard ttl, so a
	// degraded catalog entry self-evicts within the bound. Zero override =
	// the standard ttl (every healthy entry).
	// #643 — both lazy bounds are ONE predicate (itemExpiredLocked), shared
	// with CellPutSeq, so "is this cell live" cannot drift between the read
	// path and the served-cell identity check.
	pastTTL, pastMaxAge := c.itemExpiredLocked(item, now)
	if pastTTL {
		// #378 — evaluated on the PRIOR read-recency, before the removal.
		if touch && c.warmLocked(item, now) {
			c.evictTTLWarmCustomerTotal.Add(1)
		}
		rec := c.removeElementLocked(el, absenceExpiredTTL)
		c.evictTTLTotal.Add(1)
		if touch {
			c.missTotal.Add(1)
		}
		return nil, LookupResult{Miss: LookupExpiredTTL, AgeAtExpiry: rec.age, TTLClass: rec.class, tooOld: true}
	}
	// #1724 — itemExpiredLocked reports neither bound for a TRACKED entry
	// (tracked.go): no timer removes it, only memory eviction or invalidation.
	// Both bounds below keep applying to every UNTRACKED entry.
	//
	// 1.12.6 C5 (design §7) — bounded LIFETIME, measured from the first Put
	// under this key (BornAt), which a refresh re-Put does not reset. Past
	// the max age the entry is evicted here and the request that hit it
	// re-resolves cold: the backstop that guarantees no L1 cell — however
	// often the refresher re-Puts it — outlives the max age without a
	// from-scratch resolve. Counted separately from TTL so the two reasons
	// for leaving stay distinguishable. KEPT on the GetNoTouch path too (the
	// internal-read orphan backstop).
	//
	// #882 F1 (owner ruling) — the ONE exception: an anchored incremental LIST
	// content cell (list_cell.go) is under neither bound (itemExpiredLocked).
	// Its body is rebuilt from informer deltas, never by a Put, so CreatedAt
	// and BornAt say nothing about its freshness; the two bounds only removed a
	// correct 50K list hourly and made every reader re-fill it (#882, the
	// run-15 OOM). Its from-scratch check is the comparator pass, which
	// REPLACES the 24 h rebuild for it; it leaves through its own unanchor
	// signals (mismatch, lost event, comparator divergence) or byte /
	// entry-count pressure (LRU).
	//
	// #378 — a WARM cell evicted here is split by reader: on the customer path it
	// is a cold navigation of the working set (the owner's P5 trigger); on the
	// GetNoTouch path no customer saw it. The refresher terminal re-mints a cell
	// it refreshes inside the lead window (ReplaceIfGenRefresh), so a warm cell
	// reaching this line under a customer is one the re-mint did not cover.
	if pastMaxAge {
		if c.warmLocked(item, now) {
			if touch {
				c.evictMaxAgeWarmCustomerTotal.Add(1)
			} else {
				c.evictMaxAgeWarmInternalTotal.Add(1)
			}
		}
		rec := c.removeElementLocked(el, absenceExpiredMax)
		c.evictMaxAgeTotal.Add(1)
		if touch {
			c.missTotal.Add(1)
		}
		return nil, LookupResult{Miss: LookupPastMaxAge, AgeAtExpiry: rec.age, TTLClass: rec.class, tooOld: true}
	}
	// Customer-warmth effects — ONLY on the touch (customer Get) path (#376). A HIT
	// here means a customer served this cell, so it is warm as of `now`: move to
	// front, stamp read-recency, count the hit. GetNoTouch skips all three so an
	// internal read never fakes #315/#316 warmth or inflates hit_total. Written
	// under c.mu; lastRead is read only in metaForItemLocked under the same lock.
	res := LookupResult{Miss: LookupHit}
	if touch {
		c.order.MoveToFront(el)
		item.lastRead = now
		c.hitTotal.Add(1)
		noteSeedOriginHitLocked(item) // #841
		// #1972 — the mark is read under the lock every body is stored under, and a
		// refresh removes a mark only after its body is stored. So a body that is
		// still the old one here still has its mark here. One sync.Map Load.
		res.dirty, _ = dirtyStampFor(key)
	}
	return item.entry, res
}

// Has reports whether key is currently resident, WITHOUT any of Get's side
// effects: no hitTotal/missTotal, no lastRead stamp (#315/#316 read-recency), no
// MoveToFront (LRU order), and NO lazy TTL/maxAge eviction. It takes the plain
// c.mu Lock (the store's mutex is a sync.Mutex, not RWMutex) for ONLY the
// map-membership read — a far shorter critical section than Get's — so internal
// callers (the #374 refresher residency cheapening) can probe residency without
// the customer-facing c.mu cost or the read-recency/LRU pollution a Get would
// cause. The TTL/maxAge evict bound stays on the Get path and the reaper; a
// TTL-expired-but-not-yet-evicted key reads as resident here and is caught by the
// authoritative Get downstream.
func (c *ResolvedCacheStore) Has(key string) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	_, ok := c.index[key]
	c.mu.Unlock()
	return ok
}

// residentOrCut is Has for the refresher's dirty marks: for a key that is not resident it
// also reports whether resident widgets were cut from it while it was a stored full list
// (raLayerIndex.gone). Both answers come from one hold of c.mu, so they belong together.
func (c *ResolvedCacheStore) residentOrCut(key string) (resident, cut bool) {
	c.mu.Lock()
	if _, resident = c.index[key]; !resident && len(c.layers.gone) != 0 {
		_, cut = c.layers.gone[key]
	}
	c.mu.Unlock()
	return resident, cut
}

// Put stores entry under key, evicting LRU tail entries until both
// entry-count and byte-budget caps are satisfied. The entry's CreatedAt
// is set to time.Now() if zero. Putting under a key that already exists
// replaces the entry and adjusts curBytes accordingly. It reports whether it
// wrote: the store's admission (admitWrite) can refuse.
func (c *ResolvedCacheStore) put(key string, entry *ResolvedEntry) bool {
	return c.putPlain(context.Background(), false, false, key, entry).Stored()
}

// PutEndingKnownStale is Put for the carrier that is a PLAIN store write by
// design but runs inside a resolve whose ctx carries the #375 dep-gen sink: the
// external-TTL widget Put (widgets.go). That cell records no dep edge of its own,
// but an external widget whose RESTAction also reads Kubernetes gets the
// inner-call edge on its L1 key, so it IS dirty-marked and can go KNOWN-STALE;
// without this its re-Put never ends the state and every read starts another
// external refetch until the TTL (reviewer-625, #547). The write is exactly Put's
// (generation preserved, unknown provenance for the #406 layer index); ctx only
// ends the known-stale state, inside the same critical section as the write
// (#734).
//
// #1321 — it reports the write's outcome (writeOutcome): the external-TTL
// widget Put hands it to the publish gate, like every write of a cell a
// /refreshes stream can be armed on.
func (c *ResolvedCacheStore) putEndingKnownStale(ctx context.Context, key string, entry *ResolvedEntry) PutOutcome {
	return c.putPlain(ctx, false, true, key, entry)
}

// putPlain is the plain write the methods above share. It reports the write's
// outcome: PutRefused, or (#1321) PutIdentical / PutChanged against the entry
// it replaced when outcome is set (writeOutcome). With outcome unset a stored
// write reports PutChanged without comparing: the caller asks only Stored().
func (c *ResolvedCacheStore) putPlain(ctx context.Context, provenanceKnown, outcome bool, key string, entry *ResolvedEntry) PutOutcome {
	if c == nil || entry == nil {
		return PutRefused
	}
	// #443 (a) / #1233 — the store's admission: an inert resolve, or a write
	// while the RBAC snapshot is incomplete, stores nothing.
	if !admitWrite(ctx, entry) {
		return PutRefused
	}
	bytes, extrasHash := c.putPreamble(ctx, entry)
	equalPrior := c.raLayerEqualPrior(key, entry) // #406: byte compare OFF c.mu

	c.mu.Lock()
	// 1.12.6 C4 (§6.4) — a real Put is by definition the "next real Put" a
	// refresh suppression waits for: clear the marker. Under the lock, like the
	// other writes (#1262): DeclineRefresh judges a cell and marks its key under
	// it, so a mark made for the cell replaced here never stays on the new one.
	clearRefreshSuppression(key)
	// #189 — a plain (non-guarded) Put PRESERVES the key's current generation:
	// replace-in-place keeps the live gen; a first Put over a tombstone adopts
	// the tombstone's gen (and putCoreLocked drops the tombstone). Plain Put is
	// the DOCUMENTED-SAFE / exempt carriers (boot seed, external-TTL) that cannot
	// resurrect a raced DELETE; the request-path carriers use PutIfGen.
	// Plain Put is never a re-mint (no ctx, exempt carriers) → freshMint=false.
	samePrior := c.raLayerConfirmPriorLocked(key, equalPrior) // #406
	replaced := c.replacedForOutcomeLocked(outcome, key)      // #1321
	if !c.putCoreLocked(ctx, key, entry, bytes, extrasHash, c.currentGenLocked(key), false) {
		return c.notStored(ctx, key) // #1887
	}
	c.reassertOwnEdgesLocked(ctx, key) // #890
	layerRemarks := c.raLayerCommitLocked(ctx, provenanceKnown, key, samePrior, entry)
	ksEnd := endKnownStaleOnPut(ctx, key, entry.StaleDerived) // #547/#734/#884 — see PutIfGen (no sink on a plain Put: a no-op)
	c.unlockAndTell()
	put := writeOutcome(outcome, replaced, samePrior, entry)
	ksEnd.afterUnlock(key, outcome && put.Changed())
	noteStalePushPut(key, entry) // #1062 — replaces the stale serves this accepted Put corrects, before any publish
	remarkLayerConsumers(layerRemarks)
	return put
}

// PutThenRemark is a plain Put followed by the #375 PUT-THEN-REMARK check
// (#408). It is for the PRE-readyz boot carriers: the boot seed terminal Put
// (seedTerminalPut, seedModeBoot before /readyz) and widget_content's boot branch.
// They stay plain, so a boot re-fill of an LRU-evicted cell is never refused
// (#323). But a boot resolve records its dep edges BEFORE its Put. A dep event in
// that window dirty-marks a key that is not resident yet, the refresher skips the
// mark as no-entry, and the plain Put then stores the pre-event body. The remark
// closes that window the same way the IfGen methods do. It re-marks this key once
// if a dep it recorded moved since the resolve began. It never refuses: the body
// is stored either way. Like the IfGen methods, it runs the remark after the
// store lock is released.
//
// ctx must be the resolve's ctx (WithL1KeyContext*), which carries the dep-gen
// sink. On a ctx with no sink, the check treats the Put as drift: it counts
// unguarded_put_total and remarks once, failing fresh.
//
// #406 — the store runs with provenanceKnown=true (putPlain): ctx's sink also holds
// the raKey versions the body Go-sliced, so the layer check judges this Put by them.
// #323's plain no-gen semantics are unchanged.
//
// #1321 — it reports the write's outcome (writeOutcome) for the publish gate.
func (c *ResolvedCacheStore) putThenRemark(ctx context.Context, key string, entry *ResolvedEntry) PutOutcome {
	// #547 — ends a known-stale state in-lock (a boot / seed re-Put of a fresh
	// body). A write the store did not admit (an inert resolve, an incomplete
	// RBAC snapshot) stored nothing, and there is nothing to remark.
	put := c.putPlain(ctx, true, true, key, entry)
	if !put.Stored() {
		return PutRefused
	}
	Deps().remarkIfDepsMovedFrom(ctx, key, true)
	return put
}

// #890 / #893 — EDGES OF A CELL THAT IS NOT STORED.
//
// A resolve records dep edges under its L1 key while it runs, before its write.
// When the write does not land — refused (#189: the cell was evicted during the
// resolve), declined by a Put gate, or never reached (an error) — and the cell is
// not resident, those edges belong to no cell, and nothing would strip them: the
// eviction already ran. They keep dirty-marking a key with no entry, and, since
// #883, keep the resolve-memo entries linked to that key alive.
//
// The mechanism has two halves, and they only work together:
//
//   - releaseUnstoredLocked STRIPS the edges of a NON-resident key (the refusal
//     here; DepTracker.ReleaseUnstored at every resolve's end for declines and
//     errors). It strips every edge of the key, including those of another
//     resolve of the same key still in flight — so, alone, that resolve could be
//     stored with edges someone else took away.
//   - reassertOwnEdgesLocked closes that: an ACCEPTED write re-records, under the
//     same lock that publishes the cell, every edge its own resolve recorded under
//     the key that is no longer there (depGenSink.own). A stored cell therefore
//     always holds its resolve's edges, whatever was stripped meanwhile.
//
// Nothing is fenced: no generation is bumped, so overlapping fills of a hot key are
// never refused by a strip (the #506 failure of the first #890 design, where every
// refusal bumped the generation and refused the next overlapping fill in turn). And
// nothing here reads a generation, so the reuse of generation numbers after a
// tombstone expires cannot matter.

// releaseUnstoredLocked strips key's dep edges if key is not resident. mu held.
func (c *ResolvedCacheStore) releaseUnstoredLocked(key string) {
	if _, live := c.index[key]; live {
		return // a resident cell's edges are its own write's
	}
	if edgeHeld(key) {
		return // a registered holder judges its facts by these edges (RegisterEdgeHolder)
	}
	c.stripDepEdges(key)
}

// releaseUnstored is releaseUnstoredLocked taking the lock.
func (c *ResolvedCacheStore) releaseUnstored(key string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.releaseUnstoredLocked(key)
	c.mu.Unlock()
}

// reassertOwnEdgesLocked re-records the edges ctx's resolve recorded under key
// that the tracker no longer holds (see above). Called by every accepted write
// that carries the resolve's ctx, right after putCoreLocked. mu held.
func (c *ResolvedCacheStore) reassertOwnEdgesLocked(ctx context.Context, key string) {
	if d := Deps(); d != nil {
		d.reassertOwnEdges(ctx, key)
		// #1884 — nothing evicts a pinned entry for memory, so records of its earlier
		// answers would stay for good.
		if el, ok := c.index[key]; ok && !transientItem(el) {
			d.dropForeignEdges(ctx, key)
		}
	}
}

// PutIfGen is the #189 generation-guarded write. It stores entry under key ONLY
// if key's current generation still equals capturedGen — the value the caller
// read via CaptureGen BEFORE the resolve/fetch that produced entry. If a
// DELETE-eviction (removeElementLocked or deleteForDep) bumped the generation in
// between, the Put is REFUSED and the pre-delete body is not resurrected. The
// check and the write are ONE c.mu critical section — no Get-then-Put TOCTOU.
// Returns true iff the entry was stored.
func (c *ResolvedCacheStore) putIfGen(ctx context.Context, key string, entry *ResolvedEntry, capturedGen uint64) bool {
	return c.putIfGenWrite(ctx, key, entry, capturedGen, false).Stored()
}

// putIfGenOutcome is putIfGen reporting whether the accepted Put changed the
// stored bytes (#1321, put_outcome.go): every caller hands the outcome to the
// publish gate. A fill of an absent key is PutChanged; a #547 demand
// revalidation or a keep-warm re-Put over a resident cell with the same bytes
// is PutIdentical. The compare is writeOutcome's: against the entry this write
// replaced, read in the write's own critical section (no extra c.mu), and run
// off the lock.
func (c *ResolvedCacheStore) putIfGenOutcome(ctx context.Context, key string, entry *ResolvedEntry, capturedGen uint64) PutOutcome {
	return c.putIfGenWrite(ctx, key, entry, capturedGen, true)
}

// putIfGenWrite is the gen-guarded write putIfGen and putIfGenOutcome share.
// outcome says whether the caller consumes the outcome (writeOutcome). Only
// then is anything compared beyond #406's own RAFullList compare: putIfGen's
// callers (the GET-only content cells, the raFullList layer, fixtures) take no
// frame decision, so they pay no compare (#1321 M1).
func (c *ResolvedCacheStore) putIfGenWrite(ctx context.Context, key string, entry *ResolvedEntry, capturedGen uint64, outcome bool) PutOutcome {
	if c == nil || entry == nil {
		return PutRefused
	}
	// #443 (a) / #1233 — the store's admission (admitWrite).
	if !admitWrite(ctx, entry) {
		return PutRefused
	}
	bytes, extrasHash := c.putPreamble(ctx, entry)
	equalPrior := c.raLayerEqualPrior(key, entry) // #406: byte compare OFF c.mu

	c.mu.Lock()
	if c.currentGenLocked(key) != capturedGen {
		// The key was DELETE-evicted (or otherwise removed) between capture and
		// now — the eviction is authoritative; drop the stale body on the floor.
		c.putRefusedGenerationMovedTotal.Add(1)
		c.releaseUnstoredLocked(key) // #890
		c.mu.Unlock()
		NoteRefreshWrite(ctx, key, false) // #547: a demand revalidation's outcome
		return PutRefused
	}
	// Committing a real Put: clear the refresh-suppression marker (a real Put is
	// the "next real Put" a suppression waits for). Only on ACCEPT — a refused
	// Put populated nothing, so its key's suppression marker must stand.
	clearRefreshSuppression(key)
	samePrior := c.raLayerConfirmPriorLocked(key, equalPrior) // #406
	replaced := c.replacedForOutcomeLocked(outcome, key)      // #1321
	if !c.putCoreLocked(ctx, key, entry, bytes, extrasHash, capturedGen, false) {
		return c.notStored(ctx, key) // #1887
	}
	c.reassertOwnEdgesLocked(ctx, key) // #890
	layerRemarks := c.raLayerCommitLocked(ctx, true, key, samePrior, entry)
	// #547/#884 — an accepted Put ends a KNOWN-STALE state (a newer mark leaves an
	// ordinary open window). #734 — in the critical section that publishes the
	// body, so no reader sees the new body still flagged known-stale
	// (endKnownStaleOnPut).
	ksEnd := endKnownStaleOnPut(ctx, key, entry.StaleDerived)
	c.unlockAndTell()
	put := writeOutcome(outcome, replaced, samePrior, entry)
	ksEnd.afterUnlock(key, outcome && put.Changed())
	noteStalePushPut(key, entry) // #1062 — replaces the stale serves this accepted Put corrects, before any publish
	// #547 — a demand revalidation re-runs the customer cold path, whose terminal
	// write is THIS Put: report it to the revalidation's outcome sink (a no-op on
	// any ctx without one, and for any key but the revalidated one). BEFORE the
	// remark below, so a remark reads as remarked, not as fresh.
	NoteRefreshWrite(ctx, key, true)
	// #375 (option c) — ACCEPTED gen-guarded Put: after RELEASING c.mu (EnqueueRefresh
	// must never run under the store lock), PUT-THEN-REMARK — remark this key once if any
	// dep the resolve recorded moved since resolve entry (lastBumpSeq>startSeq), or if the
	// resolve installed no sink (nil-sink drift → fail-fresh remark + unguarded_put detector).
	Deps().remarkIfDepsMoved(ctx, key)
	// #406 — a raKey commit with changed content remarks the widgets holding a slice of
	// the old body; a widget Put of a slice of a since-superseded raKey remarks itself.
	remarkLayerConsumers(layerRemarks)
	return put
}

// ReplaceIfGen is the #189 generation-guarded REPLACE. It stores entry under key
// ONLY if key is CURRENTLY LIVE and its generation still equals capturedGen; it
// never INSERTS — an absent key (evicted, tombstoned, or never present) is
// refused. The REFRESHER uses this: a refresh replaces a live entry and must
// never resurrect one that was evicted before OR during the re-resolve, which
// preserves the "a non-resurrecting refresh emits no live-refresh signal"
// contract while closing the resurrection race in one c.mu section. Request-path
// COLD fills use PutIfGen (which inserts on absent). Returns true iff stored.
func (c *ResolvedCacheStore) replaceIfGen(ctx context.Context, key string, entry *ResolvedEntry, capturedGen uint64) bool {
	if c == nil || entry == nil {
		return false
	}
	// #443 (a) / #1233 — the store's admission (admitWrite).
	if !admitWrite(ctx, entry) {
		return false
	}
	bytes, extrasHash := c.putPreamble(ctx, entry)
	equalPrior := c.raLayerEqualPrior(key, entry) // #406: byte compare OFF c.mu

	c.mu.Lock()
	el, live := c.index[key]
	if !live || el.Value.(*lruItem).gen != capturedGen {
		// Absent (evicted/never-present) OR the live entry moved to a newer
		// generation (a cold request re-inserted it) — refuse, do not clobber or
		// resurrect. The eviction / newer write is authoritative.
		c.putRefusedGenerationMovedTotal.Add(1)
		c.releaseUnstoredLocked(key) // #890
		c.mu.Unlock()
		return false
	}
	clearRefreshSuppression(key)
	samePrior := c.raLayerConfirmPriorLocked(key, equalPrior) // #406
	if !c.putCoreLocked(ctx, key, entry, bytes, extrasHash, capturedGen, false) {
		return c.notStored(ctx, key).Stored() // #1887
	}
	c.reassertOwnEdgesLocked(ctx, key) // #890
	layerRemarks := c.raLayerCommitLocked(ctx, true, key, samePrior, entry)
	ksEnd := endKnownStaleOnPut(ctx, key, entry.StaleDerived) // #547/#734/#884 — see PutIfGen
	c.unlockAndTell()
	ksEnd.afterUnlock(key, false)
	noteStalePushPut(key, entry) // #1062 — replaces the stale serves this accepted Put corrects, before any publish
	// #375 (option c) — see PutIfGen: PUT-THEN-REMARK on the accepted branch, off-lock.
	Deps().remarkIfDepsMoved(ctx, key)
	// #406 — see PutIfGen.
	remarkLayerConsumers(layerRemarks)
	return true
}

// ReplaceIfGenRefresh is the REFRESHER TERMINAL write (#378): ReplaceIfGen —
// a generation-guarded REPLACE of a LIVE cell that never inserts — plus the
// age-triggered RE-MINT. If the resident cell's BornAt age is at or past the
// lead-window start (maxEntryAge − remintLead()), the accepted replace RESETS
// BornAt (a fresh birth under the SAME key); otherwise it inherits BornAt like
// every other write. The decision is taken under c.mu from the resident entry,
// in the same critical section as the generation check and the write, so no
// other write can move BornAt between the decision and the replace.
//
// WHY THE REFRESHER. The C5 cap stays HARD (owner Q1): Get evicts any cell past
// maxEntryAge. A cell the refresher keeps body-fresh would otherwise reach the
// cap under a customer — a cold navigation of a warm cell, every 24h. The
// refresher terminal is the write that already re-resolves the cell from
// scratch under its current representative, after every decline gate (stage
// error, external, UAF, sensitive) and the #424 identity-class guard, and under
// #375's PUT-THEN-REMARK — so a re-mint here is a from-scratch resolve of the
// same key with every freshness and isolation guarantee the refresh already
// carries.
//
// #882 F1 (owner ruling) — NOT for the anchored incremental LIST content cell.
// The cap does not apply to it (itemExpiredLocked), its refresh writes nothing
// (resolve_populate.go: a Snapshot, no store write), and its from-scratch check
// is the comparator pass, which REPLACES this 24 h rebuild for it.
//
// #506 item 2 SUPERSEDES the original no-added-resolve promise. This comment
// used to end "No extra resolve is ever spent on a re-mint (F4a)" — that was
// true while the ONLY way into the lead window was a refresh that was happening
// anyway. The deadline-keyed trigger in reapPastMaxEntryAge now enqueues a
// refresh BECAUSE the deadline is near, so a re-mint can cost a resolve that
// would not otherwise have run. That is the #506 ruling's explicit trade: a
// rebuild is cheaper than making a customer wait for a cold navigation.
//
// The 0.30.185 amplification rule it came from still binds in the direction that
// matters — refresh is scoped to the WARM working set, never refresh-everything —
// and the measured cost is one resolve per cell per 24h window, not per pass: a
// successful re-mint moves BornAt out of the window, and the refresher re-Put
// drops SeededAtBoot while a seeded insert never stamped lastRead, so the cell
// goes COLD and the warm gate excludes it from every later pass.
// TestIssue378_F4a_NoAmplification_MultiTick measures exactly that.
//
// SINGLE SETTER. This is the ONLY entry point that passes freshMint=true to
// putCoreLocked; Put, PutIfGen, ReplaceIfGen, PutThenRemark and the raFullList
// Puts hardcode false, so keepwarm / seed / gvr-discovered / #258 / customer
// writes can never extend the cap. TestReMint_SingleSetterAudit pins exactly one
// production caller: resolveAndPopulateL1's terminal write (resolve_populate.go).
//
// #375 — like PutIfGen / ReplaceIfGen it takes the resolve ctx and, on ACCEPT,
// runs remarkIfDepsMoved off-lock: a dep that moved during the re-mint resolve
// remarks the key, and the follow-up refresh (BornAt age ≈ 0) inherits the new
// birth. #375's arm-9 reflective enumeration covers this method.
//
// #1321 — it returns the Put's outcome: PutRefused, or PutIdentical /
// PutChanged from the #1070 compare confirmed under c.mu (the `identical`
// verdict below). The caller publishes a frame only for PutChanged
// (PublishRefreshed): an identical refresh still runs and still Puts, but it
// announces nothing the subscriber does not already hold.
func (c *ResolvedCacheStore) replaceIfGenRefresh(ctx context.Context, key string, entry *ResolvedEntry, capturedGen uint64) PutOutcome {
	if c == nil || entry == nil {
		return PutRefused
	}
	// #443 (a) / #1233 — the store's admission (admitWrite).
	if !admitWrite(ctx, entry) {
		return PutRefused
	}
	// #1570 — the refresh's own cost, its worker start to this Put, on the
	// refresh-cycle clock that timed its start: the cell's next rate floor. A Put
	// whose ctx carries no refresher timing (a direct refill) records none.
	if rc := refreshCycleFor(ctx, key); rc != nil {
		entry.RefreshCost = max(windowNow().Sub(rc.startedAt), 0)
	}
	bytes, extrasHash := c.putPreamble(ctx, entry)
	// #1070 — ONE byte compare of the refresh Put against the resident prior,
	// OFF c.mu: it counts the Put identical or changed, and it is #406's compare
	// for an RAFullList body (raLayerEqualOf), so no body is compared twice.
	same := c.sameBytesPrior(key, entry)
	equalPrior := c.raLayerEqualOf(entry, same) // #406

	c.mu.Lock()
	el, live := c.index[key]
	if !live || el.Value.(*lruItem).gen != capturedGen {
		// Absent or gen-moved: refuse exactly like ReplaceIfGen.
		c.putRefusedGenerationMovedTotal.Add(1)
		c.releaseUnstoredLocked(key) // #890
		c.mu.Unlock()
		return PutRefused
	}
	// #1928 — a list that follows events is newer than any copy of it read before this
	// moment. A reader stored it while this refresh was still reading the list: keep it.
	if el.Value.(*lruItem).entry.incremental() && !entry.incremental() {
		c.mu.Unlock()
		return PutIdentical
	}
	// #1070 — identical only if the prior that compared equal is the one replaced
	// here; any other resident entry (a write landed after the compare) counts the
	// Put as changed, as #406 voids its compare. #1321 — the same verdict decides
	// the frame (the return value).
	identical := same != nil && el.Value.(*lruItem).entry == same
	now := c.now()
	freshMint := c.inRemintWindowLocked(el.Value.(*lruItem), now)
	if freshMint {
		// A fresh birth NOW (not the caller's CreatedAt, which may have been
		// stamped earlier): putCoreLocked's freshMint branch keeps entry.BornAt.
		entry.BornAt = now
	}
	clearRefreshSuppression(key)
	samePrior := c.raLayerConfirmPriorLocked(key, equalPrior) // #406
	if !c.putCoreLocked(ctx, key, entry, bytes, extrasHash, capturedGen, freshMint) {
		return c.notStored(ctx, key) // #1887
	}
	c.reassertOwnEdgesLocked(ctx, key) // #890
	if freshMint {
		c.noteRemintLocked(entry)
	}
	layerRemarks := c.raLayerCommitLocked(ctx, true, key, samePrior, entry)
	// #734 — the refresher's own terminal re-Put ends a known-stale state too (its
	// dequeue stamp is in flight: the flag ends here, the window is still settled
	// and sampled by the dequeue). See PutIfGen.
	ksEnd := endKnownStaleOnPut(ctx, key, entry.StaleDerived)
	c.unlockAndTell()
	ksEnd.afterUnlock(key, !identical)
	// #1070 — measurement only: the accepted refresh Put, timed on the
	// dirty-window clock with the rest of the refresh cycle (refresh_cycle.go).
	class := ""
	if entry.Inputs != nil {
		class = entry.Inputs.CacheEntryClass
	}
	noteRefreshPut(ctx, key, class, identical, windowNow())
	noteStalePushPut(key, entry) // #1062 — replaces the stale serves this accepted Put corrects, before any publish
	// #375 (option c) — see PutIfGen: PUT-THEN-REMARK on the accepted branch, off-lock.
	Deps().remarkIfDepsMoved(ctx, key)
	// #406 — see PutIfGen.
	remarkLayerConsumers(layerRemarks)
	return putOutcomeOf(identical)
}

// remintLead is the #378 lead L: how long before the cap the refresher terminal
// starts re-minting. min(TTL, maxEntryAge/2) — no env knob; it self-adapts to
// the two bounds already configured. TTL, because a warm cell is refreshed at
// least once per TTL (dirty-marks, or #316 past 3/4·TTL), so a window one TTL
// wide contains a refresh of every warm cell; maxEntryAge/2, so no cell is
// re-minted in the first half of its life.
func (c *ResolvedCacheStore) remintLead() time.Duration {
	lead := c.maxEntryAge / 2
	if c.ttl > 0 && c.ttl < lead {
		lead = c.ttl
	}
	return lead
}

// inRemintWindowLocked is the #378 freshMint predicate over the RESIDENT item:
// maxEntryAge enabled, a known birth, a BornAt age at or past
// maxEntryAge − remintLead(), and (#496) the cell is WARM. Callers hold c.mu.
//
// #496 — WHY WARMTH IS PART OF THE PREDICATE. Without it the re-mint extends a
// COLD cell's max-age clock, and nothing can then reclaim that cell ever: the
// reaper's cold-evict fires only on `pastMaxAge && !warm` (resolved.go, the
// walk's `case pastMaxAge && !warm`), and BornAt keeps moving out from under it,
// while the TTL cannot reclaim it either because the same refresh resets
// CreatedAt. That silently removed the 24h bound #259 names as the dep-hot
// orphan's reclamation path, and the #191 terminator with it.
//
// WHAT IT COSTS #378, stated correctly — the first version of this comment
// overclaimed and the #505 gate falsified it. Production has TTL=3600s and
// maxEntryAge=86400s, so remintLead() = min(TTL, maxAge/2) = TTL exactly and the
// window [cap−TTL, cap) is exactly one TTL wide. For a cell whose last customer
// read r lies inside the window, an in-window refresh at t >= r satisfies
// t−r < TTL, so the cell is warm at that refresh and is re-minted. That ORDER
// is the whole of the guarantee: it holds for refreshes AT OR AFTER the warming
// read, NOT for every in-window refresh.
//
// The residual the gate therefore accepts: a cell whose in-window refresh lands
// BEFORE its first read is refused here, and if no further refresh arrives
// between that read and the cap, the customer takes a max-age cold navigation —
// which trips #378's own evict_max_age_warm_customer_total. Measured A/B on
// identical geometry (#505 gate): gated hit=false with that counter 0→1, ungated
// hit=true with counters flat. Exposure is bounded by the refresh cadence (one
// refresh interval out of the one-hour window, order 1–5% of in-window first
// reads, see #479 for the measured per-cell cadence), and it is NOT a regression
// against what is live: 1.12.36 has no re-mint at all, so today EVERY
// warm-at-cap cell cold-navigates and this residual is a strict subset.
//
// It is the SAME predicate the reaper uses, evaluated under the SAME lock, which
// is the real repair: before #496 the writer said "extend" about a cell the
// reaper called "reclaimable", and that disagreement WAS the unreclaimable cell.
// Now "re-minted" and "not cold-reapable" are one statement and cannot drift.
//
// Seeded cells: a REFRESHER re-Put overwrites the entry with SeededAtBoot=false
// (the field doc on ResolvedEntry.SeededAtBoot), so a boot-seeded cell loses
// seed warmth at its first refresh and is gated from then on. A customer read
// used not to be the only way back: the seed primitives' terminal write
// hardcoded SeededAtBoot=true mode-INDEPENDENTLY, so the keepwarm sweep (which
// re-Puts any resident cell whose body is older than TTL/4) handed seed warmth
// back on its next pass with no customer involved and the cell was re-minted
// indefinitely — the #376 "internal reads must not fake warmth" lesson surviving
// in a flag. CLOSED by #507: only a boot-mode seed stamps that flag now; every
// post-readyz mode carries the resident cell's own value through
// (dispatchers.seedProvenanceForMode), so this gate's refusal is reachable for
// the keepwarm-scoped set too.
//
// What is still NOT closed here is open #494, the OTHER carrier: putCoreLocked's
// fresh-INSERT branch stamps lastRead on every non-seeded insert, calling it a
// customer cold-fill. A background insert is therefore lastRead-warm for one
// TTL, which this gate reads as warm. Bounded (one TTL, not re-conferred on a
// replace, which inherits lastRead), unlike the seed-warmth path above.
func (c *ResolvedCacheStore) inRemintWindowLocked(item *lruItem, now time.Time) bool {
	if c.maxEntryAge <= 0 || item == nil || item.entry == nil || item.entry.BornAt.IsZero() {
		return false
	}
	// #1724 — a tracked cell has no max entry age, so there is no window to
	// re-mint it in (and no clock to reset).
	if EntryTracked(item.key, item.entry) {
		return false
	}
	if now.Sub(item.entry.BornAt) < c.maxEntryAge-c.remintLead() {
		return false
	}
	// In the window. Re-mint only a WARM cell; a cold one is left reclaimable.
	if !c.warmLocked(item, now) {
		c.remintRefusedColdTotal.Add(1)
		return false
	}
	return true
}

// deadlineJitterSeconds disperses the #506/#538 deadline trigger across the lead
// window instead of firing a whole cohort on one pass.
//
// WHY IT IS NEEDED. BornAt is stamped at the seed Put and survives every
// non-re-mint write, and #507 makes the keepwarm sweep carry the resident
// SeededAtBoot through — so a boot-seeded cohort reaches maxEntryAge − lead
// TOGETHER. Without dispersal one reaper pass enqueues all of it onto the same
// normal-tier FIFO the dirty-mark path uses. At the 057 warm-seeded figure
// (~2,700 cells) against the previously measured ~300/s drain that is ~9s of
// queue-resident work ahead of any dirty mark arriving during it, against a 10s
// dirty→fresh budget. The mean added load is negligible (~0.03/s); it is the
// BURST SHAPE that threatens the budget, so the fix is spreading, not throttling.
//
// The offset is derived from the key hash, so it is STABLE for a cell across
// passes and across pods — a random offset would re-roll every pass and let a
// cell slip the window entirely.
//
// Bounded to HALF the lead, deliberately. The trigger fires at
// maxEntryAge − leadSec + jitter, so a cell still gets at least leadSec/2 of
// window (6 passes at the 300 s tick and a 3600 s lead) in which a dropped,
// declined or yielded enqueue can be retried. Using the full lead would disperse
// better but could leave a cell a single pass before its cap, trading a burst for
// a missed rebuild. Every enqueue stays strictly INSIDE the re-mint window, so it
// can never fire before ReplaceIfGenRefresh would accept it.
//
// No env knob: it self-adapts to leadSec, which self-adapts to the two bounds
// already configured.
func deadlineJitterSeconds(keyHash string, leadSec int64) int64 {
	spread := leadSec / 2
	if spread <= 1 {
		return 0
	}
	// FNV-1a over the key hash — no allocation, a few ns, and the input is
	// already a digest so the low bits are well mixed.
	h := uint64(14695981039346656037)
	for i := 0; i < len(keyHash); i++ {
		h ^= uint64(keyHash[i])
		h *= 1099511628211
	}
	return int64(h % uint64(spread))
}

// RemintClasses is the CLOSED class set of snowplow_resolved_cache_remint_total
// on OTLP (#378): every L1 cell class the refresher re-Puts. A re-mint of a
// class outside it still counts in remint_total, never as a new series.
var RemintClasses = [...]string{"restactions", "widgets", CacheEntryClassWidgetContent, CacheEntryClassApistage, CacheEntryClassRAFullList}

// noteRemintLocked counts one accepted re-mint, by class. Callers hold c.mu.
func (c *ResolvedCacheStore) noteRemintLocked(entry *ResolvedEntry) {
	c.remintTotal.Add(1)
	if entry == nil || entry.Inputs == nil {
		return
	}
	for i, class := range RemintClasses {
		if entry.Inputs.CacheEntryClass == class {
			c.remintByClass[i].Add(1)
			return
		}
	}
}

// RemintClassCell is one {class, count} re-mint total.
type RemintClassCell struct {
	Class string
	Count uint64
}

// ResolvedCacheRemintByClass returns every class of RemintClasses with its live
// re-mint count from the PUBLISHED store (non-constructing, like
// ResolvedCacheStatsByStat), zeros included, so the OTLP series set is fixed by
// construction. Before the store is built every count is 0.
func ResolvedCacheRemintByClass() []RemintClassCell {
	out := make([]RemintClassCell, len(RemintClasses))
	c := resolvedCachePublished.Load()
	for i, class := range RemintClasses {
		out[i].Class = class
		if c != nil {
			out[i].Count = c.remintByClass[i].Load()
		}
	}
	return out
}

// warmLocked is THE warm predicate (#315/#316/#378): a cell is WARM iff it is a
// boot-seed cell, or a customer read it within the store TTL. One definition for
// the reaper walk, the cold-reap re-validation and the getCore warm-evict
// detectors, so they cannot drift. Callers hold c.mu (lastRead is written under it).
func (c *ResolvedCacheStore) warmLocked(item *lruItem, now time.Time) bool {
	if item == nil || item.entry == nil {
		return false
	}
	return item.entry.SeededAtBoot || (!item.lastRead.IsZero() && c.ttl > 0 && now.Sub(item.lastRead) < c.ttl)
}

// CaptureGen returns key's current generation, to be threaded into a later
// PutIfGen for the same key. Capture it BEFORE the resolve/fetch whose result
// will be Put — the point is to detect a DELETE that lands during that window.
// A key with no live entry and no live tombstone reports 0. Nil-safe.
func (c *ResolvedCacheStore) CaptureGen(key string) uint64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.currentGenLocked(key)
}

// currentGenLocked reports key's current generation: the live entry's gen if
// present, else a non-expired tombstone's gen, else 0. Lazily reaps an expired
// tombstone it encounters. Callers MUST hold c.mu.
func (c *ResolvedCacheStore) currentGenLocked(key string) uint64 {
	if el, ok := c.index[key]; ok {
		return el.Value.(*lruItem).gen
	}
	if t, ok := c.tombstones[key]; ok {
		if c.tombstoneExpiredLocked(t) {
			delete(c.tombstones, key)
			return 0
		}
		return t.gen
	}
	return 0
}

// bumpGenTombstoneLocked records key's generation, bumped by one, in a tombstone
// so a PutIfGen carrying the pre-removal generation is refused for the tombstone
// window. Called from BOTH removal funnels (removeElementLocked + deleteForDep)
// under c.mu. gen is the removed entry's current generation. A tombstoneTTL of 0
// disables the guard (no tombstone recorded). It is the removeElementLocked
// bump that closes the LRU-evict-THEN-DELETE interleave: a DELETE cannot
// tombstone an already-evicted key, so the earlier eviction's advanced gen must.
//
// #2024: the answer of a client that left can be stored after the window. A change
// or DELETE of anything it read, its own object included, is then caught by the
// check after the store (remarkIfDepsMoved in putIfGenWrite): it compares event
// numbers, which do not expire.
func (c *ResolvedCacheStore) bumpGenTombstoneLocked(key string, gen uint64) {
	if c.tombstoneTTL <= 0 {
		return
	}
	if c.tombstones == nil {
		c.tombstones = map[string]tombstone{}
	}
	c.tombstones[key] = tombstone{gen: gen + 1, expireAt: c.now().Add(c.tombstoneTTL)}
	c.maybeSweepTombstonesLocked()
}

// tombstoneExpiredLocked reports whether t is past its window. Callers hold c.mu.
func (c *ResolvedCacheStore) tombstoneExpiredLocked(t tombstone) bool {
	return !t.expireAt.IsZero() && c.now().After(t.expireAt)
}

// maybeSweepTombstonesLocked amortises expired-tombstone reclamation to at most
// one O(n) walk per tombstoneTTL window, so the map cannot grow unbounded from
// keys evicted and never re-Put within the window. Re-Put clears a key's
// tombstone directly (putCoreLocked); this sweep collects the rest. Callers hold
// c.mu.
func (c *ResolvedCacheStore) maybeSweepTombstonesLocked() {
	if c.tombstoneTTL <= 0 || len(c.tombstones) == 0 {
		return
	}
	now := c.now()
	if !c.tombstoneSweepAt.IsZero() && now.Sub(c.tombstoneSweepAt) < c.tombstoneTTL {
		return
	}
	c.tombstoneSweepAt = now
	for k, t := range c.tombstones {
		if !t.expireAt.IsZero() && now.After(t.expireAt) {
			delete(c.tombstones, k)
		}
	}
}

// SetTombstoneTTL overwrites the #189 tombstone window. main.go calls it once at
// startup with the server http.Server WriteTimeout, so the window self-adapts to
// the request write deadline (the longest an in-flight resolve can run) with no
// new env knob. A non-positive d disables the guard. Nil-safe.
func (c *ResolvedCacheStore) SetTombstoneTTL(d time.Duration) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.tombstoneTTL = d
	c.mu.Unlock()
}

// putPreamble does the off-critical-path preparation shared by Put and PutIfGen:
// stamp CreatedAt/BornAt and compute the LRU byte weight + the #247 extras hash
// (both marshal/hash work that does not need the store lock).
func (c *ResolvedCacheStore) putPreamble(ctx context.Context, entry *ResolvedEntry) (bytes int64, extrasHash string) {
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = c.now()
	}
	// 1.12.6 C5 — a first Put is the entry's birth; a replace-in-place Put
	// INHERITS the prior entry's BornAt in putCoreLocked, so a refresh re-Put
	// never resets the lifetime clock.
	if entry.BornAt.IsZero() {
		entry.BornAt = entry.CreatedAt
	}
	// #1198 — where this body's resolve began, for a stale serve that opens after
	// this Put. Here, not under c.mu: the entry is not published yet.
	entry.resolveStart, entry.hasResolveStart = DepGenStartSeqFromContext(ctx)
	// #1724 — a resolve that read a version nobody watches makes an untracked
	// entry (tracked.go), a fact the entry itself carries.
	if s := depGenSinkFromContext(ctx); s != nil {
		if s.edgeDropped.Load() {
			entry.edgesDropped = true
		}
		entry.unreadLists = s.unreadOnly() // #1883
		// Only a full list is taken as it is for other answers to be cut from it (ServeCell).
		if isRAFullListEntry(entry) {
			entry.olderCopies = s.outdatedCopies()
		}
	}
	return entryBytes(entry), extrasHashForEntry(entry)
}

// putCoreLocked performs the pin-resolution, replace-in-place / insert, byte
// accounting, class counters and cap eviction for one entry, stamping the
// per-key generation (item.gen = gen) in BOTH branches (#189) and dropping any
// tombstone for key (a live entry supersedes its tombstone). Callers MUST hold
// c.mu; bytes/extrasHash are from putPreamble.
// freshMint (#378 re-mint): when true, a replace-in-place Put RESETS BornAt
// (fresh birth) instead of inheriting the prior entry's BornAt. Only
// ReplaceIfGenRefresh (the refresher terminal) passes a computed value — true iff
// the resident cell is inside the lead window, decided under c.mu; Put, PutIfGen,
// ReplaceIfGen, PutThenRemark and the raFullList Puts hardcode false
// (single-setter), so keepwarm / seed / gvr-discovered / #258 / customer re-Puts
// keep inheriting BornAt (the C5 / #259 max-age anchor is intact by construction).
//
// It reports whether the cell is there: on a full store it can be the one that goes
// (#1887). ctx is the write's.
func (c *ResolvedCacheStore) putCoreLocked(ctx context.Context, key string, entry *ResolvedEntry, bytes int64, extrasHash string, gen uint64, freshMint bool) bool {
	// #189 — a live entry supersedes any tombstone for its key.
	delete(c.tombstones, key)
	// #643 retire rule (a) — a Put proves the key cacheable: drop its
	// declined-external mark (not for an ExternalTTL entry). Every Put variant
	// reaches this chokepoint, so no Put site can forget it.
	unmarkDeclinedExternalOnPut(key, entry)

	apistage := isApistageEntry(entry)
	widgetContent := isWidgetContentEntry(entry)
	raFullList := isRAFullListEntry(entry)

	// Ship 4a (0.30.198) — resolve the entry's FINAL pin status. A pin is
	// requested via entry.Pinned (set by an expensive prewarm/refresher
	// Put). It is HONOURED only when the resident region is enabled
	// (maxResidentBytes > 0) AND the new resident weight fits under the
	// resident budget. Otherwise the entry is DEMOTED to transient
	// (Pinned=false) — the kill-switch (budget 0) and the overflow-guard
	// both degrade to LRU rather than evicting another pinned cell or
	// OOMing. The decision is taken HERE, under mu, after subtracting any
	// prior resident weight for this key (replace-in-place may flip status).
	priorResident := int64(0)
	if el, ok := c.index[key]; ok {
		old := el.Value.(*lruItem)
		if old.entry != nil && old.entry.Pinned {
			priorResident = old.bytes
		}
	}
	if entry.Pinned {
		if c.maxResidentBytes <= 0 {
			// Kill-switch: pinning disabled. Store transient.
			entry.Pinned = false
			c.residentDemoteTotal.Add(1)
		} else if c.curResidentBytes-priorResident+bytes > c.maxResidentBytes {
			// Resident budget would overflow. Degrade to transient rather
			// than evict another pinned cell (the prewarm-coverage contract
			// — a pinned cell is never sacrificed for another pin).
			entry.Pinned = false
			c.residentDemoteTotal.Add(1)
		}
	}

	// Replace-in-place semantics if key already present. The prior entry's
	// status (transient vs resident) may differ from the new one, so adjust
	// BOTH budgets symmetrically.
	if el, ok := c.index[key]; ok {
		old := el.Value.(*lruItem)
		if old.entry != nil && old.entry.Pinned {
			c.curResidentBytes -= old.bytes
			c.residentEntries--
		} else {
			c.curBytes -= old.bytes
		}
		// 1.12.6 C5 — the lifetime clock belongs to the KEY, not the bytes:
		// inherit the prior birth so a re-Put (keep-warm sweep, seeds, user
		// traffic, a refresher re-Put before the #378 lead window) extends the
		// TTL but never the max age. The one exception is freshMint: the
		// refresher terminal inside the lead window (ReplaceIfGenRefresh).
		if !freshMint && old.entry != nil && !old.entry.BornAt.IsZero() {
			entry.BornAt = old.entry.BornAt
		}
		// #444 — the recent hitters belong to the KEY too: a refresh re-Put must
		// not forget who the cell is served to (they are its representative pool).
		if old.entry != nil && old.entry != entry && old.entry.listCell != entry.listCell {
			// #854 — the incremental cell the replaced entry carried stops.
			closeListCellOf(old.entry, "replaced")
		}
		if old.entry != nil && old.entry != entry && entry.recentHitters.Load() == nil {
			entry.recentHitters.Store(old.entry.recentHitters.Load())
		}
		// #1430 — the served-view digests belong to the ANSWER: a re-Put of the
		// same answer keeps them, and servedViewMemoOf drops them on first use
		// when the answer differs (no compare under c.mu).
		if old.entry != nil && old.entry != entry && entry.servedViews.Load() == nil {
			entry.servedViews.Store(old.entry.servedViews.Load())
		}
		// #841 — the seed origin belongs to the KEY too, and only an insert sets
		// it: a refresh re-Put of a seeded cell keeps counting the hits the seed
		// bought, and a seed re-Put of a cell traffic created does not claim it.
		if old.entry != nil {
			entry.SeedOrigin = old.entry.SeedOrigin
		}
		// freshMint re-mint (#378): skip the inherit → entry.BornAt stays the fresh
		// birth ReplaceIfGenRefresh stamped → the replace-in-place is a FRESH birth
		// (resets the max-age clock) without evicting first (no cold window).
		prior := old.entry
		old.entry = entry
		old.bytes = bytes
		// #247 — derived from entry, so it is re-stamped with entry. A
		// refresher re-Put can carry different extras than the cell it
		// replaces; leaving the prior hash here would attribute the new body
		// to the old extras identity.
		old.extrasHash = extrasHash
		old.gen = gen
		old.putSeq = storePutSeq.Add(1) // #643 — a replace-in-place is a new Put identity
		if entry.Pinned {
			c.curResidentBytes += bytes
			c.residentEntries++
			c.residentPinTotal.Add(1)
		} else {
			c.curBytes += bytes
		}
		c.order.MoveToFront(el)
		c.storeTotal.Add(1)
		c.bumpClassStoreLocked(apistage, widgetContent, raFullList)
		c.noteStoredLocked(key, entry)
		c.evictUntilUnderCapsLocked(ctx, el, false)
		return c.storedLocked(ctx, el, prior)
	}

	item := &lruItem{key: key, entry: entry, bytes: bytes, extrasHash: extrasHash, gen: gen, putSeq: storePutSeq.Add(1)}
	// #315/#316 — read-recency on a FRESH insert. A non-seeded insert is a
	// customer COLD-FILL (Get-MISS → populate → serve): the customer DID read it,
	// but via a MISS, so without this a cold-filled cell would carry lastRead=zero
	// (COLD) until its SECOND read — a one-read-lag that would let the pass skip
	// refreshing a genuinely-used cell and cold-nav it at TTL. Stamp it warm now
	// (CreatedAt == the fill instant, set by putPreamble). A boot-seed insert
	// (SeededAtBoot) leaves lastRead zero and rides the seed warmth signal until
	// real traffic stamps a Get-HIT. A refresh re-Put takes the replace-in-place
	// branch above and INHERITS lastRead, so it never reaches here.
	if !entry.SeededAtBoot {
		item.lastRead = entry.CreatedAt
	}
	el := c.order.PushFront(item)
	c.index[key] = el
	c.absences.clearLocked(key) // #1265: resident again
	delete(c.layers.gone, key)  // a full list that comes back
	if entry.Pinned {
		c.curResidentBytes += bytes
		c.residentEntries++
		c.residentPinTotal.Add(1)
	} else {
		c.curBytes += bytes
	}
	c.storeTotal.Add(1)
	c.bumpClassStoreLocked(apistage, widgetContent, raFullList)
	c.noteStoredLocked(key, entry)
	noteSeedOriginInsertLocked(entry) // #841

	c.evictUntilUnderCapsLocked(ctx, el, true)
	return c.storedLocked(ctx, el, nil)
}

// tombstone remembers a removed key's (bumped) generation for a bounded window
// so #189's PutIfGen can refuse a stale in-flight write. gen is one past the
// removed entry's generation; expireAt bounds it to the request write deadline.
type tombstone struct {
	gen      uint64
	expireAt time.Time
}

// extrasHashForEntry returns the extras identity to stamp on an entry's
// lruItem (#247 instrument): HashExtras over the entry's key Inputs, or ""
// when the entry carries no Inputs at all.
//
// The "" is deliberate and is NOT the same reading as HashExtras's "e0"
// sentinel. "e0" means "this cell HAS a key-inputs record and its extras fold
// was empty". "" means "this cell carries no Inputs", which is how a pre-
// Inputs residue and the cache-disabled/no-identity paths present — the same
// condition under which BindingUID/CacheEntryClass/Path are all left zero by
// metaForItemLocked. Collapsing the two would make an absent record read as a
// measured empty one, which is the reading error this whole instrument exists
// to stop making.
func extrasHashForEntry(entry *ResolvedEntry) string {
	if entry == nil || entry.Inputs == nil {
		return ""
	}
	return HashExtras(entry.Inputs.Extras)
}

// bumpClassStoreLocked increments the per-class store counters. Must be
// called with mu held (or from a context where atomic adds are fine — the
// counters are atomic, but keeping the call under mu groups it with the
// byte accounting). Ship 4a factored this out of Put's two branches.
func (c *ResolvedCacheStore) bumpClassStoreLocked(apistage, widgetContent, raFullList bool) {
	if apistage {
		c.apistageStoreTotal.Add(1)
	}
	if widgetContent {
		c.widgetContentStoreTotal.Add(1)
	}
	if raFullList {
		c.raFullListStoreTotal.Add(1)
	}
}

// isApistageEntry reports whether entry is a Ship E api-stage L1 entry —
// classified by its Inputs.CacheEntryClass. Nil-safe.
func isApistageEntry(entry *ResolvedEntry) bool {
	return entry != nil && entry.Inputs != nil &&
		entry.Inputs.CacheEntryClass == CacheEntryClassApistage
}

// isWidgetContentEntry reports whether entry is a Ship G widget-content
// L1 entry — classified by its Inputs.CacheEntryClass. Nil-safe.
func isWidgetContentEntry(entry *ResolvedEntry) bool {
	return entry != nil && entry.Inputs != nil &&
		entry.Inputs.CacheEntryClass == CacheEntryClassWidgetContent
}

// isRAFullListEntry reports whether entry is a Ship 4a raFullList L1
// entry — classified by its Inputs.CacheEntryClass. Nil-safe.
func isRAFullListEntry(entry *ResolvedEntry) bool {
	return entry != nil && entry.Inputs != nil &&
		entry.Inputs.CacheEntryClass == CacheEntryClassRAFullList
}

// itemsTreeOverheadFactor estimates the in-memory footprint of a parsed
// []*unstructured.Unstructured tree relative to the JSON text it was
// parsed from. A Go map[string]any / []any interface tree carries
// per-node header + boxing overhead well above the compact JSON byte
// length; 3x is a deliberately conservative floor so the LRU byte cap
// does not silently under-count the R3 pre-parsed Items (Ship 0.30.121).
const itemsTreeOverheadFactor = 3

// entryBytes is the LRU byte-accounting weight of an L1 entry — Ship
// 0.30.121 R3. It counts the pre-encoded RawJSON envelope AND, when the
// entry carries the R3 pre-parsed Items (an apistage LIST content
// entry), the estimated in-memory footprint of that parsed tree. Without
// the Items term the byte cap silently under-counts every content entry
// by roughly its own envelope size, letting curBytes drift far past
// maxBytes. Items is parsed from RawJSON, so its tree size is estimated
// as itemsTreeOverheadFactor * len(RawJSON) rather than re-serialising
// each item (which would re-introduce the very marshal R3 removes).
// A nil/empty Items contributes nothing — restactions/widgets entries
// and apistage GET entries are accounted exactly as pre-0.30.121.
func entryBytes(entry *ResolvedEntry) int64 {
	if entry == nil {
		return 0
	}
	if entry.listCell != nil {
		// #854 — the SAME number a full fill of the same state would be
		// accounted at: the exact envelope length (never built) plus the
		// decoded tree's overhead.
		b := int64(entry.RawLen())
		if entry.itemCount() > 0 {
			b += b * itemsTreeOverheadFactor
		}
		return b
	}
	b := int64(len(entry.RawJSON))
	if len(entry.Items) > 0 {
		b += int64(len(entry.RawJSON)) * itemsTreeOverheadFactor
	}
	return b
}

// reaccountEntry re-reads an incremental entry's size after a generation build
// (#854) and moves the store's byte accounting by the difference. A no-op when
// the key no longer holds that entry. No generation move, no Put identity, no
// recency: the entry did not change, its cell's body did.
func (c *ResolvedCacheStore) reaccountEntry(key string, e *ResolvedEntry) {
	if c == nil || e == nil {
		return
	}
	b := entryBytes(e)
	c.mu.Lock()
	defer c.unlockAndTell()
	el, ok := c.index[key]
	if !ok {
		return
	}
	item := el.Value.(*lruItem)
	if item.entry != e || item.bytes == b {
		return
	}
	if e.Pinned {
		c.curResidentBytes += b - item.bytes
	} else {
		c.curBytes += b - item.bytes
	}
	item.bytes = b
	c.evictUntilUnderCapsLocked(context.Background(), el, false)
}

// Len returns the number of entries currently held. Safe to call
// without external locking; takes the internal mutex.
func (c *ResolvedCacheStore) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.order.Len()
}

// Bytes returns the current byte usage. Safe under concurrent traffic.
func (c *ResolvedCacheStore) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.curBytes
}

// Stats returns a snapshot of the falsifier counters. Numbers are
// atomic and may drift between fields by a single call, which is fine
// for log aggregation.
type ResolvedCacheStats struct {
	Entries       int
	Bytes         int64
	MaxEntries    int
	MaxBytes      int64
	HitTotal      uint64
	MissTotal     uint64
	StoreTotal    uint64
	EvictLRUTotal uint64
	// #1887 — watched_cells.go; see the store fields.
	EvictSubscribedTotal uint64
	RoomRefusedTotal     uint64
	// The dependency records of the entries, and their part of MaxBytes (register_weight.go).
	RegisterRecords int64
	RegisterBytes   int64

	EvictTTLTotal    uint64
	EvictMaxAgeTotal uint64 // 1.12.6 C5: evicted past RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS (Get-lazy + #248 reaper)
	// #444: evicted by the refresher because no in-class representative was found.
	EvictNoRepresentativeTotal uint64
	// #1255: evicted because a later resolve proved the key can no longer be stored.
	EvictUnstorableTotal uint64
	// #1265: absence-ledger records forgotten for room.
	AbsenceLedgerOverwritesTotal uint64
	EvictDeleteTotal             uint64 // 0.30.8: DELETE-event-driven evictions

	// #248 — resident-suppressed gauge (see suppressedResidentGauge). Non-zero
	// DURING the UAF-decline-freeze; distinguishes decline-frozen from
	// never-yet-refreshed cells.
	SuppressedResident uint64

	// #315 C4 — resident WARM cells past maxEntryAge, un-re-minted (see
	// warmPastMaxAgeGauge). AT-RISK population the cold-evict deliberately keeps
	// (C3) and #316 keeps body-fresh; off-zero => warm cells outliving the cap
	// without a from-scratch re-mint (#378: the refresher terminal re-mints in
	// the lead window, so a warm cell reaches this gauge only if no refresh
	// landed in its window).
	WarmPastMaxAge uint64

	// #376 — resident WARM cells split by warmth SOURCE, recomputed on the same
	// reaper walk that evaluates `warm` per cell. WarmSeeded = SeededAtBoot;
	// WarmLastRead = warm via a read-within-TTL lastRead and NOT seeded. Together
	// they decompose the warm working set so #376's effect is observable: after
	// GetNoTouch stops internal reads faking warmth, WarmLastRead on an unbrowsed
	// cluster collapses toward ~0 (only genuine customer reads keep a cell in it)
	// while WarmSeeded holds at the boot-prewarm set. GAUGES, not totals.
	WarmSeeded   uint64
	WarmLastRead uint64

	// #378 — warm-cell cap detectors (see evictMaxAgeWarmCustomerTotal). The
	// customer maxAge one is the owner's P5 trigger.
	EvictMaxAgeWarmCustomerTotal uint64
	EvictMaxAgeWarmInternalTotal uint64
	EvictTTLWarmCustomerTotal    uint64
	// #378 — GAUGE: oldest BornAt age (s) over warm cells, last reaper walk.
	OldestWarmBornAgeSeconds uint64
	// #378 — refresher-terminal re-mints (BornAt resets) accepted.
	RemintTotal uint64
	// #496 — in-window refreshes the warmth gate refused (cold cell). Read as a
	// PAIR with RemintTotal: after #496 a zero RemintTotal is normal on a pod
	// with no customer-warm working set, so only both-zero on an exercised pod
	// means the window is never reached.
	RemintRefusedColdTotal uint64
	// #506/#538 — proactive enqueues produced ONLY by the deadline trigger
	// (not by the TTL one). See the field doc on
	// ResolvedCacheStore.remintDeadlineEnqueuedTotal for the truth table and
	// for the scope threshold below which a zero is not health.
	RemintDeadlineEnqueuedTotal uint64
	// #506/#538 — resident WARM cells inside the re-mint lead window (a GAUGE).
	// The denominator that makes a zero RemintDeadlineEnqueuedTotal readable; see
	// the field doc on ResolvedCacheStore.warmInLeadWindowGauge.
	WarmInLeadWindow uint64
	// #1724 — see the field docs on ResolvedCacheStore.trackedResidentGauge.
	DepEventsDegraded           uint64 // #1724: 1 while no cell can be tracked (dep-event worker down / nil syncCh)
	TrackedResident             uint64
	UntrackedIncompleteResident uint64
	UnneededListEdgeResident    uint64 // #1883 — see ResolvedCacheStore.unneededListEdgeGauge
	MissedMarkHealedTotal       uint64
	OrphanDropTotal             uint64
	RefreshUnreadSincePutTotal  uint64
	// #1724 P2 — the reconcile audit cursor: position and size of the snapshot
	// in this pass, and passes completed.
	ReconcileCursorPosition    uint64
	ReconcileCursorSize        uint64
	ReconcileCursorCyclesTotal uint64

	// #316 — proactive refreshes enqueued by the read-independent pass (see
	// proactiveRefreshTotal). Monotonic; non-zero DURING a missed-dirty-mark
	// defect the pass is catching, zero if the pass is dead.
	ProactiveRefreshTotal uint64

	// #578 — LAZY LIST-ITEM MATERIALISATION. The apistage LIST content entry's
	// pre-parsed items are now built on FIRST SERVE (ResolvedEntry.EnsureItems)
	// rather than at every refresher Put. These three are the falsifier that the
	// move actually removed work instead of relocating it.
	//
	// READ THEM AS A TRIO, NEVER INDIVIDUALLY:
	//   - Parsed is the real cost. It should track the number of cells READ per
	//     refresh generation, NOT the refresh rate. Parsed rising in lockstep
	//     with refresher completions means the lazy memo is buying nothing
	//     (cells are being rebuilt as fast as they are read).
	//   - Served is the memo hit — the steady state. Served/Parsed is the
	//     reads-per-generation ratio, and the whole point of #578 is that it
	//     exceeds 1.
	//   - Eager counts entries that still arrived with Put-time Items: the
	//     customer-facing miss path (which parses because that requester needs
	//     the gate) and, during a rollout, entries written by a pre-#578 binary.
	//     A pod whose Eager never falls to the miss rate after a full cache
	//     generation is still running the old Put path somewhere.
	//
	// All three at 0 means no apistage LIST content cell has been served yet —
	// ambiguous on its own, which is exactly why they publish together.
	LazyItemsParsedTotal uint64
	LazyItemsServedTotal uint64
	LazyItemsEagerTotal  uint64

	// #354 P3 — customer stale serves (C) and the B3 key-shape gauges (E).
	StaleServedTotal    uint64
	StaleServedAgeMSMax int64
	// #547 — customer hits that delivered a KNOWN-STALE body (per reason of the
	// closed set, KnownStaleReasons order), the cells currently known-stale, the
	// substrate reads that went through instead, and the demand revalidations by
	// outcome (known_stale.go).
	KnownStaleServed             [knownStaleReasons - 1]uint64
	KnownStaleResident           uint64
	KnownStaleReadThroughTotal   uint64
	KnownStaleRevalidationFresh  uint64
	KnownStaleRevalidationFailed uint64
	KnownStaleRevalidationSkip   uint64
	// #740 — reruns an absorbed read earned, per slot (KnownStaleRevalidationSlots order).
	KnownStaleRevalidationRerun [revalSlotKinds]uint64
	WarmKeyedPage               [b3Classes]uint64
	WarmKeyedExtras             [b3Classes]uint64

	// Ship E (0.30.116) api-stage counters.
	ApistageStoreTotal uint64
	ApistageEvictTotal uint64

	// Ship G (0.30.16x) widget-content counters.
	WidgetContentStoreTotal uint64
	WidgetContentEvictTotal uint64

	// Ship 4a (0.30.198) raFullList + resident-region counters.
	RAFullListStoreTotal uint64
	RAFullListEvictTotal uint64
	ResidentEntries      int
	ResidentBytes        int64
	MaxResidentBytes     int64
	ResidentPinTotal     uint64
	ResidentDemoteTotal  uint64

	// #189 — PutIfGen refusals (the key's generation moved between capture and
	// write, so a DELETE-evicted body was NOT resurrected). Reads non-zero
	// exactly when the write-side resurrection race is being closed.
	PutRefusedGenerationMovedTotal uint64

	// #261 case-2 — serve-time L1 HITs of a cell whose first-permitting
	// binding's winning subject matched only through an IMPLICIT group
	// (system:authenticated / synthetic system:serviceaccounts[:ns]). Not a
	// leak count, and since #1443 not a rotation-gap signal (see the store
	// field's note).
	ServeMissedRotationAtriskImplicitGroup uint64
}

func (c *ResolvedCacheStore) Stats() ResolvedCacheStats {
	if c == nil {
		return ResolvedCacheStats{}
	}
	c.mu.Lock()
	entries := c.order.Len()
	bytes := c.curBytes
	residentEntries := c.residentEntries
	residentBytes := c.curResidentBytes
	maxResidentBytes := c.maxResidentBytes
	load := c.loadLocked()
	c.mu.Unlock()
	return ResolvedCacheStats{
		Entries:                      entries,
		Bytes:                        bytes,
		MaxEntries:                   c.maxEntries,
		MaxBytes:                     c.maxBytes,
		HitTotal:                     c.hitTotal.Load(),
		MissTotal:                    c.missTotal.Load(),
		StoreTotal:                   c.storeTotal.Load(),
		EvictLRUTotal:                c.evictLRUTotal.Load(),
		EvictSubscribedTotal:         c.evictSubscribedTotal.Load(),
		RoomRefusedTotal:             c.roomRefusedTotal.Load(),
		RegisterRecords:              load.Records,
		RegisterBytes:                load.RegisterBytes,
		EvictTTLTotal:                c.evictTTLTotal.Load(),
		EvictMaxAgeTotal:             c.evictMaxAgeTotal.Load(),
		EvictNoRepresentativeTotal:   c.evictNoRepresentativeTotal.Load(),
		EvictUnstorableTotal:         c.evictUnstorableTotal.Load(),
		AbsenceLedgerOverwritesTotal: c.absenceOverwrites.Load(),
		EvictDeleteTotal:             c.evictDeleteTotal.Load(),
		SuppressedResident:           c.suppressedResidentGauge.Load(),
		WarmPastMaxAge:               c.warmPastMaxAgeGauge.Load(),
		WarmSeeded:                   c.warmSeededGauge.Load(),
		WarmLastRead:                 c.warmLastReadGauge.Load(),
		EvictMaxAgeWarmCustomerTotal: c.evictMaxAgeWarmCustomerTotal.Load(),
		EvictMaxAgeWarmInternalTotal: c.evictMaxAgeWarmInternalTotal.Load(),
		EvictTTLWarmCustomerTotal:    c.evictTTLWarmCustomerTotal.Load(),
		OldestWarmBornAgeSeconds:     c.oldestWarmBornAgeGauge.Load(),
		RemintTotal:                  c.remintTotal.Load(),
		RemintRefusedColdTotal:       c.remintRefusedColdTotal.Load(),
		RemintDeadlineEnqueuedTotal:  c.remintDeadlineEnqueuedTotal.Load(),
		WarmInLeadWindow:             c.warmInLeadWindowGauge.Load(),
		DepEventsDegraded:            boolToU64(depEventsDegraded.Load()),
		TrackedResident:              c.trackedResidentGauge.Load(),
		UntrackedIncompleteResident:  c.untrackedIncompleteGauge.Load(),
		UnneededListEdgeResident:     c.unneededListEdgeGauge.Load(),
		MissedMarkHealedTotal:        c.missedMarkHealedTotal.Load(),
		OrphanDropTotal:              c.orphanDropTotal.Load(),
		RefreshUnreadSincePutTotal:   c.refreshUnreadSincePutTotal.Load(),
		ReconcileCursorPosition:      c.cursorPosGauge.Load(),
		ReconcileCursorSize:          c.cursorSizeGauge.Load(),
		ReconcileCursorCyclesTotal:   c.cursorCyclesTotal.Load(),
		ProactiveRefreshTotal:        c.proactiveRefreshTotal.Load(),
		LazyItemsParsedTotal:         lazyItemsParsedTotal.Load(),
		LazyItemsServedTotal:         lazyItemsServedTotal.Load(),
		LazyItemsEagerTotal:          lazyItemsEagerTotal.Load(),
		ApistageStoreTotal:           c.apistageStoreTotal.Load(),
		ApistageEvictTotal:           c.apistageEvictTotal.Load(),
		WidgetContentStoreTotal:      c.widgetContentStoreTotal.Load(),
		WidgetContentEvictTotal:      c.widgetContentEvictTotal.Load(),
		RAFullListStoreTotal:         c.raFullListStoreTotal.Load(),
		RAFullListEvictTotal:         c.raFullListEvictTotal.Load(),
		ResidentEntries:              residentEntries,
		ResidentBytes:                residentBytes,
		MaxResidentBytes:             maxResidentBytes,
		ResidentPinTotal:             c.residentPinTotal.Load(),
		ResidentDemoteTotal:          c.residentDemoteTotal.Load(),
		StaleServedTotal:             c.staleServedTotal.Load(),
		StaleServedAgeMSMax:          c.staleServedAgeMSMax(),
		KnownStaleServed:             loadKnownStaleServed(),
		KnownStaleResident:           knownStaleResident(),
		KnownStaleReadThroughTotal:   knownStaleReadThroughTotal.Load(),
		KnownStaleRevalidationFresh:  knownStaleRevalidationFresh.Load(),
		KnownStaleRevalidationFailed: knownStaleRevalidationFail.Load(),
		KnownStaleRevalidationSkip:   knownStaleRevalidationSkip.Load(),
		KnownStaleRevalidationRerun:  loadKnownStaleRevalidationRerun(),
		WarmKeyedPage:                loadB3(&c.warmKeyedPageGauge),
		WarmKeyedExtras:              loadB3(&c.warmKeyedExtrasGauge),

		PutRefusedGenerationMovedTotal: c.putRefusedGenerationMovedTotal.Load(),

		ServeMissedRotationAtriskImplicitGroup: c.serveMissedRotationAtriskImplicitGroup.Load(),
	}
}

// BumpServeMissedRotationAtriskImplicitGroup increments the #261 case-2
// at-risk-serve counter. Called HIT-GATED ONLY from the restactions serve
// hit-site (dispatchers) when the served cell's mint-carried at-risk class is
// implicit_group (the first-permitting binding's winning subject matched via an
// implicit group). Nil-safe. Atomic, off-mu. The value it feeds is a STRUCTURAL PROXY for the AT-RISK
// SERVE POPULATION, not a confirmed-leak count (see the store field's T1/T3
// note).
func (c *ResolvedCacheStore) BumpServeMissedRotationAtriskImplicitGroup() {
	if c == nil {
		return
	}
	c.serveMissedRotationAtriskImplicitGroup.Add(1)
}

// ResolvedEntryMeta is the METADATA-ONLY projection of one cached
// resolved-output entry, returned by RangeMetadata for the /debug/apistage
// diagnostic (R1 design §6 Mode 1).
//
// STRUCTURAL LEAK GUARD (PM F-2): this struct contains ONLY scalar metadata
// — class, key hash, GVR coordinates, age/TTL, and the LENGTH of the body.
// It deliberately has NO []byte, NO []*unstructured.Unstructured, and NO
// map field, so it is STRUCTURALLY INCAPABLE of carrying RawJSON, the parsed
// Items, or the Extras key-inputs. Resolved output is per-identity
// RBAC-sensitive; a content dump would be a cross-user leak. The leak guard
// is the type itself (and RangeMetadata's field-by-field copy), not a
// comment — see TestRangeMetadata_StructurallyCannotLeakContent.
type ResolvedEntryMeta struct {
	CacheEntryClass string `json:"cacheEntryClass"`
	// KeyHash is the opaque ComputeKey string (a hash) — not reversible to
	// inputs, safe to expose.
	KeyHash string `json:"keyHash"`
	// Path is a derived apiserver-style path from the GVR coordinates
	// (group/version/resource[/namespaces/ns][/name]) — built from the key
	// inputs, NOT from any resolved body.
	Path      string `json:"path"`
	Group     string `json:"group"`
	Version   string `json:"version"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	// Stage is the apistage per-stage discriminator (itself a hash of the
	// stage id + filter + dependsOn-output) — opaque, not content.
	Stage string `json:"stage,omitempty"`
	// QueryHash (#618) is the hex SHA-256 prefix of the canonical query a
	// selector content cell is keyed by — present so two cells on the same
	// coordinates are told apart. The query itself is NOT emitted: a selector
	// value is template-authored and may embed a subject name.
	QueryHash           string `json:"queryHash,omitempty"`
	AgeSeconds          int64  `json:"ageSeconds"`
	TTLRemainingSeconds int64  `json:"ttlRemainingSeconds"`
	// LifetimeSeconds is now − BornAt: the age of the KEY, measured from the
	// first Put under it, which a refresh re-Put does not reset. AgeSeconds
	// above measures the current BODY (from CreatedAt) and is reset by every
	// refresh, so a cell the refresher keeps re-Putting reports a small
	// ageSeconds forever however long it has actually been resident.
	//
	// WHY IT IS WORTH A FIELD. maxEntryAge (RESOLVED_CACHE_MAX_ENTRY_AGE) is
	// the bound on this value, and it is enforced ON READ — the check lives in
	// Get, so the entry is evicted by the request that hits it. An entry that
	// is never read therefore sits past the bound indefinitely without
	// breaching anything, and until now an operator could see that an entry
	// was past its TTL but had no way to see whether it was past the age the
	// bound would enforce on its next read. That is exactly the question
	// "is this cell about to go cold under a customer?" — and it was
	// unanswerable from this surface.
	//
	// 0 when BornAt is unset (an entry Put before the field existed).
	LifetimeSeconds int64 `json:"lifetimeSeconds"`
	Pinned          bool  `json:"pinned"`
	// LastReadSeconds is now − the last Get-HIT on this cell (#315/#316), in
	// seconds. -1 means NEVER read since it was Put (a boot-seed or a
	// cold-filled cell no request has hit yet). It is the read-recency signal
	// the two read-independent passes use to tell a WARM (served) cell from a
	// COLD (resident-but-unserved) one — a distinction neither AgeSeconds
	// (body) nor LifetimeSeconds (key) can make. WARM = (LastReadSeconds in
	// [0, TTL)) OR SeededAtBoot.
	LastReadSeconds int64 `json:"lastReadSeconds"`
	// SeededAtBoot mirrors entry.SeededAtBoot: a cell the Phase-1 boot seed /
	// keep-warm sweep put into the working set. Such a cell is WARM even before
	// any real traffic reads it (LastReadSeconds == -1) — the prewarm-follows-
	// frontend contract — so the passes must not treat a never-read seed as cold.
	SeededAtBoot bool `json:"seededAtBoot"`
	// UnneededListEdges (#1883) is how many dependency edges the cell holds to
	// lists its body does not depend on (unread_lists.go). A count only.
	UnneededListEdges int `json:"unneededListEdges,omitempty"`
	// EdgesDropped: the cell read a version nobody watches (ResolvedEntry.edgesDropped).
	EdgesDropped bool `json:"-"`
	// ItemsCount is the LENGTH of the pre-parsed LIST envelope (0 when not a
	// parsed-list apistage entry). A count only — never the items themselves.
	ItemsCount int `json:"itemsCount"`
	// RawJSONBytes is the LENGTH of the encoded body (for size diagnostics) —
	// never the body.
	RawJSONBytes int `json:"rawJSONBytes"`

	// 1.12.5 / #187. BindingUID is the opaque cohort discriminator already
	// folded into the key — a UID string, not a name, not a body. It answers
	// "how many identity-scoped copies of this widget are resident", which
	// #187 needed (the same widget was held under admin,
	// system:gke-common-webhooks and system:kubestore-collector).
	BindingUID string `json:"bindingUID,omitempty"`
	// SubjectBindingSet is the #423 binding-set digest folded into the key — a
	// SHA-256 over sorted binding ids, never a name or a body. Two rows with the
	// same coordinates and different digests are two RBAC-distinct identity
	// classes, which is exactly the separation #423 adds.
	SubjectBindingSet string `json:"subjectBindingSet,omitempty"`
	// TTLOverrideSeconds is the per-entry override when one is stamped (a
	// catalog-unservable or external-TTL cell), 0 otherwise. It can only ever SHORTEN the effective TTL.
	TTLOverrideSeconds int64 `json:"ttlOverrideSeconds,omitempty"`
	// Incremental (#882 F1) — an anchored incremental LIST content cell
	// (list_cell.go). No TTL or max entry age applies to it: it leaves through
	// its own unanchor signals or byte / entry-count pressure (LRU), and its from-scratch check is
	// the comparator pass, not the #378 rebuild. AgeSeconds, LifetimeSeconds and
	// TTLRemainingSeconds still report the clocks; nothing acts on them.
	Incremental bool `json:"incremental,omitempty"`
	// Tracked (#1724) — the entry is TRACKED (tracked.go): its freshness is
	// change-driven, so no TTL or max entry age applies to it. Read by the reaper
	// walk, which then takes the missed-mark check in their place.
	Tracked bool `json:"tracked,omitempty"`
	// ResolveStartSeq / HasResolveStart (#1724 P3) — where the resolve that made
	// this body began on the dep-event sequence (ResolvedEntry.resolveStart).
	// Internal to the reaper's missed-mark check; never exported.
	ResolveStartSeq uint64 `json:"-"`
	HasResolveStart bool   `json:"-"`
	// RBACSubGen is the per-subject RBAC sub-generation folded into this
	// cell's key (#247 instrument). Together with PerPage/Page/ExtrasHash
	// below, ResolvedEntryMeta now carries EVERY ComputeKey input except the
	// class-constant resolvedKeyVersion — so two resident keys for one
	// (object, identity) diff to a NAMED component rather than to "something
	// else". That is the whole point: #247 attributes 40.7% of L1 to this one
	// field, and the surface the 40.7% was measured on could not show it.
	//
	// READ IT WITH CacheEntryClass, NEVER ALONE. RBACSubGen is written at
	// exactly TWO construction sites — dispatchers/helpers.go dispatchCacheLookupKey
	// (the `widgets`/`restactions` path) and, since #435, apiref.seedFullListRAKey
	// (the `raFullList` path). Every other site leaves it zero:
	// dispatchWidgetContentKey (dispatchers/helpers.go:193),
	// widgetContentL1Key (dispatchers/widget_content.go:87), contentKeyInputs
	// (restactions/api/apistage.go:66). So a 0 means EITHER "this subject's RBAC has
	// never moved" OR "this cell's class never stamps" — two regimes, one
	// number. CacheEntryClass is what separates them, it is on the same row,
	// and a reader that drops it turns this field into the seventh
	// two-regimes-one-number of the #237/#247 investigation.
	//
	// NOT omitempty, for that same reason. A zero sub-gen is one of the two
	// READINGS above, not the absence of one — omitting it would make the
	// reader recover a measured value from a missing key, which is the error
	// the ExtrasHash ""/"e0" split below also exists to avoid. Under the
	// hypothesis this instrument tests, the BASELINE cell carries 0 and its
	// duplicates carry >0, so the zero rows are half of every comparison.
	// Omitting them would also defeat field-coverage counting — the §2.1
	// method that excluded Stage — because an omitted zero cannot be told
	// apart from a build that lacks the field at all.
	//
	// THE ASYMMETRY WITH ExtrasHash IS DELIBERATE, NOT AN OVERSIGHT.
	// ExtrasHash IS omitempty because its "" genuinely means "no key-inputs
	// record on this cell" — the same condition that blanks BindingUID,
	// CacheEntryClass and Path — so there omission is the honest encoding of
	// an absence. Here there is no absent value to encode: every resident
	// cell folded SOME sub-gen, and 0 is a real one.
	RBACSubGen uint64 `json:"rbacSubGen"`
	// PerPage and Page are the pagination components of the key. They are
	// here so "these two keys differ by pagination" is directly READABLE
	// rather than reachable only by elimination — pagination (portal#235 /
	// frontend#309) is the hypothesis #247 §2.3 excluded, and an excluded
	// hypothesis should be re-checkable from the capture that excluded it.
	//
	// -1/-1 is the "unpaginated" tuple the seed path passes; 0/0 is the
	// page-independent raFullList fold. Neither is a missing value, so
	// these are NOT omitempty — a zero here is data.
	//
	// AND THEREFORE THEY CARRY THEIR OWN TWO-REGIME ZERO. Because they are
	// not omitempty, an entry with NO Inputs record also serialises
	// perPage:0, page:0 — indistinguishable, on the number alone, from the
	// genuine page-independent raFullList fold just described. Same
	// discriminator as for RBACSubGen and ExtrasHash, and it is on the same
	// row: CacheEntryClass == "" means there was no Inputs record to read, so
	// the zero was never measured. A reader that takes 0/0 at face value
	// without checking the class is counting absences as raFullList cells.
	PerPage int `json:"perPage"`
	Page    int `json:"page"`
	// ExtrasHash is the hex SHA-256 of the SAME canonicaliseExtras bytes
	// ComputeKey folds (HashExtras and ComputeKey share that function, so
	// extras-equal ⟺ hash-equal and there is no second derivation to drift).
	// "e0" is the fixed empty-extras sentinel.
	//
	// A HASH, NOT THE EXTRAS — same argument BodySHA256 already carries.
	// Extras can hold per-identity values; the hash answers "did the extras
	// fold differ between these two keys" without exposing what differed.
	// This is strictly sharper than the extras_len the dispatch diag log
	// carries, which is blind to a same-cardinality VALUE change — precisely
	// the case #247's Extras exclusion turns on.
	//
	// Computed ONCE per Put and carried on the store-internal lruItem, NOT
	// recomputed per walk. Hashing every entry's extras under c.mu would
	// repeat the mistake BodySHA256 exists to avoid (see below): at
	// max_entries the walk would stall every /call for the hold. The Put-side
	// cost is one hash at the observed 50 Puts/s, taken OFF the lock.
	ExtrasHash string `json:"extrasHash,omitempty"`
	// KeyedPage / KeyedExtras (#354 P3 B3) — whether the key folds a page
	// (Page>0 || PerPage>0) or request extras. Bools only, never the values.
	KeyedPage   bool `json:"keyedPage,omitempty"`
	KeyedExtras bool `json:"keyedExtras,omitempty"`
	// BodySHA256 is the hex SHA-256 of the encoded body. Populated ONLY for a
	// single-key lookup (/debug/apistage?key_hash=...), never for the full
	// walk — hashing every body under the store mutex would stall serving at
	// 100K entries.
	//
	// A HASH, DELIBERATELY, NOT THE BODY. L1 cells are per-identity: the key
	// folds BindingUID, so one widget is held once per cohort. Dumping a body
	// to whoever holds the debug JWT would be a cross-identity read of rows
	// that requester's own RBAC would have filtered — the /call path enforces
	// that boundary and the debug path must not bypass it. The hash still
	// answers the question that matters after an invalidation bug: "is this
	// the SAME body as before, or was it re-resolved?"
	BodySHA256 string `json:"bodySha256,omitempty"`
}

// RangeMetadata walks every live cached entry under c.mu (read-consistent
// snapshot semantics: the lock is held for the whole walk) and invokes fn
// with the METADATA-ONLY projection of each. Iteration stops early if fn
// returns false. Returns immediately on a nil receiver.
//
// STRUCTURAL LEAK GUARD (PM F-2): fn receives a ResolvedEntryMeta, which by
// construction cannot carry RawJSON / Items / Extras (see the type doc). This
// method reads those fields ONLY to compute scalar projections (len(), an age
// duration, a path string from the GVR) — it never copies a body, a parsed
// item, or the extras map into the emitted value. A future field added to
// ResolvedEntryMeta that could carry content would break
// TestRangeMetadata_StructurallyCannotLeakContent.
func (c *ResolvedCacheStore) RangeMetadata(fn func(ResolvedEntryMeta) bool) {
	if c == nil {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for el := c.order.Front(); el != nil; el = el.Next() {
		if !fn(c.metaForItemLocked(el.Value.(*lruItem), now)) {
			return
		}
	}
}

// RangeMetadataBatched walks EVERY live entry in batches, holding c.mu only
// per batch (1.12.6 C3 follow-up, PM condition 3 — the /debug/reconcile
// full walk). Same structural leak guard as RangeMetadata: fn receives
// ResolvedEntryMeta only.
//
// Two lock scopes, both bounded: one O(N) key snapshot of c.index (string
// headers only — reported as snapshotHeld), then per batch an O(batch)
// projection of the keys still resident. fn runs OUTSIDE the lock with the
// batch and the time c.mu was held for it, and returns false to stop.
// Between batches customer Gets proceed; an entry evicted after the
// snapshot is skipped, one Put after it is not visited — both fine for an
// audit. A single exclusive hold across the whole residency (RangeMetadata)
// stalls every /call for the walk's duration; this bounds the stall to one
// batch (numbers: TestIssue1126_C3_FU4 and the developer report).
func (c *ResolvedCacheStore) RangeMetadataBatched(batch int, fn func(metas []ResolvedEntryMeta, held time.Duration) bool) (snapshotHeld time.Duration) {
	return c.rangeMetadataBatched(batch, func(metas []ResolvedEntryMeta, _ []bool, held time.Duration) bool {
		return fn(metas, held)
	})
}

// rangeMetadataBatched is RangeMetadataBatched plus, per meta, the warmLocked
// verdict taken under the same batch hold (#378: one warm predicate for the
// reaper walk, getCore and the cold-reap re-validation). warms[i] is metas[i]'s.
func (c *ResolvedCacheStore) rangeMetadataBatched(batch int, fn func(metas []ResolvedEntryMeta, warms []bool, held time.Duration) bool) (snapshotHeld time.Duration) {
	if c == nil || batch <= 0 {
		return 0
	}
	t0 := time.Now()
	c.mu.Lock()
	keys := make([]string, 0, len(c.index))
	for k := range c.index {
		keys = append(keys, k)
	}
	c.mu.Unlock()
	snapshotHeld = time.Since(t0)
	for len(keys) > 0 {
		n := batch
		if n > len(keys) {
			n = len(keys)
		}
		chunk := keys[:n]
		keys = keys[n:]
		metas := make([]ResolvedEntryMeta, 0, n)
		warms := make([]bool, 0, n)
		now := c.now()
		t1 := time.Now()
		c.mu.Lock()
		for _, k := range chunk {
			el, ok := c.index[k]
			if !ok {
				continue // evicted since the snapshot
			}
			item := el.Value.(*lruItem)
			metas = append(metas, c.metaForItemLocked(item, now))
			warms = append(warms, c.warmLocked(item, now))
		}
		c.mu.Unlock()
		if !fn(metas, warms, time.Since(t1)) {
			return snapshotHeld
		}
	}
	return snapshotHeld
}

// RangeMetadataSample invokes fn with the metadata projection of UP TO n
// live entries (1.12.6 C3, design §5 — the sampled reconcile audit). Same
// structural leak guard as RangeMetadata: fn receives ResolvedEntryMeta only.
//
// Cost is O(n) under c.mu regardless of the store size — that is the point:
// the periodic reconcile tick must never hold the store mutex for a walk
// proportional to residency (100K entries in production). RangeMetadata's
// full walk stays for the operator-triggered /debug surfaces.
//
// Sampling rides Go's map iteration, which starts at a random bucket and
// offset on every range statement: successive calls see different windows
// of c.index, so over many ticks the whole residency is covered
// probabilistically rather than in LRU order (which would re-sample the same
// hot head every tick). n <= 0 invokes fn for nothing.
func (c *ResolvedCacheStore) RangeMetadataSample(n int, fn func(ResolvedEntryMeta) bool) {
	if c == nil || n <= 0 {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := 0
	for _, el := range c.index {
		if seen >= n {
			return
		}
		seen++
		if !fn(c.metaForItemLocked(el.Value.(*lruItem), now)) {
			return
		}
	}
}

// RangeMetadataCursor invokes fn with the metadata projection of the next UP TO
// n live entries of a deterministic pass over residency (#1724 P2). The pass
// snapshots the resident keys when the previous one is exhausted and walks that
// snapshot n at a time, so every cell resident when a pass starts is visited
// within ceil(N/n) calls: a BOUND, where RangeMetadataSample's random start gave
// only a probability. That bound is what lets the reconcile audit stand in for
// the TTL as the heal for a lost DELETE. A key evicted since the snapshot is
// skipped; a cell inserted since is visited by the next pass. Cost per call is
// O(n) under c.mu, plus one O(N) key snapshot per pass (what the reaper walk
// already pays). The cursor's position, size and completed passes are published
// on the stats.
func (c *ResolvedCacheStore) RangeMetadataCursor(n int, fn func(ResolvedEntryMeta) bool) {
	if c == nil || n <= 0 {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cursorPos >= len(c.cursorKeys) {
		if len(c.cursorKeys) > 0 {
			c.cursorCyclesTotal.Add(1)
		}
		c.cursorKeys = c.cursorKeys[:0]
		for k := range c.index {
			c.cursorKeys = append(c.cursorKeys, k)
		}
		c.cursorPos = 0
		c.cursorSizeGauge.Store(uint64(len(c.cursorKeys)))
	}
	visited := 0
	for c.cursorPos < len(c.cursorKeys) && visited < n {
		k := c.cursorKeys[c.cursorPos]
		c.cursorPos++
		el, ok := c.index[k]
		if !ok {
			continue // evicted since the snapshot
		}
		visited++
		if !fn(c.metaForItemLocked(el.Value.(*lruItem), now)) {
			break
		}
	}
	c.cursorPosGauge.Store(uint64(c.cursorPos))
}

// lifetimeSecondsOf is now − BornAt in whole seconds, 0 when BornAt is unset.
// Split out so the walk and the single-key lookup cannot compute it
// differently, and guarded the same way Get's max-age check is
// (!BornAt.IsZero()).
func lifetimeSecondsOf(entry *ResolvedEntry, now time.Time) int64 {
	if entry == nil || entry.BornAt.IsZero() {
		return 0
	}
	return int64(now.Sub(entry.BornAt).Seconds())
}

// lastReadSecondsOf is now − the item's last Get-HIT in whole seconds, or -1
// when the cell has NEVER been read (a zero lastRead: a boot-seed or a
// cold-filled cell no request has hit yet). -1, not 0, so "read this instant"
// (0s) and "never read" are distinct — the WARM/COLD passes treat never-read as
// not-lastRead-warm (warmth then rests on SeededAtBoot alone). Reads item under
// the caller's c.mu, the same discipline as lastRead's write in Get.
func lastReadSecondsOf(item *lruItem, now time.Time) int64 {
	if item == nil || item.lastRead.IsZero() {
		return -1
	}
	return int64(now.Sub(item.lastRead).Seconds())
}

// metaForItemLocked builds the metadata projection of one LRU item. Caller
// holds c.mu. Reads RawJSON / Items / Inputs ONLY for scalar projections —
// never copies a body, an item, or the extras map into the value.
func (c *ResolvedCacheStore) metaForItemLocked(item *lruItem, now time.Time) ResolvedEntryMeta {
	entry := item.entry
	meta := ResolvedEntryMeta{
		KeyHash:    item.key,
		AgeSeconds: int64(now.Sub(entry.CreatedAt).Seconds()),
		// 1.12.7 — the KEY's age (BornAt), distinct from the body's age above.
		// Guarded like Get's max-age check: a zero BornAt reports 0 rather
		// than the epoch.
		LifetimeSeconds: lifetimeSecondsOf(entry, now),
		Pinned:          entry.Pinned,
		LastReadSeconds: lastReadSecondsOf(item, now),
		SeededAtBoot:    entry.SeededAtBoot,
		// #1883 — sync.Map loads only, as EntryTracked below.
		UnneededListEdges: unneededListEdges(item.key, entry),
		EdgesDropped:      entry.edgesDropped,
		ItemsCount:        entry.itemCount(),
		RawJSONBytes:      entry.RawLen(),
	}
	if eff := c.effectiveTTLLocked(entry); eff > 0 {
		rem := eff - now.Sub(entry.CreatedAt)
		if rem < 0 {
			rem = 0
		}
		meta.TTLRemainingSeconds = int64(rem.Seconds())
	}
	meta.TTLOverrideSeconds = int64(entry.TTLOverride.Seconds())
	meta.Incremental = entry.incremental() // #882 F1
	meta.Tracked = !meta.Incremental && EntryTracked(item.key, entry)
	meta.ResolveStartSeq, meta.HasResolveStart = entry.resolveStart, entry.hasResolveStart
	// #247 instrument — the extras identity is NOT derived here. It was
	// computed once at Put and carried on the item, so this stays O(1) and
	// the full walk never hashes under c.mu (see lruItem.extrasHash).
	meta.ExtrasHash = item.extrasHash
	if in := entry.Inputs; in != nil {
		meta.BindingUID = in.BindingUID
		meta.SubjectBindingSet = in.SubjectBindingSet
		meta.CacheEntryClass = in.CacheEntryClass
		meta.Group = in.Group
		meta.Version = in.Version
		meta.Resource = in.Resource
		meta.Namespace = in.Namespace
		meta.Name = in.Name
		meta.Stage = in.Stage
		if in.Query != "" {
			sum := sha256.Sum256([]byte(in.Query))
			meta.QueryHash = hex.EncodeToString(sum[:8])
		}
		// #247 — the remaining ComputeKey inputs, all O(1) reads off the
		// Inputs record already dereferenced here. With these the row carries
		// every ComputeKey component except the class-constant
		// resolvedKeyVersion. RBACSubGen is only meaningful alongside
		// CacheEntryClass, set just above and on every row (see the field doc).
		meta.RBACSubGen = in.RBACSubGen
		meta.PerPage = in.PerPage
		meta.Page = in.Page
		meta.KeyedPage = in.Page > 0 || in.PerPage > 0 // #354 P3 B3
		meta.KeyedExtras = len(in.Extras) > 0
		meta.Path = metaPathFromCoords(in.Group, in.Version, in.Resource, in.Namespace, in.Name)
	}
	return meta
}

// MetadataForKey returns the metadata projection for ONE entry, plus the
// hex SHA-256 of its body (1.12.5 / #187).
//
// Separate from RangeMetadata because of the hash: SHA-256 over every resident
// body while holding the store mutex would stall serving at production entry
// counts. Here the lock covers one entry.
//
// READ-ONLY, and deliberately NOT via Get: Get enforces TTL, bumps hit/miss
// counters and moves the entry to the LRU front. A diagnostic must not make
// the thing it measures look hotter than it is, nor evict it as a side effect
// of being inspected. This walks the LRU list without touching order or
// counters, exactly as RangeMetadata does.
//
// Returns ok=false when the key is not resident.
func (c *ResolvedCacheStore) MetadataForKey(key string) (ResolvedEntryMeta, bool) {
	var out ResolvedEntryMeta
	if c == nil || key == "" {
		return out, false
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for el := c.order.Front(); el != nil; el = el.Next() {
		item := el.Value.(*lruItem)
		if item.key != key {
			continue
		}
		out = c.metaForItemLocked(item, now)
		out.BodySHA256 = fmt.Sprintf("%x", sha256.Sum256(item.entry.Raw()))
		return out, true
	}
	return out, false
}

// metaPathFromCoords builds an apiserver-style path string from GVR
// coordinates for the /debug metadata projection. Pure string composition
// from the key inputs — touches no resolved body.
func metaPathFromCoords(group, version, resource, namespace, name string) string {
	var b strings.Builder
	if group == "" {
		b.WriteString("/api/")
		b.WriteString(version)
	} else {
		b.WriteString("/apis/")
		b.WriteString(group)
		b.WriteString("/")
		b.WriteString(version)
	}
	if namespace != "" {
		b.WriteString("/namespaces/")
		b.WriteString(namespace)
	}
	b.WriteString("/")
	b.WriteString(resource)
	if name != "" {
		b.WriteString("/")
		b.WriteString(name)
	}
	return b.String()
}

// ApistageEvictPressure is the Ship E (0.30.116) O6 budget signal: the
// ratio of api-stage entry evictions to api-stage entry stores. 0 means
// no api-stage churn (every stored stage entry is still resident or was
// never stored). A ratio approaching 1 means the maxEntries/maxBytes
// budget is too small for the N-identities × M-stages cardinality — the
// api-stage entries are being evicted as fast as they are written, so
// the key-swap buys nothing. The tester's 50K bench reads this to set
// the budget; the feature ships default-off until it is green.
func (s ResolvedCacheStats) ApistageEvictPressure() float64 {
	if s.ApistageStoreTotal == 0 {
		return 0
	}
	return float64(s.ApistageEvictTotal) / float64(s.ApistageStoreTotal)
}

// WidgetContentEvictPressure is the Ship G (0.30.16x) per-class budget
// signal — same shape as ApistageEvictPressure but for the widget
// content layer. A ratio approaching 1 means the LRU budget is too
// small for the navigation-tree-width entries the F2 walker populates.
func (s ResolvedCacheStats) WidgetContentEvictPressure() float64 {
	if s.WidgetContentStoreTotal == 0 {
		return 0
	}
	return float64(s.WidgetContentEvictTotal) / float64(s.WidgetContentStoreTotal)
}

// RAFullListEvictPressure is the Ship 4a (0.30.198) per-class budget signal —
// same shape as ApistageEvictPressure/WidgetContentEvictPressure but for the
// raFullList (RA full-list slice) layer: the ratio of raFullList entry
// evictions to raFullList entry stores. 0 means no raFullList churn (nothing
// stored yet, or every stored slice is still resident). A ratio approaching 1
// means the LRU/resident budget is too small for the full-list cardinality —
// the pinned-slice contract is being pushed out as fast as it is written.
func (s ResolvedCacheStats) RAFullListEvictPressure() float64 {
	if s.RAFullListStoreTotal == 0 {
		return 0
	}
	return float64(s.RAFullListEvictTotal) / float64(s.RAFullListStoreTotal)
}

// HitRate computes a simple cumulative hit rate. Returns 0 when there
// has been no traffic. Useful for the 5-min summary line and for the
// post-deploy falsifier (<50% hit rate = STOP per plan).
func (s ResolvedCacheStats) HitRate() float64 {
	total := s.HitTotal + s.MissTotal
	if total == 0 {
		return 0
	}
	return float64(s.HitTotal) / float64(total)
}

// evictUntilUnderCapsLocked drops tail entries (least recently used)
// until the caps are satisfied: entries, bytes (bodies and dependency records
// together) and, if set, records (register_weight.go). Must be called with mu held.
//
// Ship 4a (0.30.198) — PINNED (resident) entries are SKIPPED: the
// transient entry-count cap (maxEntries) and the transient byte cap
// (maxBytes) apply to TRANSIENT entries only. Resident bytes/count have their OWN
// budget (maxResidentBytes), enforced at Put time by demote-to-transient —
// the sweep never evicts a pinned cell (the prewarm-coverage contract,
// feedback_zero_cold_navigations_hard_requirement). If EVERY remaining
// entry is pinned the sweep terminates (no transient victim) — bounded, no
// spin.
//
// #1887 — a cell an open page watches is spared while there is another one, and its
// pages are told when it does go (memoryVictimLocked, watched_cells.go). written is
// the cell the caller wrote, and it can be the one that goes; inserted says that it
// was not there before, so its own request learns that nothing was stored and its
// page needs no telling. #1884 — a written cell that is too heavy on its own goes first,
// not last. Callers release the lock with unlockAndTell.
func (c *ResolvedCacheStore) evictUntilUnderCapsLocked(ctx context.Context, written *list.Element, inserted bool) {
	for {
		limit, over := c.loadLocked().over()
		if !over {
			return
		}
		victim, watched := c.tooLargeLocked(written)
		if victim == nil {
			victim, watched = c.memoryVictimLocked(ctx, written)
		}
		if victim == nil {
			// No transient victim left — every entry is pinned. Stop; the
			// transient caps cannot be satisfied further without touching
			// resident cells, which is forbidden.
			return
		}
		if watched && !(inserted && victim == written) {
			c.evictSubscribedTotal.Add(1)
			c.tell = append(c.tell, victim.Value.(*lruItem).key)
		}
		c.removeElementLocked(victim, absenceEvictedMemory)
		c.evictLRUTotal.Add(1)
		c.evictedFor[limit].Add(1)
		if victim == written {
			written = nil
		}
	}
}

// removeElementLocked drops el from order + index and adjusts the byte
// counter. Must be called with mu held.
//
// 0.30.8: also clears the dep-tracker reverse index for this key so
// dep records don't outlive the L1 entry. RemoveL1Key is itself
// lock-free (sync.Map ops) so calling it while holding c.mu is safe;
// the reverse path never re-enters the store.
func (c *ResolvedCacheStore) removeElementLocked(el *list.Element, why absenceReason) absenceRecord {
	item := el.Value.(*lruItem)
	// #1265 — record WHY the cell leaves (absence_ledger.go), at the one funnel
	// every TTL / max-age / LRU / evict removal goes through.
	rec := c.recordDepartureLocked(item, why, c.now())
	// #189 — bump the key's generation into a tombstone so an in-flight PutIfGen
	// carrying the pre-eviction generation is refused. This funnel is TTL / LRU /
	// max-age eviction, and the bump here is a STRUCTURAL necessity, not a
	// precaution: removeElementLocked STRIPS the key's dep edges (stripDepEdges
	// below), so after an LRU-evict of K a subsequent DELETE of K finds NO edge
	// (OnObjectEvent → collectMatchesWithDep → runEvictionBatch) and
	// deleteForDep(K) is NEVER called — the DELETE literally cannot tombstone an
	// LRU-evicted key. This eviction is therefore the ONLY site that can carry
	// the "evicted since gen0" signal for the LRU-evict-THEN-DELETE interleave,
	// so it MUST bump. Cost: a bounded, benign over-refusal — an LRU-evict-then-
	// rePut of still-valid data is refused, becoming a cold miss that re-resolves
	// with a fresh gen0. It refuses only the cache-FILL, never a navigation (the
	// current request's resolve already returned to the customer); it is a rare
	// LRU-mid-resolve race; and it self-heals via re-resolve / prewarm — so it
	// does not cross the zero-cold-nav line (sustained LRU pressure is a capacity
	// problem, not caused by this). Confirmed by freshness-audit + pm-freshness.
	c.bumpGenTombstoneLocked(item.key, item.gen)
	delete(c.index, item.key)
	c.order.Remove(el)
	c.raLayerForgetLocked(item.key)        // #406
	closeListCellOf(item.entry, "evicted") // #854
	// 1.12.6 C4 (§6.4) — a refresh-suppression marker must not outlive its
	// key (every eviction path but deleteForDep funnels through here).
	clearRefreshSuppression(item.key)
	// #354 P3 — nor an open invalidation→fresh window (ends it evicted).
	evictDirtyWindow(item.key)
	// Ship 4a (0.30.198) — debit the correct budget. A pinned entry's bytes
	// live in the resident region; a transient entry's in curBytes.
	if item.entry != nil && item.entry.Pinned {
		c.curResidentBytes -= item.bytes
		if c.curResidentBytes < 0 {
			c.curResidentBytes = 0
		}
		c.residentEntries--
		if c.residentEntries < 0 {
			c.residentEntries = 0
		}
	} else {
		c.curBytes -= item.bytes
		if c.curBytes < 0 {
			// Defensive — should never happen with non-negative bytes.
			c.curBytes = 0
		}
	}
	// Ship E (0.30.116): count an api-stage eviction for the O6 pressure
	// metric. Classified off the dropped entry's CacheEntryClass.
	if isApistageEntry(item.entry) {
		c.apistageEvictTotal.Add(1)
	}
	// Ship G (0.30.16x): count a widget-content eviction for the same
	// per-class pressure signal.
	if isWidgetContentEntry(item.entry) {
		c.widgetContentEvictTotal.Add(1)
	}
	// Ship 4a (0.30.198): count a raFullList eviction (TTL/DELETE — a pinned
	// raFullList is skipped by the LRU sweep; an un-pinned one can be
	// LRU-evicted here).
	if isRAFullListEntry(item.entry) {
		c.raFullListEvictTotal.Add(1)
	}
	// Dep-tracker cleanup. Safe even when L1 is the only consumer
	// (stripDepEdges always resolves to a strip); a no-op when no edges were
	// ever recorded for this key.
	c.stripDepEdges(item.key)
	return rec
}

// depStripFn removes every dep edge recorded against an L1 key. The production
// value is DepTracker.RemoveL1Key, installed by DepTracker.SetStore.
type depStripFn func(l1Key string)

// setDepStripHook installs the dep-edge strip this store calls when it removes
// an entry. Idempotent, and safe to call again to re-wire.
//
// NIL CLEARS, it does not silently keep the previous hook. Leaving a stale hook
// installed after an explicit nil would be the same asymmetry a nil-ignoring
// back-pointer had: the caller says "no longer wired" and the store goes on
// stripping into whatever it was wired to before. Clearing is safe precisely
// because it is NOT the same as "do not strip" — an unhooked store falls back
// to the process singleton in stripDepEdges, so edges are always removed on
// eviction no matter what this is set to. F6a's invariant does not depend on
// the hook being present, only on the strip happening under the lock.
func (c *ResolvedCacheStore) setDepStripHook(fn depStripFn) {
	if c == nil {
		return
	}
	if fn == nil {
		c.depStrip.Store(nil)
		return
	}
	c.depStrip.Store(&fn)
}

// stripDepEdges drops every dep edge recorded against l1Key, through the hook
// this store was wired with, falling back to the process singleton when no hook
// was installed. Never panics on an unwired store: a key that never recorded an
// edge is a no-op on either path.
func (c *ResolvedCacheStore) stripDepEdges(l1Key string) {
	if c != nil {
		if fn := c.depStrip.Load(); fn != nil && *fn != nil {
			(*fn)(l1Key)
			return
		}
	}
	Deps().RemoveL1Key(l1Key)
}

// peekEntryInputs returns the inputs of the entry stored under key, and whether there is
// one. A pure peek: no lazy evict, no touch, no hit or miss. It waits for the lock: only
// the event worker asks, which holds no lock of the dep tracker (marks_by_rights.go).
func (c *ResolvedCacheStore) peekEntryInputs(key string) (in *ResolvedKeyInputs, stored bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.index[key]
	if !ok {
		return nil, false
	}
	if e := el.Value.(*lruItem).entry; e != nil {
		return e.Inputs, true
	}
	return nil, false
}

// deleteForDep removes the entry under key, returning true if a live
// entry was found and dropped. Increments the DELETE-eviction counter.
// Used by DepTracker.OnDelete; production code MUST NOT call this
// path directly (DELETE eviction must flow through the dep tracker so
// the dep-record cleanup runs alongside the L1 drop).
//
// Performs a separate lock acquisition from any in-flight Get/Put —
// holds c.mu only for the duration of the index lookup + LRU detach.
//
// 1.12.7 F6a — THE EDGE STRIP IS PART OF THIS PRIMITIVE, under the same
// mutex hold as the index delete. It used to be the caller's job, run
// AFTER this returned and outside the lock, which left a window in which
// the entry was gone but its edges were not: a concurrent resolve could
// re-Put the key and record fresh edges inside that window, and the
// caller's trailing strip would then remove the NEW entry's edges. The
// result is a resident entry with no dep edge — invisible to the audit's
// submit path (the hasEdge gate skips it) and therefore unreachable by
// every repair path there is. Deleting an entry and orphaning its edges
// must not be separately observable, so both happen under one hold.
//
// No new lock order: removeElementLocked already strips under this same
// mutex on every TTL / max-age / LRU eviction, so store-mutex-then-dep-map
// is the established and dominant order, and the strip itself takes no
// store lock. The eviction publish still runs after every lock releases.
func (c *ResolvedCacheStore) deleteForDep(key string) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	el, ok := c.index[key]
	if !ok {
		c.mu.Unlock()
		return false
	}
	item := el.Value.(*lruItem)
	// #189 — bump the key's generation into a tombstone so an in-flight PutIfGen
	// (the request-path resurrection race this ticket closes) carrying the
	// pre-DELETE generation is refused. deleteForDep is the DELETE-eviction
	// funnel and bypasses removeElementLocked, so it bumps directly here.
	c.bumpGenTombstoneLocked(item.key, item.gen)
	c.recordDepartureLocked(item, absenceEvicted, c.now()) // #1265
	delete(c.index, item.key)
	c.order.Remove(el)
	c.raLayerForgetLocked(item.key)        // #406
	closeListCellOf(item.entry, "deleted") // #854
	// 1.12.7 F6a — strip the dep edges HERE, under the same hold as the
	// index delete, so no window exists in which the key is gone and its
	// edges are not. The strip is a sync.Map operation that takes no store
	// lock, and it is a no-op when the key never recorded an edge.
	c.stripDepEdges(item.key)
	// 1.12.6 C4 (§6.4) — this is the one eviction body that does NOT go
	// through removeElementLocked; the marker must not outlive its key here
	// either (TestRefreshTerminal_F6e).
	clearRefreshSuppression(item.key)
	// #354 P3 — the DELETE path ends an open invalidation→fresh window too
	// (evicted); it bypasses removeElementLocked, so it clears it here.
	evictDirtyWindow(item.key)
	// Ship 4a (0.30.198) — debit the correct budget (a DELETE can evict a
	// pinned cell; the resident region is TTL/DELETE-evictable, only LRU-
	// pressure spares it).
	if item.entry != nil && item.entry.Pinned {
		c.curResidentBytes -= item.bytes
		if c.curResidentBytes < 0 {
			c.curResidentBytes = 0
		}
		c.residentEntries--
		if c.residentEntries < 0 {
			c.residentEntries = 0
		}
	} else {
		c.curBytes -= item.bytes
		if c.curBytes < 0 {
			c.curBytes = 0
		}
	}
	// Ship E (0.30.116): count an api-stage DELETE-eviction for the O6
	// pressure metric — same classification as removeElementLocked.
	apistage := isApistageEntry(item.entry)
	// Ship G (0.30.16x): same per-class DELETE classification for the
	// widget-content layer.
	widgetContent := isWidgetContentEntry(item.entry)
	// Ship 4a (0.30.198): same per-class DELETE classification for raFullList.
	raFullList := isRAFullListEntry(item.entry)
	c.mu.Unlock()
	c.evictDeleteTotal.Add(1)
	if apistage {
		c.apistageEvictTotal.Add(1)
	}
	if widgetContent {
		c.widgetContentEvictTotal.Add(1)
	}
	if raFullList {
		c.raFullListEvictTotal.Add(1)
	}
	return true
}

// reapMaxAgeBatch bounds the per-batch mutex hold of the #248 reaper's full walk,
// mirroring the /debug/reconcile full walk (reconcileFullBatch).
const reapMaxAgeBatch = 512

// proactiveRefreshDisabledForTest gates the #316 proactive-refresh enqueue for the
// C1 amplification A/B bench ONLY. Default false = ENABLED, so production and every
// non-bench path run the pass exactly as designed (self-adapting, no knob) — there
// is NO production reader that turns it off. SetProactiveRefreshEnabledForTest flips
// it so the in-process C1 harness can measure the SAME build with the pass ON
// (proactive-on arm) vs OFF (baseline arm), isolating the pass's amplification from
// the #315 reaper changes a cross-build baseline would confound. #315 cold-evict and
// #248 suppressed-reap are UNAFFECTED (this gates ONLY the refresh-enqueue branch).
var proactiveRefreshDisabledForTest atomic.Bool

// Its ONLY writer, SetProactiveRefreshEnabledForTest, is defined in a _test.go file
// (issue316_toggle_bench_test.go) and is therefore NEVER compiled into the production
// binary — arch-1217's build discipline: the flag can only be flipped under `go test`,
// so the pass can never be turned off in prod (the production gate below reads a var
// that in a real process only ever holds its enabled default).

// reapPastMaxEntryAge is the read-independent maintenance pass that closes the
// two lazy-enforcement holes (#248 / #315 / #316) in ONE full walk. Both TTL
// (CreatedAt) and maxEntryAge (BornAt) are enforced ONLY inside Get, so a cell
// that is never READ is touched by neither lazy path. The pass makes three
// read-independent decisions per resident cell, using the WARM/COLD discriminator
// (WARM = read within the store TTL OR SeededAtBoot; COLD = neither):
//
//   - #248 SUPPRESSED + past maxEntryAge → REAP (the UAF-decline-frozen class;
//     the refresher permanently skips it, so it is never re-Put and never read →
//     evicted by neither lazy path). Served LIVE (fresh) on its next read.
//   - #315 COLD (non-suppressed, unserved) + past maxEntryAge → REAP. There is no
//     future lazy Get to evict it (it is never read) and no cold-nav cost to
//     reaping it (it is not in the working set) — the general non-suppressed hole
//     the #248 R2 scope deliberately left open. This INVERTS the old R2 rule
//     "non-suppressed past-cap is left to lazy Get": that reasoning silently
//     assumed non-suppressed ⇒ SERVED; a cold non-suppressed cell is never served,
//     so lazy Get never fires.
//   - #316 WARM (served/seeded) + approaching TTL (TTLRemaining < TTL/4, i.e. past
//     ~3/4 of the body's life) → ENQUEUE a proactive refresh into the EXISTING
//     refresher (inherits its customer-priority yield, gen-guarded ReplaceIfGen,
//     backoff and dedup). Keeps the working set FRESH without a cold nav — the
//     read-independent backstop for a MISSED dirty-mark (fresh indexer, enqueue
//     missed; a STALE indexer is #244, and the refresher's own re-resolve reads
//     stale there too — this pass cannot manufacture freshness from a stale
//     source). Refresh resets CreatedAt, so a refreshed cell re-qualifies only
//     ~3/4-TTL later: the ~TTL×3/4 refresh interval is EMERGENT, not a timer.
//
// C3 — a WARM cell past maxEntryAge is NEVER reaped (that would manufacture a cold
// nav); it is counted into warmPastMaxAgeGauge (the AT-RISK detector) and, if
// approaching TTL, kept body-fresh by the #316 refresh. #378: the age-triggered
// RE-MINT is carried by the refresher terminal (ReplaceIfGenRefresh), which resets
// BornAt on an accepted refresh inside the lead window [maxAge − L, …), so a warm
// cell the refresher keeps fresh reaches neither this gauge nor the cap.
//
// #882 F1 — an anchored incremental LIST content cell takes none of the three
// decisions and is in none of the #378 gauges: no TTL or max entry age applies
// to it (itemExpiredLocked), so it is never reaped by age, never proactively
// refreshed by a body or birth clock (the informer deltas keep it current; its
// from-scratch check is the comparator pass), and never at risk at the cap.
//
// #378 — the walk also publishes oldestWarmBornAgeGauge: the max LifetimeSeconds
// over WARM cells (0 if none). It is the scope of the warm-evict detectors: a zero
// evict_max_age_warm_customer_total is evidence only on a pod where this exceeded
// maxEntryAge − L.
//
// SCOPE DISCIPLINE (feedback: customer-over-refresher, refresher-populate-
// amplification 0.30.185): refresh is scoped to the WARM working set only, NEVER
// refresh-everything. A COLD or suppressed cell is never enqueued.
//
// The gauges (suppressed-resident #248, warm-past-maxAge #315 C4) are recomputed
// over the full walk. Runs once per startResolvedCacheSummary tick. Returns the
// number of entries REAPED this pass (#248 + #315); refreshes enqueued are counted
// in proactiveRefreshTotal.
//
// A FULL walk (not sampled): a hard bound at maxEntryAge requires every past-cap
// cell reaped, which a probabilistic sample would not give. Candidate keys are
// collected under the per-batch hold and acted on AFTER the walk, because the
// per-key evict / enqueue takes c.mu (or the refresher) itself and must not nest
// inside the walk hold.
func (c *ResolvedCacheStore) reapPastMaxEntryAge() int {
	if c == nil {
		return 0
	}
	maxAgeSec := int64(c.maxEntryAge.Seconds())
	ttlSec := int64(c.ttl.Seconds())
	refreshBelow := ttlSec / 4 // enqueue a warm cell once past ~3/4 of its TTL
	// #506/#538 — the deadline trigger's threshold, taken from remintLead() so it
	// is the SAME instant ReplaceIfGenRefresh's re-mint window opens on. Computed
	// once here rather than per cell: maxEntryAge and ttl are set at construction
	// and never mutated, so this needs no lock and must not be re-derived inside
	// the batch hold.
	leadSec := int64(c.remintLead().Seconds())
	deadlineOnly := 0
	warmInLead := 0
	suppressedResident := 0
	warmPastMaxAge := 0
	warmSeeded := 0                                      // #376 — resident warm cells that are warm via SeededAtBoot
	warmLastRead := 0                                    // #376 — resident warm cells warm via read-within-TTL lastRead, not seeded
	var oldestWarm int64                                 // #378 scope gauge
	var warmKeyedPage, warmKeyedExtras [b3Classes]uint64 // #354 P3 B3
	var suppressedCandidates, coldCandidates, refreshCandidates []string
	// #1724 — tracked cells carry no age bound and no body-age refresh; the walk
	// takes their missed-mark probe instead (healMissedMarks).
	trackedResident, untrackedIncomplete := 0, 0
	unneededEdges := 0 // #1883 — cells holding an edge to a list they do not depend on
	var markProbes []missedMarkProbe
	c.rangeMetadataBatched(reapMaxAgeBatch, func(metas []ResolvedEntryMeta, warms []bool, _ time.Duration) bool {
		for i := range metas {
			m := metas[i]
			// WARM = seeded OR read within the store TTL. The lastRead branch is
			// LOAD-BEARING even for PAST-maxAge cells — do NOT reduce it to
			// SeededAtBoot-only here. It is tempting to think a past-maxAge cell can
			// only be warm via seed (Get evicts a past-maxAge cell before it could
			// stamp a fresh lastRead), but that is FALSE: a cell Get-read at, say,
			// maxAge−400s stamps lastRead THEN (while still within the cap), is not
			// read again, and crosses maxAge carrying that lastRead — which stays
			// within TTL for the whole [crossing, crossing+TTL] window (~one TTL,
			// e.g. ~53min at TTL=3600). That is a COMMON production state, not a
			// knife-edge. Counting such a cell warm is what keeps C3 from cold-
			// evicting a genuinely-served cell and keeps the C4 gauge honest;
			// TestIssue315_LastReadWarmPastMaxAge_NotEvicted exercises this exact path.
			//
			// #378 — the verdict is warmLocked, evaluated per item under the batch
			// hold (the same predicate getCore and reapOneMaxAgeCold use).
			warm := warms[i]
			if warm && !m.Incremental && !m.Tracked && m.LifetimeSeconds > oldestWarm {
				oldestWarm = m.LifetimeSeconds
			}
			// #376 — decompose the warm set by SOURCE over this same walk. Seeded wins
			// the split (a cell can be both seeded and recently read; the boot-prewarm
			// identity is the stable one). The else-branch reaches warmLastRead only
			// when !SeededAtBoot, where warm ⟺ lastRead-within-TTL by construction. An
			// internal-only-read cell (GetNoTouch, no lastRead stamp) whose cold-fill
			// lastRead has aged past TTL is warm by NEITHER source → counted in neither
			// bucket; a customer Get stamps lastRead=now → warmLastRead. This is the
			// readout that makes #376 observable (warm_lastread → ~0 on an unbrowsed
			// cluster once internal reads stop faking lastRead warmth).
			switch {
			case m.SeededAtBoot:
				warmSeeded++
			case warm:
				warmLastRead++
			}
			// #354 P3 B3 — two field reads per warm cell on the walk that runs anyway.
			if b, ok := b3ClassIndex(m.CacheEntryClass); ok && warm {
				if m.KeyedPage {
					warmKeyedPage[b]++
				}
				if m.KeyedExtras {
					warmKeyedExtras[b]++
				}
			}
			if m.UnneededListEdges > 0 {
				unneededEdges++
			}
			if m.Incremental {
				continue // #882 F1 — no age bound applies; see the doc above
			}
			// #1724 — a TRACKED cell has no age bound (itemExpiredLocked) and its
			// freshness is change-driven, so none of the three age-keyed decisions
			// below apply: not the cold or suppressed reap, not the #316 body-age
			// refresh, not the #506/#538 deadline refresh. In their place the walk
			// asks whether a dependency moved after the body was resolved with no
			// dirty window open (healMissedMarks): the state-derived witness of a
			// missed dirty-mark, the property the body-age refresh used to cover
			// for warm cells and the TTL for the rest.
			if m.Tracked {
				trackedResident++
				if m.HasResolveStart && !proactiveRefreshDisabledForTest.Load() {
					markProbes = append(markProbes, missedMarkProbe{key: m.KeyHash, seq: m.ResolveStartSeq, class: m.CacheEntryClass})
				}
				continue
			}
			if m.EdgesDropped {
				untrackedIncomplete++ // it read a version nobody watches: this cell keeps the TTL
			}
			_, suppressed := RefreshSuppressedReason(m.KeyHash)
			pastMaxAge := maxAgeSec > 0 && m.LifetimeSeconds > maxAgeSec
			switch {
			case suppressed:
				suppressedResident++
				if pastMaxAge {
					suppressedCandidates = append(suppressedCandidates, m.KeyHash) // #248
				}
				// A suppressed cell is never a refresh candidate: the refresher
				// skips it by construction, so enqueuing it would be a no-op churn.
			case pastMaxAge && !warm:
				coldCandidates = append(coldCandidates, m.KeyHash) // #315 cold-evict
			case pastMaxAge && warm:
				warmPastMaxAge++ // #315 C4 — kept (C3); #378: no refresh re-minted it in its window
			}
			// #316 — proactive refresh, orthogonal to the maxAge axis: any WARM,
			// non-suppressed cell (within OR past maxAge) whose body is approaching
			// TTL is enqueued. A cold-evict candidate is !warm, so it is never also
			// a refresh candidate.
			//
			// EXCLUDE TTLOverride cells (arch-1217): a per-entry TTLOverride>0 is a
			// DELIBERATE short bounded-staleness bound that IS the cell's freshness
			// mechanism: the degraded #36 R1-L2 catalog entry (backstop for a missed
			// dirty-mark) and the external-widget TTL cell (third-party data nothing
			// can invalidate, no dep-Record, so the TTL is the only way it is ever
			// refetched). Proactively refreshing either resets CreatedAt and extends
			// its life, defeating that bound — so leave it to its own short
			// effective-TTL expiry. This also keeps the 300s-tick vs TTL/4 sampling
			// valid: the standard TTL (3600s) gives a ~900s window sampled ~3× per
			// tick, while the short-TTL cells the tick could UNDER-sample are excluded.
			// userAccessFilter cells are NOT excluded (#1651): they carry no override,
			// so they are kept warm like every other identity-bound cell.
			// m.TTLRemainingSeconds is already the EFFECTIVE-TTL remaining
			// (metaForItemLocked uses effectiveTTLLocked); for the non-override cells
			// that remain, effective == standard, so refreshBelow (standard TTL/4) is
			// the right threshold.
			//
			// #506 / #538 — THE DEADLINE-KEYED TRIGGER, and why the TTL one above
			// cannot stand in for it. That condition watches the BODY clock
			// (CreatedAt, via TTLRemainingSeconds); nothing watched the BIRTH clock
			// (BornAt) approaching maxEntryAge. The two come apart in exactly the
			// case that matters:
			//
			//   - #506's residual. The re-mint is refused for a cell that is COLD at
			//     its in-window refresh. A cell read LATE in the lead window is warm
			//     from then on, but the TTL trigger only re-fires ~3/4·TTL after the
			//     last refresh (~45min at TTL=3600s) while the window is one TTL
			//     wide — so there may be NO further refresh between that read and the
			//     cap, and the customer eats a max-age cold navigation of a cell that
			//     was warm when it died. Keying on the deadline puts a refresh near
			//     the cap, AFTER any late read, where the existing warmth gate then
			//     accepts the re-mint.
			//   - #538. A dep-quiet keepwarm cell gets no dirty mark, so no refresher
			//     terminal ever fires for it and there is no re-mint to reach. Its
			//     body is kept young by the keepwarm re-Put, so TTLRemaining never
			//     drops below refreshBelow and the TTL trigger NEVER fires either,
			//     however close to the cap it gets. This is the only trigger that
			//     reaches it.
			//
			// The threshold is the re-mint lead window itself, maxEntryAge −
			// remintLead(), so this pass and ReplaceIfGenRefresh's predicate open on
			// the SAME instant by construction — one derivation, no second constant
			// to keep in step, and no env knob (remintLead self-adapts to the two
			// bounds already configured). Enqueuing at the window's start rather than
			// at the cap leaves a full lead for the refresher's own backoff, yield
			// and retry budget before the deadline is real.
			//
			// The `ttlSec > 0` guard moved INSIDE ttlApproaching, so the TTL path is
			// behaviour-identical. It is retained rather than dropped because a
			// SUB-SECOND ttl truncates ttlSec to 0 while TTLRemainingSeconds goes
			// negative, which would otherwise make ttlApproaching permanently true.
			//
			// A whole `ttl == 0` store is UNREACHABLE, so no behaviour change hides
			// there: newResolvedCache clamps `ttl <= 0` to the 3600 s default
			// (resolved.go:1131-1133) and c.ttl is assigned exactly once. It is also
			// unreachable by algebra — remintLead() <= ttl for any ttl > 0, so
			// leadSec >= 1 implies ttlSec >= 1, and with a sub-second ttl the lead
			// truncates to 0 and this path disables itself.
			//
			// maxAgeSec > 0 && leadSec > 0 are BOTH load-bearing, not belt-and-braces:
			// with the cap disabled (maxEntryAge=0) the predicate would degenerate to
			// `m.LifetimeSeconds >= 0`, which is always true, and this pass would
			// enqueue EVERY warm cell on every tick — the 0.30.185 refresh-everything
			// amplification the scope discipline above exists to prevent.
			//
			// Still gated on WARM. Ungating cold cells is #506's OTHER half and is
			// deliberately NOT done here: a re-mint moves BornAt, and the reaper's
			// only cold-reclaim handle is `pastMaxAge && !warm`, so re-minting a cold
			// cell makes it unreclaimable — the #496 defect. That half needs a
			// reclamation handle that does not exist yet; see the issue.
			ttlApproaching := ttlSec > 0 && m.TTLRemainingSeconds < refreshBelow
			deadlineApproaching := maxAgeSec > 0 && leadSec > 0 &&
				m.LifetimeSeconds >= maxAgeSec-leadSec+deadlineJitterSeconds(m.KeyHash, leadSec)
			if warm && maxAgeSec > 0 && leadSec > 0 && m.LifetimeSeconds >= maxAgeSec-leadSec {
				warmInLead++ // the DENOMINATOR, jitter-free: the population, not this pass's slice
			}
			if warm && !suppressed && m.TTLOverrideSeconds == 0 && (ttlApproaching || deadlineApproaching) && !proactiveRefreshDisabledForTest.Load() {
				refreshCandidates = append(refreshCandidates, m.KeyHash)
				// The MARGINAL contribution of the deadline trigger: enqueues that
				// the TTL condition would not have produced. Counting every
				// deadline-window enqueue instead would mostly re-count TTL-driven
				// work and could not answer "is this trigger doing anything". It is
				// POSITIVE during both conditions above — a dep-quiet cell near its
				// cap has a young body, so ttlApproaching is false there — which is
				// what keeps it a detector rather than a number whose zero reads as
				// health.
				if deadlineApproaching && !ttlApproaching {
					deadlineOnly++
				}
			}
		}
		return true // FULL walk
	})
	c.trackedResidentGauge.Store(uint64(trackedResident))
	c.untrackedIncompleteGauge.Store(uint64(untrackedIncomplete))
	c.unneededListEdgeGauge.Store(uint64(unneededEdges))
	c.healMissedMarks(markProbes)
	c.suppressedResidentGauge.Store(uint64(suppressedResident))
	c.warmPastMaxAgeGauge.Store(uint64(warmPastMaxAge))
	c.warmSeededGauge.Store(uint64(warmSeeded))        // #376
	c.warmLastReadGauge.Store(uint64(warmLastRead))    // #376
	c.oldestWarmBornAgeGauge.Store(uint64(oldestWarm)) // #378
	c.warmInLeadWindowGauge.Store(uint64(warmInLead))  // #506/#538 denominator
	// #506/#538 — a COUNTER (Add), not a gauge, and the reason is the SCRAPE not
	// the accumulation. A gauge would hold the last pass's marginal count, which is
	// 0 on most passes once a cohort has dispersed through its window, so a scrape
	// would almost always read 0 — a number whose zero reads as health.
	//
	// (An earlier version of this comment justified the Add with "the same cell
	// contributes once per pass while it sits in its window". That is FALSE and was
	// corrected: measured, it is about once per WINDOW — a successful re-mint moves
	// BornAt out of the window and the cell then goes cold, so it is not re-enqueued.
	// If repeated contribution WERE the norm the magnitude would be dominated by
	// stuck cells and would not be comparable to remint_total, which is exactly the
	// reading the field doc prescribes.)
	if deadlineOnly > 0 {
		c.remintDeadlineEnqueuedTotal.Add(uint64(deadlineOnly))
	}
	for i := range warmKeyedPage { // #354 P3 B3
		c.warmKeyedPageGauge[i].Store(warmKeyedPage[i])
		c.warmKeyedExtrasGauge[i].Store(warmKeyedExtras[i])
	}

	reaped := 0
	for _, key := range suppressedCandidates {
		if c.reapOneMaxAgeSuppressed(key) {
			reaped++
		}
	}
	for _, key := range coldCandidates {
		if c.reapOneMaxAgeCold(key) {
			reaped++
		}
	}
	for _, key := range refreshCandidates {
		// EnqueueRefresh is idempotent, non-blocking and deduped; the refresher's
		// ReplaceIfGen re-validates residency+generation, so no under-lock recheck
		// is needed here. Count the pass's INTENT; the refresher collapses dups.
		EnqueueRefresh(key)
		c.proactiveRefreshTotal.Add(1)
	}
	return reaped
}

// missedMarkProbe is one tracked cell's missed-mark question: did a dependency
// move after the resolve that made its body began (seq). class is the cell's
// CacheEntryClass, for the log line.
type missedMarkProbe struct {
	key   string
	seq   uint64
	class string
}

// unreadSinceLastPut reports whether no customer read the cell since the Put
// that wrote its current body (#1724): no read at all, or the last read is not
// after the body's CreatedAt. A fresh insert stamps lastRead as a cold-fill
// (#494), so the first refresh after a fill reads as read; every later refresh
// of a cell nobody reads counts.
func (c *ResolvedCacheStore) unreadSinceLastPut(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.index[key]
	if !ok {
		return false
	}
	item := el.Value.(*lruItem)
	return item.entry != nil && (item.lastRead.IsZero() || !item.lastRead.After(item.entry.CreatedAt))
}

// missedMarkWindowOpen and missedMarkEnqueue are healMissedMarks' two effects,
// package variables only so a test can observe the decision without standing up
// the refresher singleton. Production never reassigns them.
var (
	missedMarkWindowOpen = func(key string) bool { _, open := dirtyStampFor(key); return open }
	missedMarkEnqueue    = EnqueueRefresh
)

// healMissedMarks is #1724 P3. It enqueues a refresh for every tracked cell
// whose dependency moved on the dep-event sequence after its body's resolve
// began (keyDepsMovedSince) while no dirty window is open and the cell is not
// known-stale. Every informer event stamps its buckets whether or not a
// dirty-mark followed, so a cell that satisfies this was changed under and never
// told: a mark lost to a panic, a teardown or a drop. It replaces the TTL (which
// re-resolved every cell hourly) and the #316 body-age refresh as the heal for
// that case, with no timer on the cell: the walk only reads state.
//
// An open dirty window (or a known-stale stamp) means a mark did arrive and the
// refresher owns the cell, so it is left alone; a narrowable list edge is
// judged by type events only (the marks of object events are filtered on purpose). The enqueue is the same
// idempotent, deduplicated EnqueueRefresh the #316 pass uses, so the refresher's
// customer yield, backoff and generation guard all apply. Runs outside c.mu.
//
// The pod works on while this runs, so p.seq is only a first look: the cell may
// have been refreshed since the walk. THE ORDER IS THE POINT. An event finished
// before finishedUpTo has made its marks, so an open window shows them. A window
// that is closed again was closed after the refreshed body was stored, so the
// stored resolve start, read last, is that body's. An event still in work is left
// to the next pass: its marks are on their way.
func (c *ResolvedCacheStore) healMissedMarks(probes []missedMarkProbe) {
	if len(probes) == 0 {
		return
	}
	d := Deps()
	found, byClass := 0, map[string]int{}
	for _, p := range probes {
		if !d.keyDepsMovedSince(p.key, p.seq) {
			continue
		}
		finished := depEventsInWork.finishedUpTo()
		if missedMarkWindowOpen(p.key) {
			continue
		}
		seq, ok := c.trackedResolveStart(p.key)
		if !ok || !d.keyDepsMovedBetween(p.key, seq, finished) {
			continue
		}
		missedMarkEnqueue(p.key)
		c.missedMarkHealedTotal.Add(1)
		found++
		byClass[p.class]++
	}
	if found == 0 {
		return
	}
	// log-ctx-waiver: worker: the store's periodic walk; the line is about the store since the last walk
	slog.Warn("cache.missed_marks.healed",
		slog.String("subsystem", "cache"),
		slog.Int("found", found),
		slog.Any("by_class", byClass),
		slog.String("effect", "these answers were not told of a change of what they read; they are refreshed now"),
	)
}

// trackedResolveStart is where the resolve of key's stored body began on the
// dep-event sequence; false when the walk would not ask about the cell (any more).
func (c *ResolvedCacheStore) trackedResolveStart(key string) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.index[key]
	if !ok {
		return 0, false
	}
	e := el.Value.(*lruItem).entry
	if e == nil || e.incremental() || !EntryTracked(key, e) {
		return 0, false
	}
	return e.resolveStart, e.hasResolveStart
}

// EvictUnrefreshable is the #444 terminal state for an identity-bound cell the
// refresher cannot refresh: its representative drifted out of the key's RBAC
// class and no in-class replacement was found. A cold, correct refill beats
// serving the cell stale until its TTL (delete-only invalidation allows it).
//
// It evicts ONLY if the live entry is still `want` — the entry the refresher
// decided on. A customer Put after that decision carries a fresh, in-class
// representative and must survive; the generation alone cannot tell (a
// replace-in-place keeps it). Goes through removeElementLocked (dep edges
// stripped, suppression marker cleared, generation tombstoned so an in-flight
// PutIfGen of the old generation is refused), NOT deleteForDep: it must not move
// evict_delete_total, the informer-DELETE discriminator. Returns true iff evicted.
//
// A page that watches the cell is told, as in evictOrphan.
func (c *ResolvedCacheStore) EvictUnrefreshable(key string, want *ResolvedEntry) bool {
	if c == nil || want == nil {
		return false
	}
	c.mu.Lock()
	defer c.unlockAndTell()
	el, ok := c.index[key]
	if !ok || el.Value.(*lruItem).entry != want {
		return false
	}
	c.tellIfWatchedLocked(key)
	c.removeElementLocked(el, absenceEvicted)
	c.evictNoRepresentativeTotal.Add(1)
	return true
}

// EvictStaleDerived is the #710 PR-2b terminal state for a STALE-DERIVED
// customer cell whose dependent re-resolve did not replace it after its
// content debt cleared. Kept, every refetch the push triggers would hit the
// same stale body (the hit path serves it), breaking "the updated value will
// be served in a few seconds"; evicted, the refetch is a miss — a fresh fill.
// Same compare-and-evict discipline as EvictUnrefreshable: only if the live
// entry is still `want`, via removeElementLocked (never evict_delete_total).
func (c *ResolvedCacheStore) EvictStaleDerived(key string, want *ResolvedEntry) bool {
	if c == nil || want == nil || !want.StaleDerived {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.index[key]
	if !ok || el.Value.(*lruItem).entry != want {
		return false
	}
	c.removeElementLocked(el, absenceEvicted)
	return true
}

// reapOneMaxAgeSuppressed re-validates under c.mu — the entry may have been read,
// re-Put, or un-suppressed (a customer /call re-Put clears the marker) since the
// walk — that key is still resident, still suppressed, and still past maxEntryAge,
// then evicts it through the SAME internal the lazy Get maxAge path uses:
// removeElementLocked (which clears the refreshSuppressed marker at :1860 and
// strips dep edges at :1898) + evictMaxAgeTotal. It deliberately does NOT use
// deleteForDep, which bumps evict_delete_total — the informer-DELETE H1 live
// discriminator that a reaper must never move.
func (c *ResolvedCacheStore) reapOneMaxAgeSuppressed(key string) bool {
	c.mu.Lock()
	defer c.unlockAndTell()
	if c.maxEntryAge <= 0 {
		return false
	}
	el, ok := c.index[key]
	if !ok {
		return false
	}
	if _, suppressed := RefreshSuppressedReason(key); !suppressed {
		return false // un-suppressed since the walk (e.g. a customer re-Put) — R2 leaves it
	}
	item := el.Value.(*lruItem)
	if item.entry == nil || item.entry.BornAt.IsZero() || c.now().Sub(item.entry.BornAt) <= c.maxEntryAge {
		return false // read/re-validated young — never over-evict a within-cap cell
	}
	if item.entry.incremental() {
		return false // #882 F1 — no max entry age applies to an incremental cell
	}
	c.tellIfWatchedLocked(key)
	c.removeElementLocked(el, absenceExpiredMax)
	c.evictMaxAgeTotal.Add(1)
	return true
}

// reapOneMaxAgeCold is the #315 sibling of reapOneMaxAgeSuppressed: it evicts a
// COLD, NON-suppressed cell that is still past maxEntryAge, through the SAME
// evict_max_age internal (removeElementLocked + evictMaxAgeTotal, NOT
// deleteForDep — the informer-DELETE discriminator a reaper must never move).
//
// It RE-VALIDATES the WARM/COLD verdict under c.mu, which is the C3 guarantee:
// between the walk (that classified this key cold) and now, a customer Get may
// have HIT the cell and stamped lastRead=now — making it WARM. Evicting it then
// would manufacture the exact cold navigation #315 exists to avoid. So a cell
// that is seeded, or read within the store TTL, is SPARED here. It also re-checks
// suppression (a decline since the walk moves it to the #248 path) and the age
// bound (a re-Put may have refreshed the body, though BornAt is inherited so the
// key age rarely drops — belt-and-suspenders, mirroring the suppressed sibling).
func (c *ResolvedCacheStore) reapOneMaxAgeCold(key string) bool {
	c.mu.Lock()
	defer c.unlockAndTell()
	if c.maxEntryAge <= 0 {
		return false
	}
	el, ok := c.index[key]
	if !ok {
		return false
	}
	if _, suppressed := RefreshSuppressedReason(key); suppressed {
		return false // became suppressed since the walk — the #248 path owns it next tick
	}
	item := el.Value.(*lruItem)
	if item.entry == nil || item.entry.BornAt.IsZero() || c.now().Sub(item.entry.BornAt) <= c.maxEntryAge {
		return false // young / re-validated within cap
	}
	if item.entry.incremental() {
		return false // #882 F1 — no max entry age applies to an incremental cell
	}
	// C3 re-validation: a Get between the walk and now stamps lastRead=now → warm.
	if c.warmLocked(item, c.now()) {
		return false // served/seeded since the walk — NEVER evict a warm cell (C3)
	}
	c.tellIfWatchedLocked(key)
	c.removeElementLocked(el, absenceExpiredMax)
	c.evictMaxAgeTotal.Add(1)
	return true
}

// startResolvedCacheSummary launches a single bounded goroutine that
// emits a `resolved_cache.summary` INFO line every N seconds. The
// goroutine self-suppresses on duplicate starts via resolvedCacheStarted.
// In production its lifetime is the process's lifetime (the stop channel is
// never closed) and it does only constant work per tick. A test-only join —
// stopResolvedCacheSummaryForTest (#206) — can stop it so the test reset of
// the Deps()/resolved-cache globals it reads each tick does not race it.
func startResolvedCacheSummary(c *ResolvedCacheStore) {
	if c == nil {
		return
	}
	every := time.Duration(intFromEnv(envResolvedCacheSummaryEvery, defaultResolvedCacheSummaryEverySeconds)) * time.Second
	if every <= 0 {
		every = time.Duration(defaultResolvedCacheSummaryEverySeconds) * time.Second
	}
	// #206 — decide-and-register under the mutex the test-only stop path
	// uses: the resolvedCacheStarted CAS, the WaitGroup.Add and the stop-
	// channel publish are ONE atomic step vs stop's held Wait, so start can
	// never win the CAS and then — after a full stop ran in between — launch
	// an UNJOINED goroutine. Production never closes stop; the goroutine
	// keeps its process-lifetime contract.
	resolvedCacheSummaryMu.Lock()
	if !resolvedCacheStarted.CompareAndSwap(false, true) {
		resolvedCacheSummaryMu.Unlock()
		return
	}
	stop := make(chan struct{})
	resolvedCacheSummaryStop = stop
	resolvedCacheSummaryWG.Add(1)
	go func() {
		defer resolvedCacheSummaryWG.Done()
		workclass.ClearGoroutine() // #871: process-lifetime; never charged to the unit that started it
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				// #248 — read-independent maxEntryAge reap of the suppressed-frozen
				// class, and refresh of the resident-suppressed gauge, BEFORE the
				// snapshot so this tick's line reflects them. Hosted in #206's
				// stoppable case <-t.C: arm: a concurrent stop is observed by the
				// NEXT tick, so stop+join completes after at most one bounded,
				// batched reap walk (no mid-walk preemption needed).
				reapedMaxAge := c.reapPastMaxEntryAge()
				s := c.Stats()
				c.reportMemory(s)
				d := Deps().Stats()
				r := refresherStatsSnapshot()
				dw := DepWatchStatsSnapshot()
				// Falsifier shape per plan §"Code-path falsifier" (0.30.8):
				//   resolved_cache.summary entries=N bytes=B hit_rate=0.NN
				//   evict_lru=X evict_delete=Y refresh_enqueued=M refresh_completed=K
				//   dep_map_size=D
				slog.Info("resolved_cache.summary",
					slog.String("subsystem", "cache"),
					slog.Int("entries", s.Entries),
					slog.Int64("bytes", s.Bytes),
					slog.Int64("register_bytes", s.RegisterBytes),
					slog.Float64("hit_rate", s.HitRate()),
					slog.Uint64("evict_lru", s.EvictLRUTotal),
					slog.Uint64("evict_ttl", s.EvictTTLTotal),
					slog.Uint64("evict_max_age", s.EvictMaxAgeTotal),
					slog.Int("reap_max_age_evicted", reapedMaxAge),
					slog.Uint64("suppressed_resident", s.SuppressedResident),
					slog.Uint64("evict_delete", s.EvictDeleteTotal),
					slog.Uint64("refresh_enqueued", d.EnqueueUpdateTotal),
					slog.Uint64("refresh_completed", r.completed),
					slog.Uint64("refresh_failed", r.failed),
					slog.Uint64("refresh_retried", r.retried),
					slog.Uint64("refresh_dropped", r.dropped),
					slog.Uint64("refresh_skipped_stage_error", r.skippedStageError),
					slog.Int64("dep_map_size", d.TotalRecords),
					slog.Uint64("dep_record_total", d.RecordTotal),
					slog.Uint64("dep_record_dropped_no_key", d.RecordDroppedNoKey),
					slog.Uint64("dep_dirty_mark_total", d.DirtyMarkTotal),
					slog.Uint64("dep_add_dropped_pre_sync", dw.AddDroppedPreSync),
					slog.Uint64("dep_add_propagated", dw.AddPropagated),
					slog.Uint64("hit_total", s.HitTotal),
					slog.Uint64("miss_total", s.MissTotal),
					slog.Uint64("store_total", s.StoreTotal),
					slog.Int("max_entries", s.MaxEntries),
					slog.Int64("max_bytes", s.MaxBytes),
					// Ship E (0.30.116) O6 budget signal — AC-E7.
					slog.Uint64("apistage_store_total", s.ApistageStoreTotal),
					slog.Uint64("apistage_evict_total", s.ApistageEvictTotal),
					slog.Float64("apistage_evict_pressure", s.ApistageEvictPressure()),
					slog.Bool("apistage_enabled", ApistageL1Enabled()),
					// Ship G (0.30.16x) — AC-G.1 / AC-G.12 / AC-G.14 surface.
					slog.Uint64("widget_content_store_total", s.WidgetContentStoreTotal),
					slog.Uint64("widget_content_evict_total", s.WidgetContentEvictTotal),
					slog.Float64("widget_content_evict_pressure", s.WidgetContentEvictPressure()),
					slog.Bool("widget_content_enabled", WidgetContentL1Enabled()),
					// Ship 4a (0.30.198) — raFullList + resident-region surface
					// (per feedback_measurement_use_expvar_not_log_tails — also
					// in /debug/vars via the same Stats snapshot). resident_entries
					// is the prewarm-coverage signal; resident_demote_total > 0
					// means the resident budget overflowed or pinning is disabled.
					slog.Uint64("ra_full_list_store_total", s.RAFullListStoreTotal),
					slog.Uint64("ra_full_list_evict_total", s.RAFullListEvictTotal),
					slog.Float64("ra_full_list_evict_pressure", s.RAFullListEvictPressure()),
					slog.Int("resident_entries", s.ResidentEntries),
					slog.Int64("resident_bytes", s.ResidentBytes),
					slog.Int64("max_resident_bytes", s.MaxResidentBytes),
					slog.Uint64("resident_pin_total", s.ResidentPinTotal),
					slog.Uint64("resident_demote_total", s.ResidentDemoteTotal),
				)
			}
		}
	}()
	resolvedCacheSummaryMu.Unlock()
}

// resetResolvedCacheForTest tears the singleton down so each test sees
// a clean cache. Exported only via the *_test.go shim — production
// code MUST NOT call this.
func resetResolvedCacheForTest() {
	// #710 PR-2b — stop + join the D2 debt goroutines first: they outlive their
	// request and read this singleton (and Deps()).
	quiesceStaleServeForTest()
	// #206 — stop + JOIN the summary goroutine before clearing the
	// singleton, so it cannot read c.Stats()/Deps() during or after the
	// reset (mirrors ResetDepsForTest's join-before-write ordering). Also
	// clears resolvedCacheStarted so a subsequent ResolvedCache() — after
	// the Once below is reset — starts a fresh summary.
	stopResolvedCacheSummaryForTest()
	// #854 — the incremental list cells belong to the store being dropped.
	ResetListCellsForTest()
	resolvedCacheInstance = nil
	resolvedCacheOnce = sync.Once{}
	// 1.12.4 §7b — drop the observability handle too, else a test that
	// tears the singleton down still reports the previous store's stats
	// through /debug/vars and OTLP.
	resolvedCachePublished.Store(nil)
	// #471 — the sliceability memo is a DERIVED INDEX OVER THIS STORE's
	// content: every entry is a verdict about one (raKey x sliceShape) cell
	// that lived in the store we just dropped. Leaving it behind leaves a
	// dangling index — the next first-sight serve of the same raKey finds a
	// verdict already "known", skips the page-keyed byte-verify, and reports
	// a hit against a cell that no longer exists. That is the #471 -count
	// non-idempotence: iteration 1 records the verdict, iteration 2 computes
	// the same memo key (raKey folds a deterministic fixture BindingUID) and
	// takes the already-known branch.
	//
	// The reverify worker goes with it: its queue holds raKeys whose only
	// referent is the memo we just replaced, so a drain after the reset would
	// invalidate entries in the NEW memo on behalf of the old store.
	//
	// Folded in HERE rather than left to each caller because a store teardown
	// that does not drop the index derived from it is not a clean store —
	// which is also why widgets/apiref could not fix this from the outside:
	// resetSliceabilityMemoForTest is unexported, so the 30 apiref call sites
	// had no reachable reset and worked around it with per-test raKeys instead
	// (powerless at -count>1, where a test's second iteration IS its sibling).
	resetSliceabilityReverifyWorkerForTest()
	resetSliceabilityMemoForTest()
}

// stopResolvedCacheSummaryForTest stops the summary goroutine started by
// startResolvedCacheSummary and BLOCKS until it has exited, then clears the
// started flag so a subsequent ResolvedCache() (after the Once is reset)
// starts a fresh one. Held under resolvedCacheSummaryMu across the Wait so a
// concurrent start's WaitGroup.Add cannot race the Wait. Idempotent: a second
// call finds no stop channel and waits on a zero WaitGroup. Test-only —
// production never stops the summary (its lifetime is the process's).
func stopResolvedCacheSummaryForTest() {
	resolvedCacheSummaryMu.Lock()
	defer resolvedCacheSummaryMu.Unlock()
	if resolvedCacheSummaryStop != nil {
		close(resolvedCacheSummaryStop)
		resolvedCacheSummaryStop = nil
	}
	resolvedCacheSummaryWG.Wait()
	resolvedCacheStarted.Store(false)
}

// ResetResolvedCacheForTest is the exported variant for cross-package
// tests (e.g. internal/handlers/dispatchers' Ship C falsifier).
// Production code MUST NOT call it.
func ResetResolvedCacheForTest() {
	resetResolvedCacheForTest()
	// #1062 — the stale-push ledger is keyed by L1 keys of the store being dropped.
	ResetStalePushForTest()
	// #643 — the engine-wide declined-external set is process-lived and keyed
	// by L1 keys: a fresh store must not inherit marks for keys it never held.
	ResetEngineDeclinedExternalSetForTest()
}

// ReapPastMaxEntryAgeForTest runs ONE read-independent maintenance pass (the #248/
// #315/#316 reaper + the #376 warm_seeded/warm_lastread gauge recompute) and returns
// the number of entries reaped. Cross-package test-only seam so a dispatchers arm can
// drive the gauge over the REAL seed-sweep path (seedSkipDecision → GetNoTouch) and
// assert an internal-only read leaves a cell in neither warm bucket. Production runs
// this on the summary tick; production code MUST NOT call this wrapper.
func (c *ResolvedCacheStore) ReapPastMaxEntryAgeForTest() int {
	return c.reapPastMaxEntryAge()
}

// DeleteForTest removes key from the resolved cache. Cross-package
// test-only seam — Ship C's resurrect-guard test emulates a DELETE-evict
// landing mid-refresh. Production eviction MUST flow through the dep
// tracker (deleteForDep) so dep records are cleaned alongside; this
// helper deliberately bypasses that and is therefore TEST-ONLY.
func (c *ResolvedCacheStore) DeleteForTest(key string) {
	if c == nil {
		return
	}
	c.deleteForDep(key)
}

// KeysForTest returns a snapshot of all LIVE (non-tombstone) keys in the store.
// Cross-package test-only enumeration seam — no production path walks the whole
// index under the lock, so this exists only to let a test discover which cells a
// resolve populated (e.g. the #258/#378 reseed nested-Put arm).
func (c *ResolvedCacheStore) KeysForTest() []string {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.index))
	for k, el := range c.index {
		if el.Value.(*lruItem).entry != nil {
			out = append(out, k)
		}
	}
	return out
}

// SetBornAtForTest overrides a live cell's BornAt (the max-age birth clock).
// Cross-package test-only seam: pre-age a cell so a reseed / reaper arm can observe
// whether a given write path RESETS the clock (fresh-mint) or INHERITS it. Returns
// false if the key has no live entry.
func (c *ResolvedCacheStore) SetBornAtForTest(key string, t time.Time) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.index[key]
	if !ok {
		return false
	}
	li := el.Value.(*lruItem)
	if li.entry == nil {
		return false
	}
	li.entry.BornAt = t
	return true
}

// intFromEnv parses an env var as int with a default fallback. We
// intentionally accept any non-int value as "use default" with no
// logging — env-knob misconfiguration is a deploy issue and the test
// suite covers correct parses.
// maxEntryAgeFromEnv reads RESOLVED_CACHE_MAX_ENTRY_AGE_SECONDS (1.12.6 C5).
// An explicit "0" DISABLES the bound and is preserved; unset, unparseable or
// negative → the 86400 s default. Exported through ResolvedCacheMaxEntryAge
// for the summary line and the docs.
func maxEntryAgeFromEnv() time.Duration {
	n := intFromEnv(envResolvedCacheMaxEntryAgeSeconds, defaultResolvedCacheMaxEntryAgeSeconds)
	if n < 0 {
		n = defaultResolvedCacheMaxEntryAgeSeconds
	}
	return time.Duration(n) * time.Second
}

// ResolvedCacheMaxEntryAge returns the store's bounded entry lifetime (0 =
// disabled). Nil-safe.
func (c *ResolvedCacheStore) ResolvedCacheMaxEntryAge() time.Duration {
	if c == nil {
		return 0
	}
	return c.maxEntryAge
}

func intFromEnv(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

// CatalogUnservableTTL returns the configured R1 Layer 2 (#36) bounded-
// staleness backstop duration, or 0 when DISABLED (the default — the env
// var unset/0/invalid). When > 0, an apistage entry stored while its GVR is
// not servable should carry this as ResolvedEntry.TTLOverride. Read at Put
// time (cheap os.Getenv + Atoi); kept here next to the resolved-cache TTL
// knobs since it governs per-entry expiry in this store.
func CatalogUnservableTTL() time.Duration {
	s := intFromEnv(envCatalogUnservableTTLSeconds, 0)
	if s <= 0 {
		return 0
	}
	return time.Duration(s) * time.Second
}

// ResolvedCacheTTL returns the effective standard resolved-cache entry TTL —
// the SAME value newResolvedCache is constructed with (RESOLVED_CACHE_TTL_SECONDS
// env, default defaultResolvedCacheTTLSeconds=3600s). Exported so the #102 c1
// keep-warm sweep can derive its cadence (TTL×3/4) from the SAME source that
// governs expiry — no separate cadence knob (feedback_no_special_cases). A
// non-positive env value falls back to the default (matching newResolvedCache's
// own <=0 guard at :605), so the accessor never returns 0 and the sweep cadence
// is always well-defined.
func ResolvedCacheTTL() time.Duration {
	s := intFromEnv(envResolvedCacheTTLSeconds, defaultResolvedCacheTTLSeconds)
	if s <= 0 {
		s = defaultResolvedCacheTTLSeconds
	}
	return time.Duration(s) * time.Second
}

func int64FromEnv(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}

// boolFromEnv parses an env var as a bool with a default fallback.
// Recognises the canonical false set ("false", "0", "no") and the
// canonical true set ("true", "1", "yes"); any unset or unrecognised
// value returns def. Used by R4's RESOLVER_COMPOSITION_STREAMING_LIST
// (default true) — env-knob misconfiguration is a deploy issue, so an
// unrecognised value falls back silently to the default.
func boolFromEnv(key string, def bool) bool {
	switch os.Getenv(key) {
	case "false", "0", "no":
		return false
	case "true", "1", "yes":
		return true
	default:
		return def
	}
}

// positiveIntFromEnv parses an env var as an int that MUST be >= 1,
// falling back to def with a VISIBLE WARN slog on either (a) a parse
// failure or (b) an out-of-range (<= 0) value. This is the
// range-validating sibling of intFromEnv (#278-C / generalizes #154):
// intFromEnv silently swallows malformed values, and the historic
// `if n <= 0 { n = def }` clamps at the call sites were silent too — a
// misconfigured RESOLVED_CACHE_REFRESHER_PARALLELISM=-1 or =garbage
// became the default with no operator-visible signal. The absence of
// that log line WAS the #154 failure-mode.
//
// Behaviour preserved: the SAME def applies in the SAME cases the old
// `intFromEnv(...)` + `if n <= 0` clamp applied it. Only the WARN is
// new. Used by the parallelism / queue-len / worker-count knobs, all of
// which require a strictly-positive value.
func positiveIntFromEnv(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		// log-ctx-waiver: process-once: an env value read at a singleton init; the line is about the process configuration
		slog.Warn("cache.env.parse_rejected",
			slog.String("subsystem", "cache"),
			slog.String("key", key),
			slog.String("value", v),
			slog.Int("default_applied", def),
			slog.String("note", "unparseable as int — falling back to default"),
		)
		return def
	}
	if n <= 0 {
		// log-ctx-waiver: process-once: an env value read at a singleton init; the line is about the process configuration
		slog.Warn("cache.env.out_of_range",
			slog.String("subsystem", "cache"),
			slog.String("key", key),
			slog.Int("value", n),
			slog.Int("default_applied", def),
			slog.String("note", "value must be >= 1 — falling back to default"),
		)
		return def
	}
	return n
}

// int64BytesFromEnv parses an env var as an int64 byte-count, falling
// back to def with a VISIBLE WARN slog on either a parse failure or a
// negative value. Used by the byte-cap knobs (RESOLVED_CACHE_MAX_BYTES,
// RESOLVED_CACHE_MAX_RESIDENT_BYTES, DEPS_MAX_RECORDS).
//
// #154 ORIGINAL REPORT: a scientific-notation value such as "5e8" failed
// strconv.ParseInt and silently truncated to the 512MiB default with no
// log. This variant adds a strconv.ParseFloat fallback so "5e8" /
// "1.5e9" parse to their integer byte-count, AND emits a WARN whenever
// the value is rejected outright.
//
// RANGE CONTRACT: zero is ACCEPTED (it is a VALID kill-switch for
// RESOLVED_CACHE_MAX_RESIDENT_BYTES — see ResolvedCache() at the
// maxResidentBytes wire site — and the downstream `<= 0` guards in
// newResolvedCache already map a 0 max-bytes/max-entries onto the
// positive default). Only a NEGATIVE value is out-of-range; it WARNs and
// returns def. This preserves which defaults apply — only rejection is
// now visible.
func int64BytesFromEnv(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n < 0 {
			// log-ctx-waiver: process-once: an env value read at a singleton init; the line is about the process configuration
			slog.Warn("cache.env.out_of_range",
				slog.String("subsystem", "cache"),
				slog.String("key", key),
				slog.Int64("value", n),
				slog.Int64("default_applied", def),
				slog.String("note", "byte-count must be >= 0 — falling back to default"),
			)
			return def
		}
		return n
	}
	// strconv.ParseInt failed — try scientific / float notation (#154).
	f, ferr := strconv.ParseFloat(v, 64)
	if ferr != nil {
		// log-ctx-waiver: process-once: an env value read at a singleton init; the line is about the process configuration
		slog.Warn("cache.env.parse_rejected",
			slog.String("subsystem", "cache"),
			slog.String("key", key),
			slog.String("value", v),
			slog.Int64("default_applied", def),
			slog.String("note", "unparseable as int64 byte-count (incl. scientific notation) — falling back to default"),
		)
		return def
	}
	if f < 0 {
		// log-ctx-waiver: process-once: an env value read at a singleton init; the line is about the process configuration
		slog.Warn("cache.env.out_of_range",
			slog.String("subsystem", "cache"),
			slog.String("key", key),
			slog.String("value", v),
			slog.Int64("default_applied", def),
			slog.String("note", "byte-count must be >= 0 — falling back to default"),
		)
		return def
	}
	return int64(f)
}

// #354 P3 B3 — the identity-bound classes the key-shape gauges are kept for, in
// gauge index order, with the stat suffix each publishes under.
const (
	b3Restactions = iota
	b3Widgets
	b3RAFullList
	b3Classes
)

// b3StatSuffix is the published suffix per B3 index
// (warm_keyed_{page,extras}_<suffix>).
var b3StatSuffix = [b3Classes]string{"restactions", "widgets", "ra_full_list"}

func b3ClassIndex(class string) (int, bool) {
	switch class {
	case "restactions":
		return b3Restactions, true
	case "widgets":
		return b3Widgets, true
	case CacheEntryClassRAFullList:
		return b3RAFullList, true
	}
	return 0, false
}

func loadB3(g *[b3Classes]atomic.Uint64) [b3Classes]uint64 {
	var out [b3Classes]uint64
	for i := range g {
		out[i] = g[i].Load()
	}
	return out
}

// staleServedAgeMSMax is the windowed max age of a stale serve (ms).
func (c *ResolvedCacheStore) staleServedAgeMSMax() int64 {
	_, mx := c.staleServedAge.read()
	return int64(mx)
}

func boolToU64(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}
