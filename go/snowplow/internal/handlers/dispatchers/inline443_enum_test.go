// inline443_enum_test.go — #443 part 2, the STRUCTURAL inertness guard.
//
// An inline dry-run resolve persists nothing because one ctx flag
// (cache.Inert) is honoured by every side-effecting cache entry point the
// resolve path can reach. A name deny-list cannot keep that true (reviewer-424
// bypassed one four ways: an unlisted persisting helper, a goroutine on
// context.TODO, a detached ctx assigned before the `go`, and an unlisted
// replay). So this guard is an ALLOW-LIST:
//
//  1. It type-checks the resolve-path code (internal/resolvers/...,
//     internal/objects/..., handlers/dispatchers/nested_call.go) and collects
//     EVERY internal/cache function or method it references. Each one must be
//     classified in cacheAllow443, or the test fails. A new cache call on the
//     resolve path therefore cannot land unclassified.
//  2. A symbol classed gatedInCache must itself contain a cache.Inert check in
//     its body (verified by parsing internal/cache), so the gate travels with
//     the function, not with a caller.
//  3. A symbol classed gatedAtCaller may only be used inside functions listed
//     for it, and each of those functions must contain a cache.Inert check.
//  4. EVERY `go` statement in scope must be listed in goAllow443 (a goroutine
//     can drop the flag however its ctx is built: context.TODO, Background, a
//     variable assigned before the `go`). Listed goroutines that reach the
//     cache must be gated in their enclosing function.
//
// Functions named *ForTest (test helpers compiled into production files) are
// out of scope.
package dispatchers

import (
	"go/ast"
	"go/types"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

const cachePkgPath443 = "github.com/krateo-platformops/snowplow/internal/cache"

type cacheClass443 int

const (
	// readOnly443: no state outlives the request (pure reads, ctx builders,
	// request-scoped sinks, client construction).
	readOnly443 cacheClass443 = iota
	// telemetry443: process counters or one-shot log tickers only; no cache,
	// informer, dep or refresher state.
	telemetry443
	// clusterFact443: identity-free caches keyed by cluster facts (the
	// permanent plurals/kind store), allowed by design #443 (m).
	clusterFact443
	// gatedInCache443: side-effecting; the cache function's own body checks
	// cache.Inert (verified below).
	gatedInCache443
	// gatedAtCaller443: side-effecting and ctx-less; every enclosing function
	// that uses it must be listed in callerAllow443 and contain a cache.Inert
	// check.
	gatedAtCaller443
	// unreachableInert443: reached only on a path the flag already closes
	// (documented per entry).
	unreachableInert443
)

var cacheAllow443 = map[string]cacheClass443{
	// --- side-effecting, gated inside the cache package ---------------------
	"DepTracker.Record":         gatedInCache443,
	"DepTracker.RecordList":     gatedInCache443,
	"DepTracker.RecordOfStored": gatedInCache443, // #1884: Record for an entry just read or stored; returns under Inert, before the record and the release
	// #603 PR-2 SHADOW: RecordListNarrowable checks Inert itself; the commit and
	// the widen run inside the cache package, from the key's terminal accepted Put.
	"DepTracker.RecordListNarrowable":              gatedInCache443,
	"ListNarrowShadowOn":                           readOnly443,
	"NewNarrowScope":                               readOnly443, // #603: the per-key scope; narrowRun exists only for a non-inert resolve
	"NarrowScopeFromContext":                       readOnly443,
	"NarrowScope.Register":                         readOnly443, // per-resolve state; the edges are decided by the key's Put (cache.NarrowScope.Commit)
	"NarrowScope.MarkUntracked":                    readOnly443,
	"NarrowScope.Widgets":                          readOnly443,     // #1687: a copy of the widgets recorded under the key
	"RegisterNarrowWidget":                         gatedInCache443, // #1687: gated on Inert; adds the widget's templates to the key's scope
	"NoteUnreadList":                               gatedInCache443, // #1883: metadata on the key's own resolve
	"UnreadLists":                                  readOnly443,
	"ReplayUnreadLists":                            readOnly443, // #1883: per-resolve state, each note through NoteUnreadList
	"ResourceWatcher.IsRegistered":                 readOnly443, // #603: the commit asks whether a GVR has an informer
	"CommitWhyOfAnalysis":                          readOnly443,
	"DepTracker.ReplayEdgesWithStates":             gatedInCache443, // #765 B: ReplayEdges carrying the producer's interest states
	"DepTracker.ReleaseUnstored":                   gatedInCache443, // #890/#893: strips a non-resident key's edges at a resolve's end; returns under Inert
	"ResolvedCacheStore.PutContentIfGen":           gatedInCache443,
	"ResolvedCacheStore.PutRAFullListIfGenOutcome": gatedInCache443, // #1321: PutRAFullListIfGen reporting its outcome; same Inert check (putRAFullListIfGen)
	"PutOutcome.Stored":                            readOnly443,
	// #1321 — publishes only a STORED outcome, and an inert resolve stores nothing
	// (#443 (a)): under the flag it is always handed PutRefused and returns.
	"PublishPutIfSubscribed":                 unreachableInert443,
	"ResolvedCacheStore.NoteRAFullListSlice": gatedInCache443,
	// #1255 — an unstorable decline evicts the older cell; both refuse an inert ctx.
	"ResolvedCacheStore.EvictOnPermanentDecline": gatedInCache443,
	"ResolvedCacheStore.EvictUnstorable":         gatedInCache443,
	"ResourceWatcher.EnsureResourceTypeFor":      gatedInCache443,
	"ResourceWatcher.EnsureAnsweredType":         gatedInCache443,
	"ResourceWatcher.EnsureNavigatedType":        gatedInCache443,
	"ResourceWatcher.EnsureListedType":           gatedInCache443,
	"ResourceWatcher.GroupRegistered":            readOnly443,
	"ForRequester":                               readOnly443, // whose work a ctx is
	"TypeReadRefused":                            readOnly443, // an RBAC evaluation; keeps nothing
	"RecordSliceabilityClassifiedCtx":            gatedInCache443,
	"SliceabilityLookupCtx":                      gatedInCache443,
	// #398 decline: always returns true on a sensitive read (inert or not), so
	// the decline is never hidden by the flag; only its counter is gated.
	"DeclineSensitivePut": gatedInCache443,
	// #765 — the stamp-gated refresher read: GetNoTouch (no warmth), and the
	// served-cell note only for an accepted cell, under its own cache.Inert check.
	"ServeCellIf": gatedInCache443,
	// --- #854 incremental list cell -------------------------------------------
	// Snapshot catches the cell up with the informer (drains its pending keys
	// into a new generation): identity-free state that mirrors cluster facts,
	// exactly what any reader of the cell must see; it serves no bytes a full
	// fill of the same informer state would not, and Puts nothing.
	"ListCell.Snapshot":      clusterFact443,
	"ResolvedEntry.ListCell": readOnly443,
	"ListCellAnchorable":     readOnly443, // #882 F2: a predicate over the watcher's servability
	"ResolvedEntry.RawLen":   readOnly443, // #854: an arithmetic length, nothing built
	"ListView.AsOf":          readOnly443,
	"ListView.APIVersion":    readOnly443,
	"ListView.Kind":          readOnly443,
	// Items / Raw build their generation's shared slice / envelope once
	// (a per-generation memo of cluster facts).
	"ListView.Items": clusterFact443,
	"ListView.Raw":   clusterFact443,
	// --- side-effecting, gated at the (listed) caller -----------------------
	// #643 — the resolve path's ONE L1 body read (it replaced the direct
	// ResolvedCacheStore.Get): touch=true is the warmth-stamping Get, which each
	// caller turns into touch=false under the flag; the served-cell note inside
	// it is itself gated on cache.Inert (NoteServedCell).
	"ServeCell": gatedAtCaller443,
	// #854 — ServeCell with an accept check before the note; same gating.
	"ServeCellAccept": gatedAtCaller443,
	// #854 / #882 F2 — anchoring registers a cell (BeginListCell, before the
	// fill's listing) and hands it to the store (Anchor): the caller begins one
	// only on a non-inert fill leader, and Anchor / Abandon of a nil fill are
	// no-ops.
	"BeginListCell":                               gatedAtCaller443,
	"ListCellFill.Anchor":                         gatedAtCaller443,
	"ListCellFill.Abandon":                        gatedAtCaller443,
	"NewListCellEntry":                            gatedAtCaller443,
	"ListCell.AttachStore":                        gatedAtCaller443,
	"ListCell.Close":                              gatedAtCaller443,
	"ResolvedEntry.NoteHitter":                    gatedAtCaller443, // representative pool
	"ResolvedCacheStore.ForgetRAFullListConsumer": gatedAtCaller443,
	"AddNavigationDiscoveredGroup":                gatedAtCaller443,
	"BumpExternalSkippedPut":                      gatedAtCaller443, // a Put-decline counter: no decline without a Put
	// --- unreachable under the flag -----------------------------------------
	"DepTracker.ReplayEdgesAsOfWithStates":   unreachableInert443, // seed-memo hit only (SeedResolveMemo is installed by seeds); delegates to the gated ReplayEdgesWithStates
	"SeedResolveMemo.StoreLayeredWithStates": unreachableInert443, // memo installed only by seeds, never on a live/inline ctx
	// The memo's measurement-only would-join counter: only after a memo miss,
	// so only under a memo (seeds and the refresher), never on a live/inline ctx.
	"SeedResolveMemo.BeginProduce": unreachableInert443, "MemoProduce.End": unreachableInert443,
	"MemoProduce.Produced": unreachableInert443,
	// #912 N1 — the memo's Put-gate effects capture / replay: only under a
	// memo (seeds and the refresher), never on a live/inline ctx.
	"WithPutGateEffectsCapture": unreachableInert443, "PutGateCapture.Effects": unreachableInert443,
	"PutGateCapture.Retryable":            unreachableInert443, // #1902: a pure read of the capture's sinks
	"PutGateEffects.Replay":               unreachableInert443,
	"ResourceWatcher.ConfirmResourceType": unreachableInert443, // only when EnsureResourceTypeFor reported added=true (never under the flag)
	// via the package-level discoverGroupResourcesFn seam, invoked only inside
	// lazyRegisterInnerCallPaths (returns at its head under the flag, (c)).
	"DiscoverGroupResources": unreachableInert443,
	// #1646: the memory that the first-login lane shares with the person's own reads. An
	// inert request never has it (withShareOfPerson) and the lane isn't inert. Under the
	// flag only the readers of the ctx run, and find nothing.
	"FirstLoginShareFromContext": readOnly443, "WithoutFirstLoginShare": readOnly443,
	"NoteNestedResolve": readOnly443, "NoteComputationParked": readOnly443, "ShareRun.On": unreachableInert443,
	"FirstLoginShare.Key": unreachableInert443, "FirstLoginShare.Load": unreachableInert443,
	"FirstLoginShare.Begin": unreachableInert443, "ShareRun.Wait": unreachableInert443,
	"ShareRun.Outside": unreachableInert443, "ShareRun.Judge": unreachableInert443,
	"ShareRun.Keep": unreachableInert443, "ShareRun.End": unreachableInert443,
	"ShareRun.Leave": unreachableInert443, "NoteFirstLoginLane": unreachableInert443,
	// --- cluster facts (design (m)) -----------------------------------------
	"GVRFor":     clusterFact443,
	"KindForGVR": clusterFact443,
	// --- telemetry ------------------------------------------------------------
	// #592 — BumpRAFullListUAFBypass was REMOVED from this map rather than
	// renamed. It used to be called from apiref's bypass, on the resolve path.
	// Its replacement (BumpRAFullListUAFCached) is called from INSIDE the two
	// raFullList store Puts, so it is no longer reached from this path at all and
	// a renamed entry would have been flagged stale — correctly.
	"BumpUAFTouched": telemetry443, // request-scoped UAF-touched sink
	// #1730 — the access observed-sink's bump: request-scoped, no store.
	"BumpAccessTouched": telemetry443,
	// #787: an OTLP-collection-time truncation count (a process counter only).
	"NoteSeriesTruncated": telemetry443,
	// #592 — the OBSERVED limb of the raFullList UAF stamp reads the sink that
	// BumpUAFTouched writes. Both are pure reads (nil-receiver-safe, no store,
	// informer, dep or refresher state), strictly weaker than the bump already
	// classified above, so an inert resolve may run them: it changes nothing an
	// inert ctx must not change, and the Put they inform refuses under Inert
	// anyway.
	"UAFTouchedSinkFromContext":  telemetry443,
	"UAFTouchedSink.Count":       telemetry443,
	"RecordApiserverFallthrough": telemetry443,
	// #563 — RecordRefDenied replaces RecordPrewarmRefDenied at the single
	// resourceRef-denial call site: one counter keyed by the resolve's driver
	// (refresher / cohort-seed / prewarm-engine-boot / prewarm-path /
	// background-unattributed / serve) instead of a prewarm-only scalar. Process
	// counters only, no cache/informer/dep/refresher state — same class as the
	// scalar it replaces.
	"RecordRefDenied":       telemetry443,
	"RecordRAFullListServe": telemetry443,
	// #547 — the known-stale substrate gate: a read of the refresher's stamp map
	// plus a process counter (known_stale_read_through_total). It decides a
	// read-through (a MISS), which an inert resolve must take too; it writes no
	// cache, informer, dep or refresher state.
	"KnownStaleReadThrough":                     telemetry443,
	"RecordResolverPluralsHit":                  telemetry443,
	"RecordResolverPluralsMiss":                 telemetry443,
	"PIPStageTimingSink.AccumulateContentServe": telemetry443,
	"PIPStageTimingSink.BeginStage":             telemetry443,
	"PIPStageTimingSink.EndStage":               telemetry443,
	// --- read-only / request-scoped -------------------------------------------
	"AncestorsHeaderValue": readOnly443, "ApistageContentResolveFromContext": readOnly443,
	"ApistageL1Enabled": readOnly443, "ApistagePrewarmFromContext": readOnly443,
	"BackgroundResolveFromContext": readOnly443, "CatalogUnservableTTL": readOnly443,
	"ClientConfigFor": readOnly443, "ComputeKey": readOnly443, "DepGenEpochNow": readOnly443,
	// #710 PR-1 — the single-flight join check (a load of the #375 bucket/floor
	// seq) and the detached fill's deadline (a read of the store's window).
	"ContentCoordinateMovedSince": readOnly443,
	// #765 — the content stamp: pure seq reads/compares.
	"ContentStampCovers": readOnly443, "RefreshTriggerAsOf": readOnly443,
	// #1928 — the age of a content copy, compared and noted on the resolve's own sinks.
	"AcceptContentCopy": readOnly443, "NoteContentAsOf": readOnly443, "CopyAgesFromContext": readOnly443,
	"ContentTypeChanged":         readOnly443, // #1921: a seq compare
	"ViewedRefreshFromContext":   readOnly443, // #799 fix 1: a ctx read
	"DemandRevalidationDeadline": readOnly443,
	// #710 PR-2a — the content-fill admission gate reads the shared ceiling and
	// live-heap sampler (runtime reads, no cache state).
	"AdmissionCeiling": readOnly443, "AdmissionLiveHeapSample": readOnly443,
	// #844 — the external conversion memo's byte budget: the same runtime reads.
	// (The memo itself lives in restactions/api, not here; it stores only a pure
	// function of the bytes an inert resolve's own live fetch returned.)
	"ExternalFetchCacheBudget": readOnly443,
	// The admission predictor's partition count: index keys under rw.mu read.
	"ResourceWatcher.PartitionLen": readOnly443,
	// #710 PR-2b — the D2 stale serve. The sink and the mark are request-scoped
	// reads; NoteIfNoWrite/NoteServedAt write only the request's own sink, after
	// serveStaleWithDebt's cache.Inert check. Commit/Withdraw (the write point)
	// act only on a sink that check let note a stale serve (StaleDerived is
	// false under the flag). The debt goroutines' DebtCleared / publish /
	// re-resolve / evict run only for a debt that check let open.
	"StaleServeSinkFromContext": readOnly443, "StaleServeSink.L1Key": readOnly443,
	"StaleServeSink.ServedAt": readOnly443, "KnownStaleMark": readOnly443,
	// #1321 — the D2 replace's publish gate: the served body (a sink read), the
	// cell's bytes (a stored entry's body, never mutated), whether the key is
	// still owed a push (a map read). SettleStaleOwed clears an owed mark: only
	// finishStaleReplace reaches it, on a debt serveStaleWithDebt's cache.Inert
	// check let open (like PublishRefresh).
	"StaleServeSink.ServedBody": readOnly443, "ResolvedEntry.Raw": readOnly443, "StaleOwed": readOnly443,
	"SettleStaleOwed": unreachableInert443,
	// #930 — reads the dirty-window clock (an atomic pointer load, time.Now by
	// default) to age a known-stale mark; no state is written.
	"DirtyWindowNow": readOnly443,
	// #905 — BeginWrite and NoteDeclaredWrite set flags on the request's own sink, DeclaredWrite reads
	// them: request-scoped, nothing outlives the request (an inert resolve has no
	// sink, and the nil sink answers without state).
	"StaleServeSink.BeginWrite": readOnly443, "StaleServeSink.DeclaredWrite": readOnly443,
	"StaleServeSink.NoteDeclaredWrite": readOnly443,
	"StaleServeSinkForWrite":           readOnly443,
	"HasRefreshSubscriber":             readOnly443, "StaleOwedStatsSnapshot": readOnly443,
	// #710 PR-2b — the customer-triggered-refresh marker: a ctx value (set by the debt
	// lane on its own detached ctx, read by the two admission classifiers).
	"CustomerTriggeredRefreshFromContext": readOnly443, "WithCustomerTriggeredRefresh": readOnly443,
	"StaleServeSink.NoteIfNoWrite": unreachableInert443, "StaleServeSink.NoteServedAt": unreachableInert443,
	"StaleServeSink.Commit": unreachableInert443, "StaleServeSink.Withdraw": unreachableInert443,
	"StaleServeSink.DebtCleared": unreachableInert443, "ResolvedCacheStore.EvictStaleDerived": unreachableInert443,
	"RunRefreshNow": unreachableInert443, "PublishRefresh": unreachableInert443,
	// #740 PR-B — a failed debt refill / dependent replace joins the viewer-gated
	// retry chain: only for a debt serveStaleWithDebt's cache.Inert check let open,
	// or a dependent a committed (non-inert) write point handed over. The wait is
	// the test quiesce's join (quiesceStaleDebts), never on a resolve.
	"StaleRetryFailed": unreachableInert443, "WaitStaleRetryForTest": unreachableInert443,
	// #740 PR-B review — a stale serve joining a PARKED debt resumes its chain
	// (past serveStaleWithDebt's cache.Inert check); an accepted content fill
	// retires a debt (R1) — an inert resolve's Put is never accepted (#443 (a)).
	"StaleRetryResume": unreachableInert443, "StaleRetryEnd": unreachableInert443,
	// Package init wiring (the test-reset quiesce); no resolve reaches it.
	"RegisterStaleServeQuiesce": unreachableInert443,
	// #1062 — the stale-push ledger as the D2 family reads it: its clock and
	// its apistage histogram (pure reads), and the #740 resume's clock restart
	// (only a parked debt's resume reaches it, and an inert resolve never
	// opens a debt: serveStaleWithDebt's Inert check).
	"StalePushNow": readOnly443, "StaleToPushSnapshot": readOnly443, "StaleToPushHistogram.ExpvarValue": readOnly443,
	"RestartStaleServeClock":    unreachableInert443,
	"DepGenStartSeqFromContext": readOnly443, "DepTracker.BeginCapture": readOnly443,
	"DepTracker.EndCapture": readOnly443, "DepTracker.EdgesUnder": readOnly443, "Deps": readOnly443,
	"Disabled": readOnly443, "ExternalTouchedSink.Bump": readOnly443, "RequesterCredentialFor": readOnly443, "ExternalTouchedSink.BumpThirdParty": readOnly443, "ExternalTouchedSink.MarkDeclaredWrite": readOnly443, "ExternalTouchedSink.MarkRequesterIdentity": readOnly443, "ExternalTouchedSink.DeclaredWrite": readOnly443,
	// #1870 — a mark on the resolve's own sink, and a ctx value read.
	"ExternalTouchedSink.MarkCallerMissing": readOnly443, "NoCallerHop": readOnly443,
	// What the refresher leaves out (api/refresh_not_asked.go): the same, a mark and reads.
	"ExternalTouchedSink.MarkNotAsked": readOnly443, "ExternalTouchedSink.NotAsked": readOnly443,
	"BackgroundResolveOriginFromContext": readOnly443,
	"ExternalTouchedSinkFromContext":     readOnly443, "ExtractAPIServerGroupFromTemplatedPath": readOnly443,
	"FallthroughScope": readOnly443, "FullListIsEmpty": readOnly443, "Global": readOnly443,
	// #988 — pure ctx value read / stamp of the fall-through reason the wire
	// counter labels a LIST with: no cache state is written.
	"FallthroughReasonOf": readOnly443, "WithFallthroughReason": readOnly443,
	"GoSliceFullList": readOnly443, "HashExtras": readOnly443, "SourcePagination": readOnly443, "IdentityClass.String": readOnly443,
	"Inert": readOnly443, "InformerOnlyReadsFromContext": readOnly443, "InternalEndpointFromContext": readOnly443,
	// #1334 — the apiserver's group rule over (username, groups): a pure function.
	"Authenticated": readOnly443,
	// #561 removed "WithInformerOnlyReads" from this table when it deleted
	// #403's informer-only UAF pre-check read. #594 PUTS IT BACK, for a
	// different read on the same path: apiref.DeclaresExternalEndpoint, the
	// boot seed's cost-class probe (seed_widget_cost_class.go).
	//
	// readOnly443 is the correct class and the classification is the point of
	// the exercise, so state it rather than assert it: the symbol is a CTX
	// BUILDER. It returns a derived context and touches no cache, informer, dep
	// or refresher state, so nothing it does outlives the request — which is
	// exactly readOnly443's definition. The read it enables is likewise pure:
	// DeclaresExternalEndpoint does an objects.Get and a type conversion, Puts
	// nothing, records no dep edge, and its ONLY consumer is a sort key. Under
	// cache.Inert the probe simply answers false and the seed keeps its
	// pre-#594 first-nav order, so there is no side effect for the flag to gate.
	"WithInformerOnlyReads": readOnly443,
	// #615 — branch E reads the #574 impersonated-dial marker to decide whether
	// its SA-endpoint dial must impersonate the cohort: a ctx value read, no
	// state written. An inert (live, inline) resolve never carries the marker.
	"ImpersonatedDialFromContext":   readOnly443,
	"InternalRESTConfigFromContext": readOnly443, "IsResolverGVRHit": readOnly443, "IsResolverPluralsHit": readOnly443,
	"IsStructurallyNonSliceable": readOnly443, "L1KeyFromContext": readOnly443, "LayeredSourcesMark": readOnly443,
	"LayeredSourcesSince": readOnly443, "LiveRBACSnapshot": readOnly443, "NestedCallDepthFromContext": readOnly443,
	"NestedCallMaxDepth": readOnly443, "NestedResolveAncestorPresent": readOnly443,
	"PIPStageTimingSinkFrom": readOnly443, "ParseAPIServerDiscoveryPath": readOnly443, "ParseAPIServerDiscoveryGroup": readOnly443,
	"ParseAPIServerDiscoveryRoot": readOnly443, "ParseAPIServerListDepSkeleton": readOnly443,
	"ParseAPIServerPathToDep": readOnly443, "ParseAPIServerPathToGVR": readOnly443, "PrewarmEnabled": readOnly443,
	// #504 — the read-set skeleton sibling and its three-state name. Both are
	// PURE: a string in, a value out, no cache/informer/dep/refresher state and
	// nothing that outlives the request. Classified next to the sibling parsers
	// above (ParseAPIServerListDepSkeleton in particular) because they share the
	// skeletonizer and differ only in policy.
	"ReadSetSkeleton": readOnly443, "NameKind.IsSingleObject": readOnly443,
	// #1617 — the collapsed-render siblings: strings in, a value out (a
	// validated namespace, or the skeleton's row with it applied); no
	// cache/informer/dep/refresher state, nothing that outlives the request.
	"ReadSetFromCollapsed": readOnly443, "RenderedNamespace": readOnly443,
	"PrewarmIterSerialFromContext": readOnly443,
	// #563 — pure ctx classification (which driver is resolving); reads three
	// context values and returns a constant string. It SUBSUMES
	// PrewarmPathFromContext, which was listed here for the resourcesrefs denial
	// gate and has no resolve-path caller any more: the prewarm-vs-background
	// question now has one answer, inside the cache package, so the resolver
	// cannot drift out of half of it again (which is #563 itself). The stale-entry
	// half of this census is what required removing the row.
	"RefDenialOrigin": readOnly443,
	// #903 — "is this a customer's own request?" for the write refusal and the
	// self-loopback header: RefDenialOrigin plus two more ctx values (the #547
	// demand revalidation, the background hop). Pure ctx reads.
	"NonCustomerWriteOrigin": readOnly443,
	// AUDIT-4 (audit#22) — "does this resolve have a requester?" for a stage's
	// audit record (stage_audit.go stageRecorded): every non-customer origin
	// NonCustomerWriteOrigin reads, walked in its order. Pure ctx reads.
	"EachNonCustomerOrigin": readOnly443,
	// #608 — the validator's transport pick reads the set-once process SA
	// *rest.Config (an RLock + pointer read, no state written), and the stage
	// wrap only builds an error value. Neither outlives the request.
	"ProcessSARestConfig": readOnly443, "WrapResolveStage": readOnly443,
	"RAFullListKeyInputs": readOnly443, "RefreshTriggerGVRFromContext": readOnly443, "RefreshTriggerHas": readOnly443,
	"ReplayRAFullListSlices": readOnly443, "ResolvedCache": readOnly443, "ResolvedCacheEnabled": readOnly443,
	"ResolvedCacheStore.CaptureGen": readOnly443, "ResolvedCacheStore.GetNoTouch": readOnly443,
	// #711 — the expected-deny log dedupe asks whether the cell's key is
	// resident: an index lookup under c.mu, no LRU touch, no warmth stamp. An
	// inert resolve never reaches it (expectedDenyLevel returns first).
	"ResolvedCacheStore.Has":    readOnly443,
	"ResourceWatcher.GetObject": readOnly443, "ResourceWatcher.LiveObject": readOnly443, "ResourceWatcher.IsMetadataOnly": readOnly443,
	"ResourceWatcher.IsPassthrough": readOnly443, "ResourceWatcher.IsServable": readOnly443,
	"ResourceWatcher.IsSynced": readOnly443, "ResourceWatcher.ListObjectsServable": readOnly443,
	// #578 — the zero-decode twin of ListObjectsServable: the SAME four-conjunct
	// servability gate, the same indexer partition, returning the per-item JSON
	// the indexer already holds instead of decoded maps. Identical class to the
	// method it mirrors.
	"ResourceWatcher.ListRawServable": readOnly443,
	// #578 — memoises a PURE FUNCTION of the entry's own RawJSON (the parsed LIST
	// items) onto the entry, plus three process counters. It touches NO cache,
	// informer, dep or refresher state: it cannot resurrect, create, register or
	// evict anything, and it never changes what a Get returns — only whether the
	// items had to be re-derived. Classified read-only on that basis; if a future
	// edit gives it a real side effect this classification must change with it.
	"ResolvedEntry.EnsureItems":                     readOnly443,
	"ResourceWatcher.ListServableEnvelopeJSONWhere": readOnly443 /* #618: ListServableEnvelopeJSON + a pure read-only predicate */, "ResourceWatcher.ServabilitySnapshotFor": readOnly443,
	"ResourceWatcher.WaitForGVRSync": readOnly443,
	// The note that a type could not be read (cache/unreadable_note.go): one bit on the
	// informer copy, about the cluster and nobody in it. It decides whether a later read
	// waits for the informer, never what the read answers.
	"ResourceWatcher.UnreadableNoteFor": readOnly443, "UnreadableNote.Holds": readOnly443,
	"UnreadableNote.Set": clusterFact443, "UnreadableNote.Clear": clusterFact443,
	// #1959 — after a watch error SecretsCacheServable may schedule the rebuild of
	// the Secrets snapshot from its own informer, as any Secrets event does: nothing
	// of the request, and no L1, dep or refresher state.
	// SecretsCurrent does the same, under the same condition (secrets_watch_stream.go).
	"SecretsCacheNamespace": readOnly443, "SecretsCacheServable": readOnly443, "SecretsCurrent": readOnly443, "SecretsSnapshotLoad": readOnly443,
	"SeedResolveMemo.Key": readOnly443, "SeedResolveMemo.LoadLayeredWithStates": readOnly443, "DepTracker.EdgeNarrowStates": readOnly443, "DepTracker.EdgeNarrowStatesCtx": readOnly443,
	"SeedResolveMemoFromContext": readOnly443, "ServeWatcherFromContext": readOnly443,
	"ServiceAccountDialFromContext": readOnly443, "SliceShapeHash": readOnly443,
	"SliceabilityShapeKnownNegative": readOnly443, "StageErrorSink.Bump": readOnly443, "StageErrorSink.BumpErr": readOnly443, "StageErrorSink.BumpDegraded": readOnly443, "StageErrorSink.BumpStatus": readOnly443, "StageErrorSink.BumpCertain": readOnly443,
	"StageErrorSinkFromContext": readOnly443, "WithApistageContentResolve": readOnly443,
	// #681: the per-identity forbidden sibling of StageErrorSink — per-resolve
	// counters on a ctx-carried sink (nil, a no-op, where none is installed).
	// Same classification as StageErrorSink.Bump.
	"PerIdentityForbiddenSink.BumpStage": readOnly443, "PerIdentityForbiddenSink.BumpExternal": readOnly443, "PerIdentityForbiddenSink.BumpRefused": readOnly443,
	"PerIdentityForbiddenSinkFromContext": readOnly443,
	// #1080: the dep worker's objAbsent probe of the process watcher — an
	// indexer read under the watcher's read lock; it never registers a GVR.
	"WatchedAbsent": readOnly443,
	// #1882 — WatchedAbsent of a RESTAction: one read of the watcher's indexer under
	// its lock; it registers no informer and counts nothing. The notes it prunes are
	// api state, and a dry run never gets to them (followsEndpointRef, TestIssue1882_L8).
	"RESTActionGone": readOnly443,
	// #1882 — a question to two watched types; the fact kept per stored CRD or
	// APIService mirrors that object and names nobody.
	"InstallStateOf": clusterFact443, "NameStateOf": clusterFact443,
	// Can the two types be asked now, and is this resolve a renewal: both only read.
	"InstallsInterrupted": readOnly443, "DemandRevalidationFromContext": readOnly443,
	// #1896 — the same two types' facts, as the API server's discovery documents.
	"DiscoveryGroups": clusterFact443, "DiscoveryGroup": clusterFact443, "DiscoveryResources": clusterFact443,
	// The same two types, as the API server's OpenAPI document of a version: one copy for everybody.
	"OpenAPIDocument": clusterFact443, "ParseAPIServerOpenAPIPath": readOnly443,
	// #1882 — they refuse an inert ctx: a dry run records no edge and starts no informer.
	"ResourceWatcher.RegisterIfInstalled": gatedInCache443,
	"DepTracker.RecordInstall":            gatedInCache443,
	"DepTracker.RecordNameState":          gatedInCache443,
	"DepTracker.RecordDiscovery":          gatedInCache443,
	"DepTracker.RecordOpenAPI":            gatedInCache443,
	"ResourceWatcher.WatchInstalls":       gatedInCache443,
	"WithContentDepGenSink":               readOnly443, "WithL1KeyContextFromEpoch": readOnly443,
	"WithNestedCallDepth": readOnly443, "WithNestedResolveAncestor": readOnly443, "WithServiceAccountDialValue": readOnly443,
	// #398 (#440): a pure GVR classifier and the request-scoped sensitive-touched sink.
	"IsSensitiveResource": readOnly443, "SensitiveTouchedSink.Bump": readOnly443,
	"SensitiveTouchedSink.Count": readOnly443, "SensitiveTouchedSinkFromContext": readOnly443,
	"WithSensitiveTouchedSink": readOnly443,
	// #684 — the raFullList cell's own #681 Put gate. WithChildPutGateSinks is a
	// ctx builder installing request-scoped sinks (their bumps forward to the
	// enclosing request-scoped sinks only); PutGateVerdict (#912 re-review: the
	// shared verdict, which reads DenialOnly / GenuineExternal inside the cache
	// package) and PutVerdict.Permanent are pure reads of them. None touches
	// cache, informer, dep or refresher state.
	"WithChildPutGateSinks": readOnly443, "PutGateVerdict": readOnly443,
	"PutVerdict.Permanent": readOnly443, "PutVerdict.Store": readOnly443, "PutVerdict.Reason": readOnly443,
	"PutVerdict.DenialOnly": readOnly443,
	// The denial-only Put counter: a process counter, reached only after a
	// PutRAFullListIfGen that STORED (which refuses under the flag).
	"RecordDenialOnlyPut": telemetry443,
}

// callerAllow443: for each gatedAtCaller symbol, the "<file>:<func>" sites
// allowed to use it. Each listed function must contain a cache.Inert check.
var callerAllow443 = map[string][]string{
	"ServeCell":                {"ra_full_list.go:raFullListServe"},
	"ServeCellAccept":          {"apistage.go:apistageContentServeAttempt", "apistage_stale_debt.go:serveStaleWithDebt"},
	"BeginListCell":            {"apistage.go:apistageContentServeAttempt"},
	"ListCellFill.Anchor":      {"apistage.go:apistageContentServeAttempt"},
	"ListCellFill.Abandon":     {"apistage.go:apistageContentServeAttempt"},
	"NewListCellEntry":         {"apistage.go:apistageContentServeAttempt"},
	"ListCell.AttachStore":     {"apistage.go:apistageContentServeAttempt"},
	"ListCell.Close":           {"apistage.go:apistageContentServeAttempt"},
	"ResolvedEntry.NoteHitter": {"ra_full_list.go:raFullListServe"},
	"ResolvedCacheStore.ForgetRAFullListConsumer": {"ra_full_list.go:raFullListServe"},
	"AddNavigationDiscoveredGroup":                {"resolve.go:lazyRegisterInnerCallPaths", "resolve.go:registerAnsweredCall"},
	"BumpExternalSkippedPut":                      {"ra_full_list.go:raFullListPermanentDecline"},
}

// goAllow443: every `go` statement on the resolve path, by "<file>:<func>",
// and whether its enclosing function must carry a cache.Inert check.
var goAllow443 = map[string]bool{
	"nested_resolve_bound.go:waitForReleaseOrCtx":       false, // cond.Broadcast on ctx.Done: no cache access
	"apistage_fill_admission.go:waitLocked":             false, // #710 PR-2a: cond.Broadcast on ctx.Done: no cache access
	"apistage_stale_debt.go:serveStaleWithDebt":         true,  // #710 PR-2b: starts a debt's refill only past its cache.Inert check
	"apistage_stale_debt.go:goReplaceStaleDependent":    false, // #710 PR-2b: a committed dependent's replace + push; only past serveStaleWithDebt's Inert check
	"apistage_stale_debt.go:ensureStaleOverdueScanner":  false, // #710 PR-2b: once-per-process overdue ticker (counters + one WARN)
	"apistage_stale_debt.go:joinStaleDebts":             false, // #1033 review: test joins only; waits staleDebtWG and closes a channel, no cache access
	"external_fetch_flight.go:start":                    false, // #1320: the shared external READ's request on the wire. Its ctx is pagebudget.Detach(the reader that started it) + its own cancel (the last waiter leaving ends it): every value kept, the inert flag included; an inert read carries cache.InertHeader in its headers and cache.Inert in its key, so it never shares a non-inert request. Egress only; no cache, informer, dep or refresher state
	"informer_dispatch_metrics.go:startDispatchSummary": false, // once-per-process summary log ticker
	"informer_serve.go:startObjectsGetSummary":          false, // once-per-process summary log ticker
	"sign_in_now.go:ask":                                false, // #1970: one person's own Secrets for GET /refreshes without a query; middleware.RefreshesAuth is the one caller of CheckSignInNow, no resolve reaches it. Its ctx is Background with a deadline, because later questions share the read: no inert flag, and none to lose. It reads the Secrets snapshot and the apiserver; no cache, informer, dep or refresher state is written
}

func symName443(obj *types.Func) string {
	name := obj.Name()
	if sig, _ := obj.Type().(*types.Signature); sig != nil && sig.Recv() != nil {
		rt := sig.Recv().Type()
		if pt, ok := rt.(*types.Pointer); ok {
			rt = pt.Elem()
		}
		if nt, ok := rt.(*types.Named); ok {
			name = nt.Obj().Name() + "." + name
		}
	}
	return name
}

func containsInert443(info *types.Info, body ast.Node) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			var id *ast.Ident
			switch f := call.Fun.(type) {
			case *ast.SelectorExpr:
				id = f.Sel
			case *ast.Ident:
				id = f
			}
			if id != nil && id.Name == "Inert" {
				if obj, ok := info.Uses[id].(*types.Func); ok && obj.Pkg() != nil && obj.Pkg().Path() == cachePkgPath443 {
					found = true
				}
			}
		}
		return !found
	})
	return found
}

func TestS443_InertEnumerationGuard(t *testing.T) {
	cfg := &packages.Config{
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedSyntax |
			packages.NeedTypes | packages.NeedTypesInfo,
		Dir: "../../..",
	}
	pkgs, err := packages.Load(cfg,
		"./internal/resolvers/...", "./internal/objects/...", "./internal/handlers/dispatchers", "./internal/cache")
	if err != nil {
		t.Fatalf("packages.Load: %v", err)
	}

	// (2) the cache package's own gated functions.
	gatedBody := map[string]bool{}
	for _, p := range pkgs {
		if p.PkgPath != cachePkgPath443 {
			continue
		}
		for _, f := range p.Syntax {
			for _, d := range f.Decls {
				fn, ok := d.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				obj, ok := p.TypesInfo.Defs[fn.Name].(*types.Func)
				if !ok {
					continue
				}
				gatedBody[symName443(obj)] = containsInert443(p.TypesInfo, fn.Body)
			}
		}
	}

	used := map[string][]string{} // symbol → "<file>:<func>" sites
	inertFuncs := map[string]bool{}
	var gos []string
	for _, p := range pkgs {
		for _, e := range p.Errors {
			t.Fatalf("load %s: %v", p.PkgPath, e)
		}
		if p.PkgPath == cachePkgPath443 {
			continue
		}
		for _, f := range p.Syntax {
			base := filepath.Base(p.Fset.Position(f.Pos()).Filename)
			if strings.HasSuffix(base, "_test.go") {
				continue
			}
			if strings.HasSuffix(p.PkgPath, "/handlers/dispatchers") && base != "nested_call.go" {
				continue
			}
			for _, d := range f.Decls {
				// Package-level var initializers count as uses too: a seam such
				// as `var x = cache.Foo` is a reference the guard must classify.
				if gd, ok := d.(*ast.GenDecl); ok {
					ast.Inspect(gd, func(n ast.Node) bool {
						if x, ok := n.(*ast.SelectorExpr); ok {
							if obj, ok := p.TypesInfo.Uses[x.Sel].(*types.Func); ok && obj.Pkg() != nil && obj.Pkg().Path() == cachePkgPath443 {
								s := symName443(obj)
								used[s] = append(used[s], base+":<package var>")
							}
						}
						return true
					})
					continue
				}
				fn, ok := d.(*ast.FuncDecl)
				if !ok || fn.Body == nil || strings.HasSuffix(fn.Name.Name, "ForTest") {
					continue
				}
				where := base + ":" + fn.Name.Name
				if containsInert443(p.TypesInfo, fn.Body) {
					inertFuncs[where] = true
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					switch x := n.(type) {
					case *ast.SelectorExpr:
						if obj, ok := p.TypesInfo.Uses[x.Sel].(*types.Func); ok && obj.Pkg() != nil && obj.Pkg().Path() == cachePkgPath443 {
							s := symName443(obj)
							used[s] = append(used[s], where)
						}
					case *ast.GoStmt:
						gos = append(gos, where+" @ "+p.Fset.Position(x.Pos()).String())
					}
					return true
				})
			}
		}
	}

	var syms []string
	for s := range used {
		syms = append(syms, s)
	}
	sort.Strings(syms)
	if len(syms) < 50 {
		t.Fatalf("the guard saw only %d cache symbols — the type-check scope is wrong (the arm cannot fail)", len(syms))
	}
	for _, s := range syms {
		class, ok := cacheAllow443[s]
		if !ok {
			t.Errorf("cache.%s is used on the resolve path (%v) but is not classified in cacheAllow443: "+
				"classify it, and if it has a side effect gate it on cache.Inert", s, used[s])
			continue
		}
		switch class {
		case gatedInCache443:
			if !gatedBody[s] {
				t.Errorf("cache.%s is classed gatedInCache but its body has no cache.Inert check", s)
			}
		case gatedAtCaller443:
			allowed := map[string]bool{}
			for _, w := range callerAllow443[s] {
				allowed[w] = true
			}
			for _, w := range used[s] {
				if !allowed[w] {
					t.Errorf("cache.%s (ctx-less side effect) used in %s, which is not an allowed caller", s, w)
				} else if !inertFuncs[w] {
					t.Errorf("cache.%s is used in %s, which no longer contains a cache.Inert check", s, w)
				}
			}
		}
	}
	for s := range cacheAllow443 {
		if _, ok := used[s]; !ok {
			t.Errorf("stale cacheAllow443 entry %q: not used on the resolve path any more — remove it", s)
		}
	}

	seenGo := map[string]bool{}
	for _, g := range gos {
		key := g[:strings.Index(g, " @ ")]
		needsInert, ok := goAllow443[key]
		if !ok {
			t.Errorf("goroutine on the resolve path not in goAllow443: %s — a goroutine can drop the inert flag "+
				"(context.TODO/Background or a detached ctx); review it and list it", g)
			continue
		}
		seenGo[key] = true
		if needsInert && !inertFuncs[key] {
			t.Errorf("goroutine %s is listed as gated, but %s no longer contains a cache.Inert check", g, key)
		}
	}
	for k := range goAllow443 {
		if !seenGo[k] {
			t.Errorf("stale goAllow443 entry %q", k)
		}
	}
}
