// uaf_shortttl.go — the userAccessFilter (UAF) cache posture: the #561 class
// rule (current), the 1.12.3 A-1 blanket Put-decline it replaces, and the
// #118 (d) short-TTL cap, which #1651 removed (the file name is historical).
//
// ============================== #561 ====================================
// CURRENT POSTURE (read this first). A userAccessFilter narrows a body PER
// REQUESTER. Whether that body may be cached depends entirely on whether the
// cache key can tell two requesters apart:
//
//   IDENTITY-BOUND classes (restactions, widgets, raFullList) — CACHED.
//       ComputeKey writes an identity segment folding the first-match
//       BindingUID, the requester's full SubjectBindingSet digest (#423) and
//       the RBAC sub-generation. Two requesters served DIFFERENT narrowed
//       bodies necessarily hold different binding sets, so they occupy
//       different cells. The narrowing a userAccessFilter performs is a pure
//       per-object RBAC verdict — the CRD schema admits only group / resource /
//       resourcesFrom / nameFrom / namespaceFrom / verb, and the two *From
//       fields are JQ paths over each RETURNED object, never over the requester
//       — so equal binding sets give equal verdicts and byte-identical bodies.
//       #588's falsifier could not construct a counterexample; the A-1
//       cross-user arms show it end to end.
//
//   IDENTITY-FREE classes (widgetContent) — DECLINED, unchanged.
//       The key folds NO identity by construction, so ONE cell is shared by
//       EVERY requester and #423 separates nothing. A narrowed body here is an
//       unconditional cross-tenant leak that no key work short of making the
//       class identity-bound can fix. (apistage is identity-free too but never
//       reaches this gate: it stores the SA-maximal UN-narrowed set and re-gates
//       at serve — apistage.go's #58 note.)
//
// WHAT KEEPS THESE CELLS FRESH (#1651). An identity-bound UAF cell holds ONE
// requester's correctly-narrowed rows, so it cannot leak. It could go stale
// only through an RBAC change the key does not see, and each such change now
// rotates the key or dirties the cell (see the #1651 section below), so the
// cell lives the standard store lifetime and is kept warm like any other
// identity-bound cell. Every Put site that can write a narrowed body stamps
// inputs.HasUAF — from the DECLARATION where the RESTAction CR is in hand, and
// from the OBSERVED sink where it is not (a widget's declaration sits frames
// below; a nested RA→RA chain has none at the top). HasUAF selects no TTL; it
// drives the identity-free decline and the cached-UAF acceptance counter.
//
// ================== 1.12.3 — A-1, THE SUPERSEDED POSTURE ================
// WHAT THIS USED TO SAY, kept because the reasoning is the reason #561 was
// possible to get wrong twice: "as of 1.12.3, NOTHING WHOSE BODY WAS NARROWED
// BY A userAccessFilter IS CACHED — in any class."
//
// That was written against the PRE-#423 key, and its worked example is two users
// who share a first-match binding and therefore derive an IDENTICAL key: one CRB
// granting the group they are both in, divergent per-namespace RoleBindings. The
// hit path writes entry.RawJSON verbatim with no re-narrowing, so the second
// user was served the first user's rows within any TTL. A short TTL shortens a
// cross-tenant leak; it does not close one — which is why A-1 declined the Put
// outright rather than capping it.
//
// #423 then folded SubjectBindingSet into the identity segment and those two
// users stopped colliding. The decline outlived its reason by six months, and
// the cost was the whole portal: every data grid uncached, therefore
// unsubscribable, therefore unable to live-refresh — measured at p95 1,814ms
// uncached against 166ms cached, 44% of calls (#561).
//
// TWO SIGNALS, because one was not enough (R-1), and both are still read. The
// first cut gated on the DECLARATION — "does the RESTAction being dispatched
// declare a UAF stage?" — and that closed the direct /call on the RA while
// leaving open the path the portal actually renders. Widgets fold the apiRef'd
// RA's refiltered rows into their OWN status.widgetData (widgets/resolve.go),
// and the declaring CR sits several resolver frames below the widget the
// dispatcher holds, so the declaration predicate saw nothing there. Live
// measurement settled it: 66 widgets apiRef a UAF RA, and the widgets cell
// served 298,064 hits against 365 misses over 5d7h. So the gate also consults
// an OBSERVED signal, cache.UAFTouchedSink, bumped where the refilter actually
// runs and therefore blind to how far away the declaration is. Since #561 those
// two signals feed the TTL stamp on the identity-bound classes and the decline
// on the identity-free one.
//
// THE CARRIERS: restactions (dispatch, refresher, seed), widgets (dispatch,
// seed), widgetContent (walker populate + pagination drain), raFullList (serve
// + populate at raFullListServe — #592).
//
// #592 CLOSED THE RESIDUAL #561 LEFT HERE. This paragraph used to read: "raFull-
// ListServe still bypasses the whole RAFullList layer for a declaring RA, by its
// own predicate rather than through this gate ... lifting that bypass is a
// separate change to a separate mechanism and is not in this one." It was the
// right scoping call for #561 and the wrong thing to leave standing for a
// release: the bypass was a SECOND mechanism implementing a posture this file
// had already retired, so the class rule above said "raFullList — CACHED" while
// the carrier refused every UAF RA before deriving a key.
//
// That cost the 4a accelerator on exactly the population #561 is about. A
// UAF-backed paginated grid never pinned a full list, so every page was a fresh
// unpaginated resolve, its first paint was cold (against the zero-cold-
// navigations requirement), and seedRAFullListForWidget was a no-op for it —
// while #561 had just re-enabled that seed path for the same widgets. Measured
// on 057: 31 RESTActions declare a userAccessFilter, 35,328 bypasses.
//
// raFullList now takes the identical treatment as every other identity-bound
// carrier: the cell is cached, the serve path stamps HasUAF (declared limb from
// the RA in hand, observed limb from the UAFTouchedSink delta across the
// unpaginated resolve), and both store Puts write it under the
// standard store lifetime (the #118 (d) cap derivation is gone, #1651).
//
// SCOPE: exactly the RAs whose output is per-requester narrowed
// (RESTAction.HasUserAccessFilterStage — the ONE predicate, on the API type,
// shared by the dispatchers and apiref packages). Every non-UAF RA is
// byte-identical to before.
//
// R-d-4 SITE MAP — the complete `ResolvedEntry{` Put enumeration and WHY each
// site is or is not in scope (reasoned, not missed). Since #561 every
// identity-bound site STAMPS HasUAF (and, since #1651, sets no TTLOverride); the identity-free
// widgetContent site still DECLINES.
//
// IN SCOPE — the restactions sites:
//   - restactions.go       — customer dispatch Put. Stamps HasUAF from the
//                            declaration before the Put chain and from the sink
//                            at the Put (the nested-RA case).
//   - resolve_populate.go  — refresher re-Put (CreatedAt-slides on every
//                            data-plane refresh; the C-118-6 crux site). It has
//                            no RESTAction CR, so it carries the stored HasUAF
//                            forward and re-stamps from its own re-resolve sink.
//   - phase1_pip_seed.go seedOneRestaction — boot-seed Put. #561 removed its
//                            pre-resolve SKIP (which existed only because the
//                            Put that followed was certain to be declined) and
//                            kept the stamp.
//
// IN SCOPE SINCE #561 — the widgets sites, which hold the same narrowed rows:
//   - widgets.go           — customer dispatch Put.
//   - phase1_pip_seed.go seedOneWidget — boot seed. #561 also deleted the #403
//                            pre-resolve skip here; the widgets it skipped are
//                            exactly the composition-data grids whose cold cost
//                            #561 is about.
//   Both stamp HasUAF from the SINK, because a widget CR declares no
//   userAccessFilter of its own.
//
// STILL DECLINED — the identity-free sites, which reach the decline by TWO
// different routes. Worth stating precisely, because an earlier version of this
// map implied one route and the imprecision is how stale waivers start:
//   - widget_content.go populateWidgetContentL1 — the shared envelope. It does
//                            NOT call the shared gate; it reads
//                            UAFTouchedSinkFromContext INLINE and bumps the
//                            widget-family counter itself, as the third sibling
//                            of its stage-error and external-touched gates.
//                            Reached from both widgetContent Put paths
//                            (phase1_walk.go, iterateApiRefPages), whose sink
//                            set comes from the one withWidgetContentPutSinks
//                            helper (#450). So a change to uafDeclineReason
//                            does not move this site — mutate the inline gate
//                            to test it.
//   - resolve_populate.go, for a widgetContent cell — the refresher re-Put DOES
//                            route through the shared rule (isWidgetClass →
//                            declineWidgetUAFPut), so this is the live path on
//                            which the identity-free carve-out above is
//                            load-bearing.
//
// OUT OF SCOPE BY DESIGN:
//   - apistage.go / cluster_list.go — CacheEntryClassApistage, keyed by
//     contentKeyInputs(gvr, ns, name): IDENTITY-FREE shared substrate, the raw
//     pre-refilter apiserver envelope. Its staleness is DATA-plane (an informer
//     dirty-mark on the watched GVR invalidates it), NOT RBAC-refilter-output
//     staleness. It carries NO BindingUID and NO per-user refilter output. Both
//     already self-stamp the CATALOG_UNSERVABLE data-plane override.
//   - (partial_result_ttl.go — the bounded-partial writer this map used to list
//     was RETIRED in 1.12.6 C9; the stage-error branch is a bare decline again.)
//
// THE LESSON, recorded twice over so the next reader does not repeat it: a
// comment of the form "X can no longer REACH this Put" is a stale-waiver smell.
// It was wrong about which CLASS carries UAF output (the pre-1.12.3 text said
// widgets never did; widgets/resolve.go says otherwise and it was the hot
// carrier), and it was wrong about the decline outliving #423. Check such a
// claim against the code before trusting it, and prefer a stamp that is correct
// either way to a waiver that rests on a gate.
//
// ====================== #1651 — the #118 (d) TTL cap is gone ============
// #118 (d) stamped a 300 s TTLOverride (UAF_RESOLVED_TTL_SECONDS) on every
// UAF-bearing cell as an INTERIM stopgap for "an out-of-band RBAC change makes
// that requester's own view wrong with nothing to evict it", and excluded
// TTLOverride cells from proactive keep-warm. Owner ruling 2026-11-29 (#1651):
// the stopgap is no longer load-bearing, because each way a UAF cell can go
// stale is covered by a mechanism that does not depend on a clock:
//
//   - binding grant or revoke  — the per-subject RBAC sub-generation bumps for
//     every matched subject (rbac_subgen.go, #118 (c), #1443); it is folded into
//     the key, so the key rotates and the old cell is never looked up again.
//   - Role / ClusterRole rule change — onRoleUpdated → onRoleRulesChanged
//     (bindings_by_gvr_delta.go) bumps the sub-generation of every subject bound
//     to that role, and bumps when in doubt.
//   - listed-object data change — the edge-3 recorder plus recordWidgetDeps mark
//     the cell dirty, on refresh too (#1642).
//   - a role edit before the bindings index is ready — onRoleUpdated returns early
//     then, but the #682 note makes the ready transition rotate every identity's
//     key once (rbac_subgen_epoch.go). A UAF cell can be Put in that window (the
//     store admits writes from the complete RBAC snapshot, before the index is
//     marked ready) and it does not outlive such an edit.
//
// So the UAF cells take the normal store lifetime and the same proactive
// keep-warm as every other identity-bound cell. The sites still stamp HasUAF
// (above) and carry a `scope-waiver:TTLOverride:` annotation saying so, which
// keeps scripts/check_resolved_entry_put_sites.sh's every-site-decides rule
// intact. The other TTLOverride users keep their own bound AND their keep-warm
// exclusion, decided from their own reasons: the catalog-unservable backstop
// (apistage/cluster_list) and the external-widget TTL (external_ttl.go) use the
// bound AS their freshness mechanism, and a keep-warm refresh would reset
// CreatedAt and defeat it.

package dispatchers

import (
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

// restactionHasUAFStage reports whether any api-step of cr declares a
// userAccessFilter (the per-object refilter contract the resolved key is blind
// to). It is a thin package-local alias for the ONE predicate on the API type,
// RESTAction.HasUserAccessFilterStage — 1.12.3 moved the body there because the
// apiref package needs the SAME predicate for the raFullList bypass and a second
// copy could drift (#64 anti-shadow-drift). Nil cr, nil api-step elements and a
// nil UserAccessFilter are guarded by the method. This is a general per-entry
// predicate ("the entry's RA has a UAF stage"), NOT a per-resource special-case
// (feedback_no_special_cases): it keys on the presence of the UAF contract
// itself, uniform across every RA.
func restactionHasUAFStage(cr *templatesv1.RESTAction) bool {
	return cr.HasUserAccessFilterStage()
}

// UAF decline reasons — the two INDEPENDENT signals that a resolved body is
// narrowed per requester. Either one is sufficient to decline; they are kept
// distinct so a log line and a test can say WHICH fired.
const (
	// uafDeclineDeclared — the entry's own RESTAction declares a userAccessFilter
	// stage (inputs.HasUAF, stamped from RESTAction.HasUserAccessFilterStage).
	// Available PRE-resolve, which is what lets the boot seed skip the fan-out.
	uafDeclineDeclared = "declared"
	// uafDeclineObserved — the resolve under this context was MARKED as
	// userAccessFilter-narrowed (UAFTouchedSink). Necessarily post-resolve, but
	// TRANSITIVE and declaration-blind, so it reaches shapes the declaration
	// cannot see from the Put site's own frame.
	//
	// WHAT IT REACHES depends on where the bumps are. There are two:
	//   - a widget whose apiRef'd RA declares the UAF several resolver frames
	//     down (the R-1 hot carrier) — covered by apiref.Resolve's declaration
	//     bump, and by the refilter's own bump when that RA's refilter runs;
	//   - a non-UAF RA that NESTS a UAF one IN-PROCESS (a direct apiserver path
	//     with `resolve: true`) — covered by the refilter's execution-based
	//     bump (applyUserAccessFilterOnPig, present since 1.12.3), which fires
	//     under the outer resolve's ctx when the child's refilter runs. The
	//     declaration bump cannot see this case, because it inspects the RA the
	//     apiRef names and that one declares nothing (asserted by
	//     TestM1_DeclarationLimbIsBlindToNestedUAFChild, apiref package).
	//     TestA4_RefilterBumpsUAFTouchedSink pins that a refilter run marks the
	//     ctx it runs under; no arm drives the nested in-process case.
	// NOT reached: a non-UAF RA that reaches a UAF child through an HTTP
	// SELF-LOOPBACK (a named snowplow endpoint calling /call). The child is a
	// separate request and bumps only its own sink, so this reason never fires
	// for the outer cell. That Put is declined by the external-touched verdict
	// (cache.PutGateVerdict) instead, for a widget that opts into
	// krateo.io/external-cache-ttl-seconds too: the self-loopback carries the
	// requester's bearer, so it is not a third-party touch (#1221).
	// Read this constant as "something marked the resolve", never as "every
	// narrowed shape is marked".
	uafDeclineObserved = "observed_refilter"
)

// uafDeclineReason is the SINGLE derivation of "must this Put be skipped?",
// shared by every class. It returns "" when the Put may proceed, else the
// reason constant.
//
// TWO SIGNALS, BOTH LOAD-BEARING, NEITHER REDUNDANT (R-1). The declaration is
// the only signal available BEFORE a resolve, so it is what lets the seed skip
// work; the sink is the only signal that survives resolver-frame distance, so it
// is what catches the widgets class the portal actually renders from. Dropping
// either re-opens a carrier: dropping the sink re-opens R-1, dropping the
// declaration turns the seed's cheap skip into a full fan-out it then discards.
//
// Pure — no side effects. The counter bump lives in the thin per-class wrappers
// below so each class counts its own declines while the RULE stays single-source
// (#64 anti-shadow-drift).
func uafDeclineReason(inputs *cache.ResolvedKeyInputs, sink *cache.UAFTouchedSink) string {
	// #561 — THE DECLINE IS NOW SCOPED TO IDENTITY-FREE CLASSES ONLY.
	//
	// The mitigation was written against the PRE-#423 key. Its worked example
	// (above) is two users who share a first-match binding and therefore derive
	// an IDENTICAL key. #423 then folded SubjectBindingSet — the digest of every
	// binding whose subjects match the requester — into the identity segment, and
	// those two users no longer collide.
	//
	// That is only true where the key HAS an identity segment. ComputeKey writes
	// one iff !IsIdentityFreeClass (resolved.go), so:
	//
	//   identity-BOUND (restactions, widgets, raFullList)
	//       Two requesters served different narrowed bodies necessarily hold
	//       different binding sets, hence different keys, hence different cells.
	//       PROVEN two ways: the unit falsifier (#588) finds no pair with an
	//       equal binding-set digest and divergent verdicts, and the A-1
	//       end-to-end arm shows bob served his OWN rows with the decline off.
	//       Sufficient because a userAccessFilter CANNOT narrow on the requester:
	//       the CRD schema admits only group/resource/resourcesFrom/nameFrom/
	//       namespaceFrom/verb, where the two *From fields are JQ paths over each
	//       RETURNED OBJECT. So the narrowing is a pure per-object RBAC verdict,
	//       and equal verdicts ⇒ byte-identical narrowed bodies.
	//
	//   identity-FREE (widgetContent)
	//       The key folds NO identity by construction, so #423 separates nothing
	//       and ONE cell is shared by EVERY requester. Caching a per-requester
	//       narrowed body here is an unconditional cross-tenant leak, and no key
	//       work short of making the class identity-bound can fix it. The decline
	//       STAYS, and widget_content.go's waiver remains true.
	//
	// (apistage is identity-free too but never reaches here: it stores the
	// SA-maximal UN-narrowed set and re-gates at serve — apistage.go's #58 note.)
	//
	// This is a per-CLASS rule, the same shape ComputeKey itself uses, not a
	// per-resource switch (feedback_no_special_cases).
	if inputs == nil || !cache.IsIdentityFreeClass(inputs.CacheEntryClass) {
		return ""
	}
	if inputs.HasUAF {
		return uafDeclineDeclared
	}
	if sink.Count() > 0 { // nil-receiver-safe: no sink installed reads as 0
		return uafDeclineObserved
	}
	return ""
}

// declineUAFPut is the RESTACTIONS-class gate: report whether the L1 Put for
// this resolved entry must be SKIPPED because its body is narrowed PER
// REQUESTER and the key it would be stored under cannot separate requesters.
//
// SINCE #561 IT RETURNS FALSE FOR EVERY CLASS THIS GATE ACTUALLY SEES on the
// restactions path, because restactions is identity-bound (uafDeclineReason has
// the argument). It is deliberately still CALLED from all three sites rather
// than deleted from them: the gate is class-driven, so a site that one day
// carries an identity-free class — or a class later moved into
// identityFreeClasses — is covered without anyone remembering to re-add it.
// That is the same #64 anti-shadow-drift discipline the single rule exists for.
//
// ONE RULE, THREE SITES. The customer dispatch Put (restactions.go), the
// refresher re-Put (resolve_populate.go) and the boot seed (phase1_pip_seed.go)
// all route their decision through THIS function, so the sites cannot diverge
// on what "UAF-bearing" means.
//
// THE COUNTER IS BUMPED HERE, not at the call sites: bumping inside the gate
// makes "the counter ticked" and "a Put was skipped" the same event, so
// snowplow_restactions_uaf_put_declined_total cannot drift from it. The helper
// is therefore NOT side-effect-free — call it exactly once per candidate Put, at
// the decision point. Reading zero on it is now the EXPECTED steady state for a
// restactions workload, not evidence of health
// (feedback_a_counter_whose_zero_reads_as_health_is_not_a_detector): what the
// decline rate is read from today is the widgets counter below, which still
// counts the identity-free widgetContent carrier.
//
// NO TOGGLE, by design. There is no env flag to switch the posture back (no
// flag-parking); the mechanism is cleanly REMOVABLE — 1.13.0 deletes these
// helpers and their call sites when the UAF-scope digest lands in the key (v7)
// and makes the identity-free classes separable too.
func declineUAFPut(inputs *cache.ResolvedKeyInputs, sink *cache.UAFTouchedSink) bool {
	if uafDeclineReason(inputs, sink) == "" {
		return false
	}
	cache.BumpRestactionsUAFPutDeclined()
	return true
}

// declineWidgetUAFPut is the WIDGET-FAMILY gate — widgets AND widgetContent.
// Same rule (uafDeclineReason), separate counter.
//
// SINCE #561 THE TWO HALVES OF THAT FAMILY ANSWER DIFFERENTLY, which is the
// whole point of routing them through one class-driven rule:
// WIDGETS is identity-BOUND and never declines. The cell is keyed per
// requester-binding-set, so a narrowed body in it is that requester's own; the
// Put sites stamp HasUAF instead.
//
// WIDGETCONTENT is identity-FREE and still declines on every refilter. One cell
// serves every requester and its serve-time gate re-derives only
// resourcesRefs[].allowed — it NEVER narrows status.widgetData — so a narrowed
// body in it is read by everyone.
//
// WHY A SEPARATE COUNTER AND NOT A SHARED ONE: this family is what the portal
// actually renders from (66 live widgets apiRef a UAF RA; 298,064 hits vs 365
// misses over 5d7h), so its decline rate is the number an operator watches.
// Since #561 the number it carries is the identity-free carrier's declines
// alone, which is now the only population being declined anywhere.
//
// In practice the declines fire on uafDeclineObserved: a widget CR declares no
// userAccessFilter of its own — the declaration lives on the apiRef'd RESTAction
// several resolver frames below — so the sink is the signal. The declaration
// limb is still consulted for uniformity.
func declineWidgetUAFPut(inputs *cache.ResolvedKeyInputs, sink *cache.UAFTouchedSink) bool {
	if uafDeclineReason(inputs, sink) == "" {
		return false
	}
	cache.BumpWidgetsUAFPutDeclined()
	return true
}

// isWidgetClass reports whether a CacheEntryClass belongs to the widget family,
// so a CLASS-AGNOSTIC caller (the refresher, which refreshes every class through
// one function) can pick the matching decline counter. Mirrors the shape of
// isIdentityFreeClass (resolve_populate.go). "widgets" has no exported constant
// — it is a bare CacheEntryClass literal throughout (see resolved.go's class
// list) — so it is spelled out here once rather than in each caller.
func isWidgetClass(class string) bool {
	return class == "widgets" || class == cache.CacheEntryClassWidgetContent
}
