// refilter.go — Tag 0.30.9 Sub-scope A: in-process per-object refilter
// for the userAccessFilter dispatch path.
//
// Contract:
//   - Input: the raw JSON-decoded response of a ServiceAccount-dispatched
//     K8s list call (typically {"kind":"...List","items":[...]} but
//     tolerates a bare slice too).
//   - The per-object NamespaceFrom JQ expression yields the namespace
//     used in the EvaluateRBAC call. When the expression is empty or
//     evaluates to "", the per-object namespace is "" (cluster-scoped
//     check).
//   - Output: same shape as input with non-permitted items dropped.
//     Result is RBAC-clean from the user's perspective.
//
// Bindings:
//   - feedback_restaction_no_widget_logic.md: this code lives in the
//     resolver layer (per-API stage), not in widget canonicalization.
//   - feedback_no_special_cases.md: no per-resource carve-outs.
//     refilter is uniform across every userAccessFilter usage.
//   - Revision 2: EvaluateRBAC fires per object. The refilter is the
//     authoritative gate; if it drops, the user does not see the item.
//   - feedback_l1_invalidation_delete_only.md: refilter runs BEFORE
//     the resolved-cache write (dispatchers/restactions.go path), so
//     the cached entry is already user-scoped.
//
// Performance: per-object JQ eval + per-object EvaluateRBAC. At the
// production refilter sites (cyberjoker's 6 namespace-scope filters)
// the result sets are ≤ 50 items, so the cost is ≤ 50 × (JQ eval + RBAC
// lookup). EvaluateRBAC is in-process (typed-RBAC informer cache);
// amortised to <1µs at Tag 0.30.10 (permission-check cache).

package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"github.com/itchyny/gojq"
	xcontext "github.com/krateo-platformops/plumbing/context"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/listenvelope"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// uafReadVerbs is the set of Kubernetes RBAC verbs that unambiguously express
// a READ intent — A-4 (1.12.3).
//
// Lower-case only, and that is a correctness point rather than a style one.
// rbac/evaluate.go stringSliceMatches tests the rule's "*" wildcard FIRST, so an
// upper-case "GET" checked against a wildcard grant is silently ALLOWED, and
// against every non-wildcard grant is silently DENIED. Either way the operator
// sees a filter that quietly does the wrong thing. Treating a non-lower-case
// verb as "not a read verb" is what surfaces the typo.
//
// Not a resource/path/user special-case (feedback_no_special_cases): a fixed,
// mechanism-level verb vocabulary, uniform across every userAccessFilter.
var uafReadVerbs = map[string]struct{}{
	"get":   {},
	"list":  {},
	"watch": {},
}

// uafVerbIsRead reports whether verb unambiguously expresses a read intent.
// Anything else — a write verb, a typo, an upper-case "GET", the empty string —
// is not read.
//
// WHAT THIS IS FOR, AND WHAT IT IS DELIBERATELY NOT. uaf.Verb is threaded
// verbatim into rbac.EvaluateRBAC (evalSingle below). The dangerous shape is a
// stage that returns objects of resource R filtered by a WRITE verb on R: it
// keeps the objects the caller may mutate rather than the ones they may read,
// so a user with a broad create grant and a narrow get grant is SHOWN objects
// they cannot read. That is a genuine scope inversion.
//
// But "non-read verb" alone does NOT identify it. Three LIVE portal RESTActions
// (testdata/portal_uaf_corpus.yaml, portal @ b2a558d) use `verb: create`
// legitimately: the api-step returns NAMESPACES and the filter checks create on
// a DIFFERENT resource, so it answers "which namespaces may I create X in" — a
// form picker that discloses nothing about objects the caller cannot read.
// A-4's first cut rejected exactly these at admission and dropped their items
// here; it would have failed the portal upgrade and silently emptied three
// namespace pickers. See core.go for why the CRD rule was removed too.
//
// So in 1.12.3 this predicate is WARN-ONLY. It never drops an item.
//
// THE 1.13.0 RULE, written down so the flip is mechanical and does not
// re-litigate this. Drop the items only when BOTH hold:
//
//	(a) !uafVerbIsRead(uaf.Verb), and
//	(b) the UAF's resource set intersects the resource the api-step RETURNS.
//
// (b) is the part that separates the portal's pickers (namespaces filtered by
// create on compositiondefinitions/alerts — disjoint, allowed) from the
// inversion (compositions filtered by create on compositions — equal, dropped).
// Deriving the returned resource means parsing apiCall.Path, and that path may
// be jq-templated ("${...}"): when it is, or when it cannot be parsed to a
// plural, (b) MUST evaluate FALSE — fail OPEN, serve the items. A fail-closed
// default on an underivable path recreates the very outage this warn-only
// stage exists to avoid. Resolve the UAF side with resolveUAFResources, which
// already handles the resourcesFrom jq fan-out.
func uafVerbIsRead(verb string) bool {
	_, ok := uafReadVerbs[verb]
	return ok
}

// warnUAFVerbNonRead emits the A-4 operator signal from BOTH refilter entry
// points (applyUserAccessFilterOnPig — the live jsonHandlerCore callsite — and
// its applyUserAccessFilter twin, kept symmetric so the twin cannot become a
// silent bypass if it is ever re-wired).
//
// It returns nothing and changes no items: 1.12.3 is observation only. It fires
// exactly ONCE per (RA stage) evaluation, never per item — a non-read verb is a
// single authoring choice in one CR, so per-item logging would flood the
// operator on a 500-item list and tell them nothing extra.
func warnUAFVerbNonRead(ctx context.Context, log *slog.Logger, stageName string, uaf *templates.UserAccessFilterSpec) {
	if log == nil || uafVerbIsRead(uaf.Verb) {
		return
	}
	resource := uaf.Resource
	if resource == "" {
		resource = uaf.ResourcesFrom
	}
	log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.verb\x00"+stageName+"\x00"+uaf.Verb, "uaf_non_read_verb"),
		"userAccessFilter: verb is not a read verb",
		slog.String("subsystem", "uaf"),
		slog.String("api", stageName),
		slog.String("verb", uaf.Verb),
		slog.String("uaf_resource", resource),
		slog.String("group", uaf.Group),
		slog.String("effect", "none in 1.12.3 — items are served unchanged; this is an observation-only signal"),
		slog.String("risk", "a non-read verb is only a scope inversion when it is checked against the SAME resource the stage returns; then the filter keeps what the caller may MUTATE, not what they may read"),
		slog.String("next", "1.13.0 drops items only for the same-resource case (failing open on jq-templated paths); a cross-resource picker stays served"),
	)
}

// refilterResult is the (kept, dropped, total) summary the resolver
// logs as the per-call falsifier per plan §"Code-path falsifier":
//
//	userAccessFilter.dispatch=service_account ... refilter_dropped=N refilter_kept=M evaluate_rbac_calls=K
type refilterResult struct {
	Kept              int
	Dropped           int
	EvaluateRBACCalls int
	// ResourcesUnresolved (#651): resourcesFrom did not resolve to a resource
	// set, so every item was dropped (fail-closed). The empty answer is served,
	// but it is a stage failure, not "no resources": the caller records it.
	ResourcesUnresolved bool
	// UserInfoMissing (#760): no requester on ctx, so every item was dropped
	// (fail-closed). Like ResourcesUnresolved, a stage failure the caller
	// records, not an answer.
	UserInfoMissing bool
	// ClientCanceled (#1705): the request's client went away while the resource
	// set was being resolved. The empty answer goes to nobody: it is neither a
	// denial nor a stage failure, and the caller records neither.
	ClientCanceled bool
	// CutShort (#1902): the resolve's context ended while the items were checked.
	// Past that point no per-item expression can be evaluated, so the items not
	// yet checked are neither allowed nor denied: Kept is not the answer. Like
	// ResourcesUnresolved, a stage failure the caller records.
	CutShort bool
	// Finished: every item of a list was checked, each on the resources in Checked, and
	// the answer holds nothing else that a change of an object could move.
	Finished bool
	Checked  []string
}

// uafUserInfoMissingMsg / uafSAEndpointUnavailableMsg are the #760 stage-error
// texts: fixed classes, never an error's own text (they reach the decline log).
const (
	uafUserInfoMissingMsg       = "userAccessFilter: no requester identity on the resolve; every item dropped (fail-closed)"
	uafSAEndpointUnavailableMsg = "userAccessFilter: the service-account endpoint could not be acquired; the stage is served empty (fail-closed)"
)

// uafCutShortMsg is the stage-error text for CutShort: a fixed class.
const uafCutShortMsg = "userAccessFilter: the request ended before every item was checked; the rest were dropped (fail-closed)"

// uafResourcesUnresolvedMsg is the stage-error text for ResourcesUnresolved: a
// fixed class, never the expression's value (it reaches the decline log).
const uafResourcesUnresolvedMsg = "userAccessFilter: resourcesFrom did not resolve to a set of resource names; every item dropped (fail-closed)"

// applyUserAccessFilter is the entrypoint the resolver calls when an
// API stage declares userAccessFilter. It mutates dict[apiCall.Name]
// in place, replacing the SA-dispatched result with the refiltered
// subset.
//
// Shape detection: dict[apiCall.Name] is either:
//   - map[string]any with an "items" slice (typical K8s list response);
//   - []any (rare; some endpoints flatten the list).
//
// Other shapes are passed through unchanged with a WARN (we cannot
// safely refilter what we don't understand — the user sees the full
// SA-dispatched response, which is the conservative-deny choice for
// security but a leak by definition; the WARN is the operator alert).
//
// Errors during JQ eval or RBAC eval are treated as DENIES per object
// (fail-closed semantics) so a transient evaluator hiccup never
// permits a leak.
func applyUserAccessFilter(ctx context.Context, dict map[string]any, apiCall *templates.API) refilterResult {
	log := xcontext.Logger(ctx)
	res := refilterResult{}

	if apiCall == nil || apiCall.UserAccessFilter == nil {
		return res
	}
	uaf := apiCall.UserAccessFilter

	// A-1 (1.12.3) — EXECUTION-BASED UAF signal for the L1 Put-gate. Record that
	// the resolve under this ctx produced a userAccessFilter-NARROWED body, so
	// every Put site downstream declines to cache it: the cache key folds
	// BindingUID and RBACSubGen, neither of which separates requesters by their
	// per-object narrowing scope, so caching a refiltered body serves one
	// requester's rows to another.
	//
	// This is the second of the two bump sites cache/uaf_touched_sink.go
	// describes, and the one that is not declaration-blind. The apiref
	// chokepoint bump fires when the apiRef'd RESTAction DECLARES a UAF; it
	// cannot see a CHAIN (a parent RA declaring nothing whose inner step consumes
	// a UAF child). Only bumping at the refilter itself observes execution. This
	// bump marks the ctx the refilter runs under, so it covers the chain when
	// the child resolves IN-PROCESS (a direct apiserver path with
	// `resolve: true`, resolve_inprocess.go), which runs under the outer
	// resolve's ctx. An HTTP self-loopback child (a named snowplow endpoint
	// calling /call) is a separate request: this bump marks only that request's
	// sink. The outer Put is declined there by the external-touched bump at the
	// branch-E send in resolve.go, except for a widget that opts into the
	// external-TTL cache (cache/uaf_touched_sink.go). That a refilter run marks
	// its own ctx is pinned by TestA4_RefilterBumpsUAFTouchedSink; the
	// declaration limb's blindness by
	// TestM1_DeclarationLimbIsBlindToNestedUAFChild (apiref).
	//
	// Placed BEFORE any item is evaluated so the signal does not depend on the
	// filter keeping anything: a refilter that drops every item still narrowed
	// the body. No-op when no sink is installed on ctx (nil-receiver-safe), so
	// every non-Put path is byte-identical.
	//
	// Symmetric with the live entry deliberately (architect ruling): this twin is
	// currently dead, but if it is ever re-wired an unbumped path would silently
	// cache narrowed bytes.
	cache.BumpUAFTouched(ctx)

	// A-4 (1.12.3) — WARN-ONLY, once per stage, before any per-item work. Kept
	// symmetric with the live applyUserAccessFilterOnPig entry so this twin
	// cannot silently become a bypass if it is ever re-wired. Drops nothing;
	// 1.13.0 flips it to the same-resource rule (see uafVerbIsRead).
	warnUAFVerbNonRead(ctx, log, apiCall.Name, uaf)

	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		log.Log(ctx, FailureLevelOf(ctx, slog.LevelError, "uaf.userInfo\x00"+apiCall.Name, err),
			"userAccessFilter: cannot extract UserInfo; dropping all items (fail-closed)",
			slog.String("api", apiCall.Name),
			redact.UpstreamErr(err),
		)
		// Replace with empty result set. Conservative-deny per
		// security model.
		_ = setRefilteredEmpty(dict, apiCall.Name)
		res.UserInfoMissing = true
		return res
	}

	// Ship 0.30.129 — resolve the RBAC resource-plural set ONCE per
	// dispatch. With ResourcesFrom set, the set is jq-evaluated against
	// the full dict (runtime-discovered plurals); unset, it is the
	// single static uaf.Resource. resolveUAFResources fails closed: a
	// ResourcesFrom that errors or yields an empty set returns an empty
	// slice — and evalSingle with an empty resource set DENIES every
	// item (no resource to grant against), never allow-all.
	resources, resOK := resolveRefilterUAFResources(ctx, log, apiCall.Name, uaf, dict)
	if !resOK && RequestCanceled(ctx) { // #1705 — the client left: no denial, no stage failure
		_ = setRefilteredEmpty(dict, apiCall.Name)
		res.ClientCanceled = true
		return res
	}
	if !resOK {
		log.Log(ctx, FailureLogLevel(ctx, slog.LevelError, "uaf.resources\x00"+apiCall.Name, "unresolved"),
			"userAccessFilter: resource set unresolved; dropping all items (fail-closed)",
			slog.String("api", apiCall.Name),
		)
		_ = setRefilteredEmpty(dict, apiCall.Name)
		res.ResourcesUnresolved = true
		return res
	}
	// #1124 — the items are objects of the resource the path names; an object
	// of a checked resource is checked on its own resource alone.
	servedGVR, _, _, servedOK := cache.ParseAPIServerPathToDep(apiCall.Path)
	resources = uafItemResources(uaf, resources, servedGVR.GroupResource(), servedOK)

	raw, ok := dict[apiCall.Name]
	if !ok || raw == nil {
		return res
	}

	switch v := raw.(type) {
	case map[string]any:
		// Typical K8s list shape: {"items": [...]}
		itemsRaw, hasItems := v["items"]
		if !hasItems {
			// Some endpoints return a single object without an "items"
			// wrapper (cluster-scoped GET-by-name). Treat the whole
			// map as the single object. #121 1b — compile the
			// NamespaceFrom expression once (single item, but shares the
			// hoisted signature). #123 — compile NameFrom too.
			nsExpr, nsCode := compileNamespaceFrom(uaf)
			nameExpr, nameCode := compileNameFrom(uaf)
			permitted := evalSingle(ctx, log, user.Username, user.Groups, uaf, resources, v, nsExpr, nsCode, nameExpr, nameCode)
			res.EvaluateRBACCalls++
			if permitted {
				res.Kept++
			} else {
				res.Dropped++
				dict[apiCall.Name] = map[string]any{}
			}
			return res
		}
		items, ok := itemsRaw.([]any)
		if !ok {
			log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.shape\x00"+apiCall.Name, fmt.Sprintf("items:%T", itemsRaw)),
				"userAccessFilter: items is not a slice; passing through unchanged",
				slog.String("api", apiCall.Name),
				slog.Any("items_type", fmt.Sprintf("%T", itemsRaw)),
			)
			return res
		}
		kept, dropped, calls := refilterSlice(ctx, log, user.Username, user.Groups, uaf, resources, items)
		v["items"] = kept
		res.Kept = len(kept)
		res.Dropped = dropped
		res.EvaluateRBACCalls = calls

	case []any:
		kept, dropped, calls := refilterSlice(ctx, log, user.Username, user.Groups, uaf, resources, v)
		dict[apiCall.Name] = kept
		res.Kept = len(kept)
		res.Dropped = dropped
		res.EvaluateRBACCalls = calls

	default:
		log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.shape\x00"+apiCall.Name, fmt.Sprintf("result:%T", raw)),
			"userAccessFilter: unrecognised result shape; passing through unchanged",
			slog.String("api", apiCall.Name),
			slog.Any("result_type", fmt.Sprintf("%T", raw)),
		)
	}

	return res
}

// refilterSlice walks items[] and returns (kept, droppedCount, calls).
// Idempotent on input — items slice is treated as immutable; a fresh
// kept slice is allocated.
//
// Item shapes (0.30.111 Part 1 fix):
//   - map[string]any — a K8s object. NamespaceFrom (e.g. ".metadata.name")
//     resolves against the object. The pre-0.30.111 path, unchanged.
//   - string — a bare scalar. This is the namespaces-stage shape: the
//     stage's own `filter: "[.namespaces.items[] | .metadata.name]"`
//     has already projected the namespace LIST down to a name-string
//     array, so refilterSlice sees ["ns-01","ns-02",…]. namespaceFrom:"."
//     resolves to the name itself (jq `.` on a string). WITHOUT this
//     branch the scalar failed the map type-assert → conservative-deny
//     → every namespace dropped → empty Compositions page for everyone.
//   - any other type (int, nil, nested array, …) — conservative-deny:
//     a shape the refilter cannot reason about must never be served.
//
// RBAC fail-closed is preserved on every branch: a NamespaceFrom JQ
// error denies the item; an EvaluateRBAC error denies the item; a
// scalar the user has no grant for is dropped by EvaluateRBAC.
func refilterSlice(ctx context.Context, log *slog.Logger, username string, groups []string, uaf *templates.UserAccessFilterSpec, resources []string, items []any) ([]any, int, int) {
	defer slowcall.Start(ctx, slowcall.PhaseRefilter).End() // #1054
	kept := make([]any, 0, len(items))
	dropped := 0
	calls := 0

	// #121 1b — compile the per-item NamespaceFrom expression ONCE for the
	// whole slice, not O(items) times. The expression is the SAME for every
	// item (it comes from uaf.NamespaceFrom / the Ship-S.1 default), so the
	// pre-1b path re-Parse+Compiled the identical query per item inside
	// EvalValue (jqvalue.go), paying N parse+compile cycles for one filter.
	// At the 50K composition boot walk an 8854-item RBAC filter paid ~0.3s of
	// pure recompile (docs/boot-walk-deadline-rootcause-2026-07-09.md §4).
	// Hoisting the compile here shaves that off every large filter. The
	// compiled *gojq.Code is reused read-only across items — gojq.Code is
	// immutable after Compile (mutable state lives in the per-Run iterator),
	// so this is safe even though evalSingle runs it per item.
	//
	// SECURITY / fail-closed is UNCHANGED: nsCode is threaded into evalSingle
	// → evalJQString, which applies the SAME (value, ok, err) contract as
	// before; a compile error here fails closed (nsCode==nil → evalSingle
	// treats every item as denied), exactly as the pre-1b inline EvalValue
	// compile-error branch did per item.
	//
	// A plain field path (.metadata.namespace) is also recognised here, once,
	// and then read from each item without running gojq (uafExpr.eval);
	// anything the direct read cannot answer exactly as gojq would still runs
	// the compiled code.
	nsExpr, nsCode := compileNamespaceFrom(uaf)

	// #123 — compile the per-item NameFrom expression ONCE for the whole
	// slice, symmetric with NamespaceFrom above. NameFrom derives each
	// object's NAME, threaded into EvaluateOptions.Name so that a
	// resourceNames-scoped RBAC grant (Role/ClusterRole rule with a
	// non-empty resourceNames, valid only for name-specific verbs) is
	// honoured. Pre-#123 the serve path passed no Name → every
	// resourceNames-scoped grant matched nothing → all named objects were
	// silently dropped (under-serve / fail-closed). Same hoist-once
	// mechanism and fail-closed contract as nsCode: a compile error yields
	// nameCode==nil → evalSingle denies the item.
	nameExpr, nameCode := compileNameFrom(uaf)

	// perf/uaf-refilter-namespace-memo — ONE RBAC verdict memo for the whole
	// slice. Keyed by uafRBACMemoKey (resource, namespace, name); the
	// identity + verb + group are invocation-constant so they are folded in
	// implicitly. For a collection-verb LIST over many items in few namespaces
	// this turns O(items) EvaluateRBAC calls into O(distinct namespaces) while
	// producing a byte-identical kept/dropped result. It is a LOCAL map,
	// discarded at return — no shared state, no global, no cross-call
	// staleness (a subsequent refilter builds a fresh memo against the live
	// RBAC store, exactly like filterListByRBAC AC-6).
	//
	// Size hint: the memo holds one entry per distinct tuple. For a
	// collection verb Name is "" and the tuples are the few namespaces, so
	// sizing it for len(items) would allocate and clear a 50K-entry table on
	// every call; for a name-specific verb the name is in the key and the
	// tuples run close to one per item.
	memoHint := 0
	if rbac.IsNameSpecificVerb(uaf.Verb) {
		memoHint = len(items)
	}
	rbacMemo := make(map[uafRBACMemoKey]bool, memoHint)

	for _, item := range items {
		switch item.(type) {
		case map[string]any, string:
			// Object OR bare scalar — both reach the evaluator. evalSingleMemo
			// resolves NamespaceFrom + NameFrom against the item (jq handles a
			// string receiver fine) and calls EvaluateRBAC, consulting the
			// per-slice memo to skip redundant identical checks.
			permitted := evalSingleMemo(ctx, log, username, groups, uaf, resources, item, nsExpr, nsCode, nameExpr, nameCode, rbacMemo)
			calls++
			if permitted {
				kept = append(kept, item)
				continue
			}
			dropped++
			if ctx.Err() != nil {
				// #1902 — the context ended: this item and every one after it
				// would be denied for that alone (the expressions run on ctx).
				// Stop; the caller reports it (uafCutShort).
				return kept, dropped, calls
			}
		default:
			// Unhandleable item type (int, nil, nested array, …).
			// Conservative-deny — the refilter cannot vouch for a shape
			// it does not understand.
			dropped++
		}
	}
	return kept, dropped, calls
}

// uafCutShort reports whether a refilter's drops can come from the end of ctx
// rather than from a denial (#1902). Read right after the refilter: under an
// ended ctx a denial cannot be told from an expression that did not run, so an
// item denied as the ctx ends counts as cut.
func uafCutShort(ctx context.Context, dropped int) bool { return dropped > 0 && ctx.Err() != nil }

// uafRBACMemoKey is the tuple that fully determines a single EvaluateRBAC
// verdict WITHIN one refilterSlice invocation — the perf/uaf-refilter-
// namespace-memo memo key (v7 UAF-digest "Step 0").
//
// Username, Groups, Verb and Group are invocation-constant: they come from
// the one authenticated identity and the one UAF stanza this refilterSlice
// call is evaluating, so every lookup in a given memo already shares them and
// they are DELIBERATELY not in the key. Only Resource (across the OR-set),
// Namespace and Name (per-object, via the NamespaceFrom / NameFrom jq) vary
// item-to-item, so those three ARE the key. SkipBindingUID is always true on
// this per-item path.
//
// Correctness is BY CONSTRUCTION: the memo value is exactly the `allowed`
// return of rbac.EvaluateRBAC for {Username, Groups, Verb, Group, Resource,
// Namespace, Name, SkipBindingUID}. All of those are either invocation-
// constant or in this key, and EvaluateRBAC is a pure function of them against
// the live snapshot, so two lookups with the same key have IDENTICAL evaluator
// inputs and therefore an IDENTICAL verdict. Including Name (rather than
// dropping it for collection verbs) needs no verb branch here: evalSingleMemo
// only resolves Name for name-specific verbs (rbac.IsNameSpecificVerb) and
// leaves it "" otherwise, so a collection-verb key collapses to
// (resource, namespace) automatically while a name-specific key keeps two
// same-(resource,namespace) items with different names correctly APART.
type uafRBACMemoKey struct {
	resource  string
	namespace string
	name      string
}

// evalSingle resolves NamespaceFrom against item and calls EvaluateRBAC.
// Returns true iff RBAC permits (verb, group, <resource>, ns) for
// (username, groups) for AT LEAST ONE resource in `resources` — the
// Ship 0.30.129 OR semantics: a namespace is kept iff the user can
// perform Verb on ANY of the resolved resource plurals there.
//
// `resources` is the set the caller decided for these items: the resolved
// plural set (resolveUAFResources: [uaf.Resource] when ResourcesFrom is
// unset, the jq-derived set when it is set), narrowed by uafItemResources
// (#1124). For objects of a checked resource it is that one resource, so the
// OR has one term and the check is Kubernetes' own per-object decision; for
// scope items (namespaces, names) it is the whole set.
//
// item is any (0.30.111 Part 1): a K8s object (map[string]any) OR a
// bare scalar (string — the namespaces-stage name-array shape). jq
// evaluates a string receiver fine, so namespaceFrom:"." on "ns-01"
// yields "ns-01".
//
// JQ-eval errors and RBAC errors both fail closed. An EMPTY `resources`
// set denies (no resource to grant against) — never allow-all.
//
// evalSingle is the NO-MEMO entry point used by the single-object branches
// (a lone GET-by-name has nothing to memoize) and by unit tests. It delegates
// to evalSingleMemo with a nil memo, which is byte-identical to the pre-memo
// behaviour (every EvaluateRBAC call is made).
func evalSingle(ctx context.Context, log *slog.Logger, username string, groups []string, uaf *templates.UserAccessFilterSpec, resources []string, item any, nsExpr string, nsCode *uafExpr, nameExpr string, nameCode *uafExpr) bool {
	return evalSingleMemo(ctx, log, username, groups, uaf, resources, item, nsExpr, nsCode, nameExpr, nameCode, nil)
}

// evalSingleMemo is evalSingle with an OPTIONAL per-refilterSlice-invocation
// RBAC verdict memo (perf/uaf-refilter-namespace-memo). When memo is non-nil,
// each EvaluateRBAC verdict is recorded keyed by uafRBACMemoKey and reused for
// a later item with the same (resource, namespace, name), so a LIST spanning
// K namespaces makes O(K) EvaluateRBAC calls instead of O(items).
//
// memo == nil restores the exact pre-memo path (evalSingle). The memo is a
// LOCAL map owned by one refilterSlice call — never shared, never global,
// discarded at return — so there is no cross-invocation staleness. Evaluator
// ERRORS are NOT memoized (mirroring filterListByRBAC AC-6): a transient error
// on one (resource,namespace,name) must not poison a later same-tuple item;
// the next item retries. The one exception is rbac.ErrReviewUnavailable (a
// cache=off SelfSubjectAccessReview that could not be asked or answered). It
// is recorded as a deny for this invocation, so an apiserver in distress
// receives one review per tuple and not one per item, as before #1362. The filtering RESULT is byte-identical either way —
// the memo only removes redundant EvaluateRBAC calls.
func evalSingleMemo(ctx context.Context, log *slog.Logger, username string, groups []string, uaf *templates.UserAccessFilterSpec, resources []string, item any, nsExpr string, nsCode *uafExpr, nameExpr string, nameCode *uafExpr, memo map[uafRBACMemoKey]bool) bool {
	// #121 1b — nsExpr + nsCode are the ONCE-compiled NamespaceFrom
	// expression, hoisted out of the per-item loop by the caller
	// (compileNamespaceFrom). nsExpr is kept for error/log fidelity; nsCode
	// is the reusable compiled program. A nil nsCode means the expression
	// failed to compile — fail-closed (deny the item), matching the pre-1b
	// per-item EvalValue compile-error branch.
	if nsCode == nil {
		log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.namespaceFrom\x00"+nsExpr, "compile"),
			"userAccessFilter: NamespaceFrom JQ compile failed; treating item as denied",
			slog.String("expr", nsExpr),
		)
		return false
	}
	ns, err := nsCode.eval(ctx, item)
	if err != nil {
		if ClientCanceled(ctx, err) { // #1705 — the client left; not a denial
			LogClientCanceled(ctx, log, "uaf.namespaceFrom")
			return false
		}
		log.Log(ctx, FailureLevelOf(ctx, slog.LevelWarn, "uaf.namespaceFrom\x00"+nsExpr, err),
			"userAccessFilter: NamespaceFrom JQ eval failed; treating item as denied",
			slog.String("expr", nsExpr),
			redact.UpstreamErr(err),
		)
		return false
	}
	namespace := ns

	// #123 — derive the per-object NAME so a resourceNames-scoped grant is
	// honoured. The name only ever matters for a NAME-SPECIFIC verb
	// (get/update/patch/delete): the RBAC evaluator scopes resourceNames to
	// exactly those verbs (rbac.IsNameSpecificVerb, the same predicate
	// resourceNameMatches uses), so for a COLLECTION verb (list/watch/…) the
	// Name is never consulted. We therefore evaluate NameFrom ONLY for
	// name-specific verbs; for collection verbs Name stays "" — byte-identical
	// to the pre-#123 serve path (which passed no Name), and, critically,
	// avoids fail-closing on a NameFrom JQ error that would be IRRELEVANT to a
	// list grant (e.g. the namespaces-stage bare-string shape where the item
	// is a name string, not an object with .metadata.name). This is not a
	// resource/path special-case — it is the evaluator's own verb contract.
	name := ""
	if rbac.IsNameSpecificVerb(uaf.Verb) {
		// nameExpr + nameCode are the ONCE-compiled NameFrom expression,
		// hoisted by the caller (compileNameFrom), symmetric with nsExpr/nsCode.
		// A nil nameCode means the expression failed to compile — fail-closed
		// (deny the item), identical to the NamespaceFrom compile-error branch.
		if nameCode == nil {
			log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.nameFrom\x00"+nameExpr, "compile"),
				"userAccessFilter: NameFrom JQ compile failed; treating item as denied",
				slog.String("expr", nameExpr),
			)
			return false
		}
		n, err := nameCode.eval(ctx, item)
		if err != nil {
			if ClientCanceled(ctx, err) { // #1705
				LogClientCanceled(ctx, log, "uaf.nameFrom")
				return false
			}
			log.Log(ctx, FailureLevelOf(ctx, slog.LevelWarn, "uaf.nameFrom\x00"+nameExpr, err),
				"userAccessFilter: NameFrom JQ eval failed; treating item as denied",
				slog.String("expr", nameExpr),
				redact.UpstreamErr(err),
			)
			return false
		}
		name = n
	}

	// OR semantics: keep the item iff the user is permitted on ANY
	// resource in the set. An empty set yields no iterations -> false
	// (fail-closed — an unresolvable / empty resource set never permits).
	for _, resource := range resources {
		// perf/uaf-refilter-namespace-memo — consult the per-invocation memo
		// FIRST. A hit reuses the recorded verdict for this exact
		// (resource, namespace, name) tuple and skips the EvaluateRBAC call.
		// A recorded DENY continues to the next resource in the OR-set (the
		// item may still be granted on another resource); a recorded ALLOW
		// keeps the item. memo == nil (single-object / test path) makes this a
		// no-op — every call is made, byte-identical to pre-memo.
		key := uafRBACMemoKey{resource: resource, namespace: namespace, name: name}
		if memo != nil {
			if allowed, hit := memo[key]; hit {
				if allowed {
					return true
				}
				continue
			}
		}
		// Ship 0.30.242 H.c-layered Phase 2 step 2a — per-item caller
		// ignores matchedBindingUID return.
		// #123 / #1046 — the check is about this one object: rbac.ObjectCheck
		// carries its name for a name-specific verb, so a resourceNames-scoped
		// grant matches the named object, and drops it for a collection verb
		// (where name is "" anyway, see above). The cache=off fallback
		// (EvaluateRBAC → UserCan → SelfSubjectAccessReview) carries the same
		// name, so both modes keep the same items.
		opts := rbac.ObjectCheck(username, groups, uaf.Verb, rbac.ObjectTarget{
			Group: uaf.Group, Resource: resource, Namespace: namespace, Name: name,
		})
		// Ship L1 (0.30.252): per-item caller discards matchedBindingUID —
		// skip the CRB/RB stable-sort.
		opts.SkipBindingUID = true
		allowed, _, err := rbac.EvaluateRBAC(ctx, opts)
		if err != nil {
			log.Log(ctx, FailureLevelOf(ctx, slog.LevelWarn, "uaf.evaluate\x00"+uaf.Verb+"\x00"+uaf.Group+"\x00"+resource, err),
				"userAccessFilter: EvaluateRBAC error; treating resource as denied",
				slog.String("verb", uaf.Verb),
				slog.String("group", uaf.Group),
				slog.String("resource", resource),
				slog.String("namespace", namespace),
				slog.String("name", name),
				redact.UpstreamErr(err),
			)
			// #1362: a cache=off SelfSubjectAccessReview that could not be
			// asked or answered is recorded as a deny FOR THIS INVOCATION.
			// Before #1362 the cache=off path returned that outcome as a
			// plain (false, nil), and it was memoized like any deny. So a
			// 50-item list cost one review per (resource, namespace, name)
			// while the apiserver was in distress, not 50. Keeping the error
			// un-memoized would multiply the load on an apiserver that is
			// already failing. The verdict is unchanged (deny), and the memo
			// dies with this call, so the next request asks again.
			if memo != nil && errors.Is(err, rbac.ErrReviewUnavailable) {
				memo[key] = false
			}
			continue // a transient evaluator error on one resource must
			// not mask a genuine grant on another — but it also must not
			// permit: try the rest, default-deny if none grant. Any OTHER
			// error (the cache=on snapshot momentarily unavailable) is
			// deliberately NOT memoized (AC-6): a later same-tuple item retries.
		}
		// Record the verdict for reuse by a later same-tuple item.
		if memo != nil {
			memo[key] = allowed
		}
		if allowed {
			return true
		}
	}
	return false
}

// uafItemResources is the resource set the refilter checks each item of one
// response against, decided by what the items are (#1124, SECURITY).
//
// served is the Kubernetes resource the stage's request names: the group and
// plural of the dialled path (servedOK false when the path names none). Every
// item of that response IS an object of served. A LIST answers with members of
// the listed collection and a GET with the named object, and Kubernetes
// authorizes reading such an object on its own resource, in its own namespace,
// with the caller's verb. The request is the source that names that resource:
// a typed list from the live apiserver carries no apiVersion or kind on its
// items, and when an item does carry them they name served.
//
// served is parsed from the path as written, and that is the resource the
// apiserver serves only because the plan holds no path the apiserver reads
// differently (#1137, servedAsWritten in setup.go). A userAccessFilter stage
// always dials this cluster's apiserver, so every one of its calls passes that
// check. Without it, two path shapes were served as one resource and parsed as
// another or as none: `apis/g/v/p2s` (no leading "/"; the dial adds it) and
// `/apis/g/v/namespaces%2Fns-a%2Fp2s` (the apiserver decodes the escapes into
// separators). servedOK was false or served was no member, so objects of a
// checked resource were checked on the whole set. The same holds for a verb in
// the path (`/apis/g/v/watch/namespaces/ns-a/p2s` parses as resource "watch"),
// and for an empty or dot segment (`/apis/g/v/namespaces/ns-a/./p2s` parses as
// resource ".")
// on the refresher's internal-rest-config dial, which client-go cleans into a
// LIST of p2s.
//
//   - served is a member of the checked set (served.Group == uaf.Group and
//     served.Resource is in resources): the items are objects of a checked
//     resource, and the set narrows to served.Resource alone. Keeping such an
//     object because the caller may act on ANOTHER plural of the set reads it
//     without its own grant: one p1s grant in a namespace plus the visibility
//     of p2's definition read every p2 object there.
//   - otherwise the items are not objects of a checked resource (namespaces
//     checked with namespaceFrom .metadata.name, or another resource the
//     author gates by the set), and the check asks about a scope: may the
//     caller act on ANY of these plurals there. The OR across the set is that
//     question, unchanged.
//
// A static resource is a set of one, so it checks exactly what it checked
// before on both branches. Nothing here names a RESTAction, a stage or a
// resource: the rule reads only the request and the stage's own stanza.
func uafItemResources(uaf *templates.UserAccessFilterSpec, resources []string, served schema.GroupResource, servedOK bool) []string {
	if !servedOK || served.Group != uaf.Group {
		return resources
	}
	for _, r := range resources {
		if r == served.Resource {
			return []string{r}
		}
	}
	return resources
}

// compileNamespaceFrom resolves the effective NamespaceFrom expression for a
// UAF and compiles it ONCE (#121 1b), returning (expr, code). It centralises
// the Ship-S.1 default so the per-item loop and the single-object branches
// share one derivation — the expression is item-independent, so it is
// compiled here, before any item is evaluated, and reused across every item.
//
// Ship S.1 — an absent/empty NamespaceFrom defaults to ".metadata.namespace"
// (the dominant namespaced-object shape) rather than a cluster-scope
// (namespace=="") RBAC check. The cluster-scope default was a SEMANTICS BUG:
// it denied narrow devs who hold the grant only in their own namespace. The
// CRD-level +kubebuilder:default makes the apiserver fill this for stored
// RESTAction CRs; this in-code default is the belt-and-suspenders for
// pre-default CRs and any caller that passes a UAF with an empty
// NamespaceFrom directly. An explicit "." or ".metadata.name" still overrides
// verbatim.
//
// A compile error returns (expr, nil): evalSingle then fails closed (deny),
// identical to the pre-1b per-item EvalValue compile-error branch. The
// ModuleLoader matches the pre-1b evalJQString call (jqsupport.ModuleLoader()).
func compileNamespaceFrom(uaf *templates.UserAccessFilterSpec) (string, *uafExpr) {
	nsExpr := uaf.NamespaceFrom
	if nsExpr == "" {
		nsExpr = ".metadata.namespace"
	}
	return nsExpr, compileUAFExpr(nsExpr, jqsupport.ModuleLoader())
}

// compileNameFrom resolves the effective NameFrom expression for a UAF and
// compiles it ONCE (#123), returning (expr, code). Symmetric with
// compileNamespaceFrom: it centralises the default so the per-item loop and
// the single-object branches share one derivation — the expression is
// item-independent, so it is compiled here, before any item is evaluated,
// and reused across every item.
//
// #123 — an absent/empty NameFrom defaults to ".metadata.name" (the
// dominant K8s-object shape). The derived name is threaded into
// EvaluateOptions.Name so a resourceNames-scoped RBAC grant (a rule with a
// non-empty resourceNames, valid only for name-specific verbs —
// get/update/patch/delete) is honoured. Pre-#123 the serve path passed no
// Name → every resourceNames-scoped grant matched nothing → all named
// objects were silently dropped (under-serve / fail-closed). The CRD-level
// +kubebuilder:default fills this for stored RESTAction CRs; this in-code
// default is the belt-and-suspenders for pre-default CRs and any caller
// passing a UAF with an empty NameFrom directly. An explicit "." (the
// namespaces-stage bare-name-string shape) still overrides verbatim.
//
// A compile error returns (expr, nil): evalSingle then fails closed (deny),
// identical to the compileNamespaceFrom compile-error branch. The
// ModuleLoader matches the NamespaceFrom compile (jqsupport.ModuleLoader()).
func compileNameFrom(uaf *templates.UserAccessFilterSpec) (string, *uafExpr) {
	nameExpr := uaf.NameFrom
	if nameExpr == "" {
		nameExpr = ".metadata.name"
	}
	return nameExpr, compileUAFExpr(nameExpr, jqsupport.ModuleLoader())
}

// resolveUAFResources resolves the RBAC resource-plural set for a UAF
// dispatch — Ship 0.30.129.
//
//   - ResourcesFrom unset: the set is the single static uaf.Resource.
//     Returns ([uaf.Resource], true) — pre-0.30.129 behaviour,
//     byte-identical. (An empty static Resource yields [""] — and an old
//     resolver path; evalSingle then checks resource "" which RBAC never
//     grants, i.e. fail-closed. That is the AC-129.9 cross-repo
//     deploy-order safety.)
//   - ResourcesFrom set: the expression is jq-evaluated ONCE against the
//     full dict, expected to yield a JSON array of strings. A jq error,
//     a non-array result, or a non-string element FAILS CLOSED — returns
//     (nil, false); the caller drops all items. An empty array is a
//     valid "no resources" answer: returns ([], true), and evalSingle
//     then denies every item (no resource to grant against).
//
// This is the STRICT form: a null element fails closed. InspectReadSet uses
// it, where the dict holds only extras and a null means the expression reads
// upstream stage data, which must be reported as unresolvable, never as an
// empty read-set. The refilter uses resolveRefilterUAFResources.
func resolveUAFResources(ctx context.Context, log *slog.Logger, uaf *templates.UserAccessFilterSpec, dict map[string]any) ([]string, bool) {
	out, ok, _ := uafResourceSet(ctx, log, uaf, dict, false)
	return out, ok
}

// resolveRefilterUAFResources is resolveUAFResources for the refilter, which
// runs against the resolved dict (#767): a null element is skipped like "".
// A null there is an input that has no resource yet — a stage that was never
// dispatched (no blueprint named, e.g. `[.compdef.status.resource]` on a
// keep-warm resolve) or an object not reconciled yet — not a failure, and
// `[.x // ""]` already meant exactly that. It stays fail-closed: an all-null
// set is the empty set, and evalSingle denies every item against it. Every
// other non-string element, a jq error and a non-array result still fail
// closed as unresolved (#651: a stage error, never cached).
//
// The skip logs at DEBUG once per stage with the expression and the stage
// name only, so a typo'd path that yields null stays findable. Every
// evaluation is also recorded (#778: snowplow_uaf_resources_null_skip*), so the
// stages skipping NOW are visible at the shipped LOG_LEVEL=warn.
func resolveRefilterUAFResources(ctx context.Context, log *slog.Logger, stageName string, uaf *templates.UserAccessFilterSpec, dict map[string]any) ([]string, bool) {
	out, ok, nulls := uafResourceSet(ctx, log, uaf, dict, true)
	if uaf.ResourcesFrom != "" && (ok || !RequestCanceled(ctx)) { // #1705: a cancelled evaluation is none
		recordUAFResourcesEvaluated(ctx, stageName, ok && nulls > 0)
	}
	if ok && nulls > 0 {
		log.Debug("userAccessFilter: ResourcesFrom yielded null element(s); skipped (no resource to grant against)",
			slog.String("api", stageName),
			slog.String("expr", uaf.ResourcesFrom),
			slog.Int("skipped_null", nulls),
		)
	}
	return out, ok
}

// uafResourceSet is the shared body of the two resolvers above; skipNull
// selects the refilter's null rule and nulls counts the elements skipped.
func uafResourceSet(ctx context.Context, log *slog.Logger, uaf *templates.UserAccessFilterSpec, dict map[string]any, skipNull bool) ([]string, bool, int) {
	if uaf.ResourcesFrom == "" {
		return []string{uaf.Resource}, true, 0
	}
	// Ship A (0.30.137): EvalValue returns gojq's result value directly
	// (design §3.4.3). Fail-closed for every non-single-array outcome.
	v, ok, err := EvalValue(ctx, uaf.ResourcesFrom, dict, jqsupport.ModuleLoader())
	if err != nil {
		if ClientCanceled(ctx, err) { // #1705 — the callers see RequestCanceled
			LogClientCanceled(ctx, log, "uaf.resourcesFrom")
			return nil, false, 0
		}
		// Parse/compile/runtime error OR ErrMultiYield. Pre-Ship-A the
		// jqutil.Eval err branch logs "JQ eval failed"; the multi-yield
		// case surfaced as a json.Unmarshal error logged "not a JSON
		// array". Both fail-closed identically — one warn; the distinction
		// was never security-load-bearing.
		log.Log(ctx, FailureLevelOf(ctx, slog.LevelWarn, "uaf.resourcesFrom\x00"+uaf.ResourcesFrom, err),
			"userAccessFilter: ResourcesFrom JQ eval failed; fail-closed",
			slog.String("expr", uaf.ResourcesFrom),
			redact.UpstreamErr(err),
		)
		return nil, false, 0
	}
	arr, isArr := v.([]any) // !ok (zero-yield) => v==nil => isArr false
	if !ok || !isArr {
		// Zero-yield, or a non-array result. Pre-Ship-A json.Unmarshal of
		// "" or of a non-array into []any errors -> "not a JSON array" ->
		// fail-closed.
		log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.resourcesFrom\x00"+uaf.ResourcesFrom, "not_array"),
			"userAccessFilter: ResourcesFrom result is not a JSON array; fail-closed",
			slog.String("expr", uaf.ResourcesFrom),
		)
		return nil, false, 0
	}
	out := make([]string, 0, len(arr))
	seen := map[string]struct{}{}
	nulls := 0
	for _, e := range arr {
		if e == nil && skipNull {
			nulls++
			continue
		}
		s, ok := e.(string)
		if !ok {
			log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.resourcesFrom\x00"+uaf.ResourcesFrom, "non_string"),
				"userAccessFilter: ResourcesFrom yielded a non-string element; fail-closed",
				slog.String("expr", uaf.ResourcesFrom),
			)
			return nil, false, 0
		}
		if s == "" {
			continue // skip empty plurals — they grant nothing
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out, true, nulls
}

// evalJQString evaluates expr against data and returns a Go string.
//
// Ship A (0.30.137): EvalValue returns gojq's result value directly
// (design §3.4.4). A string result IS the Go string — no quote-stripping
// round-trip. A null result maps to "" (pre-Ship-A trimJSONString("null")).
// A non-string single value is JSON-serialised verbatim (cold branch).
//
// DELIBERATE CHANGE (design §3.4.5, RATIFIED): a multi-yield expression
// pre-Ship-A returned the concatenated invalid-JSON string verbatim with
// err==nil — silent garbage flowing into a URL path / ResourceRef field /
// RBAC namespace. Ship A surfaces it as ErrMultiYield, so this returns
// ("", err) and the caller's existing error handling fires (fail-closed at
// both consumers — evalSingle's NamespaceFrom RBAC path treats it as denied).
//
// data is any (0.30.111 Part 1): jq `.` on a string yields the string;
// a map receiver is unchanged.
func evalJQString(ctx context.Context, expr string, data any) (string, error) {
	v, ok, err := EvalValue(ctx, expr, data, jqsupport.ModuleLoader())
	return jqValueToString(v, ok, err)
}

// evalJQStringCompiled is the #121 1b compiled-code twin of evalJQString: it
// runs an already-compiled *gojq.Code (via EvalValueCompiled) instead of
// re-Parse+Compiling `expr` per call. Byte-identical (value, ok, err)
// mapping to evalJQString — both delegate to jqValueToString — so a caller
// switching from evalJQString to this pays the compile once (CompileJQ) and
// gets the SAME string/error result per item, including the DELIBERATE
// multi-yield error surface (§3.4.5).
func evalJQStringCompiled(ctx context.Context, code *gojq.Code, data any) (string, error) {
	v, ok, err := EvalValueCompiled(ctx, code, data)
	return jqValueToString(v, ok, err)
}

// jqValueToString maps EvalValue's (value, ok, err) triple to the (string,
// error) shape evalJQString has always returned. Extracted for #121 1b so
// the recompiling path (evalJQString) and the compiled-code path
// (evalJQStringCompiled) apply IDENTICAL mapping — the anti-drift principle
// (a single body, not two copies that can diverge).
//
// DELIBERATE CHANGE (design §3.4.5, RATIFIED): a multi-yield expression
// pre-Ship-A returned the concatenated invalid-JSON string verbatim with
// err==nil — silent garbage flowing into a URL path / ResourceRef field /
// RBAC namespace. Ship A surfaces it as ErrMultiYield, so this returns
// ("", err) and the caller's existing error handling fires (fail-closed at
// both consumers — evalSingle's NamespaceFrom RBAC path treats it as denied).
func jqValueToString(v any, ok bool, err error) (string, error) {
	if errors.Is(err, ErrMultiYield) {
		// DELIBERATE CHANGE — see §3.4.5. Pre-Ship-A a multi-yield expr
		// returned the concatenated invalid-JSON string verbatim (latent
		// garbage). Ship A surfaces it as an error.
		return "", err
	}
	if err != nil {
		return "", err
	}
	if !ok {
		// Zero-yield. Pre-Ship-A: trimJSONString("") == "".
		return "", nil
	}
	switch s := v.(type) {
	case string:
		return s, nil // pre-Ship-A: trimJSONString strips the quotes
	case nil:
		return "", nil // pre-Ship-A: trimJSONString("null") == ""
	default:
		// Non-string single value. Pre-Ship-A: trimJSONString of the JSON
		// serialisation == the serialisation verbatim. Cold branch.
		return encodeValueCompact(s), nil
	}
}

// setRefilteredEmpty replaces dict[apiName] with the canonical empty
// shape (map with empty items slice). Used by the fail-closed paths.
func setRefilteredEmpty(dict map[string]any, apiName string) error {
	dict[apiName] = map[string]any{"items": []any{}}
	return nil
}

// applyUserAccessFilterOnPig is the Ship-0.30.235 jsonHandlerCore-side
// shim. It runs the UAF refilter on the per-stage `pig` map (the
// {opts.key: rawEnvelope} jsonHandlerCore assembles BEFORE the stage
// filter applies its projection). Mutates pig[stageName] in place with
// the user-narrowed subset. Reuses refilterSlice / evalSingle /
// resolveUAFResources — identical fail-closed semantics to
// applyUserAccessFilter (refilter.go:71). The pre-0.30.235 post-g.Wait()
// applyUserAccessFilter call (resolve.go:879-888 in dbbea37) is DELETED;
// this shim is the new sole production callsite.
//
// Ship K / 0.30.245 — added the `dict` parameter. resolveUAFResources
// now evaluates `userAccessFilter.resourcesFrom` against the FULL
// resolver dict (where upstream stage outputs live, e.g. `.crds`
// populated by a prior stage), NOT the per-stage `pig` (which only
// contains {stageName: <thisStageRawEnvelope>}). Pre-Ship-K used `pig`,
// which never contained upstream stage keys → ResourcesFrom always
// returned [] → fail-closed dropped every item → 0-count piechart
// regression on the live multi-stage compositions-list RA.
// `dict` MAY be nil for callers that don't have an upstream dict
// (single-stage RAs); resolveUAFResources handles nil safely by
// returning empty resources, which is the existing fail-closed
// shape for an unresolvable ResourcesFrom — identical to pre-Ship-K
// behaviour for that case. Per-item refilter still uses `pig` items —
// that scope is correct for items.
//
// #1124 — served/servedOK is the Kubernetes resource the stage's request
// names (jsonHandlerOptions.served): the items are objects of it, and
// uafItemResources narrows the checked set to it when it is a member.
func applyUserAccessFilterOnPig(ctx context.Context, pig map[string]any, dict map[string]any, stageName string, uaf *templates.UserAccessFilterSpec, served schema.GroupResource, servedOK bool) refilterResult {
	log := xcontext.Logger(ctx)
	res := refilterResult{}

	if uaf == nil {
		return res
	}

	// A-1 (1.12.3) — EXECUTION-BASED UAF signal for the L1 Put-gate. Record that
	// the resolve under this ctx produced a userAccessFilter-NARROWED body, so
	// every Put site downstream declines to cache it: the cache key folds
	// BindingUID and RBACSubGen, neither of which separates requesters by their
	// per-object narrowing scope, so caching a refiltered body serves one
	// requester's rows to another.
	//
	// This is the second of the two bump sites cache/uaf_touched_sink.go
	// describes, and the one that is not declaration-blind. The apiref
	// chokepoint bump fires when the apiRef'd RESTAction DECLARES a UAF; it
	// cannot see a CHAIN (a parent RA declaring nothing whose inner step consumes
	// a UAF child). Only bumping at the refilter itself observes execution. This
	// bump marks the ctx the refilter runs under, so it covers the chain when
	// the child resolves IN-PROCESS (a direct apiserver path with
	// `resolve: true`, resolve_inprocess.go), which runs under the outer
	// resolve's ctx. An HTTP self-loopback child (a named snowplow endpoint
	// calling /call) is a separate request: this bump marks only that request's
	// sink. The outer Put is declined there by the external-touched bump at the
	// branch-E send in resolve.go, except for a widget that opts into the
	// external-TTL cache (cache/uaf_touched_sink.go). That a refilter run marks
	// its own ctx is pinned by TestA4_RefilterBumpsUAFTouchedSink; the
	// declaration limb's blindness by
	// TestM1_DeclarationLimbIsBlindToNestedUAFChild (apiref).
	//
	// Placed BEFORE any item is evaluated so the signal does not depend on the
	// filter keeping anything: a refilter that drops every item still narrowed
	// the body. No-op when no sink is installed on ctx (nil-receiver-safe), so
	// every non-Put path is byte-identical.
	//
	// THIS IS THE LIVE SITE (reached from jsonHandlerCore). It has been present
	// since 1.12.3 (PR #173).
	cache.BumpUAFTouched(ctx)

	// A-4 (1.12.3) — WARN-ONLY, once per stage, before any per-item work. This
	// is the LIVE production callsite; the applyUserAccessFilter twin above
	// carries the identical call so neither entry point can drift. Drops
	// nothing; 1.13.0 flips it to the same-resource rule (see uafVerbIsRead).
	warnUAFVerbNonRead(ctx, log, stageName, uaf)

	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		log.Log(ctx, FailureLevelOf(ctx, slog.LevelError, "uaf.userInfo\x00"+stageName, err),
			"userAccessFilter: cannot extract UserInfo; dropping all items (fail-closed)",
			slog.String("api", stageName),
			redact.UpstreamErr(err),
		)
		_ = setRefilteredEmpty(pig, stageName)
		res.UserInfoMissing = true
		return res
	}

	// Ship 0.30.129 ResourcesFrom contract — fail-closed.
	// Ship K / 0.30.245 — pass `dict` (full resolver scope) instead of
	// the per-stage `pig`. `dict` carries upstream stage outputs that
	// resourcesFrom expressions reference (e.g. `.crds`).
	resources, resOK := resolveRefilterUAFResources(ctx, log, stageName, uaf, dict)
	if !resOK && RequestCanceled(ctx) { // #1705
		_ = setRefilteredEmpty(pig, stageName)
		res.ClientCanceled = true
		return res
	}
	if !resOK {
		log.Log(ctx, FailureLogLevel(ctx, slog.LevelError, "uaf.resources\x00"+stageName, "unresolved"),
			"userAccessFilter: resource set unresolved; dropping all items (fail-closed)",
			slog.String("api", stageName),
		)
		_ = setRefilteredEmpty(pig, stageName)
		res.ResourcesUnresolved = true
		return res
	}
	// #1124 (SECURITY) — an object of a checked resource is checked on its own
	// resource alone; a scope item (a namespace, a name) keeps the set's OR.
	resources = uafItemResources(uaf, resources, served, servedOK)
	res.Checked = resources

	raw, ok := pig[stageName]
	if !ok || raw == nil {
		return res
	}

	switch v := raw.(type) {
	case map[string]any:
		itemsRaw, hasItems := v["items"]
		if !hasItems {
			// Single-object shape (GET-by-name). #121 1b — compile the
			// NamespaceFrom expression once (shares the hoisted signature).
			// #123 — compile NameFrom too.
			nsExpr, nsCode := compileNamespaceFrom(uaf)
			nameExpr, nameCode := compileNameFrom(uaf)
			permitted := evalSingle(ctx, log, user.Username, user.Groups, uaf, resources, v, nsExpr, nsCode, nameExpr, nameCode)
			res.EvaluateRBACCalls++
			if permitted {
				res.Kept++
			} else {
				res.Dropped++
				pig[stageName] = map[string]any{}
			}
			res.CutShort = uafCutShort(ctx, res.Dropped)
			return res
		}
		items, ok := itemsRaw.([]any)
		if !ok {
			log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.shape\x00"+stageName, fmt.Sprintf("items:%T", itemsRaw)),
				"userAccessFilter: items is not a slice; passing through unchanged",
				slog.String("api", stageName),
				slog.Any("items_type", fmt.Sprintf("%T", itemsRaw)),
			)
			return res
		}
		kept, dropped, calls := refilterSlice(ctx, log, user.Username, user.Groups, uaf, resources, items)
		v["items"] = kept
		res.Kept = len(kept)
		res.Dropped = dropped
		res.EvaluateRBACCalls = calls
		res.CutShort = uafCutShort(ctx, dropped)
		res.Finished = !res.CutShort && onlyListEnvelope(v)

	case []any:
		kept, dropped, calls := refilterSlice(ctx, log, user.Username, user.Groups, uaf, resources, v)
		pig[stageName] = kept
		res.Kept = len(kept)
		res.Dropped = dropped
		res.EvaluateRBACCalls = calls
		res.CutShort = uafCutShort(ctx, dropped)
		res.Finished = !res.CutShort

	default:
		log.Log(ctx, FailureLogLevel(ctx, slog.LevelWarn, "uaf.shape\x00"+stageName, fmt.Sprintf("result:%T", raw)),
			"userAccessFilter: unrecognised result shape; passing through unchanged",
			slog.String("api", stageName),
			slog.Any("result_type", fmt.Sprintf("%T", raw)),
		)
	}

	return res
}

// onlyListEnvelope reports whether an answer is what every list is brought to
// (normaliseListEnvelope). One with a key more passes there as it came, and can carry the
// version or the size of the whole list.
func onlyListEnvelope(v map[string]any) bool {
	for k := range v {
		if !slices.Contains(listenvelope.Keys(), k) {
			return false
		}
	}
	return true
}

// emitRefilterFalsifierFromHandler emits the per-call refilter falsifier
// from jsonHandlerCore — Ship 0.30.235 sibling of emitRefilterFalsifier.
// Output shape identical (consumed by the bench's grep harness).
func emitRefilterFalsifierFromHandler(ctx context.Context, log *slog.Logger, apiCallName string, uaf *templates.UserAccessFilterSpec, res refilterResult) {
	if log == nil || uaf == nil {
		return
	}
	log.Debug("userAccessFilter",
		slog.String("subsystem", "uaf"),
		slog.String("dispatch", "service_account"),
		slog.String("api", apiCallName),
		slog.String("verb", uaf.Verb),
		slog.String("group", uaf.Group),
		slog.String("resource", uaf.Resource),
		slog.Int("refilter_kept", res.Kept),
		slog.Int("refilter_dropped", res.Dropped),
		slog.Int("evaluate_rbac_calls", res.EvaluateRBACCalls),
	)
}

// emitRefilterFalsifier emits the per-call falsifier per plan
// §"Code-path falsifier" line:
//
//	userAccessFilter.dispatch=service_account resource_type=...
//	refilter_dropped=N refilter_kept=M evaluate_rbac_calls=K
//
// Called by the resolver right after applyUserAccessFilter completes.
func emitRefilterFalsifier(log *slog.Logger, apiCall *templates.API, res refilterResult) {
	if log == nil || apiCall == nil || apiCall.UserAccessFilter == nil {
		return
	}
	log.Debug("userAccessFilter",
		slog.String("subsystem", "uaf"),
		slog.String("dispatch", "service_account"),
		slog.String("api", apiCall.Name),
		slog.String("verb", apiCall.UserAccessFilter.Verb),
		slog.String("group", apiCall.UserAccessFilter.Group),
		slog.String("resource", apiCall.UserAccessFilter.Resource),
		slog.Int("refilter_kept", res.Kept),
		slog.Int("refilter_dropped", res.Dropped),
		slog.Int("evaluate_rbac_calls", res.EvaluateRBACCalls),
	)
}
