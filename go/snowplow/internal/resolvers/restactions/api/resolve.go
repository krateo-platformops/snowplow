// Package api executes the individual API stages of a RESTAction. Resolve
// runs each stage (HTTP endpoint calls and in-process Kubernetes GET/LIST
// loopbacks, routed through the informer cache where possible), applies the
// stage's jq, and accumulates results into the shared dict consumed by later
// stages and the RESTAction filter. It handles per-stage inner-call
// fan-out, RBAC narrowing/refiltering, sorting, and endpoint resolution.
package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/itchyny/gojq"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jqutil"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/plumbing/maps"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// iterParallelism returns the per-stage inner-call fan-out width.
//
// Default is GOMAXPROCS(0); env override RESOLVER_ITER_PARALLELISM
// (positive integer) takes precedence when set. The value is clamped
// to [1, 32] — the upper bound caps tail-latency damage from a
// pathological stage (e.g. 5000 inner calls × 100ms apiserver latency
// at unbounded width would saturate the apiserver, the snowplow pod's
// HTTP client pool, AND the Go scheduler simultaneously).
//
// Per architect's design 0.30.95: bound is hard-capped at the resolver
// boundary, NOT per-resource — no per-GVR carve-outs (feedback_no_special_cases.md).
//
// Ship F2 (0.30.125): a resolve under cache.WithPrewarmIterSerial — the
// SA content-population pass — gets parallelism 1. The content pass
// uncaps the iterator (full per-namespace fan-out, the #159 OOM
// territory) but runs behind the 503 readiness gate with no latency
// budget, so it forces the fan-out serial to hold peak RSS down. This
// is CONTEXT-SCOPED: every real /call carries no marker and keeps the
// GOMAXPROCS/env width.
func iterParallelism(ctx context.Context) int {
	if cache.PrewarmIterSerialFromContext(ctx) {
		return 1
	}
	n := runtime.GOMAXPROCS(0)
	if s := os.Getenv("RESOLVER_ITER_PARALLELISM"); s != "" {
		if v, err := strconv.Atoi(s); err == nil && v > 0 {
			n = v
		}
	}
	if n > 32 {
		n = 32
	}
	if n < 1 {
		n = 1
	}
	return n
}

// lazyRegisterSlowThreshold is the ceiling above which EnsureResourceType
// emits a WARN log line. The call itself is just `rw.mu.Lock()` plus a
// `factory.ForResource` + goroutine spawn — sub-millisecond expected.
// Anything above this threshold means rw.mu is heavily contended or
// factory.ForResource is doing real work (rare client-go discovery
// path). The threshold is intentionally aggressive so the falsifier
// fires before 8s-class first-read symptoms accumulate.
const lazyRegisterSlowThreshold = 250 * time.Millisecond

const (
	//annotationKeyVerboseAPI = "krateo.io/verbose"
	// headerAcceptJSON is the default per-stage Accept header. Since the
	// feat/restaction-yaml-response ship (snowplow-side JSON-or-YAML
	// external-GET relaxation) it advertises YAML media types in addition
	// to JSON — strictly MORE permissive. This only affects the EXTERNAL
	// HTTP-fetch path (httpFetchAllowingNonJSON); the internal-rest-config
	// and informer dispatch paths bypass the HTTP client entirely and do
	// not honour this header, so the no-regression invariant (AC4) holds.
	// Helm repositories ignore Accept anyway and serve index.yaml as
	// text/plain or text/yaml regardless — the relaxation is what lets
	// that body through (the prior plumbing path 406'd it before the body
	// was read).
	headerAcceptJSON = "Accept: application/json, application/x-yaml, text/yaml"

	// envVerboseWireDump is the Ship 0.30.121 R1-b operator kill-switch
	// for httpcall's DumpResponse verbose wire-dump. When false (the
	// default) endpoint.Debug is NEVER set regardless of the per-RESTAction
	// krateo.io/verbose annotation — so a stray annotation on a heavy
	// RESTAction cannot OOM the pod. Only when this is explicitly "true"
	// does the per-call verbose decision (R1-a) get a chance to flip Debug.
	envVerboseWireDump = "RESOLVER_VERBOSE_WIRE_DUMP"
)

// verboseWireDumpEnabled reports whether the R1-b operator kill-switch
// permits the httpcall verbose wire-dump at all. Default false.
func verboseWireDumpEnabled() bool {
	return env.Bool(envVerboseWireDump, false)
}

// callWantsWireDump implements the Ship 0.30.121 R1-a per-call verbose
// decision. The verbose wire-dump (httpcall DumpResponse) stringifies the
// entire HTTP response body — for a K8s collection LIST that is the
// multi-MB compositions envelope, the dominant transient-memory cost. A
// K8s collection LIST is identified by ParseAPIServerPathToDep yielding a
// parseable apiserver path with an EMPTY object name. For every other
// call shape (a GET-by-name, an external endpoint, a nested /call) the
// body is small and the wire-dump is cheap — verbose stays available
// there for debugging. The decision is keyed on the parsed call shape
// ONLY — no resource/name literal (feedback_no_special_cases).
func callWantsWireDump(verbose bool, callPath string) bool {
	if !verbose {
		return false
	}
	if gvr, _, name, ok := cache.ParseAPIServerPathToDep(callPath); ok && name == "" {
		// A K8s collection LIST — suppress the wire-dump (this is the
		// ~1.94 GiB alloc_space line). gvr is parsed only to confirm the
		// apiserver-path shape; its value is not otherwise needed.
		_ = gvr
		return false
	}
	return true
}

type ResolveOptions struct {
	RC      *rest.Config
	AuthnNS string
	Verbose bool
	Items   []*templates.API
	PerPage int
	Page    int
	// Cursor (#874) — the data source's continuation token from the previous
	// page. On a paginated resolve it is added to the jq dict as
	// .slice.cursor next to page/perPage/offset, so a cursor-paging RESTAction
	// (one that emits slice.cursor) is handed back where it left off.
	Cursor string
	Extras map[string]any

	// Watcher is the cluster-wide informer cache. When nil (the
	// default at 0.30.1, since CACHE_ENABLED defaults to false),
	// every API call takes the apiserver branch via httpcall.Do.
	// Routing for K8s-served endpoints flips on at 0.30.2.
	Watcher *cache.ResourceWatcher

	// RESTActionNamespace / RESTActionName identify the owning
	// RESTAction CR (Ship E, 0.30.116). They are folded into the
	// per-api-stage L1 key so a stage id is scoped to its RESTAction.
	// restactions.Resolve threads them from the RESTAction's
	// ObjectMeta. Empty when the caller did not supply them — the
	// api-stage key-swap then no-ops for that resolve (cache miss is
	// always safe), so a caller that forgets to thread them degrades
	// to the 0.30.115 path rather than mis-keying.
	RESTActionNamespace string
	RESTActionName      string

	// Provenance (#443 part 2) says who vouches for Items. The zero value,
	// ProvenanceStored, is today's behaviour. ProvenanceCallerSupplied (an
	// inline dry-run draft) switches UAF stages and endpointRef Secret reads
	// to the caller's own identity (see Provenance).
	Provenance Provenance

	// SpecFilter is the owning RESTAction's spec.filter, read ONLY by the
	// #603 PR-2 shadow's read-set analysis (narrow.go). Nil is safe: the
	// analysis then reads the whole dict, a sound over-approximation.
	SpecFilter *string
}

// accumulateErrorKey implements Ship 0.30.257 (#313) Option W-A: the shared
// dict[errorKey] is an ACCUMULATING slice rather than last-wins, so an
// iterator stage with K failing items surfaces ALL K errors (not just the
// last). All iterator items of a stage share ONE errorKey (setup.go:59), so
// the pre-0.30.257 `dict[errorKey] = value` clobbered earlier item errors —
// the long-standing ContinueOnError=true last-wins bug (trace §1.2 / §2.3).
//
//   - absent          → []any{value}
//   - already []any   → append(existing, value)
//   - a non-slice     → []any{existing, value}  (defensive promotion: a prior
//     scalar from any non-iterator path is preserved, never
//     dropped)
//
// The []any appended to is this function's own, or a stage value under the same
// name: mergeStageValue stored that one with no spare capacity, so the append
// never writes into the list it came from.
//
// CONCURRENCY: `dict` is the shared serve map written by parallel iterator
// workers; the caller MUST hold dictMu across this call (the three worker
// error branches do — resolve.go error sites). The append is NOT internally
// locked — keeping the lock at the call site mirrors the existing
// dict[ErrorKey]-write pattern and keeps the whole error-record + (in the
// httpcall branch) the asMap decision inside one critical section. Exercised
// concurrently by TestResolve_IteratorErrorCollection_Race under -race.
func accumulateErrorKey(dict map[string]any, key string, value any) {
	existing, present := dict[key]
	if !present {
		dict[key] = []any{value}
		return
	}
	if slice, ok := existing.([]any); ok {
		dict[key] = append(slice, value)
		return
	}
	// A present non-slice value (scalar/map from any path) — promote to a
	// slice so neither the prior value nor the new one is silently dropped.
	dict[key] = []any{existing, value}
}

// resolveRun bundles the resolve-INVARIANT state for a single Resolve call:
// values written ONCE by newResolveRun and constant for the whole resolve.
// It is unexported, built one-per-call, and NEVER shared across goroutines
// (each concurrent Resolve builds its own). Mirrors the newPhase1Walker
// constructor-with-positional-required-args precedent (design §1 / §3.1).
//
// CONCURRENCY (feedback_shared_vs_copy_is_a_concurrency_change): the per-STAGE
// mutable primitives (dictMu, g, gctx, itemErrs, iterStart, wireVerbose) are
// DELIBERATELY NOT fields here — they are re-created each stage and would
// either outlive their stage or alias across stages if promoted to fields.
// They stay method-/loop-local. The only mutated field is `dict`, which is
// already the shared-across-goroutines serve map today, guarded by the
// stage-local dictMu (unchanged). Net: zero new sharing — PROVEN by the
// unchanged -race corpus (TestResolve_ConcurrentRequestsDoNotCrossPollinate,
// TestShip2a_FullResolve_ManagedFields_Race, etc.).
type resolveRun struct {
	// stageRef is the endpointRef the current stage resolved (its templated
	// name rendered), set by resolveStageEndpoint and carried to the stage's
	// dials for the record (#1283). Stages run one at a time.
	stageRef *templates.Reference

	ctx             context.Context
	log             *slog.Logger
	opts            ResolveOptions            // verbatim caller opts (RC already non-nil)
	dict            map[string]any            // the shared serve map (guarded per-stage by dictMu)
	mapper          endpointReferenceMapper   // per-user endpoint reference resolver
	apistageEnabled bool                      // F1 content-keyed api-stage L1 gate (read once)
	apistageStore   *cache.ResolvedCacheStore // nil when apistage disabled / store unavailable
	stageErrSink    *cache.StageErrorSink     // nil on the request path (refresher-only)
	// outcomes (#443 part 2, #904) collects this resolve's per-stage outcomes:
	// the #904 dependent-write rule reads them between stages, and the
	// top-level resolve's are the X-Snowplow-Stage-Outcomes header. Never nil
	// once ResolveWithFailure has started the run (claimStageOutcomes).
	outcomes      *StageOutcomes
	pipTimingSink *cache.PIPStageTimingSink // nil on the request path (PIP-seed-only)
	// failure (#709) is the first stage, in topological order, that failed
	// without continueOnError. Written only by the orchestrator goroutine
	// between stages (runStage after g.Wait), never by a worker.
	failure *StageFailure
	// notServed (#1858 review F6, not_served.go) holds the not-served
	// candidates of every failure that can fail this resolve; notServedOther
	// is set by any such failure that is not one. The StageFailure carries the
	// candidates only when notServedOther is unset (finalFailure). Workers
	// write them (recordItemErrorAs), hence notServedMu.
	notServedMu    sync.Mutex
	notServed      []*notServedCandidate
	notServedOther bool
	// narrow (#603 PR-2 SHADOW, narrow.go) records this resolve's list edges
	// and how their calls were served; nil = plain recording.
	narrow *narrowRun
	// reads (#1883, read_edges.go): what this resolve read, and whether nothing
	// can refresh the cell for one of the reads. No part of #603.
	reads readGaps
	// emptyPlans (#1883) is written by the stage loop only, never by a worker.
	emptyPlans []emptyPlanTarget
}

// newResolveRun builds the per-call resolveRun. user is already resolved by
// the caller (Resolve owns the R-pre3 UserInfo-error early-exit, so the
// constructor never has to surface that error). The constructor performs
// P2(mapper)/P3(dict)/P4(gate+sinks) of the original inline flow verbatim —
// including the "base dict for api resolver" Info log at the end of dict
// construction, which MUST fire after the caller's "created api map" Debug
// log (slog event order is gated).
func newResolveRun(ctx context.Context, opts ResolveOptions, log *slog.Logger, user jwtutil.UserInfo) *resolveRun {
	// Endpoints reference mapper
	mapper := endpointReferenceMapper{
		authnNS:    opts.AuthnNS,
		username:   user.Username,
		groups:     user.Groups,
		act:        user.Act,                 // #1560: credsecret.Select reads it
		issuedAt:   credsecret.IssuedAt(ctx), // #1934
		rc:         opts.RC,
		provenance: opts.Provenance,
	}

	dict := map[string]any{}
	if opts.Extras != nil {
		dict = maps.DeepCopyJSON(opts.Extras)
	}

	if opts.PerPage > 0 && opts.Page > 0 {
		sl := map[string]any{
			"page":    opts.Page,
			"perPage": opts.PerPage,
			"offset":  (opts.Page - 1) * opts.PerPage,
		}
		if opts.Cursor != "" {
			sl["cursor"] = opts.Cursor // #874
		}
		dict["slice"] = sl
	}

	// #487: the base dict is the request extras (client-chosen keys and
	// values, identity extras included) plus the slice. Totals and per-entry
	// {type, bytes, sha256} under key labels only (#490: lazy, zero-cost when
	// debug is off).
	log.LogAttrs(ctx, slog.LevelDebug, "base dict for api resolver", redact.DictAttr("dict", dict))

	// Ship F1 (0.30.119): the content-keyed api-stage L1 is active
	// whenever the resolved-output store is on (ApistageL1Enabled folded
	// under the cache master gate per #57). Read the gate + the store
	// handle ONCE before the loop; with the store off both stay inert and
	// every call runs the byte-identical 0.30.118 path.
	//
	// Unlike Ship E's per-stage, per-user key, the F1 content layer keys
	// each K8s CALL by its (gvr, namespace, name-or-empty) — identity-
	// free, shared. No owning-RESTAction scoping is needed (the call
	// tuple fully identifies the content unit), so RESTActionName is no
	// longer consulted.
	apistageEnabled := cache.ApistageL1Enabled()
	var apistageStore *cache.ResolvedCacheStore
	if apistageEnabled {
		apistageStore = cache.ResolvedCache()
		if apistageStore == nil {
			apistageEnabled = false
		}
	}

	// Ship 0.30.120 layer (b) — error-aware Put-gate sink. The background
	// refresher installs an *atomic.Int64 on ctx via WithStageErrorSink;
	// each dict[call.ErrorKey] write below bumps it so resolveAndPopulateL1
	// can decline to overwrite a good L1 entry with a result produced
	// under a swallowed (continueOnError'd) stage error. On the normal
	// request path no sink is installed — stageErrSink is nil, the bump
	// sites are no-ops, and this resolve is byte-identical to 0.30.119.
	stageErrSink := cache.StageErrorSinkFromContext(ctx)

	// Ship 0.30.192 — pure-additive per-stage timing sink. Installed by
	// phase1_pip_seed.go's seedOneRestaction so cost-attribution data
	// flows into a structured slog line. Production /call requests
	// install no sink; pipTimingSink is nil and every recorder branch
	// below is a nil-receiver no-op (no behavioural change).
	pipTimingSink := cache.PIPStageTimingSinkFrom(ctx)

	return &resolveRun{
		ctx:             ctx,
		log:             log,
		opts:            opts,
		dict:            dict,
		mapper:          mapper,
		apistageEnabled: apistageEnabled,
		apistageStore:   apistageStore,
		stageErrSink:    stageErrSink,
		pipTimingSink:   pipTimingSink,
	}
}

// recordItemError is the Ship 0.30.257 (#313) per-item hard-error triad,
// deduplicated from the three worker error branches (in-process-nested-call /
// internal-rest-config / httpcall.Do). It performs, in order:
//
//  1. W-A: accumulate accumVal under the shared dict[errKey] (the per-item
//     errors accumulating-slice), holding mu across the append — the caller's
//     stage-local dictMu (the lock is taken WITHOUT defer, matching the
//     explicit Lock()/Unlock() the three inline error blocks used).
//  2. Layer (b): Bump the stage-error sink with (id, bumpMsg) so the error-
//     aware Put-gate / request-path Cache-A guard see the failure. Nil-
//     receiver-safe (no sink on the request path).
//  3. Option C-A: record itemErr into this item's disjoint slot itemErrs[i].
//     itemErr is nil when the caller's call.ContinueOnError was true (the
//     caller builds it ONLY inside its `!ContinueOnError` gate, preserving
//     the lazy fmt.Errorf and — critically — the per-site %w (nested /
//     internal-rest-config, wrapping an error) vs %s (httpcall, formatting
//     res.Message string) wrapping verbatim).
//
// accumVal and bumpMsg are SEPARATE params because the httpcall branch
// accumulates the asMap (a map, when AsMap succeeded) while it Bumps the
// res.Message string — the two are not always the same value (the other two
// branches pass <err>.Error() for both).
//
// CONCURRENCY: runs inside the iterator errgroup worker; mu serialises the
// dict[errKey] append against peer workers, and itemErrs[i] is a disjoint
// pre-sized slot (no lock needed — same property the inline code relied on).
// Exercised under -race by TestResolve_IteratorErrorCollection_Race.
func (r *resolveRun) recordItemError(mu *sync.Mutex, itemErrs *stageSlots, id string, i int, errKey string, accumVal any, bump stageSample, itemErr error) {
	r.recordItemErrorAs(stageReasonOf(accumVal), mu, itemErrs, id, i, errKey, accumVal, bump, itemErr)
}

// recordItemErrorAs is recordItemError with the stage outcome's reason named by
// the caller instead of read from accumVal: a refusal snowplow decided whose
// errorKey value is plain text (background_write.go, #1288 WriteRefused).
func (r *resolveRun) recordItemErrorAs(reason string, mu *sync.Mutex, itemErrs *stageSlots, id string, i int, errKey string, accumVal any, bump stageSample, itemErr error) {
	// #1713 — recorded into this item's slot; the stage folds the slots into
	// dict[errKey] in item order after g.Wait() (stageSlots.merge).
	mu.Lock()
	itemErrs.addErr(i, errKey, accumVal)
	mu.Unlock()
	// Each case taints the narrowing right before its bump (R6, narrow_765_test.go).
	if bump.certain {
		r.taintNarrow() // #603 PR-2
		r.stageErrSink.BumpCertain(id, bump.sample())
	} else if bump.err != nil {
		r.taintNarrow() // #603 PR-2 — an errored resolve narrows nothing
		r.stageErrSink.BumpErr(id, bump.err)
	} else if bump.status {
		r.taintNarrow() // #603 PR-2
		r.stageErrSink.BumpStatus(id, bump.code, bump.reason, bump.msg)
	} else {
		r.taintNarrow() // #603 PR-2
		r.stageErrSink.Bump(id, bump.own)
	}
	r.outcomes.fail(id, reason)
	if itemErr != nil {
		// #709 — keep the status this item recorded, so a resolve whose
		// RESTAction filter cannot produce a value reports it (stage_failure.go).
		itemErrs.errs[i] = newStageItemFailure(id, accumVal, itemErr)
		itemErrs.samples[i] = bump.sample()
		r.noteFailureForNotServed(itemErr)
	}
}

// recordRBACDeny records a per-identity deny snowplow decided from RBAC (a
// *regateDeniedError: branch C's re-gate, or a LIST served from snowplow's own
// copy that the requester may not make, #961) exactly as the apiserver's own
// 403 on the requester's dial is recorded (#681 F2, resolve.go's branch E): the
// ONE identity-free canonical body under errorKey (so the stage outcome reads
// Forbidden and continueOnError behaves the same), the same item error, and a
// bump of the per-identity forbidden sink at the same site, for the same item,
// as the stage-error bump. external is false: nothing was dialed.
func (r *resolveRun) recordRBACDeny(dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions, deny error) {
	var itemErr error
	if !call.ContinueOnError {
		itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, deny)
	}
	r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, canonicalForbiddenBody(canonicalAnswerOf(deny)), errSample(deny).asCertain(), itemErr)
	if itemErr == nil { // a resolve that stops here has not read the rest
		r.explainFailure()
	}
	notePerIdentityForbidden(r.ctx, false)
}

// recordDefiniteNotFound records a #1080 definite NotFound decided at branch C
// (N2): the canonical identity-free NotFound body under errorKey, the item
// error a stage without continueOnError would carry (never, by the classifier),
// and a bump of the per-identity definite-answer sink at the same site, for the
// same item, as the stage-error bump. Not external: branch C's SA dial is not an
// external touch. notFound is definiteNotFoundMessage's canonical answer.
func (r *resolveRun) recordDefiniteNotFound(dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions, notFound canonicalAnswer) {
	msg := notFound.msg
	var itemErr error
	if !call.ContinueOnError {
		itemErr = fmt.Errorf("api %s item %d failed: %s", id, i, msg)
	}
	// #1319 — its own closed code (NotFoundForRequester, a denial for the
	// client), not the NotFound a plain 404 reads: the errorKey body is the
	// same canonical 404 Status.
	r.recordItemErrorAs(StageReasonNotFoundForRequester, dictMu, itemErrs, id, i, call.ErrorKey, canonicalNotFoundBody(notFound), ownSample(msg).asCertain(), itemErr)
	if itemErr == nil {
		r.explainFailure()
	}
	notePerIdentityForbidden(r.ctx, false)
}

// recordServedListDeny is recordRBACDeny for a LIST served from the informer or
// the api-stage content cell (dispatch names which), with the failure line an
// expected per-identity deny logs (#711: WARN once per cell generation, DEBUG
// after).
func (r *resolveRun) recordServedListDeny(dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions, deny error, dispatch string) {
	r.log.Log(r.ctx, expectedDenyLevel(r.ctx, stageFailureTarget(id, call.Path)), "api call response failure", slog.String("name", id),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName),
		redact.PathAttr("path", call.Path),
		slog.String("dispatch", dispatch),
		redact.UpstreamErr(deny))
	r.recordRBACDeny(dictMu, itemErrs, id, i, call, deny)
}

// stageAction encodes what the per-stage endpoint resolution tells the
// orchestrator to do next. The helper that resolves the endpoint is pure-ish
// (it logs + writes its own C-2 empty result) and returns one of these; the
// ORCHESTRATOR owns the recordStageTiming()-before-exit invariant and the
// loop control-flow (continue / return dict). This keeps every stage-exit's
// recordStageTiming() in ONE place (design §3.2 / §2.4).
type stageAction int

const (
	stageProceed  stageAction = iota // endpoint resolved; continue the stage
	stageContinue                    // skip to next stage (C-2: UAF SA-endpoint err; dict[id] already set)
	stageReturn                      // truncate the resolve (R-2: non-UAF resolveOne err)
)

// resolveStageEndpoint resolves the dispatch Endpoint for one stage. UAF
// stages use the snowplow-SA endpoint (cluster-wide read); non-UAF stages go
// through the per-user clientconfig (or the named EndpointRef). It replaces
// the inline P5e block verbatim, INCLUDING the two slog.Error sites and the
// C-2 empty-result write — but NOT the recordStageTiming()/continue/return,
// which the orchestrator runs based on the returned stageAction.
//
//   - UAF + SA-endpoint err → log; dict[id]={items:[]}; return (zero, stageContinue)
//     (C-2: fail-closed-but-respond, the stage produces an empty result and
//     the loop continues — downstream stages still run).
//   - non-UAF + resolveOne err → log; return (zero, stageReturn)
//     (R-2: the resolve truncates — the orchestrator returns r.dict).
//   - success → return (ep, stageProceed).
//
// held (#723/#724) reports whether the resolved endpoint presents a credential
// snowplow holds and attaches itself — the SA endpoint, or the per-user
// `<user>-clientconfig` resolved for a nil ref — as opposed to a named
// endpointRef carrying a third party's OWN credential. runStage marks the
// dispatch ctx with credhttp.WithHeldCredential on it, and the dial site then
// builds a client that never follows a redirect. Provenance, never shape.
//
// The stage's endpointRef is r.stageRef: rendered and passed through the #1025
// rule by refuseStageEndpointRef, which runStage runs for every stage before
// the plan; runStage reaches this function only when the plan has a request
// (#1477). TestRev1032_ResolveOneOnlyBehindRefusePerUserRef keeps both true.
func (r *resolveRun) resolveStageEndpoint(id string, apiCall *templates.API, uafActive bool) (endpoints.Endpoint, bool, bool, stageAction) {
	ref := r.stageRef
	if uafActive && r.opts.Provenance == ProvenanceCallerSupplied {
		// #443 part 2 — an inline (caller-vouched) draft's UAF stage dials the
		// CALLER's own clientconfig, never the ServiceAccount: isSA=false, so
		// the SA-dial mark never fires. The refilter still runs unchanged. A
		// path the caller cannot list is then the apiserver's 403 stage error.
		resolved, isSA, err := r.mapper.resolveOne(r.ctx, nil)
		if err != nil {
			r.auditEndpointUnresolved(apiCall, nil, err)
			r.log.Log(r.ctx, FailureLevelOf(r.ctx, slog.LevelError, "stage.uaf.callerEndpoint\x00"+id, err),
				"userAccessFilter (caller-supplied): unable to resolve the caller's endpoint",
				slog.String("name", id), redact.UpstreamErr(err))
			return endpoints.Endpoint{}, false, false, stageReturn
		}
		// nil ref: the caller's own clientconfig, which snowplow holds.
		return resolved, isSA, stageHoldsCredential(uafActive, ref), stageProceed
	}
	if uafActive {
		saEP, saErr := serviceAccountEndpointFn()
		if saErr != nil {
			r.log.Log(r.ctx, FailureLevelOf(r.ctx, slog.LevelError, "stage.uaf.saEndpoint\x00"+id, saErr),
				"userAccessFilter: cannot acquire ServiceAccount endpoint; falling through to per-user dispatch (degraded mode)",
				slog.String("name", id), redact.UpstreamErr(saErr))
			// Fail-closed-but-respond: per Revision 5 atomic
			// ship there is no toggle to fall back to the
			// per-user path correctly (we'd leak the user
			// bearer token to a SA-marked stage). Returning
			// an empty result for this stage and continuing.
			r.dict[id] = map[string]any{"items": []any{}}
			// #760 — that empty is a stage FAILURE (typically a transient
			// token-file read), not "no resources": the sink bump every L1 Put
			// gate declines on. A fixed class, never the acquire error's text.
			// #904 — and the stage FAILED: a write stage depending on it is
			// not sent. (A caller-supplied resolve's UAF stage dials the
			// caller's endpoint above and never reaches this branch.)
			r.taintNarrow() // #603 PR-2 — a failed stage narrows nothing
			r.stageErrSink.Bump(id, uafSAEndpointUnavailableMsg)
			r.outcomes.fail(id, StageReasonError)
			return endpoints.Endpoint{}, false, false, stageContinue
		}
		// The UAF stage dials the SA endpoint → isSAEndpoint=true (provenance): the
		// dial site threads the SA token FILE (#267).
		return *saEP, true, stageHoldsCredential(uafActive, ref), stageProceed
	}
	resolved, isSA, err := r.mapper.resolveOne(r.ctx, ref)
	if err != nil {
		r.auditEndpointUnresolved(apiCall, ref, err)
		// #1882 — an unchanged failure logs once at ERROR, then DEBUG, although
		// its answer is never stored (endpoint_ref_failure.go). The line names the
		// RESTAction and the stage, never the Secret or its namespace.
		r.log.Log(r.ctx, r.endpointRefFailureLevel(id, apiCall, ref, err),
			"unable to resolve api endpoint reference",
			slog.String("name", id),
			slog.String("restaction_namespace", r.opts.RESTActionNamespace),
			slog.String("restaction_name", r.opts.RESTActionName),
			redact.UpstreamErr(withoutRequestURL(err)))
		// #1115 — the endpointRef Secret read is a network exchange of this
		// request: if the page budget ended it, the stage outcome reads
		// Timeout (the truncating exit's Error ranks below it).
		if be := (*pagebudget.ExhaustedError)(nil); errors.As(err, &be) {
			r.outcomes.fail(id, StageReasonTimeout)
		}
		return endpoints.Endpoint{}, false, false, stageReturn
	}
	r.endpointRefResolved(id, apiCall, ref) // #1882: its next failure is a new one
	// A nil ref resolved to the ctx-carried SA endpoint (isSA) or the per-user
	// clientconfig: both are held. A named ref carries its own credential
	// (resolveOne reports isSA only for a nil ref).
	return resolved, isSA, stageHoldsCredential(uafActive, ref), stageProceed
}

// stageHoldsCredential is whether a stage's endpoint presents a credential
// snowplow holds (#723/#724), decided from the stage's SHAPE so it is known
// before the endpoint is resolved (#1477: the plan needs it, and the endpoint
// is resolved only when the plan has a request). A userAccessFilter stage dials
// the ServiceAccount, or for a caller-supplied draft the caller's own
// clientconfig: held. Otherwise a nil endpointRef dials the ctx-carried
// ServiceAccount endpoint or the caller's own clientconfig: held. A named
// endpointRef carries a third party's own credential: not held (resolveOne
// never reports a named ref as the ServiceAccount, and #1025 refuses one that
// names a per-user credential). ref is the stage's endpointRef, rendered or
// not: rendering never turns a nil ref into a named one or back.
func stageHoldsCredential(uafActive bool, ref *templates.Reference) bool {
	return uafActive || ref == nil
}

// refuseStageEndpointRef renders the stage's endpointRef into r.stageRef and
// applies the #1025 rule to it; it reports whether the stage was refused.
// runStage calls it for EVERY stage, before the plan (#1477 review B1), so the
// rule is decided whatever the data, like refuseUAFOnNonReadVerb: a stage whose
// iterator yields nothing is refused all the same. It reads and dials nothing:
// the render is jq over r.dict, the rule a name check.
//
// #113 — the endpointRef.name is templated through the SAME jq/extras evaluator
// that already renders this stage's path/payload/headers (evalJQ over r.dict),
// so `.name` resolves identically to how `path` resolves it. ONLY the templated
// (MaybeQuery-shaped) named-ref path is touched; a nil ref (internal/clientconfig
// synthesis) and a literal ref pass through byte-identically (§1.3, guardrail
// (a): namespace stays literal, never templated).
//
// #1025 — every stage passes here before it branches on userAccessFilter, so
// the one rule covers every stage: a named ref to a per-user credential Secret
// is refused for every provenance, literal or templated, UAF or not (a UAF
// stage ignores its endpointRef, but naming one is still refused). Same
// truncating posture as any endpoint-resolve failure (R-2 stageReturn); nothing
// was read or dialed. The Secret name embeds a username, so it is not logged,
// in clear or as a label (#1192), nor is its namespace (#1882).
func (r *resolveRun) refuseStageEndpointRef(id string, apiCall *templates.API) (refused bool) {
	ref, templated := r.evalEndpointRef(apiCall.EndpointRef)
	r.stageRef = ref
	if err := r.mapper.refusePerUserRef(ref); err != nil {
		// audit#22 (a) — denied, per_user_credential_ref. The record never
		// carries the reference: its name embeds a username. With no
		// endpoint resolved, it names no target (marked target).
		r.auditStageRefusal(r.ctx, stageRefusal{apiCall: apiCall,
			outcome: audit.OutcomeDenied, reason: audit.DenialPerUserCredentialRef})
		r.log.Log(r.ctx, FailureLevelOf(r.ctx, slog.LevelError, endpointRefTarget(id, ref)+"\x00refused", err),
			"endpointRef refused: it names a per-user credential Secret",
			slog.String("name", id),
			slog.String("provenance", provenanceLabel(r.opts.Provenance)),
			slog.Bool("templated", templated),
			slog.String("restaction_namespace", r.opts.RESTActionNamespace),
			slog.String("restaction_name", r.opts.RESTActionName))
		return true
	}
	return false
}

// evalEndpointRef renders a templated endpointRef.name (#113). For a nil ref or
// a non-templated (literal) name it returns the ref UNCHANGED with templated=false
// (byte-identical to pre-#113 — the internal nil-ref synthesis and static author
// refs are untouched). For a MaybeQuery-shaped name it evaluates the name through
// evalJQ against r.dict (the SAME per-stage dict path/payload/headers see, so
// `.name` resolves identically), RFC1123-sanitizes the result, applies guardrail
// (a) (namespace stays the author-literal — NEVER templated) and returns
// templated=true. Guardrail (b) — a name that resolves to a per-user credential
// Secret — is not applied here: since #1025 resolveStageEndpoint applies the
// one rule (refusePerUserRef) to every ref, templated or literal, on the
// normalised name this returns, before any lookup. A jq
// error keeps the §1.2 honest-error posture — the error string is still
// sanitized to a name that resolves to a Secret miss downstream, byte-identical
// to pre-#341 — but #341 now also SURFACES it (a DEBUG line +
// snowplow_nondial_jq_error_total) instead of swallowing it silently; not a new
// error class.
func (r *resolveRun) evalEndpointRef(ref *templates.Reference) (*templates.Reference, bool) {
	if ref == nil {
		return ref, false
	}
	if _, isTemplate := jqutil.MaybeQuery(ref.Name); !isTemplate {
		// Static/literal name: passed through, NOT templated. The caller
		// (resolveStageEndpoint) still applies the #1025 per-user credential
		// rule to it.
		return ref, false
	}
	// #341 — NON-dial evalJQ-swallow cleanup (#302 sibling). Render through
	// evalJQE and SURFACE a jq error (a DEBUG line + the per-site
	// snowplow_nondial_jq_error_total counter). Behaviour is BYTE-IDENTICAL to the
	// pre-#341 evalJQ swallow: on error we feed the SAME error-string to
	// MakeDNS1123Compatible, so the name still sanitizes to a downstream Secret
	// miss (the §1.2 honest-error posture) — the only change is the error is now
	// observable instead of invisible.
	rendered, jqErr := evalJQE(ref.Name, r.dict)
	if jqErr != nil {
		bumpNondialJQError(nondialEndpointRefName)
		r.log.Debug("endpoint_ref.name.jq_error",
			slog.String("restaction_namespace", r.opts.RESTActionNamespace),
			slog.String("restaction_name", r.opts.RESTActionName),
			redact.UpstreamErr(jqErr),
		)
		rendered = jqErr.Error() // byte-identical to evalJQ's pre-#341 swallow value
	}
	// Normalised BEFORE the caller applies the #1025 rule, so the rule
	// checks the name that is looked up.
	name := kubeutil.MakeDNS1123Compatible(rendered)
	// Guardrail (a): namespace is NEVER templated in V1 — it stays the
	// author-authored literal, so a templated name can only ever select WITHIN
	// the namespace the RA author already chose (the credential-store trust
	// boundary).
	return &templates.Reference{Name: name, Namespace: ref.Namespace}, true
}

// planStage is the first half of the stage's plan (#1477), run BEFORE the
// stage's endpoint is resolved: the per-call elements (stagePlanElements). It
// returns ok=false, with the stage's outcome already recorded, when the plan
// has no request: an iterator that failed (#638, a stage error), or one that
// yielded nothing (C-3, the empty plan). Neither reads the endpointRef Secret,
// the ServiceAccount token or the caller's clientconfig, and neither logs above
// DEBUG beyond the iterator's own error. planCtx carries the stage's held-
// credential provenance (stageHoldsCredential), which is all planning needs of
// the endpoint.
func (r *resolveRun) planStage(planCtx context.Context, id string, apiCall *templates.API) (elems []any, ok bool) {
	elems, ok, _ = r.planStageKind(planCtx, id, apiCall)
	return elems, ok
}

// planStageKind is planStage that also says WHY ok is false: empty is true only
// for the C-3 empty plan (an iterator that evaluated to zero items), never for
// an iterator failure or a client cancel. The access stage (#1730) needs the
// difference: its output for an empty plan is the empty list.
func (r *resolveRun) planStageKind(planCtx context.Context, id string, apiCall *templates.API) (elems []any, ok, empty bool) {
	elems, iterErr := stagePlanElements(r.ctx, r.log, apiCall, r.dict)
	if iterErr != nil && ClientCanceled(r.ctx, iterErr) {
		// #1705 — the client left (stagePlanElements logged the one DEBUG line):
		// no stage error, no sink bump, no outcome. Nothing is dispatched.
		return nil, false, false
	}
	if iterErr != nil {
		// #638 — a non-benign iterator compile/eval error FAILS the stage. It
		// used to be logged only: the stage ran a partial-or-empty plan and the
		// result was cacheable (no sink bump). Now it is the same stage-error
		// triad every other stage failure takes — dict[errorKey] accumulates
		// the message, the stage-error sink is bumped so every L1 Put declines,
		// and the stage outcome is Error — and nothing is dispatched (dict[id]
		// stays unset). Downstream stages still run (#313 C-A: no truncation).
		// Runs on the stage-loop goroutine before any worker exists, so dict
		// needs no lock.
		msg := iterErr.Error()
		// #1569 — the same failure stagePlanElements logged: the same target.
		r.log.Log(planCtx, FailureLevelOf(r.ctx, slog.LevelError, stageIteratorTarget(apiCall), iterErr),
			"stage iterator failed; stage not dispatched",
			slog.String("name", id),
			slog.String("restaction_namespace", r.opts.RESTActionNamespace),
			slog.String("restaction_name", r.opts.RESTActionName))
		r.recordStageFailure(id, apiCall, msg, iterErr)
		return nil, false, false
	}
	if len(elems) == 0 {
		r.emptyPlan(id, apiCall)
		return nil, false, true
	}
	return elems, true, false
}

// recordStageFailure is the stage-error triad an iterator failure takes (#638):
// dict[errorKey] accumulates msg, the stage-error sink is bumped so every L1 Put
// declines, and the stage outcome is Error. It sets no resolve failure and
// leaves dict[id] unset. The access stage (#1730) takes the same path for a
// field render error or an RBAC evaluation error.
func (r *resolveRun) recordStageFailure(id string, apiCall *templates.API, msg string, err error) {
	accumulateErrorKey(r.dict, ptr.Deref(apiCall.ErrorKey, "error"), msg)
	r.taintNarrow() // #603 PR-2
	r.stageErrSink.BumpErr(id, err)
	r.outcomes.fail(id, StageReasonError)
}

// emptyPlan is C-3 (a normal "continue" condition): a stage whose plan has no
// request to send — an iterator that evaluated to zero items (planStage), or
// one whose every item a guard refused (fanoutPlan, after
// failRefusedItems recorded each refusal). Benign and per-resolve — DEBUG, not
// the WARN that dominates the healthy-cluster firehose. The stage's dict[id]
// stays unset.
func (r *resolveRun) emptyPlan(id string, apiCall *templates.API) {
	// #1883 (was #279 C3) — no request, no read: the stage's output depends on what
	// its plan was computed from, not on its target. The target's list edge is
	// recorded only when a read of this resolve cannot refresh the cell itself, which
	// is known when the last stage has run (settleEmptyPlans). The target is known
	// here only when the path template names it statically:
	// ParseAPIServerListDepSkeleton returns ok=false on a templated
	// version/resource/namespace, and that residual stays with the #285 seed re-walk
	// fence. The informer is registered here because the stage reads the list as
	// soon as its iterator yields something: for a caller who may read it, and for
	// every caller when snowplow reads the list for them (userAccessFilter). The
	// path is the RESTAction's own text, so no caller chooses the type.
	if l1Key := cache.L1KeyFromContext(r.ctx); l1Key != "" && !cache.Disabled() &&
		ptr.Deref(apiCall.Verb, http.MethodGet) == http.MethodGet {
		if gvr, ns, ok := cache.ParseAPIServerListDepSkeleton(apiCall.Path); ok {
			if rw := cache.Global(); rw != nil {
				if apiCall.UserAccessFilter != nil {
					rw.EnsureAnsweredType(r.ctx, gvr)
				} else {
					rw.EnsureResourceTypeFor(r.ctx, gvr)
				}
			}
			r.emptyPlans = append(r.emptyPlans, emptyPlanTarget{id, gvr, ns})
		}
	}
	r.log.Debug("empty request options for http call", slog.Any("name", id))
}

// fanoutPlan builds the per-stage RequestOptions slice (the call
// plan) from the elements planStage planned, once the stage's endpoint is
// resolved. It replaces the inline P5f+P5g+P5h block verbatim: the request
// options are rendered (renderRequestOptions; none valid → emptyPlan + an empty
// return, which the orchestrator treats as C-3), then the 0.30.92 lazy informer
// register. Every element keeps its own call, so an iterator over namespaces
// reads the list of each namespace it names, and no other (#2018). Returns tmp
// (possibly empty for C-3).
func (r *resolveRun) fanoutPlan(provCtx context.Context, id string, apiCall *templates.API, ep endpoints.Endpoint, elems []any) []httpcall.RequestOptions {
	// #1112 D2 — the #288 shape guard judges the path only when the stage dials
	// this cluster's apiserver (the provenance runStage marked on provCtx); a
	// write item any guard refuses is a stage failure with its reason, never a
	// silent success (undialled_write.go).
	tmp, skips := renderRequestOptions(r.log, apiCall, elems, targetsOwnCluster(provCtx))
	r.failRefusedItems(provCtx, id, apiCall, &ep, skips)
	if len(tmp) == 0 {
		r.emptyPlan(id, apiCall)
		return tmp
	}

	// 0.30.92 widening: lazy-register the informer for every
	// downstream apiserver GVR enumerated by this stage's request
	// options. Without this, the 0.30.91 hook only fired for the
	// entry-point RESTAction GVR (recorded in restactions.go's
	// dispatcher) — downstream GVRs the resolver dispatches inner
	// HTTP calls against (e.g. compositions, sidebar widgets,
	// resourcesRefs targets) never received an informer, so the
	// 0.30.8 dep-tracker DeleteFunc never fired and
	// `evict_delete_total` stayed 0 after deliberate DELETE events
	// (probe `/tmp/snowplow-runs/0.30.91/preflight/probe.log`,
	// gates 1 + 4 FAIL).
	//
	// `call.Path` is the JQ-evaluated apiserver REST path
	// (e.g. `/apis/composition.krateo.io/v1/namespaces/<ns>/
	// githubscaffoldingwithcompositionpages`). `ParseAPIServerPathToGVR`
	// extracts (Group, Version, Resource) and skips non-apiserver
	// paths (external endpoints, malformed templated fragments).
	// EnsureResourceType is idempotent + singleflight under rw.mu;
	// duplicate calls within the loop are sub-microsecond no-ops.
	//
	// Timing instrumentation: if EnsureResourceType ever blocks
	// longer than lazyRegisterSlowThreshold we emit a WARN so the
	// 0.30.92 first-read-latency follow-up has a falsifier.
	//
	// #1017 — only for a stage that targets this cluster: a named endpointRef's
	// paths name another endpoint's resources, so registering (and discovering,
	// with the ServiceAccount) them on THIS cluster is neither needed nor sound.
	if targetsOwnCluster(provCtx) {
		lazyRegisterInnerCallPaths(r.ctx, r.log, tmp)
	}
	return tmp
}

// stageCtx is the per-STAGE mutable bundle: the values that are re-created
// each stage iteration and passed to the iterator workers. It is built inside
// the stage loop and discarded at the end of that iteration — it is
// DELIBERATELY NOT a resolveRun field (the concurrency flag, design §3 /
// PM CONDITION 2): dictMu/g/gctx/itemErrs/iterStart/wireVerbose are per-stage
// and would alias across stages or outlive their stage if promoted to fields.
// id/apiCall/ep/calls are the per-stage data the worker reads. A pointer to
// one stageCtx is shared by all of THIS stage's workers (the same sharing the
// inline closure had — read-only for ep/calls/id/apiCall; dictMu guards dict;
// itemErrs[i] is a disjoint pre-sized slot).
type stageCtx struct {
	id          string
	apiCall     *templates.API
	dictMu      *sync.Mutex
	g           *errgroup.Group
	gctx        context.Context
	itemErrs    *stageSlots
	iterStart   time.Time
	wireVerbose bool
	ep          endpoints.Endpoint
	calls       []httpcall.RequestOptions
	// filterCode is the stage's filter, compiled once for all its items (#1915).
	filterCode func() (*gojq.Code, error)
	// thirdPartyDial: this stage's dial carries nothing of the requester, so a
	// touch of it may qualify for the external-TTL opt-in (#1221, runStage).
	thirdPartyDial bool
	// signedIn: its calls carry the token of who asks.
	signedIn bool
	// secret is the version of the Secret that ep was read from, when it is known.
	secret secretVersion
	// noCaller (#1870): the stage carries a bearer and this work has none to give
	// it, so none of its calls is sent. nil: send them (no_caller.go).
	noCaller *noCallerError
	// target: the stage presents a token made out to its target, asked for at each send
	// (target_token.go). nil: what the stage presents is in its headers.
	target *tokenTarget
	// callerToken: its calls are counted by noteCallerToken.
	callerToken bool
	// sent counts the items that reached the send (branch E, the one place a
	// write leaves snowplow). #1112 D2: a write stage that sent fewer than it
	// planned and recorded no failure fails with NotSent (failUnsentWrites).
	sent atomic.Int64
}

// dispatchOneCall is one iterator item's worker — the body the stage loop
// hands to sc.g.Go. It moves the P5j per-call setup (the R1-a verbose Endpoint
// copy + the three dictMu-protected feed closures) AND the 4-branch dispatch
// cascade (in-process nested /call → informer pivot / apistage-content →
// internal-rest-config → httpcall.Do) verbatim. i is passed explicitly (NOT
// captured) so itemErrs[i] is the item's disjoint slot (design Risk R1).
//
// ctx vs gctx (design Risk R2, TRACED): the dispatchers + handlers receive
// sc.gctx (the errgroup ctx, so a cancelled peer aborts in-flight calls);
// depthForLog receives the OUTER r.ctx (it only reads the DEBUG env gate, and
// the inline worker passed the outer ctx at every site — preserved exactly).
//
// Returns error ONLY for a response-HANDLER failure (feed* returning a
// decode/jq err) — per-item hard errors are recorded into sc.itemErrs[i] via
// recordItemError and return nil (Option C-A), so g.Wait() does not cancel the
// stage on them.
func (r *resolveRun) dispatchOneCall(sc *stageCtx, i int) error {
	id := sc.id
	apiCall := sc.apiCall
	dictMu := sc.dictMu
	gctx := sc.gctx
	itemErrs := sc.itemErrs
	dict := r.dict

	call := sc.calls[i]
	// #398 — a call on a sensitive resource (core v1/secrets) marks the whole
	// resolve: every resolved-output Put above it declines, so the Secret body
	// is served to this requester and held nowhere. Bumped here, before any
	// dispatch branch, so it holds whichever branch serves the call (the
	// informer pivot never does — Gate 5b — but UAF/SA, the per-user apiserver
	// dial and the in-process paths all pass through here).
	gvr, _, _, typed := cache.ParseAPIServerPathToDep(call.Path)
	if typed && cache.IsSensitiveResource(gvr) {
		cache.SensitiveTouchedSinkFromContext(gctx).Bump()
	}
	registeredAtSend := typed && cache.Global().IsRegistered(gvr) // for registerAnsweredCall
	// #443 (k) — the one REFUSE of an inert (dry-run) resolve: a write-verb
	// stage is NOT executed. It gets an explicit per-stage error and returns
	// before any egress (no informer, no internal rest config, no discovery,
	// no external fetch), so a draft can never mutate anything.
	// #903 F7 — the one write classifier (isWriteVerb / isSafeMethod).
	if verb := ptr.Deref(call.Verb, http.MethodGet); cache.Inert(gctx) && isWriteVerb(call.Verb) {
		// Stable contract (#443): reason "StageNotExecuted" is the machine
		// field; the message keeps its stable prefix/suffix.
		msg := fmt.Sprintf("dry-run: stage %q verb %s is not executed", id, verb)
		var itemErr error
		if !call.ContinueOnError {
			itemErr = fmt.Errorf("api %s item %d failed: %s", id, i, msg)
		}
		r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey,
			map[string]any{"reason": StageReasonNotExecuted, "message": msg}, ownSample(msg), itemErr)
		return nil // recorded once for the stage (auditSkippedStage)
	}
	// #903 — background work never writes: a write stage is sent only on a
	// customer's own request, whatever credential it uses (background_write.go).
	// Before any egress, like the dry-run refusal above.
	if r.refuseBackgroundWrite(gctx, sc, i) {
		return nil
	}
	// Ship 0.30.121 R1-a — per-call verbose decision. `sc.ep` is shared
	// across every call of this stage; setting Debug in place would race the
	// concurrent workers. When this call wants the wire-dump, take a SHALLOW
	// COPY of the Endpoint value and flip Debug on the copy, so peers keep the
	// un-Debugged shared Endpoint. A K8s collection LIST never wants it
	// (callWantsWireDump returns false) — that suppresses the ~1.94 GiB
	// DumpResponse alloc_space line.
	if callWantsWireDump(sc.wireVerbose, call.Path) {
		epCopy := sc.ep
		epCopy.Debug = true
		call.Endpoint = &epCopy
	} else {
		call.Endpoint = &sc.ep
	}
	// Wrap jsonHandler so every dict[id] mutation goes through
	// dictMu. Three forms — Ship 0.30.128 P-CORE-1/2:
	//   * inner (io.ReadCloser) — the genuine httpcall.Do HTTP-body
	//     path; set as call.ResponseHandler.
	//   * innerBytes ([]byte) — an in-memory dispatch result whose
	//     bytes are already materialised (informer-served, nested
	//     /call, internal-rest-config); skips the redundant
	//     io.ReadAll copy.
	//   * innerValue (any) — an apistage content-cache hit whose
	//     gated envelope is already a decoded structured value;
	//     skips both the marshal and the unmarshal.
	// Ship 0.30.235 — UAF spec + stage name plumbed in so
	// jsonHandlerCore can run the refilter on the RAW envelope
	// BEFORE the stage filter projects items. The pre-0.30.235
	// post-g.Wait() applyUserAccessFilter call is DELETED.
	// Ship K / 0.30.245 — `dict` plumbs the resolver's
	// accumulated stage-output dict into jsonHandlerCore so the
	// UAF refilter's resolveUAFResources evaluates
	// resourcesFrom against UPSTREAM stage outputs (e.g.
	// `.crds` from a prior stage). Same map as `out`; refilter
	// reads BEFORE the merge so the current stage is absent
	// (correct — resourcesFrom never references the stage it
	// gates). Pre-Ship-K passed only `pig` (per-stage scope) →
	// resourcesFrom returned [] → 0-count regression on the
	// multi-stage compositions-list RA.
	listGVR, listOK := k8sListGVR(call.Path)
	servedGVR, _, _, servedOK := cache.ParseAPIServerPathToDep(call.Path)
	hOpts := jsonHandlerOptions{
		key:         id,
		out:         dict,
		dict:        dict,
		filter:      apiCall.Filter,
		filterCode:  sc.filterCode,
		uaf:         apiCall.UserAccessFilter,
		apiCallName: apiCall.Name,
		// PURE request extras (NOT dict — dict has accumulated upstream stage
		// outputs + a synthetic slice). Exposed to the step filter as the
		// reserved sibling key pig["extras"]. Shared reference: gojq COW fork.
		extras: r.opts.Extras,
		// #638 — the owning RESTAction, for the stage-filter failure line.
		raNamespace: r.opts.RESTActionNamespace,
		raName:      r.opts.RESTActionName,
		// #674 — the E6 chokepoint applies to Kubernetes collection LISTs.
		// A collection LIST is a GET; a POST to a collection path (a create, a
		// SubjectAccessReview) answers with an object, not a list envelope.
		k8sList: ptr.Deref(call.Verb, http.MethodGet) == http.MethodGet && listOK,
		listGVR: listGVR,
		// #1124 — the resource the response's items are objects of: the
		// userAccessFilter refilter checks such an object on its own resource.
		served:   servedGVR.GroupResource(),
		servedOK: servedOK,
		// #651 — a served-but-failed stage (an unresolved userAccessFilter
		// resource set) takes the same sink bump + Error outcome as every other
		// stage failure (recordItemError), against THIS resolve's own stage:
		// a nested resolve records into its own private outcomes
		// (claimStageOutcomes), so it never marks a caller's stage by name.
		collect: func(v any) { itemErrs.addValue(i, v) }, // #1713: item i's slot
		stageFailed: func(msg string) {
			r.taintNarrow() // #603 PR-2 — a served-but-failed stage narrows nothing
			r.stageErrSink.Bump(id, msg)
			r.outcomes.fail(id, StageReasonError)
		},
		filtered: func(rf refilterResult) { r.noteRightsFiltered(id, call.Path, apiCall.UserAccessFilter, rf) },
	}
	inner := jsonHandler(gctx, hOpts)
	innerBytesFn := jsonHandlerBytes(gctx, hOpts)
	innerValueFn := jsonHandlerValue(gctx, hOpts)
	call.ResponseHandler = func(r io.ReadCloser) error {
		dictMu.Lock()
		defer dictMu.Unlock()
		return inner(r)
	}
	// feedBytes / feedValue are the dictMu-protected in-memory
	// equivalents the readerFromBytes call sites below use instead
	// of call.ResponseHandler(readerFromBytes(...)).
	feedBytes := func(b []byte) error {
		dictMu.Lock()
		defer dictMu.Unlock()
		return innerBytesFn(b)
	}
	feedValue := func(v any) error {
		dictMu.Lock()
		defer dictMu.Unlock()
		return innerValueFn(v)
	}

	r.log.Debug("calling api", slog.String("name", id),
		slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
		redact.PathAttr("path", call.Path),
	)

	// RETIRED (2026-06-22 unified ship): the /call?resource=...&apiVersion=...
	// LOOPBACK dispatch branch (Ship 0.30.123 #155) was removed. The corpus
	// audit (docs/corpus-audit-call-loopback-2026-06-22.md §1/§2) confirmed
	// ZERO live RAs carry a /call api-step path, so the loopback resolve
	// branch fired on no path today — dead code. The resolve LOGIC it called
	// (dispatchers.ResolveNestedCall) SURVIVES, repurposed as the in-process
	// resolver behind the new DIRECT-APISERVER-PATH + `resolve: true`
	// mechanism (maybeResolveInProcess below). The shared `/call`-URL parser
	// objects.ParseCallPathToObjectRef + buildPath emission STAY — they are
	// the SPA/F2-walker navigation contract (mechanism A), independent of this
	// resolve branch (audit §5 "the shared-parser trap").
	//
	// In-process resolve substitution (the `resolve: true` mechanism). A step
	// whose `path` is a direct apiserver path to a RESTAction/Widget CR is
	// fetched (cacheably, dep-tracked) by the informer-pivot / apistage /
	// internal-rest-config branches below, which yield the RAW CR envelope.
	// With resolve:true (OPT-IN) we then run that CR through the resolver
	// IN-PROCESS via maybeResolveInProcess and feed the RESOLVED envelope
	// instead of the raw CR — byte-identical to an HTTP /call of that CR, no
	// outbound HTTP. resolve:false, OMITTED (nil pointer), or a non-RA/widget
	// path / a LIST / cache off feeds the raw bytes unchanged. Computed once
	// per call.
	//
	// The 2nd arg (nil fallback) is LOAD-BEARING as of the 2026-07-02 contract
	// flip (docs/resolve-default-flip-plan-2026-07-02.md §1): the CRD no longer
	// carries +kubebuilder:default=true, so an omitted `resolve` arrives here as
	// a NIL pointer and this fallback decides its meaning. It MUST be false to
	// agree with the CRD contract (omit→false). This is coupled to the CRD
	// change: removing the CRD default (nil reachable) + this false fallback
	// (nil means false) must land together, or omitted-resolve behaviour would
	// diverge from what the schema advertises. (Before the flip, the apiserver
	// injected non-nil true on every omit, so this fallback was inert.)
	resolve := ptr.Deref(apiCall.Resolve, false)
	if resolve {
		r.reads.note(readGapNested) // #1883
	}

	// feedRawOrResolved feeds the dispatched RAW envelope bytes downstream,
	// UNLESS the step is a resolve:true direct-path RA/widget GET — in which
	// case it substitutes the in-process resolved envelope. dispatch labels
	// the calling branch for the success/error log. A resolve error is routed
	// through the SAME recordItemError triad an HTTP dispatch error uses (so a
	// denied/depth-capped resolve surfaces a 403-class error, NOT empty
	// content, and — under #313 Option C-A — does not truncate downstream
	// stages). Returns the dispatch label to log (suffixed "-resolved" /
	// "-resolve-error" when the in-process resolve fired).
	feedRawOrResolved := func(raw []byte, dispatch string) string {
		substituted, did, rerr := r.maybeResolveInProcess(gctx, call, resolve)
		if rerr != nil {
			r.log.Log(gctx, FailureLevelOf(r.ctx, slog.LevelError, stageSiteTarget("stage.inprocess", id, call.Path), rerr),
				"in-process resolve failed",
				slog.String("name", id),
				redact.PathAttr("path", call.Path),
				slog.String("dispatch", dispatch+"-resolve"),
				redact.UpstreamErr(rerr))
			var itemErr error
			if !call.ContinueOnError {
				itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, rerr)
			}
			r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, itemErrorValue(rerr), errSample(rerr), itemErr)
			return dispatch + "-resolve-error"
		}
		bytesToFeed := raw
		if did {
			bytesToFeed = substituted
			dispatch += "-resolved"
		}
		if ferr := feedBytes(bytesToFeed); ferr != nil {
			r.log.Log(gctx, FailureLevelOf(r.ctx, slog.LevelError, stageSiteTarget("stage.handler", id, call.Path), ferr),
				"response handler failed",
				slog.String("name", id),
				redact.PathAttr("path", call.Path),
				slog.String("dispatch", dispatch),
				redact.UpstreamErr(ferr))
			var itemErr error
			if !call.ContinueOnError {
				itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, ferr)
			}
			r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, ferr.Error(), errSample(ferr), itemErr)
		}
		return dispatch
	}

	// 0.30.95 resolver pivot — dispatch GET reads to the
	// informer cache when the cache subsystem is on. #57:
	// implicit-on-cache — resolverUseInformer() now folds to
	// !cache.Disabled() (the standalone RESOLVER_USE_INFORMER
	// flag was retired). Cache OFF: this branch is byte-
	// identical to the apiserver path (R-FALSE-1 invariant).
	//
	// The pivot returns served=true ONLY when the call is
	// safely cache-servable (GET, parseable apiserver path,
	// cache=on, full-Unstructured informer, synced). All
	// other shapes (write verbs, subresources, external
	// URLs, metadata-only GVRs, pre-sync, 404) fall through
	// to the apiserver branch below unchanged.
	//
	// Ship F1 (0.30.119) — content-keyed api-stage L1. When
	// apistageEnabled, the pivot-served raw envelope is
	// cached identity-free under the per-call content key
	// (gvr, namespace, name-or-empty):
	//
	//   1. content Get(contentKey) — HIT: use the stored raw
	//      envelope, skip the dispatch entirely. MISS:
	//      dispatch UN-GATED (WithApistageContentResolve makes
	//      dispatchViaInformer skip its inline RBAC gate) and
	//      Put the raw envelope under contentKey.
	//   2. GATE the raw envelope (hit OR miss) with the
	//      REQUEST identity — gateContentEnvelope runs
	//      filterListByRBAC/filterGetByRBAC, the single F1
	//      gate site. served=false here is fail-closed (no
	//      identity / GET denied) → fall through to apiserver.
	//   3. feed the GATED envelope to call.ResponseHandler →
	//      jsonHandler/apiCall.Filter → dict[id], unchanged.
	//
	// The content entry holds only un-gated content; the
	// per-user narrowing is the fresh per-request gate at
	// step 2 — no cross-user leak, the hit path is gated too.
	// Flag-off (apistageEnabled false) this is byte-identical
	// to the 0.30.118 pivot path.
	//
	// #1017 — only for a stage that targets this cluster (targetsOwnCluster):
	// the cells and informers hold THIS cluster's objects, and a named
	// endpointRef may name another one.
	if resolverUseInformer() && targetsOwnCluster(gctx) {
		if r.apistageEnabled {
			// #443 part 2 — a caller-supplied UAF stage is dispatched as the
			// caller (non-UAF gating: the requester's own RBAC narrows the
			// content), and the UAF refilter still runs downstream. Only a
			// STORED UAF stage is served un-narrowed for the refilter alone.
			uafContent := apiCall.UserAccessFilter != nil && r.opts.Provenance != ProvenanceCallerSupplied
			gatedVal, served, ok, fallCtx, cerr := apistageContentServe(gctx, r.apistageStore, call, uafContent)
			if isRegateDenied(cerr) {
				r.noteRefusedList(gctx, id, call) // #1883: refused from the RBAC rules, so no edge
				// #961 — the requester may not make this LIST: the same answer,
				// through the same recording, as the apiserver's 403.
				r.recordServedListDeny(dictMu, itemErrs, id, i, call, cerr, "apistage-content")
				return nil
			}
			r.recordReadEdge(gctx, id, call)
			if cerr != nil {
				// #710 PR-2a (D1) — the call's content fill was not admitted under
				// the memory ceiling before its deadline: an honest per-item stage
				// error, never a fall-through that would rebuild the refused list.
				r.log.Log(fallCtx, FailureLevelOf(r.ctx, slog.LevelError, stageSiteTarget("stage.contentFill", id, call.Path), cerr),
					"apistage content fill not admitted",
					slog.String("name", id),
					redact.PathAttr("path", call.Path),
					redact.UpstreamErr(cerr))
				var itemErr error
				if !call.ContinueOnError {
					itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, cerr)
				}
				r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, itemErrorValue(cerr), errSample(cerr), itemErr)
				return nil
			}
			if ok {
				if served {
					// Ship 0.30.128 P-CORE-2: the gated envelope is
					// already a decoded structured value — feed it
					// direct (no marshal, no unmarshal).
					//
					// In-process resolve (resolve:true direct RA/widget
					// GET): the apistage content layer ALSO serves single-
					// CR GET-by-name (apistage.go isList==false path), so a
					// resolve:true direct-path RA/widget GET can land here.
					// When maybeResolveInProcess substitutes, feed the
					// RESOLVED bytes instead of the gated raw value (it
					// re-fetches + resolves via the seam under the outer L1
					// key — the gated value was the raw CR). Otherwise feed
					// the gated value unchanged (LIST, non-RA/widget,
					// resolve:false). dispatch is labelled accordingly.
					//
					// Build backlog #6 — a feed* error (the per-item stage
					// FILTER zero-/multi-yield, handler.go:142/154) is a
					// per-ITEM hard error: route it through the SAME
					// recordItemError triad, NOT a raw `return err` (which
					// truncated the stage + ALL downstream stages — the
					// #313 C-A violation). The feed error IS an error → %w
					// wrap. Fall through to the success-log + return nil so
					// downstream items + stages still run.
					dispatch := "apistage-content"
					substituted, did, rerr := r.maybeResolveInProcess(gctx, call, resolve)
					if rerr != nil {
						r.log.Log(fallCtx, FailureLevelOf(r.ctx, slog.LevelError, stageSiteTarget("stage.inprocess", id, call.Path), rerr),
							"in-process resolve failed",
							slog.String("name", id),
							redact.PathAttr("path", call.Path),
							slog.String("dispatch", "apistage-content-resolve"),
							redact.UpstreamErr(rerr))
						var itemErr error
						if !call.ContinueOnError {
							itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, rerr)
						}
						r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, itemErrorValue(rerr), errSample(rerr), itemErr)
						dispatch = "apistage-content-resolve-error"
					} else {
						var ferr error
						if did {
							ferr = feedBytes(substituted)
							dispatch = "apistage-content-resolved"
						} else {
							ferr = feedValue(gatedVal)
							if ferr == nil {
								// #603 PR-2 — informer-filled content, fed clean.
								r.noteNarrowServed(id, call.Path)
							}
						}
						if ferr != nil {
							r.log.Log(fallCtx, FailureLevelOf(r.ctx, slog.LevelError, stageSiteTarget("stage.handler", id, call.Path), ferr),
								"apistage-content response handler failed",
								slog.String("name", id),
								redact.PathAttr("path", call.Path),
								slog.String("dispatch", dispatch),
								redact.UpstreamErr(ferr))
							var itemErr error
							if !call.ContinueOnError {
								itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, ferr)
							}
							r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, ferr.Error(), errSample(ferr), itemErr)
						}
					}
					// Ship #6 — see depthForLog (support.go).
					depth := depthForLog(r.ctx, r.log, dictMu, dict)
					r.log.Debug("api successfully resolved",
						slog.String("name", id),
						slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
						redact.PathAttr("path", call.Path),
						slog.Int("depth", depth),
						slog.String("dispatch", dispatch),
					)
					return nil
				}
				// served=false — fail-closed (no identity / GET
				// denied): fall through to the apiserver branch,
				// whose per-user token narrows correctly.
			}
			// ok=false — the content layer could not serve this
			// call (not pivot-servable: write verb, external URL,
			// metadata-only GVR, pre-sync). Fall through.
			//
			// #988 — with the reason the content layer decided, so the
			// apiserver LIST below is labelled with it on
			// snowplow_resolve_collection_lists. gctx is this item's
			// own (dispatchOneCall's local), never a peer's.
			gctx = fallCtx
		} else if raw, served, fallCtx, denied := dispatchViaInformer(gctx, call); denied != nil {
			r.noteRefusedList(gctx, id, call) // #1883
			// #961 — the requester may not make this LIST: the same answer,
			// through the same recording, as the apiserver's 403.
			r.recordServedListDeny(dictMu, itemErrs, id, i, call, denied, "informer")
			return nil
		} else if served {
			r.recordReadEdge(gctx, id, call)
			// Informer-served bytes are in memory — feed direct
			// (Ship 0.30.128 P-CORE-1 — no io.ReadAll copy). For a
			// resolve:true direct-path RA/widget GET, feedRawOrResolved
			// substitutes the in-process resolved envelope; otherwise it
			// feeds raw unchanged. Feed/resolve errors are routed through
			// recordItemError (no truncation — #313 C-A); the returned
			// dispatch label captures whether the in-process resolve fired.
			dispatch := feedRawOrResolved(raw, "informer")
			if dispatch == "informer" {
				// #603 PR-2 — informer-served and fed (a feed error taints the run).
				r.noteNarrowServed(id, call.Path)
			}
			// Ship #6 — see depthForLog (support.go).
			depth := depthForLog(r.ctx, r.log, dictMu, dict)
			r.log.Debug("api successfully resolved",
				slog.String("name", id),
				slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
				redact.PathAttr("path", call.Path),
				slog.Int("depth", depth),
				slog.String("dispatch", dispatch),
			)
			return nil
		} else {
			r.recordReadEdge(gctx, id, call)
			gctx = fallCtx // #988 — the pivot's fall-through reason (see above)
		}
	} else {
		r.recordReadEdge(gctx, id, call) // no serving path of snowplow's own: nothing here can refuse it
	}

	// #1668 — the informer pivot's get-miss: a servable informer that does not
	// hold the named object settles the read itself (authorize, then 404 or 403)
	// through the one shared decision, with no dial. See absence_answer.go.
	if r.answerAbsenceFromInformer(gctx, dictMu, itemErrs, id, i, call) {
		return nil
	}

	// #1882 — the type itself is not installed: an answer, with no dial, stored under
	// continueOnError. See not_installed.go.
	if r.answerNotInstalled(gctx, apiCall, dictMu, itemErrs, id, i, call) {
		return nil
	}

	// 0.30.104 Phase-1 TLS-CA fix — when an internal-dispatch
	// *rest.Config is on the context (Phase 1's SA-credentialed
	// startup walk attaches its rest.InClusterConfig() config
	// via cache.WithInternalRESTConfig), route apiserver-path
	// GET/LIST calls through a client-go dynamic client built
	// from that *rest.Config instead of plumbing's httpcall.Do.
	//
	// WHY: plumbing's httpcall.Do builds the HTTP client from
	// the Endpoint shape; its tlsConfigFor installs a custom CA
	// pool ONLY in the HasCertAuth() branch. The snowplow SA
	// endpoint is TOKEN-auth, so the SA's cluster CA is dropped
	// and the apiserver TLS handshake fails with
	// "x509: certificate signed by unknown authority" — Phase 1
	// never discovers the composition GVR. The context-carried
	// *rest.Config is the rest.InClusterConfig() value, which
	// carries the cluster CA verbatim; client-go's transport
	// installs it correctly. See internal_dispatch.go.
	//
	// AUTHORIZATION (#268/#269 Part 1): LIVE per-user requests do NOT carry
	// cache.WithInternalRESTConfig any more — the 0.30.166 dispatcher attach (the
	// SA-serve leak vector) was removed, so a live request dials its own cert-auth
	// <user>-clientconfig at branch E and branch C's Gate 1 is false for it. The SA
	// *rest.Config is on this ctx only for an internal driver (Phase-1 walk /
	// background refresher / prewarm re-resolve). dispatchViaInternalRESTConfig
	// re-gates the fetched bytes with the ctx identity at both serve points
	// (GET-by-name / LIST), exempting only genuine SA / identity-free operations —
	// a denied read is not served under the SA identity. Live + OUT-of-cluster
	// requests carry no SA config so dispatchViaInternalRESTConfig returns
	// served=false and this block is a no-op.
	//
	// A non-nil err here is the REAL apiserver error (a 403, a
	// genuine connectivity fault). We do NOT fall through to
	// httpcall.Do on error — that would just re-hit the broken
	// plumbing TLS path and mask the real error behind a second
	// x509 failure. We surface it exactly as an httpcall.Do
	// StatusFailure: write call.ErrorKey under dictMu, then
	// honour ContinueOnError.
	if raw, served, ierr := dispatchViaInternalRESTConfig(gctx, call); served || ierr != nil {
		dispatch := "internal-rest-config"
		if ierr != nil {
			// #1481 — a client-go transport error quotes the request's URL,
			// query included (a *url.Error), and it is logged and recorded
			// below. redact.ErrorURL keeps the chain (a StatusError, a deny).
			ierr = redact.ErrorURL(ierr)
			// #1476 — classify BEFORE logging, so the line's level is the
			// class's: an expected per-identity re-gate deny (#711) logs at
			// WARN, an authorized definite NotFound (#1080 N2, which requires
			// continueOnError: the stage declared the outcome) at DEBUG, any
			// other failure at ERROR; a failure unchanged since the cell's
			// previous round at DEBUG (failure_log.go). Every occurrence is
			// still counted where it is recorded below (predial_total{denied},
			// the stage-error and per-identity sinks).
			noteNotFoundErr(gctx, call, ierr) // #1882
			regateDenied := isRegateDenied(ierr)
			var definiteNF canonicalAnswer
			var isDefiniteNF bool
			if !regateDenied {
				definiteNF, isDefiniteNF = classifyAuthorizedNotFound(call, ierr)
			}
			var failLevel slog.Level
			switch {
			case regateDenied:
				failLevel = expectedDenyLevel(r.ctx, stageFailureTarget(id, call.Path))
			case isDefiniteNF:
				failLevel = slog.LevelDebug
			case stageReadNotServed(r.ctx, ierr):
				// #1858 — the resolve's caller consumes the not-served answer
				// and discovery says the read's type is not served
				// (not_served.go): an answer about the cluster, not a fault,
				// so INFO (below the production floor), not ERROR. A caller
				// that does not consume it (a live request) asks nothing.
				failLevel = FailureLogLevel(r.ctx, slog.LevelInfo, stageFailureTarget(id, call.Path), FailureClassOf(ierr))
			default:
				failLevel = FailureLogLevel(r.ctx, slog.LevelError, stageFailureTarget(id, call.Path), FailureClassOf(ierr))
			}
			r.log.Log(r.ctx, failLevel, "api call response failure", slog.String("name", id),
				slog.String("restaction_namespace", r.opts.RESTActionNamespace),
				slog.String("restaction_name", r.opts.RESTActionName),
				slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
				redact.PathAttr("path", call.Path),
				slog.String("dispatch", "internal-rest-config"),
				// diagnostic for #271. sa_dial is ENDPOINT PROVENANCE only: it
				// reads the SAME marker the dial consumes (gctx := sc.gctx, marked
				// at runStage when isSA), i.e. which connection the call used. It
				// names a stale SA-endpoint token (#267 gap, cause a′) ONLY for a
				// real apiserver 401/403 (err.deny_by=apiserver); sa_dial=false
				// there is a rejected per-user clientconfig (cause b). On a
				// snowplow re-gate deny (err.deny_by=snowplow, #1708) it is just
				// the endpoint used: the refresher and cohort-seed stages with no
				// endpointRef dial through the SA endpoint by construction.
				slog.Bool("sa_dial", cache.ServiceAccountDialFromContext(gctx)),
				redact.UpstreamErr(ierr))
			// Ship 0.30.257 (#313) W-A + layer (b) + Option C-A,
			// deduplicated into recordItemError. The %w-wrapped cause
			// moves from g.Wait() to itemErrs[i], built lazily only
			// when !ContinueOnError. We STILL must NOT fall through to
			// httpcall.Do here (the internal dispatcher OWNED this
			// call; re-hitting plumbing's broken TLS path would mask
			// the real error behind a second x509 failure) — the
			// success-log line + return below covers both the error
			// and the fed-bytes case.
			if regateDenied {
				// #681 F1 — a per-identity re-gate deny: the ONE identity-free
				// canonical body (per_identity_forbidden.go).
				r.recordRBACDeny(dictMu, itemErrs, id, i, call, ierr)
			} else if isDefiniteNF {
				// #1080 N2 — an authorized GET of a named object that does not
				// exist: a definite answer, with its canonical body.
				r.recordDefiniteNotFound(dictMu, itemErrs, id, i, call, definiteNF)
			} else {
				var itemErr error
				if !call.ContinueOnError {
					itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, ierr)
				}
				r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, itemErrorValue(ierr), errSample(ierr), itemErr)
			}
			dispatch = "internal-rest-config-error"
		} else {
			// internal-rest-config dispatch result is in memory — feed
			// direct (Ship 0.30.128 P-CORE-1). For a resolve:true
			// direct-path RA/widget GET, feedRawOrResolved substitutes the
			// in-process resolved envelope; otherwise it feeds raw
			// unchanged. Feed/resolve errors route through recordItemError
			// (no truncation — #313 C-A); the returned dispatch label
			// captures whether the in-process resolve fired.
			registerAnsweredCall(gctx, call, registeredAtSend, false)
			dispatch = feedRawOrResolved(raw, "internal-rest-config")
		}
		// Ship #6 — see depthForLog (support.go).
		depth := depthForLog(r.ctx, r.log, dictMu, dict)
		r.log.Debug("api successfully resolved",
			slog.String("name", id),
			slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
			redact.PathAttr("path", call.Path),
			slog.Int("depth", depth),
			slog.String("dispatch", dispatch),
		)
		return nil
	}

	// Fix A1 — BARE group-discovery dispatch branch (CA-bearing SA
	// transport). A composition-resources RA issues an api-step GET against
	// a bare group-discovery URL /apis/<g>/<v> (no resource segment, no
	// endpointRef) to enumerate a managed apiVersion's served resources.
	// That 2-segment path parse-fails ParseAPIServerPathToDep, so it fell
	// through every CA-bearing branch above to the external fetch, which builds a
	// plumbing client from the resolved Endpoint. The x509 failure occurs for a
	// TOKEN-AUTH endpoint (the snowplow SA endpoint — HasCertAuth() false):
	// plumbing's tlsConfigFor drops the cluster caData for it (HasCertAuth()-only
	// CA install) → x509: certificate signed by unknown authority. (The live
	// <user>-clientconfig is CERT-auth by construction — authn's AuthInfo has no
	// token field — so it takes the CA-install branch and does NOT hit this; the
	// dropped-CA defect is specific to the token-auth SA endpoint.) TRACED:
	// docs/troubleshoot-discovery-url-apistep-x509-2026-06-23.md. Same
	// plumbing TLS defect internal_dispatch.go documents for the Phase-1 SA
	// path (0.30.104).
	//
	// dispatchViaDiscovery serves the discovery SHAPE only (a resource path
	// is NEVER routed here — ParseAPIServerDiscoveryPath returns false for
	// ≥3-segment paths — so it keeps its per-user-token branch byte-
	// unchanged; the SA-serve exemption is sound because group discovery is
	// anonymous-readable and carries NO tenant data). The branch fires
	// regardless of CACHE_ENABLED (the SA rc is the process-wide
	// dynamic.ServiceAccountRESTConfig() singleton, present cache-on AND
	// cache-off — AC5 transparent fallback) and BEFORE the external fetch,
	// so the bare-discovery GET never reaches the broken plumbing TLS path.
	//
	// The served body is the marshalled *metav1.APIResourceList. It is fed
	// through the SAME dictMu-protected handler chain (feedBytes) the other
	// dispatch branches use — it is NOT a resolve:true RA/widget single-CR
	// GET, so we do NOT run maybeResolveInProcess on it. A non-nil err is
	// the REAL discovery error; like the internal-rest-config branch we do
	// NOT fall through to the external fetch (that would re-hit the broken
	// plumbing TLS path and mask the error behind a second x509 failure) —
	// we surface it via recordItemError exactly as an httpcall.Do
	// StatusFailure (ContinueOnError / ErrorKey honoured).
	//
	// #1896 — first from what snowplow watches (discovery_answer.go): then the page has a
	// dependency on it.
	dispatch := "discovery-watched"
	raw, done := r.answerDiscovery(gctx, apiCall, dictMu, itemErrs, id, i, call)
	if done {
		return nil
	}
	served, derr := raw != nil, error(nil)
	if !served {
		dispatch = "discovery"
		raw, served, derr = dispatchViaDiscovery(gctx, call)
	}
	if served || derr != nil {
		if derr != nil {
			derr = redact.ErrorURL(derr) // #1481, as for the internal dispatch above
			// #1476 — an unchanged repeat in the cell's generation logs at
			// DEBUG (failure_log.go); it is recorded and counted below every
			// time.
			r.log.Log(gctx, FailureLogLevel(r.ctx, slog.LevelError, stageFailureTarget(id, call.Path), FailureClassOf(derr)),
				"api call response failure", slog.String("name", id),
				slog.String("restaction_namespace", r.opts.RESTActionNamespace),
				slog.String("restaction_name", r.opts.RESTActionName),
				slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
				redact.PathAttr("path", call.Path),
				slog.String("dispatch", "discovery"),
				// diagnostic for #271 (C3 caveat). dispatchViaDiscovery uses the
				// process-wide SA rest.Config SINGLETON, independent of the
				// per-stage endpoint marker, so sa_dial HERE reflects
				// ENDPOINT-PROVENANCE, not the dial transport actually used —
				// do NOT read it as the a′/b discriminator. At this site the
				// operative discriminator is the dispatch="discovery" field above;
				// the clean a′/b read via sa_dial is the internal-rest-config and
				// external/owned-fetch sites, and only for err.deny_by=apiserver.
				slog.Bool("sa_dial", cache.ServiceAccountDialFromContext(gctx)),
				redact.UpstreamErr(derr))
			var itemErr error
			if !call.ContinueOnError {
				itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, derr)
			}
			r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, itemErrorValue(derr), errSample(derr), itemErr)
			dispatch = "discovery-error"
		} else if ferr := feedBytes(raw); ferr != nil {
			r.log.Log(gctx, FailureLevelOf(r.ctx, slog.LevelError, stageSiteTarget("stage.handler", id, call.Path), ferr),
				"discovery response handler failed",
				slog.String("name", id),
				redact.PathAttr("path", call.Path),
				slog.String("dispatch", dispatch),
				redact.UpstreamErr(ferr))
			var itemErr error
			if !call.ContinueOnError {
				itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, ferr)
			}
			r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, ferr.Error(), errSample(ferr), itemErr)
		}
		depth := depthForLog(r.ctx, r.log, dictMu, dict)
		r.log.Debug("api successfully resolved",
			slog.String("name", id),
			slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
			redact.PathAttr("path", call.Path),
			slog.Int("depth", depth),
			slog.String("dispatch", dispatch),
		)
		return nil
	}

	// EXTERNAL branch (feat/restaction-yaml-response): the snowplow-owned
	// fetch replaces plumbing's httpcall.Do. It transcribes request.Do
	// MINUS the 406 JSON content-type gate, so a 2xx YAML body (e.g. a
	// Helm repo index.yaml served text/plain or text/yaml) is read,
	// converted to JSON, and fed onward; a 2xx JSON body passes through
	// value-identical (AC3). It does NOT invoke call.ResponseHandler —
	// instead it returns the converted JSON bytes, which we feed via
	// feedBytes (the dictMu-protected jsonHandlerBytes path) so the EXISTING
	// handler chain (jq filter + UAF refilter + merge) is unchanged. The
	// returned *response.Status keeps the StatusFailure shaping below
	// byte-identical, so recordItemError honours ContinueOnError/ErrorKey
	// exactly as it did for httpcall.Do (AC5). See external_fetch.go.
	//
	// In-process resolve on the CACHE-OFF path (Diego ruling 2026-06-22,
	// Option (ii) / project_cache_off_is_transparent_fallback). Under cache-off
	// the informer-pivot / apistage / internal-rest-config branches above are
	// all skipped (resolverUseInformer()==false; no internal rc on a per-user
	// request), so a direct-apiserver-path RA/widget GET with resolve:true
	// reaches THIS external fall-through. To keep resolve:true a TRANSPARENT
	// fallback — identical resolved data cache-on AND cache-off — we run the
	// in-process resolve substitution HERE too, BEFORE the external fetch +
	// the external-touched bump. maybeResolveInProcess only fires for a
	// resolve:true single-CR apiserver-path GET of a RESTAction/Widget (Gate 4
	// rejects external/templated/LIST/non-RA-widget paths), and under cache-off
	// the seam's objects.Get uses the USER's token (getFromAPIServer) — the
	// authoritative cache-off RBAC gate — and ResolveNestedCall's in-process
	// checkDispatchRBAC is itself !cache.Disabled()-gated, so the user-token
	// model is honoured, not the SA model. On a substitution: feed the resolved
	// envelope, do NOT external-fetch, do NOT bump the external sink (this is an
	// internal apiserver path served in-process, NOT a genuine external
	// endpoint), and return. A genuine external path (parseOK=false) does NOT
	// substitute → falls through to the external fetch + bump unchanged.
	if substituted, did, rerr := r.maybeResolveInProcess(gctx, call, resolve); did || rerr != nil {
		dispatch := "cache-off-inprocess-resolve"
		if rerr != nil {
			noteNotFoundErr(gctx, call, rerr) // #1882
			r.log.Log(gctx, FailureLevelOf(r.ctx, slog.LevelError, stageSiteTarget("stage.inprocess", id, call.Path), rerr),
				"in-process resolve failed (cache-off path)",
				slog.String("name", id),
				redact.PathAttr("path", call.Path),
				slog.String("dispatch", dispatch),
				redact.UpstreamErr(rerr))
			var itemErr error
			if !call.ContinueOnError {
				itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, rerr)
			}
			r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, itemErrorValue(rerr), errSample(rerr), itemErr)
			dispatch = "cache-off-inprocess-resolve-error"
		} else if ferr := feedBytes(substituted); ferr != nil {
			r.log.Log(gctx, FailureLevelOf(r.ctx, slog.LevelError, stageSiteTarget("stage.handler", id, call.Path), ferr),
				"in-process resolve response handler failed (cache-off path)",
				slog.String("name", id),
				redact.PathAttr("path", call.Path),
				slog.String("dispatch", dispatch),
				redact.UpstreamErr(ferr))
			var itemErr error
			if !call.ContinueOnError {
				itemErr = fmt.Errorf("api %s item %d failed: %w", id, i, ferr)
			}
			r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, ferr.Error(), errSample(ferr), itemErr)
		}
		depth := depthForLog(r.ctx, r.log, dictMu, dict)
		r.log.Debug("api successfully resolved",
			slog.String("name", id),
			slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
			redact.PathAttr("path", call.Path),
			slog.Int("depth", depth),
			slog.String("dispatch", dispatch),
		)
		return nil
	}

	// External-no-cache (proposal 2026-06-22) — THE external-touched bump.
	// Reaching this line is the AUTHORITATIVE signal that this stage touched
	// a genuine EXTERNAL endpoint: the loopback (retired) / informer-pivot /
	// apistage / internal-rest-config branches all `return nil` BEFORE here,
	// AND the cache-off in-process resolve above did not fire (a genuine
	// external path, or resolve:false, or a non-RA/widget path), so control
	// reaches httpFetchAllowingNonJSON only on the external fall-through
	// (proposal §"Detection" — mis-classifying an internal branch as external
	// is structurally impossible because the signal is the dispatch SITE, not
	// the Endpoint shape). The sink is shared across this stage's iterator
	// errgroup workers; Bump is atomic + nil-safe (no sink installed → no-op).
	// Each of the 5 L1 Put surfaces reads Count()>0 and declines the Put (the
	// result is still SERVED — identical to the #313 partial posture), so
	// external data is re-fetched LIVE every /call and never persisted under a
	// TTL it has no dep edge to invalidate.
	// Part 2 (#268 site 1) — re-gate the SA-ENDPOINT dial at branch E. Reaching here
	// is the external fall-through: every CA-bearing in-memory / branch-C path
	// declined. For a NON-UAF step whose endpoint is snowplow's own SA endpoint
	// (provenance: cache.ServiceAccountDialFromContext, set when resolveOne returned
	// the ctx internal endpoint) under a re-gate context (rbac.MustRegateSADial — the
	// SA cred is on the ctx AND the identity is a REAL narrowing subject, i.e. the
	// refresher's per-user-cohort representative), the SA dial would read tenant data
	// the caller may not (subresource / RC1 / unparseable — none reached the branch-C
	// re-gate). FAIL CLOSED BEFORE the fetch — never issue the SA read — recording a
	// per-item error (ContinueOnError honoured), so the refresher's Put-gate declines.
	//   - UAF stages (UserAccessFilter != nil) are EXEMPT: they dial the SA endpoint
	//     BY DESIGN and re-narrow the result via the refilter — their gate is downstream.
	//   - A LIVE request carries no SA cred on the ctx post-Part-1 (mustRegateSADial
	//     false) → dials the per-user endpoint unchanged.
	//   - A genuine SA / identity-free refresh (serveUnnarrowed) → mustRegateSADial
	//     false → the legitimate un-gated SA serve is unchanged.
	//   - #615: under the #574 impersonated-dial marker MustRegateSADial stands
	//     down, so this SA-endpoint dial must itself read as the cohort, or not
	//     happen: branchEDecide (branche_impersonation.go) impersonates it, or
	//     fails it closed here (no impersonating config, a host other than that
	//     apiserver, or a write).
	saEndpointDial := apiCall.UserAccessFilter == nil && cache.ServiceAccountDialFromContext(gctx)
	var branchEImp rest.ImpersonationConfig
	branchE, branchEReason := branchEUnmarked, ""
	if saEndpointDial {
		branchEImp, branchE, branchEReason = branchEDecide(gctx, call)
	}
	if saEndpointDial && (rbac.MustRegateSADial(gctx) || branchE == branchEFailClosed) {
		msg := fmt.Sprintf("branch-E SA-endpoint dial re-gated: caller not authorized to read %s (Part 2, #268 site 1)", redact.Path(call.Path))
		if branchE == branchEFailClosed {
			msg = fmt.Sprintf("branch-E SA-endpoint dial refused under impersonation: %s (%s, #615)", branchEReason, redact.Path(call.Path))
		}
		// #574 — attribute the refusal to its driver (refresher trigger/trigger-less,
		// cohort seed + prewarm scope, prewarm, live) and to the cell it was
		// populating (key_hash), from stamps the ctx already carries.
		// #1569 — a re-gate is the ctx identity's expected deny; a refusal under
		// impersonation is its own class.
		branchEClass := classPerIdentityDenied
		if branchE == branchEFailClosed {
			branchEClass = "impersonation_refused"
		}
		r.log.Log(gctx, FailureLogLevel(r.ctx, slog.LevelWarn, stageSiteTarget("stage.branchE", id, call.Path), branchEClass),
			"branch-E SA-endpoint dial re-gated and failed closed",
			slog.String("name", id), slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)), redact.PathAttr("path", call.Path),
			slog.String("sa_regate_origin", rbac.SARegateOrigin(gctx)),
			slog.String("sa_regate_trigger", rbac.SARegateTrigger(gctx)),
			slog.String("sa_regate_scope", rbac.SARegateScope(gctx)),
			slog.String("key_hash", rbac.SARegateKeyHash(gctx)),
			branchEDenyAttr(branchE)) // #1708
		var itemErr error
		if !call.ContinueOnError {
			itemErr = fmt.Errorf("api %s item %d failed: %s", id, i, msg)
		}
		r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, msg, ownSample(msg), itemErr)
		r.log.Debug("api resolved (branch-E SA-endpoint dial re-gated, fail-closed)",
			slog.String("name", id), slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
			redact.PathAttr("path", call.Path),
			slog.String("dispatch", "branch-e-sa-regate-denied"))
		return nil
	}
	// #905 — a customer write is sent exactly once. This is the one place a
	// write leaves snowplow (every other dispatch branch is GET-only), so the
	// D2 stale-serve sink is asked here, right before the send: a pass that is
	// already stale-derived does not send it (that pass is withdrawn and re-run
	// with D2 disabled, and the re-run sends it), and a sent write ends D2 for
	// the rest of the resolve (stale_write_once.go).
	if r.refuseWriteFromStalePass(gctx, sc, i) {
		return nil
	}
	// #1870 — the same place for a call that needs a caller's token when there is
	// no caller: it is not sent, neither without a token nor with snowplow's own.
	if r.refuseWithoutCaller(gctx, sc, i) {
		return nil
	}
	// The same place for a third party that the refresher would ask in vain.
	if r.leaveOutThirdParty(gctx, sc, i) {
		return nil
	}
	if sc.thirdPartyDial {
		cache.ExternalTouchedSinkFromContext(gctx).BumpThirdParty()
	} else {
		cache.ExternalTouchedSinkFromContext(gctx).Bump()
	}
	if sc.signedIn {
		noticeOutside(gctx, true)
	}
	// After the touch: an answer that lacks the stage is the caller's own too.
	if !r.presentTargetToken(gctx, sc, i, &call) {
		return nil
	}
	sc.sent.Add(1)
	r.noteCallerToken(sc)
	// A read that says an older response will do gets the last good one to exactly
	// this request, and nothing is sent (external_response_kept.go). The touch above
	// stays: the answer holds data that nothing invalidates.
	var read *outsideRead
	if sc.thirdPartyDial {
		read = outsideReadOf(gctx, sc.secret, call)
		if feedLastGood(gctx, read, false, feedBytes) {
			return nil
		}
		noticeOutside(gctx, false)
	}
	// #643 PR-A — count the fetch at the same site that marks the touch, by
	// origin (background driver vs customer /call).
	recordExternalFetch(gctx)
	// Boot-readiness external-fetch wall-clock bound (external_seed_bound.go).
	// The Bump() STAYS before the wrap so a timed-out fetch still records the
	// external touch → the L1 Put is still declined → uniform with the
	// refresher. On a boot readiness-critical scope (seed / discovery walk /
	// content-prewarm pass) fctx carries a per-fetch deadline that truncates
	// the WHOLE retry envelope (util.RetryClient honors req.Context() at every
	// retry/backoff boundary); on /call + refresher scopes it is the parent
	// gctx + a no-op cancel, so the fetch is byte-identical to the pre-fix
	// path.
	fctx, fcancel := externalSeedFetchCtx(gctx)
	defer fcancel()
	if branchE == branchEImpersonate {
		fctx = withEndpointImpersonation(fctx, branchEImp)
	}
	if sc.target != nil {
		fctx = withoutRedirects(fctx)
	}
	// Always a live fetch of this caller's own: its send policy, page budget,
	// audit record, item error and stage outcome are its own. Only a request
	// on the wire may be shared with an identical read waiting at the same
	// time (#1320: same request, credentials and every header included; never
	// after it completes), and the CONVERSION is memoised by the response's
	// bytes (external_fetch_cache.go, external_fetch_flight.go). The touch
	// above still declines the L1 Put.
	// AUDIT-4 — observe what the authority answered (the real code, an accepted
	// body that could not be used) for the audit record below.
	fctx, answer := credhttp.WithAnswer(context.WithValue(fctx, outsideReadKey{}, read))
	actx := withStageWrite(gctx, apiCall, call) // before the call is sent
	// #1054 — the endpoint call, every attempt the retry client makes (a 429's
	// Retry-After or 2 s, a 5xx backoff) recorded on it. No path or host.
	fctx, dial := slowcall.StartDial(fctx, slowcall.BranchExternalFetch, ptr.Deref(call.Verb, http.MethodGet), "")
	res, jsonBytes, _, fetchErr := sharedExternalFetch(fctx, call)
	dial.EndErr(fctx, fetchErr)
	if isWriteVerb(call.Verb) {
		externalFetches.noteWritten(r.stageRef) // whatever credential it carried, and however it ended
	}
	if fetchErr != nil && fctx.Err() != nil {
		// #643 PR-A — the caller's ctx was done before the response was read
		// (the boot-readiness bound, a cut scope, a client that left). Counted,
		// not acted on: the error still flows through the shaping below.
		recordExternalFetchAbandoned(gctx)
	}
	if fetchErr != nil {
		// A non-nil go error mirrors httpcall.Do's response.New(500, err)
		// transport/build faults. res already carries the same 500 Failure
		// envelope; fall through to the StatusFailure shaping below so the
		// behaviour matches the pre-ship httpcall.Do path (which surfaced
		// these as res.Status == Failure with the error message).
		_ = fetchErr
	}
	// AUDIT-4 (installer#410) — a write-verb stage records what the authority it
	// was sent to answered, as observed at the dial: never the fetch's reshaped
	// envelope, nor what the stage filter below makes of it (stage_audit.go).
	auditStageWrite(actx, r.opts.RESTActionNamespace, r.opts.RESTActionName, apiCall, call, answer, jsonBytes)

	// SUCCESS (feat/restaction-yaml-response): on a non-Failure fetch the
	// owned fetch does NOT invoke call.ResponseHandler (unlike httpcall.Do);
	// it returned the converted JSON bytes. Feed them through the SAME
	// dictMu-protected handler chain the in-memory dispatch paths use
	// (feedBytes → jsonHandlerBytes → jsonHandlerCore: jq filter + UAF
	// refilter + merge), so the populated dict[id] is byte-identical to the
	// pre-ship httpcall.Do ResponseHandler result for a JSON body (AC3).
	//
	// B-REGRESSION FIX: a feedBytes (handler/jq decode) error MUST NOT be
	// returned raw to the errgroup — pre-ship that error was the return
	// value of call.ResponseHandler, which httpcall.Do wrapped as
	// `response.New(http.StatusInternalServerError, err)` (request.go:121-126)
	// → a StatusFailure → the recordItemError fall-through below → under #313
	// C-A NO truncation (downstream stages still run). Returning the raw error
	// truncated the whole resolve where pre-ship continued (empirically
	// proven: oracle TestOracle_PreShip dict keys [badErr good] vs new []).
	// So we shape the feedBytes error into the SAME 500 StatusFailure
	// envelope and route it through the identical recordItemError handling —
	// byte-identical to the pre-ship ResponseHandler-error path. (Falsifier
	// TestFalsifierB_SuccessBranchDecodeFailure_NoTruncate.)
	if res.Status != response.StatusFailure {
		registerAnsweredCall(gctx, call, registeredAtSend, false)
		if err := feedBytes(jsonBytes); err != nil {
			res = response.New(http.StatusInternalServerError, err)
		}
	}
	// The caller left while the call was out: no failure of the service (#1705).
	left := ClientCanceled(r.ctx, fetchErr)
	if res.Status != response.StatusFailure {
		externalFetches.keep(read) // only what the stage could use
	} else if !left && read.failed() && feedLastGood(gctx, read, true, feedBytes) {
		// As on the failure line below: never the text of the service's answer.
		errAttr := redact.UpstreamStatus(res.Code, string(res.Reason), res.Message)
		if fetchErr != nil {
			errAttr = redact.UpstreamErr(fetchErr)
		}
		r.log.Log(fctx, FailureLogLevel(r.ctx, slog.LevelWarn, stageFailureTarget(id, call.Path), externalFailureClass(res, fetchErr, answer.LastStatus())),
			"api call failed; its last good response is used",
			slog.String("name", id), errAttr,
			slog.String("restaction_namespace", r.opts.RESTActionNamespace), slog.String("restaction_name", r.opts.RESTActionName),
			slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)), redact.PathAttr("path", call.Path))
		return nil
	}

	if res.Status == response.StatusFailure {
		if res.Code == http.StatusNotFound && fetchErr == nil {
			noteUnexplainedNotFound(gctx, call) // #1882
			registerAnsweredCall(gctx, call, registeredAtSend, true)
		}
		// #681 F2 — the apiserver's typed 403 Forbidden on the requester's OWN
		// dial of an apiserver read: a per-identity forbidden. Its message names
		// the requester, so it is replaced by the identity-free canonical body
		// before it enters the result (S1), and counted on the per-identity
		// forbidden sink (stage + external: this dial bumped the external sink).
		// #1080 N1 — the apiserver's typed 404 NotFound on the requester's OWN
		// dial of a named object, in a continueOnError stage, that the watcher
		// confirms absent: a definite answer for this identity (the apiserver
		// authorized the `get` first), recorded with the canonical NotFound body
		// and counted on the same sink (external: this dial bumped the sink).
		// #1476 — both are classified BEFORE the failure line, so its level is
		// the class's: the caller's own Forbidden is an expected per-identity
		// deny (WARN), the definite NotFound (which requires continueOnError:
		// the stage declared the outcome) DEBUG, any other failure ERROR; a
		// failure unchanged since the cell's previous round DEBUG
		// (failure_log.go). Every occurrence is still recorded and counted
		// below.
		// #1811 — each answer is rebuilt from the request's coordinates: its
		// body (with the object it names) is recorded below, and everywhere
		// else only its canonical text is read.
		ownDeniedAns, isOwnDenied := classifyOwnDialForbidden(gctx, apiCall, call, res)
		ownNotFoundAns, isOwnNotFound := classifyOwnDialNotFound(gctx, apiCall, call, res)
		ownDenied, ownNotFound := ownDeniedAns.msg, ownNotFoundAns.msg
		var failLevel slog.Level
		switch {
		case left: // never noted as a failure
		case isOwnDenied:
			failLevel = expectedDenyLevel(r.ctx, stageFailureTarget(id, call.Path))
		case isOwnNotFound:
			failLevel = slog.LevelDebug
		default:
			failLevel = FailureLogLevel(r.ctx, slog.LevelError, stageFailureTarget(id, call.Path),
				externalFailureClass(res, fetchErr, answer.LastStatus()))
		}
		// #1682 — snowplow's OWN fault (a dial, a parse of the endpoint URL, a
		// body read: fetchErr, already ErrorURL-cleaned) is not upstream text,
		// so it is the line's err as scrubbed text (#523). An upstream's answer
		// (res.Message of a Status) never is: it is the err group. One key
		// (#1688), so the line carries one or the other.
		errAttr := redact.UpstreamStatus(res.Code, string(res.Reason), res.Message)
		if fetchErr != nil {
			errAttr = redact.UpstreamErr(fetchErr)
		}
		if left {
			LogClientCanceled(fctx, r.log, "stage.external")
		} else {
			r.log.Log(fctx, failLevel, "api call response failure", slog.String("name", id),
				errAttr,
				slog.String("restaction_namespace", r.opts.RESTActionNamespace),
				slog.String("restaction_name", r.opts.RESTActionName),
				slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
				redact.PathAttr("path", call.Path),
				// diagnostic for #271 — external/owned-fetch site. sa_dial is
				// ENDPOINT PROVENANCE only: it reads the SAME marker the dial
				// consumes (gctx := sc.gctx, marked at runStage when isSA).
				// Here the status is always the dialled endpoint's own
				// (err.deny_by=apiserver), so sa_dial=true names a stale
				// SA-endpoint token (#267 gap, cause a′) vs sa_dial=false a
				// rejected per-user clientconfig (cause b).
				slog.Bool("sa_dial", cache.ServiceAccountDialFromContext(gctx)))
		}

		asMap, mapErr := response.AsMap(res)
		if mapErr != nil {
			r.log.Log(fctx, FailureLevelOf(r.ctx, slog.LevelWarn, "stage.status\x00"+id+"\x00"+call.Path, mapErr),
				"unable to encode status as dict", redact.UpstreamErr(mapErr))
		}

		// Ship 0.30.257 (#313) W-A + layer (b) + Option C-A,
		// deduplicated into recordItemError. The accumulated VALUE
		// is the asMap (when AsMap succeeded) else the raw message
		// string — distinct from the Bump message (always
		// res.Message), so the two are passed separately. res.Message
		// is a string (not an error), so the item error wraps it
		// with %s (mirrors the pre-0.30.257 g.Wait()-returned shape),
		// built lazily only when !ContinueOnError. That text is never
		// logged: the stage's per-item line writes the bump's sample.
		var accumVal any = res.Message
		if len(asMap) > 0 {
			accumVal = asMap
		}
		bumpMsg := res.Message
		// The sink records the same values the log line carries: snowplow's own
		// fault as scrubbed text, an upstream Status as status, reason, digest
		// and service accounts, never the message (#1688).
		bump := statusSample(res.Code, string(res.Reason), res.Message)
		if fetchErr != nil {
			bump = errSample(fetchErr)
		}
		// F2 / N1 (classified above): the identity-free canonical bodies.
		if isOwnDenied {
			accumVal, bumpMsg, bump = canonicalForbiddenBody(ownDeniedAns), ownDenied, ownSample(ownDenied).asCertain()
		}
		if isOwnNotFound {
			accumVal, bumpMsg, bump = canonicalNotFoundBody(ownNotFoundAns), ownNotFound, ownSample(ownNotFound).asCertain()
		}
		var itemErr error
		if !call.ContinueOnError {
			itemErr = fmt.Errorf("api %s item %d failed: %s", id, i, bumpMsg)
			// #1476 — the caller's own Forbidden stays an expected per-identity
			// deny on its way to the resolve's StageFailure, so the site that
			// reports the failed resolve (a widget's apiRef) logs it as one.
			if isOwnDenied {
				itemErr = &causedItemError{text: itemErr.Error(), cause: MarkPerIdentityDenied(errors.New(ownDenied))}
			}
			// #1115 — the page budget ended the fetch: the item error carries
			// the *pagebudget.ExhaustedError (same text), so the resolve's
			// StageFailure reports the budget, not an upstream answer.
			if be := (*pagebudget.ExhaustedError)(nil); errors.As(fetchErr, &be) {
				itemErr = &causedItemError{text: itemErr.Error(), cause: be}
			}
			// #1131 — the destination policy refused the dial: the same, so the
			// StageFailure says that and not "upstream answered".
			// The same for an answer snowplow did not use (answer_size.go).
			if _, refused := answerRefusalStatus(fetchErr); refused || credhttp.DestinationRefused(fetchErr) {
				itemErr = &causedItemError{text: itemErr.Error(), cause: fetchErr}
			}
		}
		// #1319 — the definite per-identity NotFound reads its own closed
		// code; every other answer's reason is read from its code as before.
		reason := stageReasonOf(accumVal)
		if isOwnNotFound {
			reason = StageReasonNotFoundForRequester
		}
		r.recordItemErrorAs(reason, dictMu, itemErrs, id, i, call.ErrorKey, accumVal, bump, itemErr)
		if isOwnDenied || isOwnNotFound {
			notePerIdentityForbidden(r.ctx, true)
		}
		if isOwnDenied && !refusedByRBACToo(gctx, call) {
			r.reads.note(readGapApiserverRefused) // #1883: an empty plan of this resolve keeps its target's edge
		} else if (isOwnDenied || isOwnNotFound) && itemErr == nil {
			r.explainFailure()
		}
		// Fall through to the success-log line (preserves
		// pre-0.30.95 behaviour where the
		// "successfully resolved" line emitted on every
		// non-hard-error call).
	}

	// Ship #6 — depthForLog runs mapDepth (the full-tree walk)
	// under dictMu ONLY when Debug is enabled — serialising the
	// read against concurrent jsonHandler writes. On the common
	// (Info) path it does no work and takes no lock.
	depth := depthForLog(r.ctx, r.log, dictMu, dict)
	r.log.Debug("api successfully resolved",
		slog.String("name", id),
		slog.String("host", redact.URLOrigin(call.Endpoint.ServerURL)),
		redact.PathAttr("path", call.Path),
		slog.Int("depth", depth),
	)
	return nil
}

// runStage orchestrates ONE api stage (P5a-P5k of the original inline loop).
// It returns stop=true when the resolve must terminate and the orchestrator
// should `return r.dict` (the three truncating exits: R-1 caller-cancel, R-2
// endpoint-resolve err, R-3 g.Wait() hard error); stop=false means "move to
// the next stage" (normal completion + the three continues: C-1 apiMap miss,
// C-2 UAF SA-endpoint err, C-3 empty request options).
//
// CENTRALISED INVARIANT (design §2.4): every stage-exit that is not the
// pre-timing C-1 (apiMap miss, which returns before BeginStage so it commits
// no PIP stage — preserved exactly) calls recordStageTiming() exactly once
// before returning, so pipTimingSink.EndStage commits the in-flight stage.
// Keeping all of runStage's returns in one method makes that invariant
// auditable in a single place (and immune to "forgot recordStageTiming on a
// new exit path"). recordStageTiming stays a per-stage closure (it closes over
// the per-stage stageStart/stageTiming — NOT lifted to a method/field, which
// would re-introduce per-stage state as struct state).
//
// The per-stage mutable primitives (dictMu, g, gctx, itemErrs, iterStart,
// wireVerbose) are method-locals here, bundled into the method-local stageCtx
// — never resolveRun fields (the concurrency flag / PM CONDITION 2).
func (r *resolveRun) runStage(spanCtx context.Context, st *stageTrace, id string, apiMap map[string]*templates.API) (stop bool) {
	// Get the api with this identifier
	apiCall, ok := apiMap[id]
	if !ok {
		r.log.Log(r.ctx, FailureLogLevel(r.ctx, slog.LevelWarn, "stage.missing\x00"+id, classUncoded),
			"api not found in apiMap", slog.Any("name", id))
		return false
	}
	if apiCall.Headers == nil {
		apiCall.Headers = []string{headerAcceptJSON}
	}

	// Ship 0.30.192 — per-stage timing recorder. stageTiming is a
	// stack-local value; recordStageTiming closes over it and the
	// outer pipTimingSink. On a nil sink (production /call path)
	// recordStageTiming is still called (one nil-receiver no-op);
	// no behavioural change. Stage early-exits (continue / return
	// dict) MUST call recordStageTiming() first so the failed
	// stage's wall-clock is captured for cost attribution.
	//
	// Ship 0.30.193 — register the stage with the sink so workers'
	// AccumulateContentServe / AccumulateMemoPopulate calls (called
	// from concurrent goroutines inside the iterator errgroup) can
	// accumulate into THIS
	// stage's struct. BeginStage takes a *PIPStageTiming pointer;
	// recordStageTiming calls EndStage which COMMITS the in-flight
	// stage to the sink's stages slice. A nil sink makes both
	// BeginStage and EndStage no-ops.
	stageStart := time.Now()
	stageTiming := cache.PIPStageTiming{StageID: id}
	r.pipTimingSink.BeginStage(&stageTiming)
	recordStageTiming := func() {
		stageTiming.ElapsedMs = time.Since(stageStart).Milliseconds()
		if r.pipTimingSink != nil {
			// Ship 0.30.193 — sink-aware finalisation. EndStage
			// commits the in-flight stage; Append is no longer
			// invoked because the stage is already tracked under
			// the sink's current pointer. The previously-set
			// ElapsedMs / IteratorElapsedMs fields are captured by
			// the EndStage copy.
			r.pipTimingSink.EndStage()
		}
	}

	// Ship 0.30.257 (#313) — genuine-cancellation guard (design
	// §2.1.1 Option C-A). The iterator errgroup no longer cancels
	// gctx on a per-ITEM hard error (workers record into itemErrs and
	// return nil — see the worker branches + post-g.Wait() join
	// below), so the ONLY thing that aborts the resolve early is a
	// GENUINE caller cancellation (client disconnect / deadline)
	// propagating through the request ctx. We removed the WORKER as a
	// cancellation SOURCE, not the parent-ctx machinery: a cancelled
	// caller still cancels gctx (errgroup.WithContext derives gctx from
	// ctx) so each in-flight dispatch fails fast, and THIS guard at the
	// stage-loop top makes the cancellation abort downstream STAGES
	// promptly instead of resolving them against a dead ctx. Cheap (one
	// atomic load) and inert on the happy path.
	if err := r.ctx.Err(); err != nil {
		r.log.Debug("api.Resolve: caller context cancelled; aborting remaining stages",
			slog.String("name", id), redact.UpstreamErr(err))
		recordStageTiming()
		return true
	}

	// Tag 0.30.9 Sub-scope A: detect userAccessFilter.
	// When set, the dispatch uses snowplow's ServiceAccount
	// endpoint (cluster-wide read) — NOT the per-user
	// clientconfig — and the response is in-process-refiltered
	// per object through EvaluateRBAC. When unset, the dispatch
	// path is unchanged from 0.30.8 (per-user-token via the
	// endpointReferenceMapper). Per Revision 5 (binding): atomic
	// ship — no gate flag. Portal RestActions opt in by adding
	// the userAccessFilter stanza; the resolver branches
	// per-stage.
	uafActive := apiCall.UserAccessFilter != nil

	// #1477 — plan BEFORE the endpoint. The plan's size is a function of the
	// stage and the dict alone; of the endpoint it needs only whether its
	// credential is held (targetsOwnCluster, the #288 shape guard), which is
	// the stage's shape (stageHoldsCredential). A stage that plans no request
	// (an iterator over nothing) produces its empty result here, and reads no
	// endpointRef Secret, no ServiceAccount token and no clientconfig: its
	// endpoint is never used, so a miss of it cannot fail the resolve (the
	// #1025 rule above is name-only and has already run). #723/#724
	// — the provenance mark, set to THIS stage's value, true or false, never
	// inherited (#1019 review F1: a nested resolve's named-ref stage must not
	// read as held because its outer stage was).
	// #1025 — render the endpointRef and apply the per-user-credential rule
	// FIRST, for every stage, whatever the data (#1477 review B1). No I/O.
	if r.refuseStageEndpointRef(id, apiCall) {
		recordStageTiming()
		return true
	}
	heldCred := stageHoldsCredential(uafActive, apiCall.EndpointRef)
	// spanCtx carries the stage span (stage_trace.go): the plan, the endpoint
	// hop and the errgroup all derive from it, so a stage's dial and client
	// spans are its children.
	planCtx := credhttp.WithHeldCredentialValue(spanCtx, heldCred)
	elems, planned := r.planStage(planCtx, id, apiCall)
	if !planned {
		recordStageTiming()
		return false
	}

	// Resolve the endpoint. UAF stages use the snowplow-SA
	// endpoint; non-UAF stages go through the per-user
	// clientconfig (or the named EndpointRef) as before. The
	// orchestrator owns the recordStageTiming()-before-exit on the
	// two early-exit actions (C-2 stageContinue / R-2 stageReturn).
	//
	// #57 (C-b): the user-bearer-token append moved to AFTER endpoint
	// resolution (was before) so the self-loopback arm can compare the
	// RESOLVED endpoint host against the configured self-host.
	// heldCred is the planned one above: resolveStageEndpoint returns the same
	// stageHoldsCredential value.
	ep, isSA, _, epAction := r.resolveStageEndpoint(id, apiCall, uafActive)
	switch epAction {
	case stageContinue:
		recordStageTiming()
		return false
	case stageReturn:
		recordStageTiming()
		return true
	}
	// #723/#724 — the stage dials a credential snowplow holds (SA or the
	// per-user clientconfig): the dial site's client never follows a redirect.
	// #1017 — the same provenance is what targetsOwnCluster reads: marked once,
	// on planCtx above, so the render and the lazy register see
	// it as the dispatch does (gctx derives from provCtx below).
	// #1283 — the stage's dials record which endpointRef they went through
	// (r.stageRef: refuseStageEndpointRef set it for THIS stage).
	provCtx := withStageEndpointRef(planCtx, r.stageRef)

	// User-bearer-token append: only for non-UAF stages. When UAF is active
	// the SA endpoint carries the SA token (no user-bearer override needed);
	// appending the user token here would route the call through the user's
	// credentials instead of the SA's — breaking the entire UAF mechanism.
	// (UAF stages resolve to the SA endpoint at resolveStageEndpoint:385,
	// never an external/loopback ref, so the `!uafActive` guard is preserved
	// EXACTLY — UAF is untouched by the #57 self-loopback arm.)
	requesterBearer := false
	var bearer stageToken // #1870
	var target *tokenTarget
	if !uafActive {
		// The append fires iff the stage sets `exportJwt: true` OR the
		// resolved endpoint is the same host as URL_SELF (a /call loopback
		// at snowplow's own JWT-gated endpoint; the short and FQDN forms of
		// one Service match, scheme and port must match — hostsMatch) — and
		// never on the SA endpoint (#271). A nil endpointRef resolves to the
		// caller's own clientconfig, which carries its own k8s credential,
		// so it gets NO bearer (#292); a named JWT-gated target must opt in
		// with `exportJwt: true`. The rule and its leak guard live in
		// bearerAppendForStage's doc (self_host.go): read it there, not
		// here (#794).
		//
		// #1530 — the DECISION first, then the token. A prewarm context
		// carries a token SOURCE, not a token (loopbacktoken), and stageBearer
		// asks it only here, for a stage that calls snowplow itself, under this
		// stage's own context: no other stage, and no work that makes no such
		// call, ever waits for authn. #1870 — whose token, and when the stage
		// is not sent for want of one: no_caller.go.
		if bearerAppendForStage(apiCall, ep, isSA) {
			bearer = stageBearer(provCtx, parsedHostEqualsSelf(ep.ServerURL))
			if target = r.tokenTargetOf(ep, bearer.value); target != nil {
				requesterBearer = true // the token itself is asked for at each send (target_token.go)
			} else if accessToken := bearer.value; accessToken != "" {
				requesterBearer = true
				// 0.30.164: stage-local Headers — never write the user
				// bearer back into the shared CR slice (the CR is marshaled
				// into the /call response body at restactions.go:149; an
				// in-place append leaked the JWT to the wire — see
				// /tmp/snowplow-runs/ship-307/before/.../call-namespaces.json).
				stageHeaders := make([]string, len(apiCall.Headers), len(apiCall.Headers)+3)
				copy(stageHeaders, apiCall.Headers)
				stageHeaders = append(stageHeaders,
					fmt.Sprintf("Authorization: Bearer %s", accessToken))

				// R (composition-resources loopback guard): propagate the
				// in-process recursion guards ACROSS the HTTP self-loopback
				// boundary. The depth-8 counter + #79 ancestor-set are
				// context.Value seams consumed only inside the IN-PROCESS
				// ResolveNestedCall (nested_call.go:98,154); they do NOT survive
				// an HTTP hop, so a composition-resources RA that self-dispatches
				// as a `/call?resource=restactions&name=<self>` loopback re-enters
				// restActionHandler.ServeHTTP as a FRESH request with NO depth,
				// NO ancestor set — the guards never fire → unbounded HTTP
				// self-recursion (the 3121-hop storm, RCA §0).
				//
				// Emit the two guards as advisory headers ONLY on the self-loopback
				// arm — the SAME parsedHostEqualsSelf(ep.ServerURL) predicate the
				// bearer-append already gated on (bearerAppendForStage), so an
				// EXTERNAL endpoint never receives them (leak/forge surface stays
				// off the wire for non-self hosts). The ingest side
				// (restactions.go / widgets.go) re-seeds ctx from these headers
				// ONLY when isTrustedSelfLoopback (C1) — they are advisory, never
				// trusted from an untrusted caller.
				//
				// Node identity is NOT re-derived here: r.ctx already carries the
				// CURRENT descent's ancestor set (the #83 Option-A handler seed +
				// any prior HTTP-hop re-seed), so AncestorsHeaderValue(r.ctx)
				// serializes exactly {ancestors ∪ this node}. The depth is
				// this hop's depth + 1 (the next hop is one deeper), mirroring the
				// in-process WithNestedCallDepth(ctx, depth+1) at nested_call.go:191.
				// Emitting only on the self-host arm keeps external calls
				// byte-identical to pre-R.
				if parsedHostEqualsSelf(ep.ServerURL) {
					stageHeaders = append(stageHeaders,
						fmt.Sprintf("%s: %d", cache.NestedDepthHeader,
							cache.NestedCallDepthFromContext(r.ctx)+1))
					if anc := cache.AncestorsHeaderValue(r.ctx); anc != "" {
						stageHeaders = append(stageHeaders,
							fmt.Sprintf("%s: %s", cache.ResolveAncestorsHeader, anc))
					}
					// #871 — measurement only (self_host.go).
					if h, ok := selfLoopbackWorkClassHeader(r.ctx); ok {
						stageHeaders = append(stageHeaders, h)
					}
				}

				local := *apiCall
				local.Headers = stageHeaders
				apiCall = &local
			}
		}
	}
	// #443 (j) egress — EVERY egress of an inert (dry-run) resolve carries
	// X-Snowplow-Inert: 1, not only a recognised self-host loopback. A snowplow
	// reached through any hostname alias (a short/FQDN Service name, an
	// ingress) then resolves the hop inert as well, so a stored RESTAction it
	// serves cannot execute a write stage on behalf of a dry run. To any other
	// server the header is inert data. Stage-local copy: the CR's own header
	// slice is never written.
	if cache.Inert(r.ctx) {
		hdrs := make([]string, 0, len(apiCall.Headers)+1)
		hdrs = append(hdrs, apiCall.Headers...)
		hdrs = append(hdrs, fmt.Sprintf("%s: 1", cache.InertHeader))
		local := *apiCall
		local.Headers = hdrs
		apiCall = &local
	}
	// #903 egress — a non-customer resolve that calls snowplow ITSELF (the HTTP
	// self-loopback) tells the next hop, so that hop refuses write stages too
	// (its ctx carries no background marker otherwise). Sent ONLY to snowplow's
	// own host (parsedHostEqualsSelf, the self-loopback predicate); on every
	// other egress the header is stripped, even when the RESTAction itself sets
	// it, so it never reaches an external endpoint. Stage-local copy.
	apiCall = withHopHeader(apiCall, cache.BackgroundHeader, cache.NonCustomerWriteOrigin(r.ctx) != "", parsedHostEqualsSelf(ep.ServerURL))
	// #1870 egress — the same rule for the mark that the token is snowplow's own.
	apiCall = withHopHeader(apiCall, cache.NoCallerHeader, bearer.own, parsedHostEqualsSelf(ep.ServerURL))
	// Ship 0.30.121 R1 — the verbose wire-dump (httpcall's DumpResponse)
	// is the single largest transient-memory consumer (~1.94 GiB
	// alloc_space on the 50K bench: it stringifies every HTTP response
	// body, including the multi-MB compositions LIST). The blanket
	// `ep.Debug = opts.Verbose` set here is REMOVED — Debug is now
	// decided PER-CALL inside the g.Go worker (R1-a: never for a K8s
	// collection LIST) and additionally gated on RESOLVER_VERBOSE_WIRE_DUMP
	// (R1-b: an operator kill-switch, default off). See the worker below.
	r.log.Debug("resolved endpoint for api call",
		slog.String("name", id), slog.String("host", redact.URLOrigin(ep.ServerURL)),
		slog.Bool("uaf", uafActive))

	// Build the per-stage call plan from the planned elements: request
	// options + 0.30.92 lazy informer register. An empty tmp
	// (every item refused) is C-3 (emptyPlan ran inside) — the orchestrator owns
	// the recordStageTiming()+continue.
	tmp := r.fanoutPlan(provCtx, id, apiCall, ep, elems)
	st.planned(apiCall.DependsOn != nil && ptr.Deref(apiCall.DependsOn.Iterator, "") != "",
		isSA || apiCall.EndpointRef == nil, len(tmp))
	if len(tmp) == 0 {
		recordStageTiming()
		return false
	}

	// 0.30.95 bounded-parallel inner-call iterator.
	//
	// Pre-0.30.95 the inner-call loop was sequential — N inner calls
	// against the apiserver paid N × per-call latency. The architect's
	// 0.30.95 design replaces it with a bounded errgroup whose width
	// is iterParallelism() (GOMAXPROCS default, env-overridable, hard
	// cap 32). dictMu serialises all writes against `dict` from
	// concurrent goroutines (jsonHandler closure + error-branch
	// inline). gctx flows into httpcall.Do so the first hard-error
	// cancels in-flight peers when ContinueOnError=false.
	//
	// Edge type 3 dep-recording runs in the item's worker (#1883,
	// read_edges.go); every write it makes is safe from concurrent items.
	//
	// The success-branch log's `depth` field is computed by
	// depthForLog (support.go) — a mapDepth full-tree walk of dict.
	// Ship #6 gates that walk behind the Debug level; when it DOES
	// run (Debug on) it reads dict under dictMu, serialising against
	// concurrent jsonHandler writes. On the common (Info) path
	// neither the walk nor the lock runs.
	var dictMu sync.Mutex
	g, gctx := errgroup.WithContext(provCtx)
	// #267/#268/#269 — PROVENANCE marker for the dial site. When this stage's
	// endpoint is snowplow's own SA endpoint (isSA, from resolveStageEndpoint:
	// the ctx-carried internal endpoint or the UAF SA endpoint), mark the per-stage
	// dispatch ctx so httpClientForEndpoint threads the SA token FILE (self-reloading,
	// #267) rather than a read-once static token. Per-stage granularity: the mark
	// is SET to this stage's isSA, true or false, never inherited (#1019 review
	// F2): a nested resolve's stages run on a ctx derived from the outer stage's,
	// and a nested stage with its own endpoint must not dial as the SA (its own
	// Authorization dropped, then refused at branch E). Only a ctx value — g's
	// Done channel (errgroup cancellation) is preserved.
	gctx = cache.WithServiceAccountDialValue(gctx, isSA)
	// #710 — the owning RESTAction and stage name a content fill (pprof labels,
	// by_ra). Once per stage, not per call: a content HIT pays nothing for it.
	gctx = withContentFillOwner(gctx, r.opts.RESTActionNamespace, r.opts.RESTActionName, id)
	g.SetLimit(iterParallelism(r.ctx))

	// Ship 0.30.257 (#313) — per-item error slots (design §2.1 / §3.2).
	// One slot per iterator item, index-aligned with tmp. Each worker
	// writes ONLY its own itemErrs[i] (disjoint indices) and returns nil
	// on a per-item hard error, so the errgroup ctx is never cancelled by
	// a per-item failure → the remaining items proceed (Option C-A; the
	// SetLimit bound is unchanged). The slice backing array is allocated
	// HERE, before any g.Go, and never grown — disjoint-index writes to a
	// pre-sized slice are data-race-free without a lock (same property as
	// a pre-sized array; proven by TestResolve_IteratorErrorCollection_Race
	// under -race). The shared dict[errorKey] accumulation (W-A) is a
	// SEPARATE concern and stays under dictMu.
	itemErrs := newStageSlots(len(tmp))

	// Ship 0.30.192 — record iterator fan-out cost. tmp slice
	// length is the call count; iterStart anchors the wall-clock
	// that g.Wait() closes below.
	stageTiming.IteratorCalls = len(tmp)
	iterStart := time.Now()

	// Ship 0.30.121 R1-b — the operator kill-switch. Compute once per
	// stage: verbose is permitted ONLY when the RESTAction asked for it
	// (opts.Verbose) AND the env flag explicitly enables the wire-dump.
	// Default off => wireVerbose is false => no call ever gets Debug.
	wireVerbose := r.opts.Verbose && verboseWireDumpEnabled()

	// The per-stage mutable bundle handed to each iterator worker. Built
	// here, discarded at the end of this stage iteration — NEVER a
	// resolveRun field (the concurrency flag / PM CONDITION 2). A pointer
	// to it is shared by all of THIS stage's workers (the same read-only
	// sharing the inline closure had; dictMu guards dict).
	sc := &stageCtx{
		id:          id,
		apiCall:     apiCall,
		dictMu:      &dictMu,
		g:           g,
		gctx:        gctx,
		itemErrs:    itemErrs,
		iterStart:   iterStart,
		wireVerbose: wireVerbose,
		ep:          ep,
		calls:       tmp,
		filterCode:  stageFilterCode(apiCall.Filter),
		// #1221 — PROVENANCE, never endpoint shape: a held credential is the SA or
		// the requester's own clientconfig, and #1025 keeps a named ref off every
		// per-user credential, so not held is a named endpoint's own credential. A
		// requester bearer (exportJwt, the self-loopback) puts the requester on that
		// dial all the same. Either way the answer can depend on who asked.
		thirdPartyDial: !heldCred && !requesterBearer,
		signedIn:       requesterBearer,
		secret:         r.mapper.secret,
		noCaller:       bearer.missing,
		target:         target,
		callerToken:    carriesCallerToken(ep.ServerURL, bearer.value, target),
	}

	r.auditSkippedStage(sc)

	requestGone := false
	for i := range tmp {
		// #1320 review B1 — the request is gone (its client left, its scope
		// was cut): no further item is dispatched. With a bounded fan-out the
		// loop reaches item N only after earlier items finished, so without
		// this a request that ended during item 1 still walked every item.
		if r.ctx.Err() != nil {
			requestGone = true
			break
		}
		call := tmp[i]

		// Edge type 3 dep recording (the per-call edge under the L1 key the
		// request path threaded) runs in the item's worker since #1883, once the
		// serving path has answered: a list refused to the requester is not a
		// dependency (read_edges.go, which also proves that recording after the
		// read loses no event). The CONTENT-keyed api-stage entry records its OWN
		// edge in the content layer (Ship F1, 0.30.119).
		if l1Key := cache.L1KeyFromContext(r.ctx); l1Key != "" && !cache.Disabled() &&
			ptr.Deref(call.Verb, http.MethodGet) != http.MethodGet {
			r.noteCoverage(schema.GroupVersionResource{}, false) // #603: a write has no edge
		}

		// i is captured explicitly (per-iteration under Go 1.22+ loop
		// semantics) and passed as dispatchOneCall's arg → itemErrs[i] is
		// this item's disjoint slot (design Risk R1).
		i := i
		g.Go(func() error {
			return r.dispatchOneCall(sc, i)
		})
	}

	// Ship 0.30.257 (#313) — post-fan-out handling. With Option C-A
	// the three per-ITEM hard-error branches record into itemErrs[i]
	// and return nil, so g.Wait() NO LONGER returns non-nil for a
	// per-item dispatch failure (the stage runs all items + downstream
	// stages run — the central #313 behaviour change). g.Wait() can
	// still return non-nil for a NON-per-item worker error: a response
	// HANDLER failure (feedBytes / feedValue / inner returning a decode
	// error — NOT in #313's scope) or a genuine ctx-cancellation
	// surfacing through such a handler. For THOSE we preserve the
	// pre-0.30.257 short-circuit + truncated-dict return verbatim.
	err := g.Wait()
	// #1713 — fold the items' results into dict in item order, whichever
	// order the workers finished in. Before the error return below: the
	// truncated dict of a short-circuit is built the same way.
	itemErrs.merge(r.dict, id, apiCall.Filter != nil)
	st.noteItemErrs(itemErrs.errs)
	if err != nil {
		r.log.Debug("api stage short-circuited on hard error",
			slog.String("name", id), redact.UpstreamErr(err))
		stageTiming.IteratorElapsedMs = time.Since(iterStart).Milliseconds()
		recordStageTiming()
		return true
	}
	if requestGone {
		// The stage did not run every item: a truncating exit, like the
		// hard-error one above. Not a stage failure for the caller
		// (ResolveWithFailure: a caller cancellation is not one).
		r.log.Debug("api stage stopped: the request ended before every item was dispatched",
			slog.String("name", id), slog.Int("items", len(tmp)))
		stageTiming.IteratorElapsedMs = time.Since(iterStart).Milliseconds()
		recordStageTiming()
		return true
	}
	stageTiming.IteratorElapsedMs = time.Since(iterStart).Milliseconds()

	// Ship 0.30.257 (#313) — per-item errors recorded by the worker
	// branches above do NOT cancel the stage; they were collected into
	// itemErrs (disjoint indices) and the matching dict[errorKey]
	// accumulating-slice entries (W-A) already carry them on the wire.
	// The Debug line below is a diagnostic ONLY: how many items failed and the
	// first one's sample, never the item errors' own text, which can quote an
	// API server's answer. api.Resolve still returns a map, never
	// an error (trace §2.2). The wire result is "all successful items +
	// the accumulated per-item errors under errorKey". The refresher /
	// request-path Cache-A guards (keyed on stageErrSink.Count(), bumped
	// above) decide whether the partial-with-errors result is PERSISTED.
	if n, first := itemErrs.failed(); n > 0 {
		r.log.Debug("api stage had per-item errors (continuing)",
			slog.String("name", id), slog.Int("failed_items", n), first.LogAttr())
	}
	if r.failure == nil {
		r.failure = firstStageFailure(itemErrs.errs, sc.calls)
	}
	// #1112 D2 — the catch-all: a write stage none of whose refusals reported
	// itself did not do what it declared (undialled_write.go).
	r.failUnsentWrites(sc)
	r.auditWithoutTargetToken(sc)

	// Ship 0.30.235 — the pre-0.30.235 post-g.Wait()
	// applyUserAccessFilter call was DELETED; UAF now runs per-worker
	// inside jsonHandlerCore on the raw envelope. See
	// refilter_layering_test.go for the permanent regression gate.

	// Ship F1 (0.30.119): the api-stage L1 is now CONTENT-keyed —
	// the per-K8s-call Put happens inside the g.Go worker (each call
	// stores its own raw envelope under its (gvr,ns,[name]) content
	// key). There is NO per-stage Put here — the Ship E per-stage
	// entry is gone; an iterator stage produces N content entries,
	// one per call, assembled into dict[id] by the N jsonHandler
	// merges exactly as before.

	// Ship 0.30.192 — emit per-stage timing on normal completion.
	// Records ElapsedMs (stage-total wall-clock) + IteratorElapsedMs
	// (g.Wait()-bounded fan-out cost) for the cohort timing log line.
	recordStageTiming()
	return false
}

func Resolve(ctx context.Context, opts ResolveOptions) map[string]any {
	dict, _ := ResolveWithFailure(ctx, opts)
	return dict
}

// ResolveWithFailure is Resolve plus the first stage, in topological order,
// that failed WITHOUT continueOnError (#709): its name and the upstream status
// it recorded, or nil. The dict is exactly what Resolve returns — the failed
// stage's error is still under its errorKey and later stages still ran
// (#313 C-A). The failure is for the caller to report when the RESTAction's
// output cannot be produced; restactions.Resolve is that caller.
func ResolveWithFailure(ctx context.Context, opts ResolveOptions) (map[string]any, *StageFailure) {
	if len(opts.Items) == 0 {
		return map[string]any{}, nil
	}
	// One span per resolve and one per stage (stage_trace.go). Off: one atomic load.
	ctx, rt := startResolveTrace(ctx, opts)
	completed := false
	var failure *StageFailure
	defer func() { rt.end(failure, completed) }() // a panic still ends the span
	var dict map[string]any
	dict, failure = resolveStages(ctx, opts)
	completed = true
	return dict, failure
}

// resolveStages is ResolveWithFailure's body, run under the resolve span.
func resolveStages(ctx context.Context, opts ResolveOptions) (map[string]any, *StageFailure) {

	// #1476 — this resolve is one failure-log round of its cell (or joins the
	// round its caller opened for the same cell): a failure unchanged since the
	// cell's previous round logs at DEBUG (failure_log.go).
	ctx, endFailureRound := BeginFailureRound(ctx)
	defer endFailureRound()

	// #1116 (SECURITY) — the dict is seeded from extras below (newResolveRun),
	// and the resolver writes its own keys into it. Extras that name one of
	// them (a stage name, an errorKey, slice) would stand in for the
	// resolver's value, so the resolve does not start: nothing is read or
	// dialled (reserved_extras.go). restactions.Resolve applies the same rule
	// first and returns the refusal to its caller as a 400.
	if RefuseReservedExtras(ctx, opts.Items, opts.Extras, opts.RESTActionNamespace, opts.RESTActionName) != nil {
		return map[string]any{}, nil
	}

	// #903 (team-lead ruling, the generic form of "never store a resolve that
	// stopped before its write") — a RESTAction that DECLARES a write stage is
	// never stored, whether or not this resolve dialed the write (a zero-item
	// write iterator, a truncated resolve, a write refused in the background).
	// Stored, its cell would be "stale then replace" with a replace that never
	// comes: every background re-resolve refuses the write, and a customer hit
	// never runs it. The mark is an input of the shared Put-gate verdict
	// (cache.PutGateVerdict → permanent, declared_write), which every Put site
	// and every background mark site reads — the opt-in external-TTL widget Put
	// (#915) included. Classified ONCE over the spec, before any exit (#912
	// N2): a resolve that stops before running a stage (no client config, no
	// identity, a dependsOn naming no stage or a cycle) is never stored either.
	//
	// #905 (#913 re-review) — the same classification marks the REQUEST's D2
	// sink too (a nested resolve's write included), before any stage runs, so
	// staleServeEligible refuses every later read of the request: a RESTAction
	// that declares a write is never served stale content. ONE classification,
	// both marks.
	//
	// #943 — a write in a RESTAction this one resolves in-process counts as its
	// own, and so does what cannot be known before it runs (nested_write.go):
	// else an answer computed while the write was not due would be stored, and
	// the call after it falls due would not send it. The hold / withdraw / re-run
	// machinery (#905) then only applies when what the resolve reads has changed
	// since the look ahead.
	if declaredWriteStage(opts.Items) != "" || mayWriteNested(ctx, opts) {
		cache.ExternalTouchedSinkFromContext(ctx).MarkDeclaredWrite()
		cache.StaleServeSinkForWrite(ctx).NoteDeclaredWrite()
	}

	if opts.RC == nil {
		var err error
		opts.RC, err = inClusterConfigFn()
		if err != nil {
			return abortedResolve(ctx, opts.Items)
		}
	}

	log := xcontext.Logger(ctx)
	log.Info("pagination options", slog.Int("page", opts.Page), slog.Int("perPage", opts.PerPage))

	// Cache routing gate. At 0.30.1 cache.Disabled() defaults to true
	// and Watcher is nil — every API call takes the apiserver branch.
	// The 0.30.2 ship lands the cache-served branch keyed off Watcher.
	if cache.Disabled() || opts.Watcher == nil {
		log.Debug("api.Resolve: cache disabled or watcher unset; using apiserver branch",
			slog.Bool("cache_disabled", cache.Disabled()),
			slog.Bool("watcher_nil", opts.Watcher == nil))
	}

	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		log.Log(ctx, FailureLevelOf(ctx, slog.LevelError, "resolve.userInfo", err),
			"unable to fetch user info from context", redact.UpstreamErr(err))
		return abortedResolve(ctx, opts.Items)
	}

	// Sort API by Depends
	names, err := topologicalSort(opts.Items)
	if err != nil {
		log.Log(ctx, FailureLevelOf(ctx, slog.LevelError, "resolve.dependsOn", err),
			"unable to sorted api by deps", redact.UpstreamErr(err))
		return abortedResolve(ctx, opts.Items)
	}
	log.Debug("sorted api by deps", slog.Any("names", names))

	apiMap := make(map[string]*templates.API, len(opts.Items))
	for _, id := range names {
		for _, el := range opts.Items {
			if el.Name == id {
				apiMap[id] = el
				break
			}
		}
	}
	log.Debug("created api map", slog.Int("total", len(apiMap)))

	// Build the per-call resolve-invariant state (P2 mapper / P3 dict / P4
	// gate+sinks). The per-stage loop below reads these via r.*; the
	// per-stage mutable primitives stay loop-local (see the resolveRun
	// concurrency note).
	r := newResolveRun(ctx, opts, log, user)
	// #603 SHADOW — this resolve registers with its L1 key's scope, which decides
	// its list edges at the key's terminal Put (narrow.go).
	r.narrow = newNarrowRun(r)
	defer r.settleEmptyPlans() // #1883
	r.outcomes = claimStageOutcomes(ctx)
	r.outcomes.register(names)
	// Each api stage runs through runStage in topological order. runStage
	// returns stop=true on a truncating exit (R-1 caller-cancel, R-2 endpoint
	// err, R-3 g.Wait hard error) — the orchestrator then returns the
	// (truncated) dict; stop=false advances to the next stage. runStage owns
	// the recordStageTiming()-before-every-exit invariant internally.
	for _, id := range names {
		// #1281 — a stage carrying userAccessFilter on a verb other than
		// GET/HEAD (the CRD rule's set) would be sent as snowplow's
		// ServiceAccount: refused here, before the #904 decision below and
		// before any item is planned, so it is reported whatever the data
		// (an iterator of zero items, a failed dependency) and nothing is sent
		// (uaf_non_read.go).
		if r.refuseUAFOnNonReadVerb(id, apiMap[id]) {
			r.traceNotRun(id)
			continue
		}
		// #904 — a write stage whose dependsOn stage did not succeed is not
		// sent (dependent_write.go). Decided here, between stages, so no item
		// of it is ever dispatched.
		if dep, skip := r.dependentWriteBlocked(apiMap[id]); skip {
			r.skipDependentWrite(id, apiMap[id], dep)
			r.traceNotRun(id)
			continue
		}
		r.outcomes.ran(id)
		// #1730 — an access stage asks the caller's RBAC question and dials
		// nothing: it never enters runStage (no endpoint, no workers).
		if a := apiMap[id]; a != nil && a.Access != nil {
			if r.runAccessStage(id, a) {
				r.recordStageStopped(id)
				r.noteFailureForNotServed(nil)
				return r.dict, r.finalFailure()
			}
			continue
		}
		if r.runStageTraced(id, apiMap) {
			// A truncating exit: this stage failed (its own item errors, if
			// any, already carry a more specific reason).
			r.recordStageStopped(id)
			// (runStageTraced recorded the stage's Error reason before ending its span.)
			// #709 — a truncating exit is a failure of this stage whatever its
			// continueOnError says. Reported by class only: the endpoint error
			// can name the requester's clientconfig Secret, so its text stays
			// in the log line runStage already wrote. A caller cancellation is
			// not a stage failure.
			if r.failure == nil && r.ctx.Err() == nil {
				r.failure = &StageFailure{Stage: id, Code: http.StatusInternalServerError,
					Reason: string(response.StatusReasonInternalError), Message: "the stage could not be executed"}
			}
			r.noteFailureForNotServed(nil) // #1858 F6: a truncation is not a candidate
			return r.dict, r.finalFailure()
		}
	}

	// Ship 2a (0.30.209) — the per-serve removeManagedFields(dict) walk is
	// GONE. managedFields is now stripped ONCE at the item-
	// materialisation sites (parseListEnvelope, gateGetEnvelope,
	// gateListEnvelope→parseListEnvelope), where the item
	// map is still private. With the Ship 2a SHALLOW envelope, this walk
	// delete(v, "managedFields") wrote the SHARED entry.Items maps in place,
	// racing concurrent serves reads (the -race in
	// TestResolve_ConcurrentRequestsDoNotCrossPollinate). Stripping at
	// load means dict only carries the fresh per-serve outer envelope +
	// jq-constructed objects (never managedFields), so the walk is both
	// unsafe (shared write) and unnecessary. Dropping it also removes a
	// per-serve O(nodes) full-tree traversal (perf win).
	//delete(dict, "slice")

	return r.dict, r.finalFailure()
}

// stageStoppedMsg is the stage-error text of a truncating exit: fixed, because
// the cause (an endpoint error can name a credential Secret) is in the log line
// the exit already wrote.
const stageStoppedMsg = "the resolve stopped at this stage; the stages after it did not run"

// recordStageStopped records the stage error of a truncating exit (#1902), for
// every such exit at once: the request ended before the stage or during its
// items, its endpoint could not be read, or a response could not be handled. The
// stages after it never ran, so what the resolve returns is not the answer: with
// no stage error a filter that tolerates the missing stages turns it into one,
// and it is stored with no edge on anything those stages would have read. The
// stage error is what every Put gate declines on (cache.PutGateVerdict).
//
// abortedResolve does not come here: it ran no stage at all, for a reason its
// Aborted outcome names, and storing that is the published contract (#904).
func (r *resolveRun) recordStageStopped(id string) {
	r.taintNarrow() // #603 PR-2: an errored resolve never narrows its list edges
	r.stageErrSink.Bump(id, stageStoppedMsg)
}

// noteFailureForNotServed records one failure that can fail this resolve: its
// not-served candidates, or (none, or err nil: a failure no read answered) the
// fact that some failure is not one (#1858 review F6).
func (r *resolveRun) noteFailureForNotServed(err error) {
	cands := candidatesOf(err)
	r.notServedMu.Lock()
	defer r.notServedMu.Unlock()
	if len(cands) == 0 {
		r.notServedOther = true
		return
	}
	r.notServed = append(r.notServed, cands...)
}

// finalFailure is the resolve's StageFailure, carrying the not-served
// candidates only when every failure that can fail the resolve is one.
func (r *resolveRun) finalFailure() *StageFailure {
	if r.failure == nil {
		return nil
	}
	r.notServedMu.Lock()
	defer r.notServedMu.Unlock()
	if r.notServedOther {
		r.failure.notServed = nil
	} else {
		r.failure.notServed = r.notServed
	}
	return r.failure
}

// discoverGroupResourcesFn is the package-private indirection over
// cache.DiscoverGroupResources so the Fix A1 per-group-dedup falsifier
// (lazy_register_storm_test.go) can count invocations per distinct group
// without standing up a real discovery client. Production path is
// unchanged. Mirrors cache.discoveryClientBuilder (discovery_lookup.go:151).
var discoverGroupResourcesFn = cache.DiscoverGroupResources

// serviceAccountEndpointFn is the package-private indirection over
// dynamic.ServiceAccountEndpoint so the L13(b) fail-closed falsifier
// (refilter_concurrency_test.go) can drive the UAF SA-endpoint ACQUIRE-FAILURE
// branch of resolveStageEndpoint deterministically — without depending on the
// ambient /var/run/secrets SA files being absent (a fragile, non-hermetic
// trigger). Production path is UNCHANGED: the default is the real
// dynamic.ServiceAccountEndpoint and production never reassigns it. Mirrors
// discoverGroupResourcesFn (above) and cache.discoveryClientBuilder
// (discovery_lookup.go:151) — the established resolveOnceFn/nestedCallResolver
// var-seam idiom.
var serviceAccountEndpointFn = dynamic.ServiceAccountEndpoint

// SetServiceAccountEndpointForTest swaps serviceAccountEndpointFn and returns a
// restore func. Out of cluster the real one fails, so a STORED UAF stage never
// dials anything; a hermetic arm (#443 f) points it at a fake apiserver with a
// distinct ServiceAccount token so it can tell an SA read from a caller read.
// TEST-ONLY: production code MUST NOT call it.
func SetServiceAccountEndpointForTest(fn func() (*endpoints.Endpoint, error)) func() {
	prev := serviceAccountEndpointFn
	serviceAccountEndpointFn = fn
	return func() { serviceAccountEndpointFn = prev }
}

// inClusterConfigFn is the indirection over rest.InClusterConfig used when a
// resolve has no RC (a nested in-process resolve on a live request). Out of
// cluster it fails and the resolve is empty; SetInClusterConfigForTest lets a
// hermetic arm (#443 e4) run nested stages against a fake apiserver.
var inClusterConfigFn = credhttp.InClusterConfig

// SetInClusterConfigForTest swaps inClusterConfigFn and returns a restore
// func. TEST-ONLY: production code MUST NOT call it.
func SetInClusterConfigForTest(fn func() (*rest.Config, error)) func() {
	prev := inClusterConfigFn
	inClusterConfigFn = fn
	return func() { inClusterConfigFn = prev }
}

// lazyRegisterInnerCallPaths walks the per-stage RequestOptions slice
// (one entry per iterator dispatch — the iterator + non-iterator paths
// share this code) and calls cache.Global().EnsureResourceType for the
// GVR derived from each call.Path. Idempotent across paths that point
// at the same GVR (singleflight under rw.mu).
//
// Cache=off / watcher=nil branch is silently skipped — there is no
// informer to register and the apiserver-fallback path in
// `httpcall.Do` handles the call regardless.
//
// Paths that don't resolve to an apiserver GVR (external endpoints,
// JQ-evaluation failures that leak `${...}` to the final string) are
// also silently skipped — those have no informer counterpart and the
// dispatch will hit the external URL through `httpcall.Do` as before.
//
// Timing: per-call duration is measured; calls slower than
// lazyRegisterSlowThreshold emit a WARN log so a regression in
// rw.mu contention or factory.ForResource cost becomes visible.
func lazyRegisterInnerCallPaths(ctx context.Context, log *slog.Logger, opts []httpcall.RequestOptions) {
	// #443 (c) — an inert (dry-run) resolve registers no informer and no
	// navigation-discovered group.
	if cache.Inert(ctx) {
		return
	}
	rw := cache.Global()
	if rw == nil {
		return
	}
	seen := map[schema.GroupVersionResource]struct{}{}
	// 2026-06-22 Fix A1 (discovery storm) — per-group dedup. A
	// composition-detail stage emits ONE RequestOptions entry per
	// iterator dispatch (28 composition kinds for composition.krateo.io),
	// every one carrying the SAME static group. Without this gate the
	// AddNavigationDiscoveredGroup+DiscoverGroupResources block below
	// fires once PER entry → 28× the same synchronous discovery hop on
	// the hot resolve path (each hop = ServerGroups + a
	// ServerResourcesForGroupVersion loop over the group's full version
	// union, all returning already-known state). seenGroups collapses
	// that to once per DISTINCT group per resolve. It is a SIBLING of the
	// GVR `seen` map (which only guards EnsureResourceType below) — NOT a
	// bare sync.Once: a 2nd DISTINCT group still registers + discovers.
	seenGroups := map[string]struct{}{}
	requester := cache.ForRequester(ctx)
	for i := range opts {
		path := opts[i].Path

		// A type a caller's request does not register leaves nothing here, its
		// group included, unless the apiserver answers the read
		// (registerAnsweredCall).
		gvr, parsed := cache.ParseAPIServerPathToGVR(path)
		if parsed {
			if _, dup := seen[gvr]; dup {
				continue
			}
			seen[gvr] = struct{}{}
			if !rw.IsRegistered(gvr) && cache.TypeReadRefused(ctx, gvr) {
				continue
			}
		}

		// 0.30.102 Tag B Part 2 — composition-group walker feed.
		// Composition apiserver paths are JQ-templated
		// (`/apis/<group>/${.v}/...`), so ParseAPIServerPathToGVR
		// (which rejects any `${`) cannot derive their GVR here. The
		// GROUP segment is static, though — extract it and:
		//
		//  1. Record it in the navigation-discovered set (so the
		//     watcher's removable-discriminator at watcher.go:749 +
		//     :1064 routes composition GVRs to the standalone-informer
		//     branch — the only branch RemoveResourceType can ever
		//     tear down).
		//
		//  2. Ship 0.5 / 0.30.223 (v6): invoke cache.DiscoverGroup-
		//     Resources synchronously. One-shot apiserver discovery
		//     enumerates every CRD-backed resource in `grp`, calls
		//     EnsureResourceType for each (spawning composition
		//     informers). The cells that depend on a new type are marked
		//     once it is watched (cache/type_watched.go).
		//     Replaces the deleted CRD-informer event-driven backplane
		//     (Ship 0 walker-spawn + the pre-v6 CRD-watch file).
		//     Soft-fails: a
		//     discovery error is logged and the walker continues
		//     (subsequent walks retry); the dispatch through the
		//     unregistered composition GVR will hit apiserver via
		//     fall-through.
		//
		// Gated by PrewarmEnabled() — #57 implicit-on-cache, so a
		// cache-OFF process is byte-identical (the nav-discovered set
		// stays empty and the discovery hop never runs). Non-templated
		// paths also flow through here harmlessly — their group is added
		// too (it IS navigation-reached).
		if cache.PrewarmEnabled() {
			if grp, grpOK := cache.ExtractAPIServerGroupFromTemplatedPath(path); grpOK {
				// Fix A1 — gate on first-sight of this DISTINCT group in
				// the current opts slice. A 2nd distinct group still
				// passes this gate (registers + discovers); a repeat of an
				// already-seen group is skipped, killing the storm.
				if _, dupGrp := seenGroups[grp]; !dupGrp {
					seenGroups[grp] = struct{}{}
					// A caller can name any group. The group of a type its
					// request registers joins at the registration
					// (EnsureNavigatedType).
					if !requester || rw.GroupRegistered(grp) {
						cache.AddNavigationDiscoveredGroup(grp)
					}
					// The walker's *rest.Config is wired through
					// cache.WithInternalRESTConfig during Phase 1 (SA-
					// credentialed walk). When absent (e.g. a non-Phase-1
					// /call), the discovery hop is skipped — the only
					// caller pattern that requires it is the SA-credentialed
					// walker, which DOES set it. A caller's request can carry
					// one too, the public identity's (cache.ForRequester): it
					// registers the type it reads, not every type of the group.
					if rcAny, ok := cache.InternalRESTConfigFromContext(ctx); ok && !requester {
						if cfg, ok := rcAny.(*rest.Config); ok && cfg != nil {
							if _, err := discoverGroupResourcesFn(ctx, cfg, grp); err != nil {
								// Soft-fail: discovery is an optimization; the
								// dispatch falls through to the apiserver and a
								// subsequent walk retries. No operator action —
								// cache-effectiveness is tracked by the
								// apiserver_fallthrough metrics. DEBUG, not WARN.
								log.Debug("cache.discovery.group_resources_fetch_failed",
									slog.String("subsystem", "cache"),
									slog.String("group", grp),
									redact.UpstreamErr(err),
								)
							}
						}
					}
				}
			}
		}

		if !parsed {
			continue
		}

		start := time.Now()
		added, _ := rw.EnsureNavigatedType(ctx, gvr)
		elapsed := time.Since(start)

		// Emit a one-shot INFO line on first registration of a GVR so
		// the gate-2 probe can count distinct lazy-registered GVRs.
		// The cache layer emits its own `cache.lazy_register` line —
		// we add a callsite-specific marker so post-mortems can tell
		// whether the entry came from a widget dep edge or an inner
		// resolver call.
		if added {
			log.Info("cache.lazy_register.inner_call",
				slog.String("subsystem", "cache"),
				slog.String("gvr", gvr.String()),
				redact.PathAttr("path", path),
				slog.Duration("ensure_elapsed", elapsed),
				slog.String("hint", "resolver inner-call first touch — informer registered + dep-tracker handlers wired"),
			)
		}
		if elapsed > lazyRegisterSlowThreshold {
			log.WarnContext(ctx, "cache.lazy_register.slow",
				slog.String("subsystem", "cache"),
				slog.String("gvr", gvr.String()),
				slog.Duration("elapsed", elapsed),
				slog.Duration("threshold", lazyRegisterSlowThreshold),
				slog.String("hint", "EnsureResourceType blocked unexpectedly long — investigate rw.mu contention"),
			)
		}
	}
}

// registerAnsweredCall registers the type of a stage's read that the apiserver
// answered. It adds something only where lazyRegisterInnerCallPaths did not
// register the type before the read: the caller may not read it as far as
// snowplow knows, or it was installed a moment ago. The read was then sent with a
// credential the apiserver accepts for it: the caller's, or snowplow's own for a
// stage whose answer is filtered for the caller (userAccessFilter).
//
// registeredAtSend: the type was registered when the read was sent. If it isn't
// now, it was removed in between, and the answer says nothing about that. The
// next read registers it.
//
// notFound: the answer is a 404, of the object or of the type. Discovery says which,
// and is asked here only when the rules were what kept the type out before the read:
// otherwise it was asked then. So it is the 404 of a read with the caller's own
// credential: a named read on snowplow's isn't sent when the rules refuse it (#677).
func registerAnsweredCall(ctx context.Context, call httpcall.RequestOptions, registeredAtSend, notFound bool) {
	if registeredAtSend || cache.Inert(ctx) {
		return
	}
	gvr, _, _, ok := readOfOwnType(ctx, call)
	if !ok || cache.Global().IsRegistered(gvr) {
		return
	}
	if notFound {
		if cache.TypeReadRefused(ctx, gvr) {
			cache.Global().EnsureListedType(ctx, gvr)
		}
		return
	}
	if cache.PrewarmEnabled() && gvr.Group != "" {
		cache.AddNavigationDiscoveredGroup(gvr.Group) // before the type, as in lazyRegisterInnerCallPaths
	}
	cache.Global().EnsureAnsweredType(ctx, gvr)
}

// removeManagedFields was the per-serve recursive managedFields stripper
// called at the end of Resolve. Ship 2a (0.30.209) removed it: with the
// shallow envelope it wrote the shared entry.Items in place (a data
// race), and managedFields is now stripped once at the item-
// materialisation sites (stripManagedFields in apistage.go). The function is
// intentionally deleted rather than parked — feedback_no_park_broken_behind_flag.

// k8sListGVR reports whether path is a Kubernetes collection LIST (an
// apiserver path that names no object), and of which GVR (#674: the E6
// normalisation and chokepoint).
func k8sListGVR(path string) (schema.GroupVersionResource, bool) {
	gvr, _, name, ok := cache.ParseAPIServerPathToDep(path)
	return gvr, ok && name == ""
}

// stageSample is what the stage-error sink records of a failed stage (#1688):
// one of snowplow's own text, an error (its Status values or its scrubbed text)
// or an upstream Status (status, reason, digest, service accounts). It cannot
// carry an upstream message: the sink API has no way to record one.
type stageSample struct {
	own    string // snowplow's own fixed text
	err    error  // an error: recorded as its Status values or its scrubbed text
	status bool   // an upstream Status: code, reason and msg are recorded as values
	code   int
	reason string
	msg    string
	// certain: the same inputs always give this failure again. Its caller also counts
	// it on the PerIdentityForbiddenSink; here it only decides which failure a decline
	// line names (cache.StageErrorSink.BumpCertain).
	certain bool
}

// asCertain is s for a failure that is certain.
func (s stageSample) asCertain() stageSample {
	s.certain = true
	return s
}

// sample is what a log line may say of it: the same values the sink records.
func (s stageSample) sample() redact.UpstreamSample {
	switch {
	case s.err != nil:
		return redact.ErrSample(s.err)
	case s.status:
		return redact.StatusSample(s.code, s.reason, s.msg)
	default:
		return redact.OwnSample(s.own)
	}
}

func ownSample(text string) stageSample { return stageSample{own: text} }

func errSample(err error) stageSample { return stageSample{err: err} }

func statusSample(code int, reason, msg string) stageSample {
	return stageSample{status: true, code: code, reason: reason, msg: msg}
}

// branchEDenyAttr (#1708) is the err group of the branch-E re-gate line: the
// per-identity re-gate is a 403 snowplow decided (err.deny_by=snowplow). A
// refusal under impersonation reports no status of its own, so no group.
func branchEDenyAttr(branchE branchEDecision) slog.Attr {
	if branchE == branchEFailClosed {
		return slog.Attr{}
	}
	return redact.SnowplowForbiddenAttr()
}
