// Package widgets is the top-level frontend Widget resolver. Resolve takes a
// Widget CR and fills its status by orchestrating the sub-resolvers: apiRef
// (bridge to a RESTAction), resourcesRefs and resourcesRefsTemplate
// (resource reference expansion), and widgetDataTemplate (jq templating of
// widgetData). It canonicalises the unordered data the RESTAction emits into
// the shape the frontend renders, and validates the result against the
// widget's CRD schema.
package widgets

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/maps"
	v1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/redact"
	crdschema "github.com/krateo-platformops/snowplow/internal/resolvers/crds/schema"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"

	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/resourcesrefs"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/resourcesrefstemplate"

	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/widgetdatatemplate"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

type Widget = unstructured.Unstructured

type ResolveOptions struct {
	In      *Widget
	RC      *rest.Config
	AuthnNS string
	PerPage int
	Page    int
	// Cursor (#874) is the data source's own continuation token from the
	// previous page (the RA-emitted slice.cursor, echoed in
	// status.resourcesRefs.slice.cursor). It reaches the apiRef RESTAction as
	// .slice.cursor. Empty on a first page and for every source that does not
	// page by cursor.
	Cursor string
	Extras map[string]any
	// ReadsComplete (#2024), when set, becomes true if Resolve returns without an
	// error and nothing in the answer can have been cut by the caller's leaving:
	// the caller was still there when the apiRef RESTAction had ended its last
	// read, and every later step ended without an error. Those steps go on for a
	// caller that left in between, as far as they need no new read:
	//   - the two templates only compute, on a context that outlives the caller
	//     (computeCtx);
	//   - resourcesRefs and the status check run on the caller's own context.
	//     What they need is in memory (kinds, permissions, the compiled schema)
	//     or fails, since no read starts for a caller that left
	//     (pagebudget.CallerLeft).
	// Without it (every other caller) a cancelled resolve stops as it always did.
	ReadsComplete *bool
	// apiRefReads is where resolveApiRef reports apiref's ReadsComplete.
	apiRefReads *bool
}

// computeCtx is the context of a step that reads nothing. For a caller that asked
// for ReadsComplete it is not cut by the caller's leaving; it ends at the longest
// a customer resolve may run (cache.DemandRevalidationDeadline, the bound of every
// other work that goes on without its caller). The page budget cannot be that
// bound: it bounds the network, never the work (pagebudget). A context with a
// deadline of its own keeps it, and is returned as it is.
func computeCtx(ctx context.Context, opts ResolveOptions) (context.Context, context.CancelFunc) {
	if _, bounded := ctx.Deadline(); bounded || opts.ReadsComplete == nil {
		return ctx, func() {}
	}
	return context.WithTimeout(pagebudget.Outlive(ctx), cache.DemandRevalidationDeadline())
}

// resolveApiRefFn and validateObjectStatusFn are the two cross-boundary
// hops Resolve makes that require a live apiserver — the apiRef RESTAction
// fetch (apiref.Resolve, reached via resolveApiRef) and the CRD-status schema
// validation (crdschema.ValidateObjectStatus → cache.GVRFor discovery). They
// are exposed as package-level function VARIABLES bound to the real
// implementations so a HERMETIC unit test can drive the orchestration of
// Resolve (error propagation to status.error, the 400 StatusError wrap, and
// the resourcesRefsTemplateExtras scope-isolation ordering) WITHOUT a cluster,
// by transiently swapping the var and restoring it.
//
// Production behaviour is BYTE-IDENTICAL: the defaults are the exact functions
// Resolve called before (resolveApiRef and crdschema.ValidateObjectStatus),
// invoked with the same arguments in the same order — this is an indirection
// seam only, not a behaviour change (test-hook per the coverage-audit plan;
// no env flag, no special-case). Tests MUST restore the original value in a
// defer so package-level state never leaks across tests.
var (
	resolveApiRefFn        = resolveApiRef
	validateObjectStatusFn = crdschema.ValidateObjectStatus
)

func Resolve(ctx context.Context, opts ResolveOptions) (*Widget, error) {
	log := xcontext.Logger(ctx).With(loggerAttr(opts.In.Object))

	// #1476 — this resolve is one failure-log round of the widget's cell; its
	// apiRef RESTAction, resolved under the same cell key, joins it. A failure
	// unchanged since the cell's previous round logs at DEBUG
	// (api/failure_log.go).
	ctx, endFailureRound := api.BeginFailureRound(ctx)
	defer endFailureRound()

	// A2 contract: server-trusted identity injection into the RESOLVE INPUT
	// (definitive-cache-identity-architecture §1.3 + §2.4). For a widget whose CR
	// declares spec.identityContext, fold the declared subset of the
	// authenticated principal (DeclaredIdentity — the SAME derivation the cache
	// key path uses via effectiveKeyExtras) into opts.Extras, so the declared
	// identity reaches BOTH the widgetDataTemplate/resourcesRefsTemplate jq
	// (mergeExtras(ds, opts.Extras) below) AND the apiRef fetch (resolveApiRef).
	// INJECTION WINS over any client-supplied value for the declared keys — this
	// is the quarantine that closes the spoofability hole (§1.3, F-ARCH-3): a
	// request carrying extras.username=SOMEONE_ELSE is overwritten by the JWT's
	// own username. CACHE-OFF TRANSPARENT (§2.4, F-ARCH-6): this is part of the
	// widget's INPUT contract, not a cache feature — it runs here in the resolve
	// path whether or not the cache is on, so declared-widget output is identical
	// cache-on vs cache-off for the same JWT. INERT for the ~99% identity-free
	// corpus: DeclaredIdentity returns nil when no identityContext is declared →
	// opts.Extras is untouched → byte-identical to pre-A2.
	// A-3 (1.12.3) — STRIP client-supplied identity extras this widget has not
	// declared, BEFORE the injection merge below and before mergeExtras puts the
	// extras in the jq dict.
	//
	// THE DEFECT. Identity keys are dropped from the widget CACHE KEY unless
	// declared, which is correct — but nothing stopped them reaching the RESOLVE
	// INPUT. For a widget declaring neither spec.identityContext nor
	// spec.keyExtras, DeclaredIdentity below returns nil (no injection fires), so
	// a request sending ?extras={"username":"evil"} had its own value merged into
	// the dict by mergeExtras and rendered into the body. Because the key ignores
	// identity, that body is then written into the per-BindingUID cell EVERY
	// co-cohort member reads. The identity dimension partitions the KEY; it never
	// sanitised the BODY, and the two were conflated.
	//
	// WHY HERE AND NOT AT THE DISPATCHER. Every caller must get the same
	// contract: the /call dispatcher, the refresher's re-resolve, the boot/keepwarm
	// seed and nested resolves all reach this function, and a fix at one call site
	// leaves the others holding the raw map. This is the same single-derivation
	// discipline DeclaredIdentity itself follows (the #64 anti-drift principle) —
	// identity meets the resolve input in exactly one place.
	//
	// WHAT SURVIVES, and why each is safe:
	//   - declared in spec.identityContext — DeclaredIdentity OVERWRITES it
	//     server-side a few lines below (injection-wins, F-ARCH-3), so the client
	//     value is discarded anyway and the body is trustworthy.
	//   - declared in spec.keyExtras — the author asked for it to PARTITION the
	//     key, so a spoofed value SELF-QUARANTINES: it lands in a cell that only
	//     requests carrying that same value can ever reach, and no co-cohort user
	//     sending a different value (or none) is exposed to it. This is the
	//     pre-F6 self-quarantine, still intact for declared keys. It also keeps
	//     the live widgets that declare username in keyExtras working unchanged.
	//
	// Note the asymmetry the two accessors give us, which is deliberate:
	// GetIdentityContext is enum-filtered to {username, groups}, so displayName
	// can never be declared THERE; GetKeyExtras is NOT enum-filtered, so a widget
	// CAN declare displayName as a key extra and have it survive. That is the
	// hidden dependency between the two accessors, pinned by
	// TestA3_DisplayNameInKeyExtras_SurvivesAndPartitions.
	//
	// Every undeclared request extra is dropped, identity or not (#1793): the
	// key already drops it, so the resolve must not see it either.
	//
	// KEY-INERT. This cannot move any cache key: the dispatcher folds request
	// extras through filterDeclaredKeyExtras, which keeps ONLY
	// spec.keyExtras-declared names, and every key stripped here is by
	// construction outside that set.
	var strippedExtras int
	opts.Extras, strippedExtras = resolveInputExtrasN(ctx, opts.In.Object, opts.Extras)
	noteRequestExtrasStripped(opts.In.Object, strippedExtras)

	// Ship 0.30.193 Checkpoint 1 — widget-resolve phase wall-clocks.
	// Captured per-phase so seedOneWidget's deferred log can attribute
	// total widget-resolve cost across apiref / widgetData / resrefs /
	// validate. The sink is checked once to skip overhead on the
	// production /call path (no sink installed → no log emitted by
	// caller); phase locals are still computed (4 × time.Now → ~120ns)
	// to keep the code path uniform per feedback_no_special_cases.
	pipSink := cache.PIPStageTimingSinkFrom(ctx)
	phaseApirefMs := int64(0)
	phaseWidgetDataMs := int64(0)
	phaseResRefsMs := int64(0)
	phaseValidateMs := int64(0)
	defer func() {
		// Only emit the structured phase-timing log when a sink is
		// wired (PIP seed path). Production /call has no sink → no log
		// → zero additional log overhead.
		if pipSink == nil {
			return
		}
		log.Info("phase1.seed.widget.phase.timing",
			slog.String("subsystem", "cache"),
			slog.Int64("apiref_ms", phaseApirefMs),
			slog.Int64("widget_data_ms", phaseWidgetDataMs),
			slog.Int64("resrefs_ms", phaseResRefsMs),
			slog.Int64("validate_ms", phaseValidateMs),
		)
	}()

	// #1687 — the templates this resolve renders join the cell's narrow scope
	// BEFORE the apiRef resolve records its list edges, so the analysis of every
	// edge of the key sees the widget's own jq (a clock read there is an input no
	// edge covers).
	registerNarrowWidget(ctx, opts.In.Object)

	apirefStart := time.Now()
	readsComplete := false // #2024
	opts.apiRefReads = &readsComplete
	ds, err := resolveApiRefFn(ctx, opts)
	// A context never comes back to life: alive here, nothing above was cut.
	readsComplete = readsComplete || ctx.Err() == nil
	// #1319 — the widget's stage outcomes are its apiRef RESTAction's, and that
	// resolve is over: seal the caller's collector so a resolve that runs later
	// on this ctx (an inline child's) keeps its own. A widget with no apiRef
	// has no RESTAction stages and reads complete.
	api.SealStageOutcomes(ctx)
	phaseApirefMs = time.Since(apirefStart).Milliseconds()
	if err != nil {
		// #1116 — a reserved-extras refusal is the caller's error, logged once
		// at WARN where it was decided (api.RefuseReservedExtras); any caller
		// can send one, so it must not also write an ERROR line.
		if _, refused := api.AsReservedExtrasError(err); !refused {
			log.Log(ctx, apiRefFailureLevel(ctx, opts.In, err), "unable to resolve api reference", redact.UpstreamErr(err))
		}
		// #1697 — a widget that opted in (krateo.io/api-ref-on-error: template)
		// renders its template from a fixed-class stand-in, with no status.error;
		// the body is declined by the Put-gate (apiref_on_error.go).
		if apiRefOnErrorTemplate(opts.In) {
			if standIn, reason, ok := apiRefStandIn(err); ok {
				markApiRefDegraded(ctx, reason)
				ds = standIn
				err = nil
			}
		}
	}
	if err != nil {
		maps.SetNestedField(opts.In.Object, err.Error(), "status", "error")
		return opts.In, &cache.ResolveStageError{Stage: cache.ResolveStageApiRef, Prefix: "resolve apiRef " + stageObject(opts.In),
			APIRef: apiRefName(opts.In), Err: err}
	}

	// Ship H7 (0.30.161): re-inject the pagination triple into the
	// widget data source. The api-resolver constructed `dict["slice"]`
	// at internal/resolvers/restactions/api/resolve.go:211-215, but the
	// RESTAction's spec.Filter projection (e.g. compositions-list emits
	// `{list: (.allCompositions // [])}`) strips `.slice` from the dict
	// before it arrives here as `ds`. The widget jq expects `.slice`
	// (see e.g. table.dashboard-compositions-panel-row-table.yaml:32 —
	// `if .slice then $sorted[0 : (.slice.page * .slice.perPage)] else …`)
	// and silently falls through to "return all rows" when absent —
	// materialising the unbounded list at the resolver layer.
	//
	// #874 — read the SOURCE's declared pagination BEFORE the injection: after
	// it, ds.slice may be snowplow's own request echo, which declares nothing.
	sourceMore, sourceCursor, _ := cache.SourcePagination(ds)
	injectSlice(ds, opts.PerPage, opts.Page)

	// extras-widgets parity (step 2): merge the per-request extras into
	// `ds` so the widget's widgetDataTemplate AND resourcesRefsTemplate jq
	// can reference extras keys, and so apiRef-less (static) widgets get
	// them too. Non-overwriting (any apiRef-result key or the injectSlice
	// triple above WINS on collision). See mergeExtras for the full
	// rationale + precedence.
	mergeExtras(ds, opts.Extras)

	calc, endCalc := ctx, context.CancelFunc(func() {})
	if readsComplete {
		calc, endCalc = computeCtx(ctx, opts)
	}
	defer endCalc()

	widgetDataStart := time.Now()
	widgetData, err := resolveWidgetData(calc, opts.In, ds)
	phaseWidgetDataMs = time.Since(widgetDataStart).Milliseconds()
	if err != nil {
		log.Log(ctx, api.FailureLevelOf(ctx, slog.LevelError, "widget.widgetData", err),
			"unable to resolve widget data", redact.UpstreamErr(err))
		maps.SetNestedField(opts.In.Object, err.Error(), "status", "error")
		return opts.In, cache.WrapResolveStage(cache.ResolveStageWidgetData, "resolve widgetData "+stageObject(opts.In), err)
	}

	err = maps.SetNestedField(opts.In.Object, widgetData, "status", widgetDataKey)
	if err != nil {
		log.Log(ctx, api.FailureLevelOf(ctx, slog.LevelError, "widget.status", err),
			"unable to set status as unstructured.NestedMap", redact.UpstreamErr(err))
		return opts.In, err
	}

	// inline-extras design P §4.2 — resourcesRefsTemplate surface. Fold the
	// author-declared spec.resourcesRefsTemplateExtras into `ds` HERE — AFTER
	// resolveWidgetData has fully returned (above) and BEFORE
	// resolveResourceRefs (below). This mutation timing IS the scope
	// isolation (design §2.1): resolveWidgetData never re-reads `ds`, so this
	// fold is invisible to the widgetDataTemplate jq and reaches ONLY the
	// resourcesRefsTemplate jq (which evaluates against this same `ds`).
	// Falsifier #5 guards this boundary.
	//
	// REUSE mergeExtras verbatim — its non-overwriting / ds-wins semantics are
	// EXACTLY right: the apiRef-result (from resolveApiRef) and the per-request
	// extras (the mergeExtras(ds, opts.Extras) fold above) are ALREADY in `ds`,
	// so they win; the rrt-inline map only fills keys nobody else set. Net for
	// this surface: apiRef-result > request > rrt-inline. Empty/absent block ⇒
	// GetResourcesRefsExtras returns {} ⇒ mergeExtras len-guard no-ops ⇒
	// byte-identical to pre-inline-extras.
	mergeExtras(ds, GetResourcesRefsExtras(opts.In.Object))

	resRefsStart := time.Now()
	resourcesRefsResults, err := resolveResourceRefs(ctx, calc, opts.In, ds)
	phaseResRefsMs = time.Since(resRefsStart).Milliseconds()
	if err != nil {
		maps.SetNestedField(opts.In.Object, err.Error(), "status", "error")
		return opts.In, cache.WrapResolveStage(cache.ResolveStageResourcesRefs, "resolve resourcesRefs "+stageObject(opts.In), err)
	}

	if tot := len(resourcesRefsResults); tot > 0 {
		tmp, err := maps.StructSliceToMapSlice(resourcesRefsResults)
		if err != nil {
			return opts.In, err
		}

		pig := map[string]any{
			"items": tmp,
		}
		if opts.PerPage > 0 && opts.Page > 0 {
			// #874 — `continue` is the DATA SOURCE's answer (cache.SourcePagination:
			// its slice.continue, else slice.cursor != "", else false), never an
			// inference from the item count. The count rule (items >= perPage)
			// made every source that ignores the window look endless; a source
			// that does not paginate now yields exactly one page by construction.
			hasNext := sourceMore
			page := opts.Page
			if hasNext {
				page = page + 1
			}
			sl := map[string]any{
				"perPage":  opts.PerPage,
				"page":     page,
				"continue": hasNext,
			}
			// The next page's cursor. Today only the prewarm drain threads it;
			// no /call handler reads a cursor yet (see
			// docs/howto-frontend-source-declared-pagination.md §5).
			if hasNext && sourceCursor != "" {
				sl["cursor"] = sourceCursor
			}
			pig["slice"] = sl
		}

		err = maps.SetNestedField(opts.In.Object, pig, "status", resourcesRefsKey)
		if err != nil {
			return opts.In, err
		}
	}

	validateStart := time.Now()
	// Ship 2 (production-aim cleanup 2026-06-01) — pass opts.RC in
	// BOTH paths. The previous TestMode-gated branch passed nil to
	// ValidateObjectStatus on the production path, forcing the
	// validator to recover the rc via rest.InClusterConfig() —
	// useless work AND a latent defect for non-in-cluster
	// deployments (the seed path runs with a context-injected
	// internal-dispatch rc, NOT in-cluster). The call site KNOWS
	// the rc; the helper shouldn't recover it.
	err = validateObjectStatusFn(ctx, opts.RC, opts.In.Object)
	phaseValidateMs = time.Since(validateStart).Milliseconds()
	if err != nil {
		maps.SetNestedField(opts.In.Object, err.Error(), "status", "error")
		// #608 — ONLY a genuine schema-validation failure is a 400. Before this,
		// EVERY validator error was relabelled as one, so a 403 on the discovery
		// hop in front of the CRD GET (client-go text: "unknown") reached the
		// refresher as `400 unknown` and nothing could tell what failed. Every
		// other error keeps its own status through the chain (errors.As still
		// reaches a 403/404/5xx), and the stage prefix names the hop and the
		// object.
		var invalid *crdschema.InvalidStatusError
		if errors.As(err, &invalid) {
			err = &apierrors.StatusError{
				ErrStatus: metav1.Status{
					Status:  metav1.StatusFailure,
					Code:    http.StatusBadRequest,
					Reason:  metav1.StatusReasonBadRequest,
					Message: err.Error(),
				}}
		}
		return opts.In, cache.WrapResolveStage(cache.ResolveStageValidate, "validate status "+stageObject(opts.In), err)
	}

	if opts.ReadsComplete != nil {
		*opts.ReadsComplete = readsComplete
	}
	return opts.In, nil
}

// stageObject names the widget a failing stage was resolving: its GVK and
// namespace/name. The stage-error prefix carries it so a failure line always
// says which object, not just which hop (#608).
func stageObject(w *Widget) string {
	if w == nil {
		return "<nil>"
	}
	return w.GroupVersionKind().String() + " " + w.GetNamespace() + "/" + w.GetName()
}

// apiRefName is the RESTAction w names, "<namespace>/<name>", "" when it names none.
func apiRefName(w *Widget) string {
	ref, err := GetApiRef(w.Object)
	if err != nil || ref.Name == "" {
		return ""
	}
	return ref.Namespace + "/" + ref.Name
}

// apiRefFailureLevel is the level of the "unable to resolve api reference"
// line of widget w (#1476, api/failure_log.go): an expected per-identity deny
// — the apiRef read, or a stage of its RESTAction, denied for the caller's
// identity — logs at WARN, any other failure at ERROR, and an unchanged repeat
// in the widget cell's generation at DEBUG. Classified by the error's type
// only; the target is the apiRef the widget names.
func apiRefFailureLevel(ctx context.Context, w *Widget, err error) slog.Level {
	own := slog.LevelError
	if api.IsPerIdentityDenied(err) {
		own = slog.LevelWarn
	}
	target := "widget.apiRef"
	if ref, rerr := GetApiRef(w.Object); rerr == nil {
		target += "\x00" + ref.Namespace + "/" + ref.Name
	}
	return api.FailureLogLevel(ctx, own, target, api.FailureClassOf(err))
}

func resolveApiRef(ctx context.Context, opts ResolveOptions) (map[string]any, error) {
	apiRef, err := GetApiRef(opts.In.Object)
	if err != nil {
		return nil, err
	}

	// inline-extras design P §4.1 — apiRef surface. Fold the author-declared
	// spec.apiRef.extras UNDER the per-request extras (request wins) into the
	// effective map threaded to the apiRef fetch. Net precedence on this
	// surface: apiRef-RESULT > request > apiRef-inline (the apiRef RA result
	// overwrites the dict on collision inside api.Resolve, so the result still
	// wins). The inline map reads the `extras` sub-key off opts.In.Object — the
	// SAME widget CR the dispatcher reads (got.Unstructured), so key (the
	// dispatcher's union, §1) and body stay consistent. nil/empty inline +
	// nil/empty request ⇒ a fresh empty effective map ⇒ byte-identical to the
	// pre-inline-extras "request-only" thread (mergeRequestWins of two empties
	// is empty; api.Resolve no-ops on an empty dict). The seed path benefits
	// automatically — it reads opts.In.Object too (the seeded CR), so the seed
	// body folds apiRef-inline with no new ResolveOptions field (design §5).
	apiRefInline := GetApiRefExtras(opts.In.Object)
	apiRefEff := mergeRequestWins(apiRefInline, opts.Extras)

	return apiref.Resolve(ctx, apirefOptionsFor(opts, apiRef, apiRefEff))
}

// resolveInputExtras is the request extras as Resolve hands them on: the
// identity keys the widget has not declared stripped (A-3,
// StripRequestExtras), then its declared identity injected,
// injection winning on collision (A2, DeclaredIdentity). Resolve calls it once;
// ApiRefExtras derives from it, so the two cannot drift.
func resolveInputExtras(ctx context.Context, obj map[string]any, requestExtras map[string]any) map[string]any {
	extras, _ := resolveInputExtrasN(ctx, obj, requestExtras)
	return extras
}

// resolveInputExtrasN is resolveInputExtras plus the number of request extras
// stripped (Resolve counts them).
func resolveInputExtrasN(ctx context.Context, obj map[string]any, requestExtras map[string]any) (map[string]any, int) {
	extras, n := StripRequestExtras(obj, requestExtras)
	if inj := DeclaredIdentity(ctx, obj); len(inj) > 0 {
		merged := make(map[string]any, len(extras)+len(inj))
		for k, v := range extras {
			merged[k] = v
		}
		for k, v := range inj { // injection wins on collision (quarantine)
			merged[k] = v
		}
		extras = merged
	}
	return extras, n
}

// ApiRefExtras returns the extras a Resolve of the widget obj, given
// requestExtras, threads into its apiRef RESTAction: spec.apiRef.extras under
// the request extras as Resolve hands them on (resolveInputExtras), exactly
// what resolveApiRef passes to apiref.Resolve. #1477: a background resolve
// (requestExtras nil) asks it which keys the apiRef RESTAction's dict will
// carry, to skip a resolve that needs keys it does not.
func ApiRefExtras(ctx context.Context, obj map[string]any, requestExtras map[string]any) map[string]any {
	return mergeRequestWins(GetApiRefExtras(obj), resolveInputExtras(ctx, obj, requestExtras))
}

// apirefOptionsFor builds the apiref.Resolve options for resolveApiRef: the
// widget request's pagination (and, #874, the data source's cursor) plus the
// effective extras. A pure function so the hand-off is testable without an
// apiserver.
func apirefOptionsFor(opts ResolveOptions, apiRef v1.ObjectReference, apiRefEff map[string]any) apiref.ResolveOptions {
	return apiref.ResolveOptions{
		RC:      opts.RC,
		ApiRef:  apiRef,
		AuthnNS: opts.AuthnNS,
		PerPage: opts.PerPage,
		Page:    opts.Page,
		Cursor:  opts.Cursor,
		// extras-widgets parity (step 1): thread the EFFECTIVE extras
		// (apiRef-inline folded under request) into the apiRef fetch.
		// extras flows widget → apiref → restactions.Resolve → api.Resolve,
		// where api.Resolve seeds the resolve dict via
		// maps.DeepCopyJSON(opts.Extras) (restactions/api/resolve.go:228-230).
		// Effect: the apiRef RESTAction's OWN jq (its `path` / `payload`)
		// can reference extras keys (parametrise the fetch), and those
		// extras keys land top-level in the resolved data source `ds` the
		// widget templates evaluate against transitively. An empty effective
		// map deep-copies to an empty dict (no-op) — the prewarm/seed/refresher
		// callers (no request extras, no inline) stay byte-identical.
		Extras:        apiRefEff,
		ReadsComplete: opts.apiRefReads,
	}
}

func resolveWidgetData(ctx context.Context, obj *Widget, ds map[string]any) (map[string]any, error) {
	log := xcontext.Logger(ctx)

	src := GetWidgetData(obj.Object)

	// LOAD-BEARING INVARIANT (task #69 / arch-rev-70) — error-direction
	// symmetry with the cache routing predicate. A widgetDataTemplate read
	// error here MUST fail-soft to the STATIC-ONLY widgetData (`src`, no
	// aggregate built). The cache predicate
	// (dispatchers.isRBACSensitiveApiRefWidget) reads the SAME accessor
	// (GetWidgetDataTemplate) and, on the same error, DE-CLASSIFIES the
	// widget → routes it to the identity-free widgetContent cell. These two
	// sites MUST stay symmetric: if a read error here ever started building
	// the cross-namespace aggregate while the predicate still de-classified,
	// the SA-maximal aggregate would land in the shared identity-free cell —
	// reopening the cross-user leak task #69 closed. Keep both fail-soft.
	// The same symmetry holds for resourcesRefsTemplate (resolveResourceRefs,
	// its GetResourcesRefsTemplate read): on a read error the predicate
	// de-classifies AND the resolver fans out NO template items, so a widget
	// de-classified by an rrt accessor error never carries apiRef-fanned rows
	// into the identity-free cell (#450 review).
	wdt, err := GetWidgetDataTemplate(obj.Object)
	if err != nil {
		log.Log(ctx, api.FailureLevelOf(ctx, slog.LevelWarn, "widget.spec.widgetDataTemplate", err),
			"unable to get widgetDataTemplate", redact.UpstreamErr(err))
		return src, nil
	}

	evals, err := widgetdatatemplate.Resolve(ctx, widgetdatatemplate.ResolveOptions{
		Items:      wdt,
		DataSource: ds,
	})
	if err != nil {
		if api.ClientCanceled(ctx, err) { // #1705 — the client left: not a failure
			api.LogClientCanceled(ctx, log, "widget.widgetDataTemplate")
			return src, err
		}
		log.Log(ctx, api.FailureLevelOf(ctx, slog.LevelError, "widget.widgetDataTemplate", err),
			"unable to resolve widgetDataTemplate", redact.UpstreamErr(err))
		return src, err
	}
	// #487: JQ eval VALUES are resolved data (stage bodies, per-user rows,
	// Secret fields a template reads). Log the spec-defined paths and each
	// value's {type, bytes, sha256}, never the value.
	if log.Enabled(ctx, slog.LevelDebug) {
		paths := make([]string, 0, len(evals))
		for _, el := range evals {
			paths = append(paths, el.Path)
		}
		log.Debug("widgetDataTemplate JQ evaluation results",
			slog.Int("evals", len(evals)),
			slog.Any("paths", paths),
		)
	}

	for i := range evals {
		el := &evals[i]
		fields := maps.ParsePath(el.Path)
		if len(fields) == 0 {
			continue
		}

		// #490: ValueAttr is a lazy pointer-shaped LogValuer over the
		// slice element, so at a disabled level it costs nothing.
		log.Debug("widgetDataTemplate setting nested value",
			slog.Any("fields", fields),
			slog.String("path", el.Path),
			redact.ValueAttr("value", &el.Value),
		)

		err = maps.SetNestedValue(src, fields, el.Value)
		if err != nil {
			log.Log(ctx, api.FailureLevelOf(ctx, slog.LevelError, "widget.widgetDataTemplate.set\x00"+el.Path, err),
				"unable to set nested value",
				slog.Any("fields", fields),
				redact.ValueAttr("value", &el.Value),
				redact.UpstreamErr(err))
			return src, err
		}
	}

	return src, nil
}

// resolveResourceRefs renders the refs template on calc, which reads nothing
// (computeCtx), and resolves the refs on ctx, which may.
func resolveResourceRefs(ctx, calc context.Context, obj *Widget, ds map[string]any) ([]v1.ResourceRefResult, error) {
	log := xcontext.Logger(ctx)

	all := []v1.ResourceRef{}

	resrefs, err := GetResourcesRefs(obj.Object)
	if err != nil {
		log.Log(ctx, api.FailureLevelOf(ctx, slog.LevelWarn, "widget.spec.resourcesRefs", err),
			"unable to get resources references", redact.UpstreamErr(err))
	} else {
		all = append(all, resrefs...)
	}

	resrefstpl, err := GetResourcesRefsTemplate(obj.Object)
	if err != nil {
		log.Log(ctx, api.FailureLevelOf(ctx, slog.LevelWarn, "widget.spec.resourcesRefsTemplate", err),
			"unable to get resource references template", redact.UpstreamErr(err))
	}
	if len(resrefstpl) > 0 {
		resrefsExtra, err := resourcesrefstemplate.Resolve(calc, resrefstpl, ds)
		if err != nil {
			return nil, err
		} else {
			all = append(all, resrefsExtra...)
		}
	}

	return resourcesrefs.Resolve(ctx, all)
}

// injectSlice writes `ds["slice"] = {page, perPage, offset}` IFF
// the request carried pagination (`perPage > 0 && page > 0`) AND
// `ds` does not already contain a `slice` entry.
//
// Mechanism-uniform per feedback_no_special_cases: no widget-name
// table, no GVR allowlist. The shape mirrors the triple computed at
// internal/resolvers/restactions/api/resolve.go:211-215; this hop
// merely propagates that triple through the RA-filter projection
// (which would otherwise strip it — see the function's call site
// for the TRACED defect chain).
//
// Branch A per design §3: pre-existing `slice` is preserved so an
// RA author who deliberately emits `.slice` via spec.Filter wins.
func injectSlice(ds map[string]any, perPage, page int) {
	if ds == nil {
		return
	}
	if perPage <= 0 || page <= 0 {
		return
	}
	if _, present := ds["slice"]; present {
		return
	}
	ds["slice"] = map[string]any{
		"page":    page,
		"perPage": perPage,
		"offset":  (page - 1) * perPage,
	}
}

// FilterDeclaredKeyExtras is the ONE derivation of the request-extras part of a
// widget's cache key: the request extras whose name the widget declares in
// spec.keyExtras. Nothing else a request carries enters the key. Absent or empty
// declaration, or no request extras, gives a fresh empty map. The result never
// aliases requestExtras.
//
// The dispatcher's key derivation (effectiveKeyExtras via filterDeclaredKeyExtras)
// and Resolve's input (StripRequestExtras) both call it, so the extras a widget
// resolves with and the extras its key folds are the same set by construction
// (#1793).
func FilterDeclaredKeyExtras(cr map[string]any, requestExtras map[string]any) map[string]any {
	declared := GetKeyExtras(cr)
	if len(declared) == 0 || len(requestExtras) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(declared))
	for _, k := range declared {
		if v, ok := requestExtras[k]; ok {
			out[k] = v
		}
	}
	return out
}

// StripRequestExtras returns the request extras with every one the cache key
// does not fold in removed, and how many were removed (#1793, generalising the
// A-3 identity-only strip).
//
// THE INVARIANT. The request extras a widget resolves with are exactly the
// request extras its cache key folds in (FilterDeclaredKeyExtras). The key drops
// an undeclared extra; before this strip the resolve still read it, so one cell
// could hold a body shaped by an input its key did not describe, and a request
// without that input was served it. With the strip an undeclared extra cannot
// shape the body on any path (request, refresher, seed, nested resolve, inline
// child), so the key always describes the input and no Put needs declining.
//
// Only REQUEST extras are filtered. The widget's own inline extras
// (spec.apiRef.extras, spec.resourcesRefsTemplateExtras) are spec-level, already
// in the key, and never pass through here.
//
// Viewer-context keys (username, groups, displayName, tz) follow the same rule
// as every other key: seen only when declared in keyExtras. A declared
// spec.identityContext key is injected server-side from the JWT
// (DeclaredIdentity) after this strip and the client value is discarded. These
// are not the #1116 reserved dict keys.
//
// Returns the input map UNCHANGED (no copy) when nothing is stripped, the common
// path: a fully declared or extras-free request pays one map walk.
func StripRequestExtras(cr map[string]any, requestExtras map[string]any) (kept map[string]any, stripped int) {
	if len(requestExtras) == 0 {
		return requestExtras, 0
	}
	declared := GetKeyExtras(cr)
	isDeclared := func(k string) bool {
		for _, d := range declared {
			if d == k {
				return true
			}
		}
		return false
	}
	for k := range requestExtras {
		if !isDeclared(k) {
			stripped++
		}
	}
	if stripped == 0 {
		return requestExtras, 0
	}
	return FilterDeclaredKeyExtras(cr, requestExtras), stripped
}

// mergeExtras folds the per-request extras into the resolved data source
// `ds`, NON-OVERWRITING: extras is the base; any key already present in
// `ds` (an apiRef-RA result key, or the injectSlice pagination triple)
// WINS on collision. This is the widget-side analogue of the RESTAction
// precedence at internal/resolvers/restactions/api/resolve.go:228-230,
// where the resolve dict STARTS as maps.DeepCopyJSON(opts.Extras) and the
// API results then overwrite it — same net ordering (API/apiRef result >
// extras), reached from the opposite direction because here `ds` already
// holds the apiRef result.
//
// WHY it lives here (not only in step 1's apiref thread): widgetDataTemplate
// (resolveWidgetData) AND resourcesRefsTemplate (resolveResourceRefs) both
// evaluate their jq against this SAME `ds`, so one merge makes extras
// referenceable in BOTH template paths. It is ALSO the only thing that puts
// extras into `ds` for a widget with NO apiRef (step 1 never runs there, so
// `ds` comes back as the empty apiref result) — covering apiRef-less / static
// widgets.
//
// Each value is deep-copied via plumbing/maps.DeepCopyJSON (the same util the
// RESTAction path uses) so `ds` — a per-call map — never aliases the
// per-request extras map. nil/empty extras is a no-op (the len-guard skips
// the copy + range), so a widget resolved without an extras param is
// byte-identical to pre-change behaviour. nil `ds` is a no-op (defensive,
// symmetric with injectSlice).
//
// Mechanism-uniform per feedback_no_special_cases: no widget-name table, no
// key allowlist — every extras key is merged the same way for every widget.
func mergeExtras(ds map[string]any, extras map[string]any) {
	if ds == nil || len(extras) == 0 {
		return
	}
	extrasCopy := maps.DeepCopyJSON(extras)
	for k, v := range extrasCopy {
		if _, present := ds[k]; !present {
			ds[k] = v
		}
	}
}

// mergeRequestWins folds the inline (author-declared) extras UNDER the request
// (route/query/login) extras, REQUEST WINNING on every key collision, and
// returns a FRESH map. This is the inline-extras design P per-surface
// precedence (§4): the route is the more-specific intent, so a request param
// MUST override an inline default (an inline default shadowing a route param
// would strand a detail page on the default).
//
// It is the INVERSE direction of mergeExtras (which is non-overwriting / ds-
// wins) and is used at the EARLIER merge — before the effective map ever
// reaches mergeExtras / the apiRef RA dict. Keeping the two helpers separate
// is deliberate (design §4): request-wins-over-inline is achieved HERE;
// apiRef-result-wins-over-everything stays in mergeExtras's ds-wins fold. Do
// NOT collapse them — flipping mergeExtras's direction would also flip the
// apiRef-result-vs-extras precedence and break falsifier #3.
//
// Both inputs are deep-copied into the result via maps.DeepCopyJSON (the same
// util mergeExtras + the RESTAction dict seed use), so the returned map never
// aliases the per-request extras map NOR the inline map read off the shared
// widget CR — no shared-vs-copy concurrency hazard
// (feedback_shared_vs_copy_is_a_concurrency_change). Both empty ⇒ a fresh
// empty map (a no-op effective fold downstream — backward-compat).
//
// Mechanism-uniform (feedback_no_special_cases): every key is folded the same
// way for every widget — no widget-name table, no key allowlist.
func mergeRequestWins(inline, request map[string]any) map[string]any {
	out := make(map[string]any, len(inline)+len(request))
	for k, v := range maps.DeepCopyJSON(inline) {
		out[k] = v
	}
	// Request overwrites any colliding inline key (request wins).
	for k, v := range maps.DeepCopyJSON(request) {
		out[k] = v
	}
	return out
}

// registerNarrowWidget hands the templates resolveWidgetData and
// resolveResourceRefs render to the cell's narrow scope (#1687). It reads them
// through the SAME accessors, with the SAME fail-soft on a read error (a
// template that cannot be read is not rendered, so it is not analysed).
func registerNarrowWidget(ctx context.Context, obj map[string]any) {
	wdt, err := GetWidgetDataTemplate(obj)
	if err != nil {
		wdt = nil
	}
	rrt, err := GetResourcesRefsTemplate(obj)
	if err != nil {
		rrt = nil
	}
	cache.RegisterNarrowWidget(ctx, api.NarrowWidget(wdt, rrt))
}
