// reseed_engine.go — #258 reseed engine: the composition over the seed
// primitives (seedOneWidgetFn/seedOneRestactionFn) that re-resolves a target
// under its CURRENT sub-generation key. reseedTargets takes units IN HAND from
// the harvester as COORDINATES (#859: no widget copy); the seed reads each widget
// from the live informer when it resolves it, so a reseed resolves the spec the
// informer holds now. It never walks and never reads the apiserver (the #258
// amplification bound depends on that): the read is an informer indexer read.
//
// It funnels reseedUnderCurrentIdentity, which stamps the current sub-gen under
// the subject/representative identity (NEVER the SA), customer-priority-yielded
// and per-target-timeout-bounded. The terminal write goes through the ONE #394
// mechanism (seedTerminalGuardFor / seedTerminalPut): seedModeRBACShift =
// PutIfGen INSERT.
//
// #378: the age re-mint is NOT a reseed. It rides the refresher terminal
// (cache.ReplaceIfGenRefresh); the seed-path re-mint (reseedFromInputs,
// seedModeReMint) was retired.

package dispatchers

import (
	"context"
	"errors"
	"log/slog"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/workorigin"
)

// reseedRequest is one reseed unit: a resident target (widget OR restaction)
// paired with the cohort identity to re-resolve it under. For #258 the unit is in
// hand (widget CR / RA ObjectReference from the harvester).
type reseedRequest struct {
	identity seedTarget
	isWidget bool
	widget   navWidgetEntry              // valid when isWidget
	ra       templatesv1.ObjectReference // valid when !isWidget
	// raPagination (#1850) is the RESTAction cell's pagination (valid when
	// !isWidget): what the RESTAction handler derives from the /call path of a
	// RESTAction a page declares. Normalized like a /call's query, so the zero
	// value is the unpaginated cell, the cell of every other RESTAction unit.
	raPagination prewarmPagination
}

// reseedCohortCtx builds the per-target reseed context: a timeout-bounded cohort
// seed context under the subject/representative identity (NEVER the SA). Mirrors
// the boot engine's seedOneTarget wrapper. The returned cancel MUST be called.
func reseedCohortCtx(ctx context.Context, deps rePrewarmDeps, identity seedTarget) (context.Context, context.CancelFunc) {
	cctx, cancel := context.WithTimeout(ctx, pipCohortTimeout)
	return withCohortSeedContext(cctx, identity, deps.saEP, deps.saRC), cancel
}

// reseedUnderCurrentIdentity re-resolves ONE in-hand target under the given cohort
// ctx and Puts it under the CURRENT sub-generation key via the shared seed
// primitive, in the chosen reseed MODE. Returns (wrapped) errSeedTerminalPutRefused
// when the gen-guarded terminal Put was refused (#394: the cell was removed during
// the resolve); any other non-nil error is a per-target resolve/transport failure.
func reseedUnderCurrentIdentity(cohortCtx context.Context, deps rePrewarmDeps, req reseedRequest, mode seedScopeMode) error {
	if req.isWidget {
		return seedOneWidgetFn(cohortCtx, req.widget, deps.authnNS, mode)
	}
	return seedOneRestactionFn(cohortCtx, req.ra, req.raPagination, deps.authnNS, mode)
}

// reseedOnce runs one target under a fresh per-target cohort ctx.
func reseedOnce(ctx context.Context, deps rePrewarmDeps, req reseedRequest, mode seedScopeMode) error {
	return measuredSeedUnit(ctx, req.isWidget, func(mctx context.Context) error {
		cohortCtx, cancel := reseedCohortCtx(mctx, deps, req.identity)
		defer cancel()
		return reseedUnderCurrentIdentity(cohortCtx, deps, req, mode)
	})
}

// reseedWithRefusalPolicy reseeds one target and applies the refusal policy of
// the ONE #394 mechanism (seed_terminal_put_guard.go): the #394 one-shot inline
// re-seed in the SAME mode (reseedAfterTerminalPutRefusal — fresh capture,
// PutIfGen may INSERT); a second refusal is logged and swallowed (nil), exactly
// like keepwarm / gvr-discovered.
//
// A refusal is never re-enqueued and never classified as a failure: the removal
// is authoritative. Re-arming the whole rotated set for one refused cell would
// re-resolve every target of the flush (amplification) to heal one cell.
func reseedWithRefusalPolicy(ctx context.Context, deps rePrewarmDeps, req reseedRequest, mode seedScopeMode) error {
	err := reseedOnce(ctx, deps, req, mode)
	if !errors.Is(err, errSeedTerminalPutRefused) || ctx.Err() != nil {
		return err
	}
	return reseedAfterTerminalPutRefusal(reseedClass(req), reseedTargetLabel(req),
		func() error { return reseedOnce(ctx, deps, req, mode) })
}

// reseedTargets reseeds a batch of #258 units-in-hand under their current
// sub-generation keys, yielding to customers between targets. Returns the subset
// to RE-ENQUEUE: on a ctx cancel, the as-yet-unprocessed tail (never dropped). A
// refused terminal Put is handled inline by reseedWithRefusalPolicy (one-shot
// re-seed) and is never part of the returned set.
func reseedTargets(ctx context.Context, deps rePrewarmDeps, reqs []reseedRequest) (reEnqueue []reseedRequest) {
	// #643 PR-A — the pass's unit plan and progress (nil-safe outside the
	// engine). A target counts as done once it is attempted and not handed back
	// for re-enqueue, whether it seeded or failed operationally.
	// #1708 — every line on the reseed path names its driver: the pass ctx is
	// the engine's and carries no origin of its own.
	ctx = workorigin.Stamp(ctx, workorigin.PrewarmReseed)
	passStats := prewarmPassStatsFromContext(ctx)
	passStats.addPlanned(len(reqs))
	for i := range reqs {
		if ctx.Err() != nil {
			return append(reEnqueue, reqs[i:]...)
		}
		engineYieldCheckpoint(ctx)
		err := reseedWithRefusalPolicy(ctx, deps, reqs[i], seedModeRBACShift)
		switch {
		case err == nil:
			passStats.unitDone()
		case ctx.Err() != nil:
			return append(reEnqueue, reqs[i:]...)
		default:
			passStats.unitDone()
			slog.WarnContext(ctx, "prewarm.engine.reseed.target_error",
				slog.String("subsystem", "cache"),
				slog.String("mode", seedModeRBACShift.String()),
				slog.String("class", reseedClass(reqs[i])),
				slog.String("target", reseedTargetLabel(reqs[i])),
				redact.UpstreamErr(err),
			)
		}
	}
	return reEnqueue
}

func reseedClass(req reseedRequest) string {
	if req.isWidget {
		return "widgets"
	}
	return "restactions"
}

func reseedTargetLabel(req reseedRequest) string {
	if req.isWidget {
		return req.widget.Namespace + "/" + req.widget.Name
	}
	return req.ra.Namespace + "/" + req.ra.Name
}

// enumerateRotatedResidentTargets is the #258 Q1 TARGET-FILTER: it walks the
// RESIDENT units (the harvester snapshots — NO fresh nav walk) and keeps only the
// (unit × identity) pairs whose folded subject ROTATED in this flush
// (RotatedSubjectSet.Rotated, mirroring the RBACSubGenForSubject key fold). The
// identity side is the LIVE binding index (the SAME enumeration the boot seed
// uses, enumeratePrewarmTargetsForGVRFn) read now, so a WIDENING subject newly
// authorized for a resident unit is included with no extra walk
// (TestS258_WideningSubjectAppearsInReseedSet). Units the harvester never saw (a
// runtime-new GVR) belong to scopeKindGVRDiscovered.
//
// ORDER (zero-cold-nav): widget targets first, in NavOrder ASC (the walk's
// first-nav priority — the dashboard / first pages warm first, as in the boot
// flat pass), ties broken by ns/name then identity; RESTAction targets after
// (the boot RA tail), by ns/name then identity. The harvester snapshots are map
// iterations, so without this the reseed order would be random.
//
// #262: one resident pass (enumerateResident, customer-yielding per unit) feeds
// both this filter and the learned-class plan; a learned class is reseeded only
// if the bound admits it.
func enumerateRotatedResidentTargets(ctx context.Context, deps rePrewarmDeps, rotated cache.RotatedSubjectSet) []reseedRequest {
	return rotatedReqsFromResident(enumerateResident(ctx, deps, false), rotated)
}

func reseedWidgetNSName(e navWidgetEntry) string {
	return e.Namespace + "/" + e.Name
}
