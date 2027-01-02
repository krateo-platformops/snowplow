// put_gate_effects.go — #912 re-review N1: a resolve served WITHOUT running
// (a SeedResolveMemo hit) is indistinguishable from the resolve it replaces.
//
// THE DEFECT. Every L1 Put site decides from the sinks the resolve under it
// bumped: stage errors and which of them are certain (#681 DenialOnly), external
// touches and the declared-write (#903 F1, #915) and requester-identity (#1795)
// marks, userAccessFilter refilters (#592). A memo hit returns the producer's body with NO dispatch, so
// none of those bumps reach the hitter's sinks: a sibling widget sharing a
// RESTAction that declares a write (or reads an external endpoint, or failed a
// stage) was Put although its producer was declined — and the customer's /call
// of that sibling was then an L1 hit that never sent the write.
//
// THE INVARIANT. The producer runs under CHILD sinks (WithPutGateEffectsCapture):
// every bump still reaches the producer's own sinks, and the child counts are
// exactly what the producing resolve recorded. The memo stores them with the
// body (PutGateEffects); a hit replays them onto the hitter's sinks (Replay), so
// every Put rule — F1, #915's external-TTL branch, the external decline, the
// stage-error and denial-only gates, the UAF decline — judges a memo-served body
// exactly as it judged the producer's. No rule needs to know a memo exists.
//
// NOT CARRIED: the sensitive-read sink. A body produced from a sensitive read is
// never stored in the memo at all (#398: it would keep the Secret in the memo),
// so there is nothing to replay.

package cache

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/redact"
)

// PutGateEffects is what one resolve recorded on the Put-gate sinks. Immutable
// value; the zero value is "no effect".
type PutGateEffects struct {
	StageErrors      int64
	StageSampleStage string
	StageSampleErr   redact.UpstreamSample
	// StageSampleCertain: the sample is of a certain failure, so the hitter's own
	// uncertain one may replace it.
	StageSampleCertain bool
	ForbiddenStage     int64
	ForbiddenExternal  int64
	// RefusedReads is the reads not sent because of their path
	// (PerIdentityForbiddenSink.Refused).
	RefusedReads int64
	External     int64
	// ExternalThirdParty is how many of External carried nothing of the requester.
	ExternalThirdParty int64
	DeclaredWrite      bool
	// RequesterIdentity (#1795): the body holds the producer's own identity. The
	// memo key folds the username and groups, so a hitter IS that identity, but its
	// cell is shared all the same.
	RequesterIdentity bool
	// CallerMissing (#1870): a stage was not sent for want of a caller's token (also
	// counted in External).
	CallerMissing bool
	// NotAsked: the refresher left out a call of a third party (also counted in External
	// and ExternalThirdParty).
	NotAsked bool
	UAF      int64
	// Access (#1730): access-stage touches (a caller-specific RBAC verdict in the
	// body). A memo hit replays them so an identity-free Put still declines.
	Access int64
	// StartedIncomplete (#1233): the producing resolve began while the RBAC
	// snapshot was incomplete, so its body was filtered by it. A hit marks the
	// hitter so, and the store admits no write of it.
	StartedIncomplete bool
	// Ages (#1928) is how old the copies were that the producing resolve was built from
	// (CopyAgesFromContext), nil when none was read before it began. No Put-gate sink:
	// apiref.Resolve records it, the memo judges its entry by it, and Replay notes it on
	// the hitter's resolve, so its write is checked against the age of what it holds.
	Ages *CopyAges
	// Copies is the stored answers that the producing resolve was cut from as they are
	// (MarksCopiesSince, marks_check.go). No Put-gate sink either, and counted only: Replay
	// notes them on the hitter's resolve, whose answer has looked at no more than they have.
	Copies *MarksCopies
	// StageOutcomes (#1319) is the producing resolve's stored
	// X-Snowplow-Stage-Outcomes value ("" = every stage succeeded). It is no
	// Put-gate sink and Replay does not touch it: the memo's caller
	// (apiref.Resolve) records it on a producing resolve and replays it into
	// the hitter's stage-outcome collector (api.ReplayStageOutcomes), which
	// this package cannot import. Carried here so a memo hit is
	// indistinguishable from the resolve it replaces in what the cell stores.
	StageOutcomes string
	// Failures (#1569) is the producing resolve's failures as its cell's
	// failure-log round noted them (api.FailureCapture.Stored: target digests
	// and closed class labels, "" = none). Like StageOutcomes it is no Put-gate
	// sink and Replay does not touch it: apiref.Resolve records it on a
	// producing resolve and notes it in the hitter's round
	// (api.ReplayFailures), so a memo-served cell keeps its failures noted and
	// its next real resolve logs an unchanged one at DEBUG.
	Failures string
	// UnreadLists (#1883) is the lists the producing resolve named and does not
	// depend on (cache.UnreadLists). No Put-gate sink; Replay does not touch it:
	// apiref.Resolve records it and notes it on the hitter's own resolve
	// (ReplayUnreadLists), so the gauge counts the memo-served siblings too.
	UnreadLists string
}

// PutGateCapture holds the child sinks a producing resolve runs under.
type PutGateCapture struct {
	stage     *StageErrorSink
	forbidden *PerIdentityForbiddenSink
	external  *ExternalTouchedSink
	uaf       *UAFTouchedSink
	access    *AccessTouchedSink
}

// WithPutGateEffectsCapture installs CHILD stage-error, per-identity forbidden,
// external-touched and UAF-touched sinks on ctx. Each forwards every bump to the
// sink already on ctx (if any), so the enclosing Put site observes exactly what
// it did before; the capture's own counts are only what resolves under the
// returned ctx recorded.
func WithPutGateEffectsCapture(ctx context.Context) (context.Context, *PutGateCapture) {
	c := &PutGateCapture{
		stage:     &StageErrorSink{parent: StageErrorSinkFromContext(ctx)},
		forbidden: &PerIdentityForbiddenSink{parent: PerIdentityForbiddenSinkFromContext(ctx)},
		external:  newExternalTouchedSink(ExternalTouchedSinkFromContext(ctx)),
		uaf:       &UAFTouchedSink{parent: UAFTouchedSinkFromContext(ctx)},
		access:    &AccessTouchedSink{parent: AccessTouchedSinkFromContext(ctx)},
	}
	if ctx == nil {
		return ctx, c
	}
	ctx = context.WithValue(ctx, ctxKeyStageErrorSink, c.stage)
	ctx = context.WithValue(ctx, ctxKeyPerIdentityForbiddenSink, c.forbidden)
	ctx = context.WithValue(ctx, ctxKeyExternalTouchedSink, c.external)
	ctx = context.WithValue(ctx, ctxKeyUAFTouchedSink, c.uaf)
	ctx = context.WithValue(ctx, ctxKeyAccessTouchedSink, c.access)
	return ctx, c
}

// Effects snapshots what the capture's resolves recorded. nil-receiver-safe
// (the zero value).
func (c *PutGateCapture) Effects() PutGateEffects {
	if c == nil {
		return PutGateEffects{}
	}
	smp := c.stage.sample.Load()
	if smp == nil {
		smp = &stageErrSample{}
	}
	return PutGateEffects{
		StageErrors:        c.stage.Count(),
		StageSampleStage:   smp.stage,
		StageSampleErr:     smp.sample,
		StageSampleCertain: smp.certain,
		ForbiddenStage:     c.forbidden.Stage(),
		ForbiddenExternal:  c.forbidden.External(),
		RefusedReads:       c.forbidden.Refused(),
		External:           c.external.Count(),
		ExternalThirdParty: c.external.thirdParty.Load(),
		DeclaredWrite:      c.external.DeclaredWrite(),
		RequesterIdentity:  c.external.RequesterIdentity(),
		CallerMissing:      c.external.CallerMissing(),
		NotAsked:           c.external.NotAsked(),
		UAF:                c.uaf.Count(),
		Access:             c.access.Count(),
		StartedIncomplete:  c.external.StartedIncomplete(),
	}
}

// Retryable reports that the capture's resolves produced a result the Put gate
// declines only for now (PutDeclineTransient: a stage error that is not
// certain, with no external touch): the same resolve run again may
// succeed. It is read where a result would be shared (#1902): sharing it would
// hand the retry, and every sibling, the failed answer back. A permanent decline
// (a declared write, an external touch) is not retryable and is shared: no
// resolve of it is ever stored, and running it again only repeats its dials.
// nil-receiver-safe.
func (c *PutGateCapture) Retryable() bool {
	if c == nil {
		return false
	}
	// No class: whether a denial may be stored in an identity-free cell is the
	// hitter's own Put's question, which it decides from the replayed effects.
	v := PutGateVerdict(PutGateSinks{Stage: c.stage, Forbidden: c.forbidden, External: c.external}, "")
	return v.decision == PutDeclineTransient
}

// Replay records e on the sinks ctx carries (and their ancestors), as if the
// resolve that produced e had run under ctx. Sinks ctx does not carry are
// skipped, exactly as the producing resolve's bumps would have been.
func (e PutGateEffects) Replay(ctx context.Context) {
	if e == (PutGateEffects{}) {
		return
	}
	if e.StageErrors > 0 {
		smp := &stageErrSample{stage: e.StageSampleStage, sample: e.StageSampleErr, certain: e.StageSampleCertain}
		for cur := StageErrorSinkFromContext(ctx); cur != nil; cur = cur.parent {
			cur.count.Add(e.StageErrors)
			cur.offerSample(smp)
		}
	}
	for cur := PerIdentityForbiddenSinkFromContext(ctx); cur != nil; cur = cur.parent {
		cur.stage.Add(e.ForbiddenStage)
		cur.external.Add(e.ForbiddenExternal)
		cur.refused.Add(e.RefusedReads)
	}
	for cur := ExternalTouchedSinkFromContext(ctx); cur != nil; cur = cur.parent {
		if e.DeclaredWrite {
			cur.declaredWrite.Store(true)
		}
		if e.RequesterIdentity {
			cur.requesterIdentity.Store(true)
		}
		if e.CallerMissing {
			cur.callerMissing.Store(true)
		}
		if e.NotAsked {
			cur.notAsked.Store(true)
		}
		if e.StartedIncomplete {
			cur.startedIncomplete.Store(true)
		}
		cur.count.Add(e.External)
		cur.thirdParty.Add(e.ExternalThirdParty)
	}
	for cur := UAFTouchedSinkFromContext(ctx); cur != nil; cur = cur.parent {
		cur.count.Add(e.UAF)
	}
	for cur := AccessTouchedSinkFromContext(ctx); cur != nil; cur = cur.parent {
		cur.count.Add(e.Access)
	}
	e.Ages.replay(ctx)
	e.Copies.replay(ctx)
}
