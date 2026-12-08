// put_verdict.go — THE Put-gate verdict (#912 re-review, shared-verdict form).
//
// Every site that stores a resolve's output in L1, or marks a key for the
// background (the seed and walk declined-external marks, the refresher's
// suppression), decides from what the resolve recorded on its Put-gate sinks:
// a declared write (#903 F1), stage errors and per-identity forbiddens (#681),
// genuine external touches. PutGateVerdict is the one place they are combined;
// each input keeps its own reason.
//
// THE TYPE ENFORCES IT. A verdict cannot be forged outside this package (its
// fields are unexported, and the zero value admits nothing), and every store
// method a resolve output is written through takes one and refuses to store
// unless it allows the Put (put_gated.go). A site therefore never decides
// "store" from a decline reason it did not recognise: the reason only selects
// the log line and the metric. Mark sites read Permanent().
//
// It covers the sink-derived signals only. The checks that are not a property
// of what the resolve recorded stay at their sites: the sensitive-read decline,
// the #424 class-drift re-check and the UAF decline (whose rule depends on the
// cell's key class, not on the sinks alone). The inert (dry-run) skip and the
// incomplete-RBAC-snapshot refusal (#1233) are the store's own admission
// (put_admission.go): every write runs them, whoever writes.
//
// scripts/check_resolved_entry_put_sites.sh enforces that the resolve-output
// packages write only through the verdict-gated methods.

package cache

import "context"

// PutDecision is the verdict's closed set of outcomes.
type PutDecision uint8

const (
	// putUndecided is the zero value: a verdict nobody computed. It admits
	// nothing and is neither a transient nor a permanent decline.
	putUndecided PutDecision = iota
	// PutStore — nothing the resolve recorded forbids storing it.
	PutStore
	// PutDeclineTransient — do not store this result, but a later resolve of the
	// same inputs may be storable (a transient stage error): retry it.
	PutDeclineTransient
	// PutDeclinePermanent — no resolve of these inputs is ever storable (it
	// declares a write, or reads an endpoint no dep edge can invalidate): the
	// background marks it and stops re-resolving it.
	PutDeclinePermanent
)

// PutReason is the verdict's closed set of decline reasons.
type PutReason string

const (
	PutReasonNone PutReason = ""
	// PutReasonDeclaredWrite — the RESTAction declares a write-verb stage
	// (#903 F1): every /call must run it, so it is never stored, whether or not
	// this resolve sent the write.
	PutReasonDeclaredWrite PutReason = "declared_write"
	// PutReasonStageError — a stage error that is not per-identity forbidden
	// (#681 DenialOnly false): an under-served result.
	PutReasonStageError PutReason = "stage_error"
	// PutReasonExternal — a genuine external touch (#681 C2): no dep edge can
	// invalidate the result.
	PutReasonExternal PutReason = "external_touched"
	// PutReasonReadsClock (#1699) — a filter of the resolve calls the clock
	// (jq `now`, on the program's AST, conservative: an untaken branch counts).
	// Its body holds a value that goes stale by itself, which no dep edge or
	// deadline covers (a relative-age string, a name or payload built from `now`),
	// so it is resolved on every read and never stored. Permanent: no resolve of
	// these inputs is ever storable, so the background neither re-resolves nor
	// marks it, and a prior cell of the key is evicted.
	PutReasonReadsClock PutReason = "reads_clock"
	// PutReasonUnobserved — at least one Put-gate sink was not installed on the
	// resolve, so what it recorded is unknown (#912 delta-3 item 3): the
	// verdict admits nothing. Neither transient nor permanent: no retry of the
	// same wiring can observe more, and nothing proves the result unstorable.
	PutReasonUnobserved PutReason = "unobserved"
)

// PutVerdict is the combined Put-gate decision for one resolve. Only
// PutGateVerdict (and WithExternalTTL on its result) produce one.
type PutVerdict struct {
	decision    PutDecision
	reason      PutReason
	denialOnly  bool
	externalTTL bool
	// thirdPartyOnly: an external decline whose touches all carried nothing of the
	// requester (ExternalTouchedSink.OnlyThirdParty), the only one the external-TTL
	// opt-in may turn into a store.
	thirdPartyOnly bool
}

// Store reports whether the verdict allows the Put.
func (v PutVerdict) Store() bool { return v.decision == PutStore }

// Permanent reports whether the decline is structurally permanent.
func (v PutVerdict) Permanent() bool { return v.decision == PutDeclinePermanent }

// Reason is the decline reason (PutReasonNone when the verdict stores, except
// an external-TTL store, which keeps PutReasonExternal). It selects a log line
// and a metric; it never decides whether to store.
func (v PutVerdict) Reason() PutReason { return v.reason }

// DenialOnly reports a store although stage errors were recorded, because every
// one was a per-identity forbidden (#681): the site counts it.
func (v PutVerdict) DenialOnly() bool { return v.denialOnly }

// ExternalTTL reports a store that the widget's external-cache opt-in allowed:
// the cell must carry the bounded external TTL and no dep edges.
func (v PutVerdict) ExternalTTL() bool { return v.externalTTL }

// WithExternalTTL applies a widget's opt-in external-TTL cache
// (krateo.io/external-cache-ttl-seconds): a verdict whose ONLY reason to decline
// is a genuine external touch becomes a store with ExternalTTL. Every other
// verdict — a declared write (#915), a stage error, a store — is returned
// unchanged.
//
// Only a touch that carried nothing of the requester qualifies (#1221). The store
// is shared by everyone who derives the key, and a partial RBAC snapshot can give
// two identities one key, so a body that depends on who asked must stay declined.
func (v PutVerdict) WithExternalTTL(optedIn bool) PutVerdict {
	if optedIn && v.reason == PutReasonExternal && v.decision == PutDeclinePermanent && v.thirdPartyOnly {
		return PutVerdict{decision: PutStore, reason: PutReasonExternal, externalTTL: true}
	}
	return v
}

// StorableUnderExternalTTL reports a permanent decline whose ONLY permanent cause
// is a third-party external touch: a genuine external touch, alone or beside a
// stage error (a failed call of that same endpoint, a 5xx or a timeout). An
// external-TTL cell's own opt-in stores a clean resolve of these inputs, so for
// such a cell the decline proves nothing permanent (#1255 F1): the stage error is
// transient, and the external touch is exactly what the opt-in caches. Every other
// permanent decline — a declared write, a touch that carried the requester — is
// refused by the opt-in too.
func (v PutVerdict) StorableUnderExternalTTL() bool {
	return v.decision == PutDeclinePermanent && v.thirdPartyOnly &&
		(v.reason == PutReasonExternal || v.reason == PutReasonStageError)
}

// PutGateVerdict combines the Put-gate sinks of one resolve. class is the
// cell's entry class (the #681 DenialOnly rule refuses denial-only bodies for
// identity-free classes). Precedence, first match wins:
//
//  1. a declared write                     → permanent, declared_write
//  2. a filter that reads the clock        → permanent, reads_clock (#1699). It WINS
//     over the external-TTL opt-in: the reason is reads_clock, so WithExternalTTL
//     (external-only) and StorableUnderExternalTTL leave it a decline, and
//     EvictOnPermanentDecline evicts an external-TTL cell it proves unstorable.
//  3. a stage error that is not denial-only → stage_error; permanent when the
//     resolve also touched a genuine external endpoint (no re-resolve can ever
//     be stored, #903 B2), else transient
//  4. a genuine external touch             → permanent, external_touched
//  5. otherwise                            → store (DenialOnly when stage errors
//     were recorded and every one was a per-identity forbidden)
//
// A store is an ASSERTION that the resolve recorded nothing forbidding it, so
// it needs every sink: a missing one (PutGateSinks{}, a field left out, or a
// ctx that did not install it) reads as "unobserved", never as "nothing
// recorded" (#912 delta-3 item 3). The unobserved verdict admits nothing and is
// not permanent.
func PutGateVerdict(g PutGateSinks, class string) PutVerdict {
	if g.Stage == nil || g.Forbidden == nil || g.External == nil {
		return PutVerdict{reason: PutReasonUnobserved}
	}
	external := GenuineExternal(g.External, g.Forbidden)
	switch {
	case g.External.DeclaredWrite():
		return PutVerdict{decision: PutDeclinePermanent, reason: PutReasonDeclaredWrite}
	case g.External.ReadsClock():
		// Ahead of the stage-error and external rules: a clock-reading body is never
		// storable whatever else the resolve recorded, and the widget's external-TTL
		// opt-in (WithExternalTTL) turns only an external-ONLY decline into a store,
		// so it must not see an external reason here (a body that embeds `now` would
		// be stored for the TTL).
		return PutVerdict{decision: PutDeclinePermanent, reason: PutReasonReadsClock}
	case g.Stage.Count() > 0 && !DenialOnly(g.Stage, g.Forbidden, g.External, class):
		d := PutDeclineTransient
		if external > 0 {
			d = PutDeclinePermanent
		}
		// #1255 F1 — the third-party fact travels with the stage error too: an
		// external-TTL cell's opt-in stores a clean retry of a third-party touch, so
		// this decline does not prove THAT cell unstorable (StorableUnderExternalTTL).
		return PutVerdict{decision: d, reason: PutReasonStageError, thirdPartyOnly: external > 0 && g.External.OnlyThirdParty()}
	case external > 0:
		return PutVerdict{decision: PutDeclinePermanent, reason: PutReasonExternal, thirdPartyOnly: g.External.OnlyThirdParty()}
	}
	return PutVerdict{decision: PutStore, denialOnly: g.Stage.Count() > 0}
}

// PutGateSinksFromContext returns the Put-gate sinks ctx carries (nil fields
// for the ones it does not).
func PutGateSinksFromContext(ctx context.Context) PutGateSinks {
	return PutGateSinks{
		Stage:     StageErrorSinkFromContext(ctx),
		Forbidden: PerIdentityForbiddenSinkFromContext(ctx),
		External:  ExternalTouchedSinkFromContext(ctx),
	}
}
