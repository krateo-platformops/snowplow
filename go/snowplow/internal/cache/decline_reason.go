package cache

// decline_reason.go — #1725: WHY a customer serve's resolve was refused a Put,
// as a closed set. Measurement only: the reason is recorded beside the absence
// ledger's departure record (absence_ledger.go) and read only to NAME a cold
// serve (customer_serves.go). It never reaches a cache key, and no store
// decision reads it (the ledger's only reader is getCore, whose Miss feeds the
// cold-cause naming and a hit/miss bool).
//
// The set maps the Put gate's own reasons 1:1 (PutReason), the three declines
// outside the verdict (UnstorableSensitive, UnstorableUAF, UnstorableAccess
// -> access_identity_free, #1730), and the two sites
// that decline by their own check (the #424 class drift and the F6
// undeclared-extras quarantine). The live list the bench report prints is
// declared_write, sensitive and reads_clock (LiveListReasons).

// DeclineReason is the closed set of refusal reasons.
type DeclineReason uint8

const (
	// DeclineNone is the zero value: no reason recorded (never printed).
	DeclineNone DeclineReason = iota
	DeclineDeclaredWrite
	DeclineExternal
	DeclineStageError
	DeclineSensitive
	DeclineClassDrift
	DeclineUAFIdentityFree
	// DeclineAccessIdentityFree: a caller-specific access verdict found in an
	// identity-free body (UnstorableAccess, #1730). A fixable class-routing
	// decline, not a deliberate live case.
	DeclineAccessIdentityFree
	DeclineUndeclaredExtras
	// DeclineReadsClock is RESERVED: nothing declines on the clock today (a
	// time-window resolve is stored). #1704 adds PutReasonReadsClock as a real
	// Put-gate decline; map it here 1:1 when it merges. The census test
	// (TestDeclineReason1725_EveryPutReasonIsMapped) fails if it is not.
	DeclineReadsClock
	// DeclineAwaitsServable — #1787: the key holds a PROVISIONAL cell
	// (provisional.go), which is never served: the last resolve of the key read
	// a type whose informer is not servable yet. It is what a customer read
	// that found such a cell is told it missed for, and the Put-gate decline of
	// the one class that holds no provisional cell (PutReasonAwaitsServable).
	DeclineAwaitsServable
	// DeclineRefresherOrSeed — a non-customer writer (the refresher, a seed, a
	// walk) declined and no base reason is attributable.
	DeclineRefresherOrSeed
	DeclineUnobserved
	DeclineOther
	numDeclineReasons
)

var declineReasonNames = [numDeclineReasons]string{
	DeclineNone:               "",
	DeclineDeclaredWrite:      "declared_write",
	DeclineExternal:           "external",
	DeclineStageError:         "stage_error",
	DeclineSensitive:          "sensitive",
	DeclineClassDrift:         "class_drift",
	DeclineUAFIdentityFree:    "uaf_identity_free",
	DeclineAccessIdentityFree: "access_identity_free",
	DeclineUndeclaredExtras:   "undeclared_extras",
	DeclineReadsClock:         "reads_clock",
	DeclineAwaitsServable:     "awaits_servable",
	DeclineRefresherOrSeed:    "refresher_or_seed",
	DeclineUnobserved:         "unobserved",
	DeclineOther:              "other",
}

// String is the closed label value ("" for DeclineNone).
func (d DeclineReason) String() string {
	if d >= numDeclineReasons {
		return declineReasonNames[DeclineOther]
	}
	return declineReasonNames[d]
}

// DeclineReasons is the closed reason set, in emit order (DeclineNone excluded).
var DeclineReasons = []DeclineReason{
	DeclineDeclaredWrite, DeclineExternal, DeclineStageError, DeclineSensitive,
	DeclineClassDrift, DeclineUAFIdentityFree, DeclineAccessIdentityFree, DeclineUndeclaredExtras,
	DeclineReadsClock, DeclineAwaitsServable, DeclineRefresherOrSeed, DeclineUnobserved, DeclineOther,
}

// LiveListReasons are the reasons whose requests the report names on the "live"
// list and excludes from the cached-share target (Diego, 2026-12-02): a write,
// a Secret read, a time window.
var LiveListReasons = []DeclineReason{DeclineDeclaredWrite, DeclineSensitive, DeclineReadsClock}

// putReasonDecline maps every PutReason onto the decline set. A PutReason
// without an entry here fails the census test, so a new Put-gate reason cannot
// be added without deciding its decline reason.
var putReasonDecline = map[PutReason]DeclineReason{
	PutReasonDeclaredWrite:  DeclineDeclaredWrite,
	PutReasonStageError:     DeclineStageError,
	PutReasonExternal:       DeclineExternal,
	PutReasonUnobserved:     DeclineUnobserved,
	PutReasonAwaitsServable: DeclineAwaitsServable,
}

// DeclineReasonOfPut maps a verdict's reason. An unmapped one reads other.
func DeclineReasonOfPut(r PutReason) DeclineReason {
	if d, ok := putReasonDecline[r]; ok {
		return d
	}
	return DeclineOther
}

// DeclineReasonOfUnstorable maps an EvictUnstorable reason
// (UnstorableSensitive, UnstorableUAF, UnstorableAccess, or a verdict reason string).
func DeclineReasonOfUnstorable(reason string) DeclineReason {
	switch reason {
	case UnstorableSensitive:
		return DeclineSensitive
	case UnstorableUAF:
		return DeclineUAFIdentityFree
	case UnstorableAccess:
		return DeclineAccessIdentityFree
	}
	return DeclineReasonOfPut(PutReason(reason))
}
