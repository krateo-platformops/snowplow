package dispatchers

// customer_serves.go — #1265 P0: what each top-level customer /call was served,
// counted where snowplow answers it.
//
// THE DEFINITION (Diego, 2026-11-08). A navigation is cold when at least one
// widget had nothing cached to show, fresh or stale, so the user waited on live
// computation. Stale-then-replace (#710) is warm. A widget-cell miss served
// from a stale apistage input (D2) is cold, cause stale_input_resolve: the user
// still waited on the refilter and the jq (ruling Q6).
//
// WHAT IS COUNTED. Exactly one outcome per top-level customer /call to the
// restactions or widgets handler, decided at the serve decision:
//
//   - fresh   — the body is a resident cell (the per-identity L1 cell, or the
//     identity-free widgetContent shell) with no stale mark;
//   - stale   — the body is a resident cell whose inputs moved since its Put
//     (an open invalidation window or KNOWN-STALE, cache.InputsMovedSincePut)
//     or that was stored from a stale input (StaleDerived): the #1062 stale
//     ledger's definition, read with the same predicate;
//   - cold    — the body comes from a live resolve run for this request, with
//     the cause in snowplow_customer_serves_cold_total;
//   - refused — the request was refused before anything was served or read: a
//     bad request (an inline object at the widgets handler, unparseable
//     extras), a CR that could not be read, an RBAC denial, or the #1116
//     reserved-extras 400 the resolver answers before it reads anything.
//
// A live resolve that then fails is still cold: the user waited on it. A request
// whose client left before the answer (499) has no outcome at all: nobody was
// served, and nobody made a cold visit (#2024).
//
// WHAT IS NOT COUNTED (isTopLevelCustomerCall). Only a request the user is
// waiting on, at the top of its call tree:
//   - a refresher refill, a seed, a prewarm walk and every other background
//     driver resolve in process and never enter ServeHTTP; their HTTP
//     self-loopbacks carry the background marker and their work class
//     (cache.NonCustomerWriteOrigin, workclass);
//   - a #547 demand revalidation (work class fill_bg) and a #710 withdrawn
//     stale serve's re-run (the same request's second pass: its first pass
//     already decided);
//   - an export's in-process re-dispatch (cache.ExportRead): the /export
//     request is the customer's call, its pages are not navigations;
//   - a customer resolve's own nested self-loopback (a trusted hop carrying
//     X-Snowplow-Nested-Depth): part of its caller's live computation.
//
// So the count is customer traffic by construction, not by subtraction: the
// store's hit/miss counters (contaminated by internal reads, #376) and its
// stale_served counter (#552) are not inputs here.
//
// THE HEADER. Every counted response that reached the serve decision carries
// X-Snowplow-Serve-Outcome: fresh | stale | cold, set at the decision and so
// before the first byte, and the request's server span carries
// snowplow.serve.outcome (plus snowplow.serve.cold_cause on a cold serve), and a
// cold response carries X-Snowplow-Serve-Cause: <cause> (ServeCauseHeader), set
// exactly when the outcome is cold. A
// refused response carries neither (there was no serve to describe), and
// neither does a response that is not counted, so the header and the counter
// describe the same population. Neither carries identity, a key, a resource
// name or a body. Unlike X-Snowplow-Refresh-Key it is never suppressed on a
// counted serve: the refresh key is withheld where no subscription can fire,
// but every serve has an outcome. The SPA ignores the header; the bench reads
// it per navigation (ruling Q8).
//
// CALLER CLASS AND DECLINE REASON (#1725). Every counted serve also carries
// caller_class {browser, machine, unknown} (caller_class.go: the signed
// principal kind, nothing claimed), and a cold serve whose resolve was refused a
// Put carries the closed decline reason (cache.DeclineReason): from this
// request's own Put-chain decline, else, for a cold{declined}, from the absence
// ledger's record. They are measurement only and key nothing. The existing
// expvar maps keep their shape (the bench parses them); the dimension is the
// new keys snowplow_customer_serves_by_caller_total,
// snowplow_customer_serves_cold_by_caller_total and
// snowplow_customer_serves_declined_total, and a caller_class label on the OTLP
// instruments (and a decline_reason one on the declined counter).
//
// LABELS are closed sets: handler {restactions, widgets}, outcome (above),
// class_warm {none} and cause (coldCauses). class_warm reports the requester's
// sign-in warm state; until that registry exists (#1265 P3) every serve is
// "none", and the other values are not emitted, so no series can read as a
// passing zero for a state nothing measures yet.

import (
	"context"
	"expvar"
	"net/http"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/workclass"
)

// ServeOutcomeHeader carries a counted customer response's serve outcome
// (fresh | stale | cold). Identity-free. It must be in the CORS ExposedHeaders
// (main.go), like X-Snowplow-Refresh-Key.
const ServeOutcomeHeader = "X-Snowplow-Serve-Outcome"

// ServeCauseHeader carries the closed cause token (coldCauses) of a COLD serve,
// set exactly when ServeOutcomeHeader is "cold" and absent on every other
// outcome (a fresh or stale serve has no cause: it was served a cell; a
// refused one was not served). Identity-free: the closed token only, never a
// key, a resource name or a body. It must be in the CORS ExposedHeaders
// (main.go) beside ServeOutcomeHeader. The Outcome header's format is
// unchanged: the bench parses its exact words.
const ServeCauseHeader = "X-Snowplow-Serve-Cause"

// Span attribute names (#1265). Distinct from #1264's snowplow.stages.*.
const (
	spanAttrServeOutcome   = "snowplow.serve.outcome"
	spanAttrServeColdCause = "snowplow.serve.cold_cause"
	// #1725 — the proven caller class and, on a cold serve whose resolve was
	// refused a Put, the closed decline reason. Neither carries identity.
	spanAttrServeCallerClass   = "snowplow.serve.caller_class"
	spanAttrServeDeclineReason = "snowplow.serve.decline_reason"
	// The cell's age when the store found it expired (ms) and the class of the
	// TTL that governed it (cache.TTLClass). Set only on an expired_ttl or
	// evicted_maxage cold serve.
	spanAttrServeAgeAtExpiryMS = "snowplow.serve.age_at_expiry_ms"
	spanAttrServeTTLClass      = "snowplow.serve.ttl_class"
)

type serveHandler uint8

const (
	serveHandlerRestactions serveHandler = iota
	serveHandlerWidgets
	numServeHandlers
)

var serveHandlerNames = [numServeHandlers]string{
	serveHandlerRestactions: "restactions",
	serveHandlerWidgets:     "widgets",
}

type serveOutcome uint8

const (
	serveOutcomeRefused serveOutcome = iota // the zero value: no decision was made
	serveOutcomeFresh
	serveOutcomeStale
	serveOutcomeCold
	numServeOutcomes
)

var serveOutcomeNames = [numServeOutcomes]string{
	serveOutcomeFresh:   "fresh",
	serveOutcomeStale:   "stale",
	serveOutcomeCold:    "cold",
	serveOutcomeRefused: "refused",
}

// The cold causes. Each names why there was nothing cached to show:
const (
	// The four causes that were one "no_cell" until #1265 split it. Each is
	// classified at the decision that made it (cache/absence_ledger.go), never
	// inferred from a counter.
	//
	// coldCauseNeverStored — the lookup found no cell and no record of one
	// leaving: never stored for this key, or its departure record was forgotten
	// at the ledger's bound (the ledger cannot tell those two apart).
	coldCauseNeverStored = "never_stored"
	// coldCauseDeclined — the resolve that would have stored this key's cell was
	// refused by a Put gate (a UAF narrowing, a declared write, a sensitive or
	// external read, a stage error, an identity-class drift), or the cell was
	// evicted as unstorable.
	coldCauseDeclined = "declined"
	// coldCauseEvicted — the store removed the cell before this lookup: the LRU
	// capacity sweep, or an invalidation (DELETE of an input, an unrefreshable or
	// stale-derived terminal).
	coldCauseEvicted = "evicted"
	// coldCauseEvictedMemory — #1724: the LRU capacity sweep removed the cell
	// under memory pressure (the byte or entry cap). It is the only way a tracked
	// cell leaves other than an invalidation, so it has its own cause; `evicted`
	// now means an invalidation only.
	coldCauseEvictedMemory = "evicted_memory"
	// coldCauseStaleInputResolve — the cell was absent and this live resolve was
	// served a stale apistage input (D2, ruling Q6): the user still waited on the
	// refilter and the jq. It replaces never_stored / declined / evicted for that
	// serve (the stale input is what the serve is read by).
	coldCauseStaleInputResolve = "stale_input_resolve"
	// coldCauseExpiredTTL — the cell was past its TTL (found by this lookup, or
	// removed by an earlier read or the reaper; the ledger remembers which).
	coldCauseExpiredTTL = "expired_ttl"
	// coldCauseEvictedMaxAge — the cell was past the max entry age (#378), found
	// by this lookup or removed earlier by the reaper.
	coldCauseEvictedMaxAge = "evicted_maxage"
	// coldCauseIneligibleKey — no servable key: the key's first-match
	// BindingUID is "" (#95, never served), or the request carries no identity.
	coldCauseIneligibleKey = "ineligible_key"
	// coldCauseDryRun — an inert (dry-run) request: it never reads a cell (#443).
	coldCauseDryRun = "dry_run"
	// coldCauseCacheOff — there is no resolved-output store (cache or L1 off).
	coldCauseCacheOff = "cache_off"
)

// coldCauses is the closed cause set, in emit order.
var coldCauses = []string{
	coldCauseNeverStored, coldCauseDeclined, coldCauseEvicted, coldCauseEvictedMemory, coldCauseStaleInputResolve,
	coldCauseExpiredTTL, coldCauseEvictedMaxAge,
	coldCauseIneligibleKey, coldCauseDryRun, coldCauseCacheOff,
}

// classWarmNone is the only class_warm value until #1265 P3 (see the file
// comment).
const classWarmNone = "none"

var (
	// customerServes[h][o] — outcomes, class_warm=none.
	customerServes [numServeHandlers][numServeOutcomes]atomic.Uint64
	// customerColdServes[h][i] — cold serves by coldCauses[i].
	customerColdServes [numServeHandlers][]atomic.Uint64
	// #1725 — the same counts with the caller class. The maps above keep summing
	// every caller (their shape is parsed by the bench).
	customerServesByCaller     [numServeHandlers][numServeOutcomes][numCallerClasses]atomic.Uint64
	customerColdServesByCaller [numServeHandlers][numCallerClasses][]atomic.Uint64
	// customerDeclinedServes[h][c][i] — cold serves refused a Put, by
	// cache.DeclineReasons[i].
	customerDeclinedServes [numServeHandlers][numCallerClasses][]atomic.Uint64
)

func init() {
	for h := range customerColdServes {
		customerColdServes[h] = make([]atomic.Uint64, len(coldCauses))
		for c := range customerColdServesByCaller[h] {
			customerColdServesByCaller[h][c] = make([]atomic.Uint64, len(coldCauses))
			customerDeclinedServes[h][c] = make([]atomic.Uint64, len(cache.DeclineReasons))
		}
	}
	// Published whatever the cache mode: with the cache off every serve is
	// cold{cache_off}, which is the true answer (a control arm reads it). Not a
	// cache surface — listed in the CFG-1 probe's nonCacheInitPublishers.
	expvar.Publish("snowplow_customer_serves_total", expvar.Func(func() any {
		out := map[string]map[string]map[string]uint64{}
		for _, c := range CustomerServesSnapshot() {
			if out[c.Handler] == nil {
				out[c.Handler] = map[string]map[string]uint64{}
			}
			out[c.Handler][c.Outcome] = map[string]uint64{c.ClassWarm: c.Count}
		}
		return out
	}))
	expvar.Publish("snowplow_customer_serves_cold_total", expvar.Func(func() any {
		out := map[string]map[string]uint64{}
		for _, c := range CustomerColdServesSnapshot() {
			if out[c.Handler] == nil {
				out[c.Handler] = map[string]uint64{}
			}
			out[c.Handler][c.Cause] = c.Count
		}
		return out
	}))
	// #1725 — the caller-class dimension, as NEW keys (the two above keep their
	// shape).
	expvar.Publish("snowplow_customer_serves_by_caller_total", expvar.Func(func() any {
		out := map[string]map[string]map[string]uint64{}
		for _, c := range CustomerServesByCallerSnapshot() {
			if out[c.Handler] == nil {
				out[c.Handler] = map[string]map[string]uint64{}
			}
			if out[c.Handler][c.Outcome] == nil {
				out[c.Handler][c.Outcome] = map[string]uint64{}
			}
			out[c.Handler][c.Outcome][c.CallerClass] = c.Count
		}
		return out
	}))
	expvar.Publish("snowplow_customer_serves_cold_by_caller_total", expvar.Func(func() any {
		out := map[string]map[string]map[string]uint64{}
		for _, c := range CustomerColdServesByCallerSnapshot() {
			if out[c.Handler] == nil {
				out[c.Handler] = map[string]map[string]uint64{}
			}
			if out[c.Handler][c.Cause] == nil {
				out[c.Handler][c.Cause] = map[string]uint64{}
			}
			out[c.Handler][c.Cause][c.CallerClass] = c.Count
		}
		return out
	}))
	expvar.Publish("snowplow_customer_serves_declined_total", expvar.Func(func() any {
		out := map[string]map[string]map[string]uint64{}
		for _, c := range CustomerDeclinedServesSnapshot() {
			if out[c.Handler] == nil {
				out[c.Handler] = map[string]map[string]uint64{}
			}
			if out[c.Handler][c.CallerClass] == nil {
				out[c.Handler][c.CallerClass] = map[string]uint64{}
			}
			out[c.Handler][c.CallerClass][c.DeclineReason] = c.Count
		}
		return out
	}))
}

// CustomerServeByCallerCell is one {handler, outcome, caller_class} count.
type CustomerServeByCallerCell struct {
	Handler, Outcome, ClassWarm, CallerClass string
	Count                                    uint64
}

// CustomerServesByCallerSnapshot is every {handler, outcome, caller_class}
// cell, pre-populated (a 0 is a reading).
func CustomerServesByCallerSnapshot() []CustomerServeByCallerCell {
	out := make([]CustomerServeByCallerCell, 0, int(numServeHandlers)*int(numServeOutcomes)*int(numCallerClasses))
	for h := serveHandler(0); h < numServeHandlers; h++ {
		for o := serveOutcome(0); o < numServeOutcomes; o++ {
			for c := callerClass(0); c < numCallerClasses; c++ {
				out = append(out, CustomerServeByCallerCell{
					Handler: serveHandlerNames[h], Outcome: serveOutcomeNames[o], ClassWarm: classWarmNone,
					CallerClass: callerClassNames[c], Count: customerServesByCaller[h][o][c].Load(),
				})
			}
		}
	}
	return out
}

// CustomerColdServeByCallerCell is one {handler, cause, caller_class} count.
type CustomerColdServeByCallerCell struct {
	Handler, Cause, CallerClass string
	Count                       uint64
}

// CustomerColdServesByCallerSnapshot is every cold cell by caller class.
func CustomerColdServesByCallerSnapshot() []CustomerColdServeByCallerCell {
	out := make([]CustomerColdServeByCallerCell, 0, int(numServeHandlers)*len(coldCauses)*int(numCallerClasses))
	for h := serveHandler(0); h < numServeHandlers; h++ {
		for i, cause := range coldCauses {
			for c := callerClass(0); c < numCallerClasses; c++ {
				out = append(out, CustomerColdServeByCallerCell{
					Handler: serveHandlerNames[h], Cause: cause, CallerClass: callerClassNames[c],
					Count: customerColdServesByCaller[h][c][i].Load(),
				})
			}
		}
	}
	return out
}

// CustomerDeclinedServeCell is one {handler, caller_class, decline_reason}
// count of cold serves whose resolve was refused a Put.
type CustomerDeclinedServeCell struct {
	Handler, CallerClass, DeclineReason string
	Count                               uint64
}

// CustomerDeclinedServesSnapshot is every declined-serve cell, pre-populated.
func CustomerDeclinedServesSnapshot() []CustomerDeclinedServeCell {
	out := make([]CustomerDeclinedServeCell, 0, int(numServeHandlers)*int(numCallerClasses)*len(cache.DeclineReasons))
	for h := serveHandler(0); h < numServeHandlers; h++ {
		for c := callerClass(0); c < numCallerClasses; c++ {
			for i, r := range cache.DeclineReasons {
				out = append(out, CustomerDeclinedServeCell{
					Handler: serveHandlerNames[h], CallerClass: callerClassNames[c],
					DeclineReason: r.String(), Count: customerDeclinedServes[h][c][i].Load(),
				})
			}
		}
	}
	return out
}

func declineIndex(d cache.DeclineReason) int {
	for i, r := range cache.DeclineReasons {
		if r == d {
			return i
		}
	}
	return -1
}

func coldCauseIndex(cause string) int {
	for i, c := range coldCauses {
		if c == cause {
			return i
		}
	}
	return -1
}

// CustomerServeCell is one {handler, outcome, class_warm} count.
type CustomerServeCell struct {
	Handler, Outcome, ClassWarm string
	Count                       uint64
}

// CustomerServesSnapshot is every customer-serve cell, all pre-populated (a 0
// is a reading, not an absence), for /debug/vars and the OTLP mirror.
func CustomerServesSnapshot() []CustomerServeCell {
	out := make([]CustomerServeCell, 0, int(numServeHandlers)*int(numServeOutcomes))
	for h := serveHandler(0); h < numServeHandlers; h++ {
		for o := serveOutcome(0); o < numServeOutcomes; o++ {
			out = append(out, CustomerServeCell{
				Handler: serveHandlerNames[h], Outcome: serveOutcomeNames[o],
				ClassWarm: classWarmNone, Count: customerServes[h][o].Load(),
			})
		}
	}
	return out
}

// CustomerColdServeCell is one {handler, cause} cold count.
type CustomerColdServeCell struct {
	Handler, Cause string
	Count          uint64
}

// CustomerColdServesSnapshot is every cold-cause cell, all pre-populated.
func CustomerColdServesSnapshot() []CustomerColdServeCell {
	out := make([]CustomerColdServeCell, 0, int(numServeHandlers)*len(coldCauses))
	for h := serveHandler(0); h < numServeHandlers; h++ {
		for i, c := range coldCauses {
			out = append(out, CustomerColdServeCell{
				Handler: serveHandlerNames[h], Cause: c, Count: customerColdServes[h][i].Load(),
			})
		}
	}
	return out
}

// isTopLevelCustomerCall reports whether req is a top-level customer /call: a
// request a user is waiting on that is not part of another call's work (see
// the file comment). req is the request after beginServeWorkClass.
//
// Every loopback marker a caller can send (the work class, the background hop,
// the nested depth) excludes a request only on a trusted self-loopback, so a
// caller cannot hide its own calls by sending one. The work class is already
// read that way (loopbackWorkClass). The background hop is honoured from any
// host as a write refusal (reseedBackgroundFromHeaders), so here it excludes
// only when the hop arrived on the self host.
func isTopLevelCustomerCall(req *http.Request) bool {
	ctx := req.Context()
	return workclass.Of(ctx) == workclass.Customer &&
		!isStaleRerun(req) &&
		!isNonCustomerOrigin(req) &&
		!isNestedSelfLoopback(req)
}

// isNonCustomerOrigin reports whether req's resolve belongs to someone other
// than the customer, reading a background-hop marker only on a trusted
// self-loopback. Every origin is weighed on its own
// (cache.EachNonCustomerOrigin), never the first alone: an untrusted hop
// marker outranks an export, and must not hide it.
func isNonCustomerOrigin(req *http.Request) bool {
	other := false
	cache.EachNonCustomerOrigin(req.Context(), func(o string) bool {
		if o != cache.NonCustomerBackgroundHop || isTrustedSelfLoopback(req) {
			other = true
		}
		return !other
	})
	return other
}

// isNestedSelfLoopback reports whether req is a hop of a resolve that called
// snowplow's own /call: the egress (api resolve.go, the self-host arm) sends
// X-Snowplow-Nested-Depth on every such hop, and it is honoured only on a
// trusted self-loopback, exactly as the ingest reseeds it
// (reseedNestedGuardsFromHeaders).
func isNestedSelfLoopback(req *http.Request) bool {
	return req.Header.Get(cache.NestedDepthHeader) != "" && isTrustedSelfLoopback(req)
}

// customerServe is one dispatch's serve-outcome recorder. Every method is a
// no-op on a request that is not counted.
type customerServe struct {
	counted bool
	handler serveHandler
	wri     http.ResponseWriter
	ctx     context.Context
	decided bool
	left    bool // the client went away before the answer (clientLeft)
	outcome serveOutcome
	cause   string
	// caller — #1725, the proven caller class (caller_class.go).
	caller callerClass
	// ownDecline is this request's own Put-chain decline; ledgerDecline is the
	// absence ledger's record for a cold{declined} lookup. Own wins.
	ownDecline, ledgerDecline cache.DeclineReason
	// expiry — set on an expired_ttl / evicted_maxage cold serve (#1265): the
	// cell's age when found expired and the TTL class that governed it.
	expiry *expiryDetail
	// #1759 — the read-set observer's inputs (readset_observer.go): the writer that records the
	// status (nil without an observer), the call's own target, the live resolve's context and the
	// resident cell's key. Coordinates only; none is identity.
	statusW    *readStatusWriter
	target     ReadSetCall
	resolveCtx context.Context
	cellKey    string
	// turn is cache.WatchSignTurn when the request began (cache.MayBeOld).
	turn uint64
	// first is the recorder of the run that this one repeats (staleWritePoint), nil when it
	// repeats none.
	first *customerServe
}

type firstRunKey struct{}

// withFirstRun has the re-run of a request under ctx know the recorder of its first run.
func withFirstRun(ctx context.Context, first *customerServe) context.Context {
	return context.WithValue(ctx, firstRunKey{}, first)
}

// expiryDetail is the bounded data of an expiry cause: an age and a closed TTL
// class (cache.TTLClass.String()). No key, no identity.
type expiryDetail struct {
	ageMS    int64
	ttlClass string
}

// beginCustomerServe starts the recorder for one restactions / widgets
// dispatch; defer the returned end. req is the request after
// beginServeWorkClass. end counts exactly one outcome for a counted request
// whose client stayed: the decision, or refused when the dispatch returned
// before deciding.
func beginCustomerServe(wri http.ResponseWriter, req *http.Request, h serveHandler) (*customerServe, func()) {
	s := &customerServe{counted: isTopLevelCustomerCall(req), handler: h, wri: wri, ctx: req.Context(), turn: cache.WatchSignTurn()}
	if !isDemandRevalidation(req) { // that one runs after the answer, on a copy of its request
		s.first, _ = req.Context().Value(firstRunKey{}).(*customerServe)
	}
	if s.counted {
		s.caller = callerClassOf(req.Context())
	}
	return s, s.end
}

func (s *customerServe) end() {
	if !s.counted {
		return
	}
	s.notifyReadSet() // #1759: a nil observer returns at once; any outcome, refused included
	if s.left {
		return
	}
	customerServes[s.handler][s.outcome].Add(1)
	customerServesByCaller[s.handler][s.outcome][s.caller].Add(1)
	if s.outcome == serveOutcomeRefused {
		return // no serve to describe: no span attribute (and no header)
	}
	attrs := []attribute.KeyValue{
		attribute.String(spanAttrServeOutcome, serveOutcomeNames[s.outcome]),
		attribute.String(spanAttrServeCallerClass, callerClassNames[s.caller]),
	}
	if s.outcome == serveOutcomeCold {
		if i := coldCauseIndex(s.cause); i >= 0 {
			customerColdServes[s.handler][i].Add(1)
			customerColdServesByCaller[s.handler][s.caller][i].Add(1)
		}
		attrs = append(attrs, attribute.String(spanAttrServeColdCause, s.cause))
		if d := s.declineReason(); d != cache.DeclineNone {
			if i := declineIndex(d); i >= 0 {
				customerDeclinedServes[s.handler][s.caller][i].Add(1)
			}
			attrs = append(attrs, attribute.String(spanAttrServeDeclineReason, d.String()))
		}
		if s.expiry != nil {
			observeColdAgeAtExpiry(s.cause, s.expiry.ttlClass, s.expiry.ageMS)
			attrs = append(attrs,
				attribute.Int64(spanAttrServeAgeAtExpiryMS, s.expiry.ageMS),
				attribute.String(spanAttrServeTTLClass, s.expiry.ttlClass))
		}
	}
	// Set at the end, with the final outcome: the request's server span is
	// still open (the handler runs inside it).
	trace.SpanFromContext(s.ctx).SetAttributes(attrs...)
}

// declineReason is why this serve's resolve was refused a Put, or DeclineNone:
// the request's own decline, else the ledger's record for a cold{declined}.
func (s *customerServe) declineReason() cache.DeclineReason {
	if s.ownDecline != cache.DeclineNone {
		return s.ownDecline
	}
	return s.ledgerDecline
}

// declinedBy records, at the Put-chain branch that refused this request's own
// resolve, why (#1725). A no-op on a request that is not counted.
func (s *customerServe) declinedBy(d cache.DeclineReason) {
	if !s.counted || s.ownDecline != cache.DeclineNone {
		return
	}
	s.ownDecline = d
}

// noteLedgerDecline records the ledger's reason for a cold{declined} serve,
// right after servedLive: any other cause carries none from the ledger.
func (s *customerServe) noteLedgerDecline(res cache.LookupResult) {
	if !s.counted || s.cause != coldCauseDeclined || res.Miss != cache.LookupDeclined {
		return
	}
	s.ledgerDecline = res.Decline
}

// refused records that the request was refused after all, by a check that
// answers only once the resolve is entered (the #1116 reserved-extras 400:
// nothing was read or dialled). It overrides a decision already made and
// withdraws its header, so call it before the refusal is written.
func (s *customerServe) refused() {
	if !s.counted {
		return
	}
	s.decided, s.outcome, s.cause, s.expiry = true, serveOutcomeRefused, "", nil
	s.ownDecline, s.ledgerDecline = cache.DeclineNone, cache.DeclineNone
	s.wri.Header().Del(ServeOutcomeHeader)
	s.wri.Header().Del(ServeCauseHeader)
}

// clientLeft records that the client went away before the answer (#2024): the
// request counts as no serve, whatever was decided before its resolve. Call it
// before the 499 is written: it withdraws the outcome's headers.
func (s *customerServe) clientLeft() {
	if !s.counted {
		return
	}
	s.left = true
	s.wri.Header().Del(ServeOutcomeHeader)
	s.wri.Header().Del(ServeCauseHeader)
}

// servedCell decides a serve of entry, the resident cell that lookup hit returned
// for key: stale when its bytes are stale (the #1062 ledger's predicate,
// NoteStaleHit) or a type it was made from is quiet (cache.MayBeOld), else fresh. The first
// is the lookup's own answer (#1972), never asked again by key: a refresh that lands
// meanwhile stores another body. When a type is quiet or the
// renewal of the answer keeps failing (cache/failed_renewal.go) the digest says it too, for the
// page to tell the person; not while an ordinary renewal is on its way. Call it after the
// digest is stamped and before the body is written.
func (s *customerServe) servedCell(key string, entry *cache.ResolvedEntry, hit cache.LookupResult) {
	s.readCell(key) // #1759
	quiet := s.counted && cache.MayBeOld(key, s.turn)
	if quiet || s.counted && hit.RenewalFails() {
		noteReadAsOld(s.wri)
	}
	if quiet || entry != nil && (entry.StaleDerived || hit.InputsMoved()) {
		s.decide(serveOutcomeStale, "")
		return
	}
	s.decide(serveOutcomeFresh, "")
}

// quietInputResolve turns a cold serve into a stale one when a type its resolve read is
// quiet, or was since the request began (cache.ResolvedMayBeOld): the answer was made for
// this request, but from a stored list that may be old. It is then no cold serve and has
// no cause. Call it after the digest is stamped and before the body is written.
//
// The re-run of a request says it for its first run: that one is counted, and its turn is
// the one of the moment at which the request began.
func (s *customerServe) quietInputResolve() {
	read, turn := s.resolveCtx, s.since()
	if s.first != nil {
		s = s.first
	}
	s.quietInput(read, turn)
}

// quietInputHandedOver is quietInputResolve for an answer that another request made. That
// one can have read before a silence ended after which this one began, so its turn counts.
// Whatever it said of its own answer follows from the same two.
func (s *customerServe) quietInputHandedOver(a *olderAnswer) { s.quietInput(a.read, a.turn) }

// since is the turn of the moment from which this answer's reads count.
func (s *customerServe) since() uint64 {
	if s.first != nil {
		return s.first.turn
	}
	return s.turn
}

func (s *customerServe) quietInput(read context.Context, turn uint64) {
	if !s.counted || !s.decided || s.outcome != serveOutcomeCold || !cache.ResolvedMayBeOld(read, turn) {
		return
	}
	s.outcome, s.cause, s.expiry = serveOutcomeStale, "", nil
	s.wri.Header().Set(ServeOutcomeHeader, serveOutcomeNames[serveOutcomeStale])
	s.wri.Header().Del(ServeCauseHeader)
	noteReadAsOld(s.wri)
}

// servedLive decides a cold serve: the body will come from a live resolve run
// for this request, for cause (one of coldCauses) and, for an expiry, its bounded
// detail. Call it before the resolve.
func (s *customerServe) servedLive(cause string, expiry *expiryDetail) {
	if !s.counted || s.decided {
		return
	}
	s.expiry = expiry
	s.decide(serveOutcomeCold, cause)
}

// staleInputResolve refines a cold serve whose cell was absent (never_stored,
// declined or evicted) once the live resolve is known to have been served a
// stale apistage input (D2): the serve is then stale_input_resolve. An expiry
// cause is kept (the cell was there and old, which says more), and so is any
// other cause. Call it before the body is written, after the stale write point
// has let the pass stand.
func (s *customerServe) staleInputResolve() {
	if !s.counted || !s.decided || s.outcome != serveOutcomeCold {
		return
	}
	switch s.cause {
	case coldCauseNeverStored, coldCauseDeclined, coldCauseEvicted, coldCauseEvictedMemory:
		s.cause = coldCauseStaleInputResolve
		s.wri.Header().Set(ServeCauseHeader, s.cause)
	}
}

func (s *customerServe) decide(o serveOutcome, cause string) {
	if !s.counted || s.decided {
		return
	}
	s.decided, s.outcome, s.cause = true, o, cause
	s.wri.Header().Set(ServeOutcomeHeader, serveOutcomeNames[o])
	// The cause rides only a cold serve, set with the outcome and so before the
	// first byte.
	if o == serveOutcomeCold && cause != "" {
		s.wri.Header().Set(ServeCauseHeader, cause)
	}
}

// coldCauseOfLookup names why a request with this key mint and lookup result
// had no cell to serve. handle and inputs are dispatchCacheLookupKey's; res is
// l1Get's result, or the zero cache.LookupResult (LookupAbsent) when no lookup
// ran (demand). Every cell-absent cause is read from the store's own record of
// the decision that removed or refused the cell (cache.LookupResult), never
// inferred. An expiry also returns its bounded detail (age, TTL class).
func coldCauseOfLookup(ctx context.Context, handle cacheHandle, inputs *cache.ResolvedKeyInputs, res cache.LookupResult) (string, *expiryDetail) {
	if handle == nil {
		if _, _, bypass := keyMintInputs(ctx); bypass != "" {
			return bypass, nil
		}
		return coldCauseIneligibleKey, nil
	}
	if !serveFromCacheEligible(inputs) {
		return coldCauseIneligibleKey, nil
	}
	switch res.Miss {
	case cache.LookupExpiredTTL:
		return coldCauseExpiredTTL, expiryOf(res)
	case cache.LookupPastMaxAge:
		return coldCauseEvictedMaxAge, expiryOf(res)
	case cache.LookupEvicted:
		return coldCauseEvicted, nil
	case cache.LookupEvictedMemory:
		return coldCauseEvictedMemory, nil
	case cache.LookupDeclined:
		return coldCauseDeclined, nil
	}
	return coldCauseNeverStored, nil
}

func expiryOf(res cache.LookupResult) *expiryDetail {
	return &expiryDetail{ageMS: res.AgeAtExpiry.Milliseconds(), ttlClass: res.TTLClass.String()}
}
