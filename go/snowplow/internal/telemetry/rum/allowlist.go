// Package rum is snowplow's authenticated ingest for the portal's browser RUM
// spans (#1015, acmp X5; Diego's ruling 2026-10-30): the browser posts OTLP to
// snowplow, never to a public collector route, and snowplow forwards a
// rebuilt, allowlisted copy to the same collector its own spans go to.
//
// ALLOWLIST, NOT DENYLIST. Nothing the browser sends is forwarded as is. The
// request is decoded into structs that name only the fields this package
// reads; the outbound payload is BUILT from scratch out of those fields after
// each one passed a value check. A field nobody listed here cannot reach the
// collector, whatever the browser adds tomorrow. The token-shape check on
// http.route is a second guard on an already allowlisted value, never the only
// one.
//
// Ten span names are forwarded, each with its own attribute set
// (spanAllowlist): krateo.widget.fetch (which also carries krateo.widget.resource,
// .namespace and .name, each a DNS-1123 name) and the four page-level spans carry the
// http.* keys (and the three interaction spans krateo.interaction.abandoned,
// #1060, as krateo.page.ready does); krateo.page.ready (#1833) carries ONLY
// http.route (routeTemplate),
// krateo.navigation.type (hard or in-app, navigationType), krateo.page.widgets
// and krateo.page.widgets_errored (each an intValue from 0 to
// MaxPageWidgets, widgetCount; the two are forwarded together or not at all,
// and only when errored is at most widgets, countPairs), krateo.page.incomplete and
// krateo.interaction.abandoned (each bool true, boolTrue), and the parts of a page's
// opening (#2015): krateo.page.app_start_ms, .routes_ready_ms and .signed_in_ms (each an
// intValue from 0 to MaxPagePartMs), krateo.page.program_bytes (an intValue from 0 to
// MaxProgramBytes), krateo.page.program_cached (a bool, anyBool) and
// krateo.page.app_version (three numbers, appVersion);
// krateo.agentiko.claim.unbacked carries ONLY
// krateo.agentiko.claim.family and krateo.agentiko.claim.outcome, each a
// lower-case token (^[a-z][a-z0-9_]{0,31}$, claimToken), and no http.*,
// session, conversation or identity key; krateo.agentiko.a2a (#1398) carries
// ONLY http.request.method (exactly POST, postMethod),
// http.response.status_code (statusCode), http.route (routeTemplate) and
// krateo.a2a.method (one of message/stream, message/send, tasks/get,
// tasks/resubscribe, a2aMethod), and no session, conversation or identity
// key; krateo.widget.read.loop (#1913) carries ONLY http.route
// (routeTemplate), krateo.read_loop.params (a sorted list of at most
// MaxListValues plain parameter names, readLoopParams),
// krateo.read_loop.changes (an intValue from 1 to MaxReadLoopChanges,
// readLoopChanges) and the three krateo.widget.* keys as on
// krateo.widget.fetch; krateo.live.list.dropped (#2015) carries ONLY http.route
// (routeTemplate), krateo.live.armed and krateo.live.subscribed (each an intValue
// from 0 to MaxLiveEntries) and krateo.live.cause (one of liveCauses, liveCause).
// An attribute that is not in its
// span's set, or whose value fails the key's check, is dropped and counted;
// the span is still forwarded.
//
// NO IDENTITY. The authenticated user keys the per-user rate limit and nothing
// else: no span, resource or scope attribute carries it. (enduser.id is the
// only identity attribute ever allowed on a span, and only by explicit ruling;
// none exists for RUM.)
package rum

import (
	"encoding/hex"
	"encoding/json"
	"regexp"
	"strconv"
	"strings"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// ServiceName is the only resource service.name accepted. A ResourceSpans
// whose service.name is anything else is dropped whole.
const ServiceName = "krateo-frontend"

// ScopeName is the instrumentation scope snowplow stamps on every forwarded
// span, so a forwarded RUM span is told apart from one the collector received
// directly (otel_traces.ScopeName).
const ScopeName = "snowplow/rum-ingest"

// Span names forwarded (#1015). SpanWidgetFetch is in routes.go.
const (
	SpanPageLoad = "krateo.page.load"
	// SpanPageReady is the portal's page-speed span (frontend contract,
	// 2026-12-17, #1833): one per navigation, hard load or in-app, from the
	// start of the navigation until every widget on the route has resolved.
	// It carries only AttrRoute (a template), AttrNavigationType,
	// AttrPageWidgets, AttrPageWidgetsErrored, AttrPageIncomplete,
	// AttrInteractionAbandoned and the six parts of a page's opening
	// (AttrPageAppStart and the five after it). SpanPageLoad is a separate measure and is
	// unchanged.
	SpanPageReady       = "krateo.page.ready"
	SpanCompositionOpen = "krateo.composition.open"
	SpanFormSubmit      = "krateo.form.submit"
	SpanPagePublish     = "krateo.page.publish"
	// SpanAgentikoClaimUnbacked is the portal's mark for an agentiko claim
	// that is not backed (contract agreed with the frontend, 2026-11-09). It
	// carries only AttrClaimFamily and AttrClaimOutcome.
	SpanAgentikoClaimUnbacked = "krateo.agentiko.claim.unbacked"
	// SpanAgentikoA2A is the portal's fetch span for one of the agent's
	// JSON-RPC POSTs under the Agentiko A2A base (contract agreed with the
	// frontend, #1398, 2026-11-13): the auto fetch span, renamed by the
	// frontend's span processor, so the gateway's POST /api/a2a/* span is its
	// child. It carries only AttrMethod (exactly POST), AttrStatus, AttrRoute
	// (a template) and AttrA2AMethod.
	SpanAgentikoA2A = "krateo.agentiko.a2a"
	// SpanWidgetReadLoop is the portal's mark for a widget it stopped because
	// the widget kept changing its own read (contract agreed with the
	// frontend, #1913, 2026-12-22): one per widget and page visit. The portal
	// sends it with status ERROR; the status is forwarded as sent, as on every
	// span. It is counted, not timed. It carries only
	// AttrRoute (a template), AttrReadLoopParams, AttrReadLoopChanges and the
	// three AttrWidget* keys, which may be missing.
	SpanWidgetReadLoop = "krateo.widget.read.loop"
	// SpanLiveListDropped is the portal's mark for a page whose list of live
	// updates did not go through whole (#2015): the widgets that were left out
	// do not update by themselves. The portal sends it with status ERROR, as a
	// span of its own, in no page's trace; the status is forwarded as sent, as
	// on every span. It is counted, not timed. It carries only AttrRoute (a
	// template), AttrLiveArmed, AttrLiveSubscribed and AttrLiveCause. The name of
	// the portal's tracer (krateo-live-list) is not forwarded, like every scope.
	SpanLiveListDropped = "krateo.live.list.dropped"
)

// Attribute keys a forwarded span may carry; spanAllowlist says on which span
// names and with which values. The rest of the #1015 allowlist is span FIELDS
// rather than attributes: traceId, spanId and parentSpanId (the traceparent
// ids, which link krateo.widget.fetch to snowplow's Server span), kind, start
// and end time (the duration) and the status code (never its message).
const (
	AttrRoute  = "http.route"
	AttrMethod = "http.request.method"
	AttrStatus = "http.response.status_code"
	// AttrInteractionAbandoned marks an interaction the user left before it
	// finished (frontend contract, 2026-11-01), and a krateo.page.ready
	// navigation the user left before the page was ready (frontend contract,
	// 2026-12-17, #1833; never together with AttrPageIncomplete). It is
	// allowed on the three interaction spans and krateo.page.ready only. A
	// marked span is excluded from the latency SLI but NOT dropped, so it
	// still counts for throughput and error rate. That is why it is a bool attribute and never a span status
	// (ERROR would move it into the error-rate SLI). The frontend only ever
	// sends true; absent means not abandoned.
	AttrInteractionAbandoned = "krateo.interaction.abandoned"
	// AttrClaimFamily and AttrClaimOutcome classify an unbacked agentiko
	// claim (frontend contract, 2026-11-09): each a lower-case token
	// (claimToken), never free text, an id or an identity.
	AttrClaimFamily  = "krateo.agentiko.claim.family"
	AttrClaimOutcome = "krateo.agentiko.claim.outcome"
	// AttrA2AMethod is the A2A JSON-RPC method of a krateo.agentiko.a2a span
	// (#1398): one of a closed set (a2aMethods), never free text.
	AttrA2AMethod = "krateo.a2a.method"
	// AttrWidgetResource, AttrWidgetNamespace and AttrWidgetName name the widget
	// a krateo.widget.fetch span fetched (frontend contract, 2026-11-28), or a
	// krateo.widget.read.loop span stopped (#1913): the
	// plural from the /call URL (for example tables), and the widget's
	// namespace and name. Each is a DNS-1123 name (dnsLabel or dnsSubdomain),
	// never free text, a URL or an identity; they join a browser fetch to
	// snowplow's server spans by widget.
	AttrWidgetResource  = "krateo.widget.resource"
	AttrWidgetNamespace = "krateo.widget.namespace"
	AttrWidgetName      = "krateo.widget.name"
	// AttrNavigationType, AttrPageWidgets, AttrPageWidgetsErrored and
	// AttrPageIncomplete describe one krateo.page.ready navigation (frontend
	// contract, 2026-12-17, #1833): how it started (hard or in-app,
	// navigationTypes); how many widget reads were on screen, the header and
	// the navigation (page chrome) included and not only the route's own
	// widgets, and how many of those resolved with an error (each an
	// intValue from 0 to MaxPageWidgets, the errored count at most the
	// widget count, the two forwarded together or not at all); and
	// whether the frontend's 12000 ms timeout fired while the user was STILL
	// on the page, before every read resolved (bool true only; absent means
	// complete). Leaving the page before it was ready is not incomplete: it
	// is AttrInteractionAbandoned, and the frontend never sends the two
	// together.
	AttrNavigationType     = "krateo.navigation.type"
	AttrPageWidgets        = "krateo.page.widgets"
	AttrPageWidgetsErrored = "krateo.page.widgets_errored"
	AttrPageIncomplete     = "krateo.page.incomplete"
	// AttrReadLoopParams and AttrReadLoopChanges describe one
	// krateo.widget.read.loop (#1913): the NAMES of the page parameters that
	// alternated, as one list of strings (readLoopParams), never their values;
	// and how many times the read changed before the portal stopped it (an
	// intValue from 1 to MaxReadLoopChanges). A page's chart chooses the names,
	// so they are no closed set.
	AttrReadLoopParams  = "krateo.read_loop.params"
	AttrReadLoopChanges = "krateo.read_loop.changes"
	// The six keys below say where the time went when a page opened (frontend
	// contract, #2015), on krateo.page.ready: when the program had started, the
	// routes were ready and the person was signed in, each in milliseconds; how
	// many bytes of program were loaded (0: all of it came from the browser's
	// cache) and whether they came from the cache; and the portal's version. A
	// hard load sends five or six of them, a page switch only the version.
	AttrPageAppStart      = "krateo.page.app_start_ms"
	AttrPageRoutesReady   = "krateo.page.routes_ready_ms"
	AttrPageSignedIn      = "krateo.page.signed_in_ms"
	AttrPageProgramBytes  = "krateo.page.program_bytes"
	AttrPageProgramCached = "krateo.page.program_cached"
	AttrPageAppVersion    = "krateo.page.app_version"
	// AttrLiveArmed, AttrLiveSubscribed and AttrLiveCause describe one
	// krateo.live.list.dropped (#2015): how many entries the page wanted live
	// updates for, how many it subscribed to, and why the others were left out:
	// the list was too long (bytes), had too many entries (entries), or was
	// refused (refused).
	AttrLiveArmed      = "krateo.live.armed"
	AttrLiveSubscribed = "krateo.live.subscribed"
	AttrLiveCause      = "krateo.live.cause"
)

// valueCheck returns the value to forward for one attribute, rebuilt from the
// decoded input, or false when the value is not one the key allows. routes is
// snowplow's live routing table (nil when the ingest has none).
type valueCheck func(v anyValue, routes RouteSet) (*commonpb.AnyValue, bool)

// spanAllowlist is the whole #1015 attribute allowlist: per forwarded span
// name, the attribute keys that span may carry and each key's value check. A
// span whose name is not a key here is dropped (dropped_name); an attribute
// whose key is not in its span's set, or whose value fails the key's check,
// is dropped and counted (attributes_dropped).
//
//   - The http.* keys are allowed on krateo.widget.fetch and the four
//     page-level spans (and, with the checks below, on krateo.agentiko.a2a),
//     never on krateo.agentiko.claim.unbacked; krateo.page.ready carries
//     http.route only. http.route
//     has two checks (Diego, 2026-10-30, #1020 F3: "exact where possible,
//     trust the rest"):
//     on krateo.widget.fetch it names a snowplow route, so it must be EXACTLY
//     one of the live mux's routes (registeredRoute); on the page-level spans
//     it is the portal router's pattern, which snowplow cannot know, so it
//     passes the template check (routeTemplate).
//   - krateo.interaction.abandoned is allowed only on the three interaction
//     spans and krateo.page.ready, and only as bool true (frontend contracts,
//     2026-11-01 and 2026-12-17). On krateo.widget.fetch (a child span) and
//     krateo.page.load it is dropped.
//   - krateo.page.ready carries http.route as a template (routeTemplate: the
//     portal router's pattern, as on the other page-level spans),
//     krateo.navigation.type from a closed set (navigationType),
//     krateo.page.widgets (every widget read on screen, header and
//     navigation included) and krateo.page.widgets_errored as intValues >= 0
//     from 0 to MaxPageWidgets (widgetCount), and krateo.page.incomplete and
//     krateo.interaction.abandoned as bool true (boolTrue), and the six parts of a
//     page's opening (#2015): three times (intUpTo MaxPagePartMs), the bytes of the
//     program (intUpTo MaxProgramBytes), whether it came from the cache (anyBool: false
//     says something too) and the portal's version (appVersion). Each of the six
//     stands alone: a bad one drops only itself, a missing one is normal, and none
//     depends on the navigation type. No other key, no
//     identity (#1833). The ingest adds no rule between incomplete and
//     abandoned (the frontend never sends both). The two counts have one
//     more, cross-attribute, rule: countPairs (both or neither).
//   - krateo.agentiko.claim.family and krateo.agentiko.claim.outcome are
//     allowed only on krateo.agentiko.claim.unbacked, and only as a string
//     token (claimToken); that span carries no other attribute (frontend
//     contract, 2026-11-09).
//   - krateo.agentiko.a2a carries http.request.method, but only as exactly
//     POST (postMethod: the availability-probe GET is never exported, so any
//     other method breaks the contract), http.response.status_code
//     (statusCode; an aborted stream omits it and sends span status ERROR),
//     http.route as a template (routeTemplate: the A2A route is the
//     gateway's, not snowplow's, so registeredRoute cannot apply), and
//     krateo.a2a.method from a closed set (a2aMethod). No other key (#1398).
//   - krateo.widget.resource, krateo.widget.namespace and krateo.widget.name
//     are allowed only on krateo.widget.fetch and krateo.widget.read.loop,
//     each a DNS-1123 name (resource and namespace a label of at most 63
//     characters, name a subdomain of at most 253); anything else is dropped
//     and counted. boundWidgetAttrs then checks them against the informers.
//   - krateo.widget.read.loop carries http.route as a template
//     (routeTemplate), krateo.read_loop.params (readLoopParams),
//     krateo.read_loop.changes (readLoopChanges) and the three widget keys. No
//     other key, no parameter value, no identity (#1913).
//   - krateo.live.list.dropped carries http.route as a template
//     (routeTemplate), krateo.live.armed and krateo.live.subscribed (intUpTo
//     MaxLiveEntries) and krateo.live.cause from a closed set (liveCause). No
//     other key, no entry of the list, no identity (#2015).
var spanAllowlist = map[string]map[string]valueCheck{
	SpanWidgetFetch: {
		AttrRoute: registeredRoute, AttrMethod: methodToken, AttrStatus: statusCode,
		AttrWidgetResource: dnsLabel, AttrWidgetNamespace: dnsLabel, AttrWidgetName: dnsSubdomain,
	},
	SpanPageLoad: {
		AttrRoute: routeTemplate, AttrMethod: methodToken, AttrStatus: statusCode,
	},
	SpanPageReady: {
		AttrRoute: routeTemplate, AttrNavigationType: navigationType,
		AttrPageWidgets: widgetCount, AttrPageWidgetsErrored: widgetCount,
		AttrPageIncomplete: boolTrue, AttrInteractionAbandoned: boolTrue,
		AttrPageAppStart: intUpTo(MaxPagePartMs), AttrPageRoutesReady: intUpTo(MaxPagePartMs),
		AttrPageSignedIn: intUpTo(MaxPagePartMs), AttrPageProgramBytes: intUpTo(MaxProgramBytes),
		AttrPageProgramCached: anyBool, AttrPageAppVersion: appVersion,
	},
	SpanCompositionOpen: {
		AttrRoute: routeTemplate, AttrMethod: methodToken, AttrStatus: statusCode,
		AttrInteractionAbandoned: boolTrue,
	},
	SpanFormSubmit: {
		AttrRoute: routeTemplate, AttrMethod: methodToken, AttrStatus: statusCode,
		AttrInteractionAbandoned: boolTrue,
	},
	SpanPagePublish: {
		AttrRoute: routeTemplate, AttrMethod: methodToken, AttrStatus: statusCode,
		AttrInteractionAbandoned: boolTrue,
	},
	SpanAgentikoClaimUnbacked: {
		AttrClaimFamily: claimToken, AttrClaimOutcome: claimToken,
	},
	SpanAgentikoA2A: {
		AttrMethod: postMethod, AttrStatus: statusCode, AttrRoute: routeTemplate,
		AttrA2AMethod: a2aMethod,
	},
	SpanWidgetReadLoop: {
		AttrRoute: routeTemplate, AttrReadLoopParams: readLoopParams, AttrReadLoopChanges: readLoopChanges,
		AttrWidgetResource: dnsLabel, AttrWidgetNamespace: dnsLabel, AttrWidgetName: dnsSubdomain,
	},
	SpanLiveListDropped: {
		AttrRoute: routeTemplate, AttrLiveArmed: intUpTo(MaxLiveEntries), AttrLiveSubscribed: intUpTo(MaxLiveEntries),
		AttrLiveCause: liveCause,
	},
}

// registeredRoute: a string that is exactly one of snowplow's own routes.
func registeredRoute(v anyValue, routes RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && routes != nil && routes(*s) {
		return strValue(*s), true
	}
	return nil, false
}

// routeTemplate: a string that passes validRoute (no query string, escape or
// space; no token- or JWT-shaped segment).
func routeTemplate(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && validRoute(*s) {
		return strValue(*s), true
	}
	return nil, false
}

// methodToken: a string that is an upper-case HTTP method token.
func methodToken(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && methods[*s] {
		return strValue(*s), true
	}
	return nil, false
}

// postMethod: exactly the string POST (no other member of the value, as
// claimToken). Any other method, a lower-case "post" included, is dropped.
func postMethod(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && v.members == 1 && *s == "POST" {
		return strValue(*s), true
	}
	return nil, false
}

// a2aMethods is the closed set of A2A JSON-RPC methods the portal sends on
// krateo.agentiko.a2a (frontend contract, #1398).
var a2aMethods = map[string]bool{
	"message/stream": true, "message/send": true, "tasks/get": true, "tasks/resubscribe": true,
}

// a2aMethod: exactly a string (no other member of the value, as claimToken)
// that is one of a2aMethods. Anything else is dropped, never coerced.
func a2aMethod(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && v.members == 1 && a2aMethods[*s] {
		return strValue(*s), true
	}
	return nil, false
}

// navigationTypes is the closed set of krateo.navigation.type values the
// portal sends on krateo.page.ready (frontend contract, #1833).
var navigationTypes = map[string]bool{"hard": true, "in-app": true}

// navigationType: exactly a string (no other member of the value, as
// claimToken) that is one of navigationTypes. Anything else is dropped, never
// coerced.
func navigationType(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && v.members == 1 && navigationTypes[*s] {
		return strValue(*s), true
	}
	return nil, false
}

// MaxPageWidgets is the ceiling of krateo.page.widgets, and so of
// krateo.page.widgets_errored, set by the frontend contract of 2026-12-20
// (#1833 review finding 4): no page shows more than 10000 widget reads. It is
// a contract value, like the status code's 100-599, not a setting.
const MaxPageWidgets = 10000

// widgetCount: exactly an intValue (no other member of the value, as
// boolTrue) from 0 to MaxPageWidgets. A count sent as a string or a double is
// not an intValue: it is dropped, never coerced.
func widgetCount(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if n := v.IntValue; n != nil && v.members == 1 && *n >= 0 && *n <= MaxPageWidgets {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(*n)}}, true
	}
	return nil, false
}

// The ceilings of the whole numbers of #2015, set by the frontend contract. Contract
// values, like MaxPageWidgets.
const (
	MaxPagePartMs   = 600_000     // ten minutes
	MaxProgramBytes = 100_000_000 // of the portal's program
	MaxLiveEntries  = 100_000     // entries of a page's list of live updates
)

// intUpTo returns the check of a whole number from 0 to max: exactly an intValue (as
// widgetCount). A number sent as a string or a double is dropped, never coerced.
func intUpTo(max int64) valueCheck {
	return func(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
		if n := v.IntValue; n != nil && v.members == 1 && *n >= 0 && int64(*n) <= max {
			return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(*n)}}, true
		}
		return nil, false
	}
}

// anyBool: exactly a bool (no other member of the value, as boolTrue), true or false.
func anyBool(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if b := v.BoolValue; b != nil && v.members == 1 {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: *b}}, true
	}
	return nil, false
}

// versionPattern is a released version of the portal: three numbers of at most four
// digits. Without the m flag, $ is the end of the text, never the end of a line.
var versionPattern = regexp.MustCompile(`^[0-9]{1,4}(\.[0-9]{1,4}){2}$`)

// appVersion: exactly a string (no other member of the value, as claimToken) that is
// three numbers. The version of a development build ("dev", "1.8.243-rc.1") is dropped:
// what follows the numbers is free text.
func appVersion(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && v.members == 1 && versionPattern.MatchString(*s) {
		return strValue(*s), true
	}
	return nil, false
}

// liveCauses is the closed set of krateo.live.cause values (frontend contract,
// #2015): the list was too long, had too many entries, or was refused.
var liveCauses = map[string]bool{"bytes": true, "entries": true, "refused": true}

// liveCause: exactly a string (no other member of the value, as claimToken) that is one
// of liveCauses. Anything else is dropped, never coerced.
func liveCause(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && v.members == 1 && liveCauses[*s] {
		return strValue(*s), true
	}
	return nil, false
}

// MaxReadLoopChanges is the ceiling of krateo.read_loop.changes (frontend
// contract, #1913): the portal stops a widget at its 25th change. A contract
// value, like MaxPageWidgets.
const MaxReadLoopChanges = 25

// readLoopChanges: exactly an intValue (as widgetCount) from 1 to
// MaxReadLoopChanges.
func readLoopChanges(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if n := v.IntValue; n != nil && v.members == 1 && *n >= 1 && *n <= MaxReadLoopChanges {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(*n)}}, true
	}
	return nil, false
}

// readLoopParams: exactly a flat list of at most MaxListValues strings
// (flatStrings; no other member of the value), each a plain
// parameter name (validParamName), in strictly ascending byte order, so sorted
// and each once. It may be empty.
//
// ALL OR NOTHING. One name that breaks the contract drops the whole list,
// never only itself: the portal filters, sorts and cuts the list before it
// sends it, so a list that fails was not built by the contract, and a list
// with a name taken out would read as the complete answer.
//
// WHAT THE CHECK CANNOT SEE. The names are chosen by a page's chart, so there
// is no set to compare them with. A name shaped like a person's name or like a
// short opaque token passes. That no VALUE is sent as a name is the portal's
// guarantee, as for a page-level http.route.
func readLoopParams(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if v.ArrayValue == nil || v.members != 1 {
		return nil, false
	}
	names, ok := flatStrings(v.ArrayValue)
	if !ok {
		return nil, false
	}
	out := make([]*commonpb.AnyValue, len(names))
	for i, name := range names {
		if !validParamName(name) || i > 0 && name <= names[i-1] {
			return nil, false
		}
		out[i] = strValue(name)
	}
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{Values: out}}}, true
}

// maxParamNameLen bounds a parameter name (the {0,63} after the first letter).
const maxParamNameLen = 64

// validParamName reports whether v matches ^[A-Za-z][A-Za-z0-9_.-]{0,63}$,
// byte by byte (as validClaimToken).
func validParamName(v string) bool {
	if v == "" || len(v) > maxParamNameLen {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		letter := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
		rest := c >= '0' && c <= '9' || c == '_' || c == '.' || c == '-'
		if !letter && (i == 0 || !rest) {
			return false
		}
	}
	return true
}

// countPairs holds the allowlist's cross-attribute rules: a pair of int
// attributes of one span, part (the key) and whole (the value), that is
// forwarded all or nothing. Both are kept only when both passed their own
// checks and part is at most whole; otherwise neither is forwarded, and each
// one the span carried is counted in attributes_dropped. A valueCheck sees
// one value; this is applied by boundCountPairs in buildSpan, after every key
// passed its own check, so the outcome does not depend on the order of the
// attributes. A key listed here is in only one span's set, so no other span
// is affected.
//
//   - krateo.page.widgets_errored <= krateo.page.widgets (#1833; frontend
//     contract, the pair all or nothing, 2026-12-20): the frontend always
//     sends both. More errored reads than reads, a count above
//     MaxPageWidgets, a count that fails its own check, or one count without
//     the other drops both; the span is still forwarded.
var countPairs = map[string]string{
	AttrPageWidgetsErrored: AttrPageWidgets,
}

// statusCode: an integer from 100 to 599.
func statusCode(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if n := v.IntValue; n != nil && *n >= 100 && *n <= 599 {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(*n)}}, true
	}
	return nil, false
}

// boolTrue: exactly the bool true, and no other member of the value (members
// counts every member the decoder saw, skipped ones included). false is never
// sent by contract, and a string "true", an int or any other type is not a
// bool: each is dropped, never coerced.
func boolTrue(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if b := v.BoolValue; b != nil && *b && v.members == 1 {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}, true
	}
	return nil, false
}

// claimToken: exactly a string (no other member of the value, as boolTrue)
// matching ^[a-z][a-z0-9_]{0,31}$. Anything else, an int, a bool or a string
// of another shape, is dropped, never coerced.
func claimToken(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && v.members == 1 && validClaimToken(*s) {
		return strValue(*s), true
	}
	return nil, false
}

// dnsLabel: exactly a string (no other member of the value, as claimToken)
// that is a DNS-1123 label: lower-case alphanumerics and '-', starting and
// ending with an alphanumeric, at most 63 characters. Anything else is
// dropped, never coerced.
func dnsLabel(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && v.members == 1 && validDNSLabel(*s) {
		return strValue(*s), true
	}
	return nil, false
}

// dnsSubdomain: as dnsLabel, for a DNS-1123 subdomain: dot-separated labels,
// at most 253 characters in all.
func dnsSubdomain(v anyValue, _ RouteSet) (*commonpb.AnyValue, bool) {
	if s := v.StringValue; s != nil && v.members == 1 && validDNSSubdomain(*s) {
		return strValue(*s), true
	}
	return nil, false
}

const (
	maxDNSLabelLen     = 63
	maxDNSSubdomainLen = 253
)

// validDNSLabel reports whether v is a DNS-1123 label, byte by byte so no
// Unicode letter or case folding can pass.
func validDNSLabel(v string) bool {
	if v == "" || len(v) > maxDNSLabelLen {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		alnum := c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
		if !alnum && (c != '-' || i == 0 || i == len(v)-1) {
			return false
		}
	}
	return true
}

// validDNSSubdomain reports whether v is a DNS-1123 subdomain.
func validDNSSubdomain(v string) bool {
	if v == "" || len(v) > maxDNSSubdomainLen {
		return false
	}
	for _, l := range strings.Split(v, ".") {
		if !validDNSLabel(l) {
			return false
		}
	}
	return true
}

// maxClaimTokenLen bounds a claim token (the {0,31} after the first letter).
const maxClaimTokenLen = 32

// validClaimToken reports whether v matches ^[a-z][a-z0-9_]{0,31}$: ASCII
// only, byte by byte, so no case folding or Unicode letter can pass.
func validClaimToken(v string) bool {
	if v == "" || len(v) > maxClaimTokenLen || v[0] < 'a' || v[0] > 'z' {
		return false
	}
	for i := 1; i < len(v); i++ {
		c := v[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_') {
			return false
		}
	}
	return true
}

var methods = map[string]bool{
	"GET": true, "HEAD": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true, "OPTIONS": true,
}

// maxRouteLen bounds http.route. A route template is short; anything longer is
// not one.
const maxRouteLen = 256

// tokenSegmentLen is the length from which a single route segment is treated
// as token-shaped: no route template segment of the portal comes near it, and
// a JWT, an API key, a hex or base64 secret all exceed it.
const tokenSegmentLen = 24

// validRoute reports whether v is a route TEMPLATE: an absolute path made only
// of [A-Za-z0-9/_.:{}-] (so no query string, fragment, percent-escape, space
// or '='), at most maxRouteLen long, with no token-shaped segment.
func validRoute(v string) bool {
	if v == "" || v[0] != '/' || len(v) > maxRouteLen {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '/', c == '_', c == '.', c == ':', c == '{', c == '}', c == '-':
		default:
			return false
		}
	}
	for _, seg := range strings.Split(v, "/") {
		if tokenShaped(seg) {
			return false
		}
	}
	return true
}

// tokenShaped: a segment as long as a credential, or a JWT's dotted
// three-part shape.
func tokenShaped(seg string) bool {
	if len(seg) >= tokenSegmentLen {
		return true
	}
	parts := strings.Split(seg, ".")
	if len(parts) == 3 && parts[0] != "" && parts[1] != "" && parts[2] != "" &&
		len(parts[0]) >= 8 && len(parts[1]) >= 8 {
		return true
	}
	return false
}

// --- OTLP/JSON decoding: only the fields above have a Go field to land in. ---
// decode.go walks the body; these are what it fills.

// exportRequest is what decodeCapped keeps of an OTLP/JSON
// ExportTraceServiceRequest: per resource, its attributes and its spans.
type exportRequest struct {
	resources []decodedResource
}

type decodedResource struct {
	attributes []keyValue
	spans      []span
}

type span struct {
	TraceID           string
	SpanID            string
	ParentSpanID      string
	Name              string
	Kind              int32
	StartTimeUnixNano jsonUint64
	EndTimeUnixNano   jsonUint64
	Attributes        []keyValue
	StatusCode        int32
}

type keyValue struct {
	Key   string
	Value anyValue
}

// anyValue keeps the AnyValue members some check reads; decode.go scans past
// every other member without building it, but counts it in members. An OTLP
// AnyValue is a oneof, so a conforming value has exactly one member; a check
// that must see one and only one value (boolTrue) reads members.
type anyValue struct {
	StringValue *string
	IntValue    *jsonInt64
	BoolValue   *bool
	ArrayValue  json.RawMessage // as sent, not decoded: a check that takes a list reads it with flatStrings
	members     int             // every member of the value object, kept or skipped
}

// jsonUint64 / jsonInt64 accept the two encodings OTLP/JSON allows for 64-bit
// integers: a decimal string (the proto3 JSON mapping) or a bare number.
type jsonUint64 uint64

func (u *jsonUint64) UnmarshalJSON(b []byte) error {
	n, err := strconv.ParseUint(strings.Trim(string(b), `"`), 10, 64)
	*u = jsonUint64(n)
	return err
}

type jsonInt64 int64

func (i *jsonInt64) UnmarshalJSON(b []byte) error {
	n, err := strconv.ParseInt(strings.Trim(string(b), `"`), 10, 64)
	*i = jsonInt64(n)
	return err
}

// resourceServiceName returns the resource's service.name string value.
func resourceServiceName(attrs []keyValue) string {
	for _, kv := range attrs {
		if kv.Key == "service.name" && kv.Value.StringValue != nil {
			return *kv.Value.StringValue
		}
	}
	return ""
}

// hexID decodes an OTLP/JSON id (lower- or upper-case hex, as the spec
// requires; never base64) of exactly n bytes that is not all zero.
func hexID(s string, n int) ([]byte, bool) {
	if len(s) != 2*n {
		return nil, false
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, false
	}
	for _, c := range b {
		if c != 0 {
			return b, true
		}
	}
	return nil, false
}
