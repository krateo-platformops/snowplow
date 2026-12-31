// Command snowplow is the snowplow server: it resolves Krateo RESTAction and
// frontend Widget custom resources into the JSON the Krateo frontend
// renders, served over /call. It wires the HTTP mux (/call, /health,
// /readyz, /debug/vars, pprof and swagger), the per-GVR dispatchers, the
// informer/L1 caches and prewarm engine, RBAC, and the in-cluster
// Kubernetes clients, then runs the server until signalled to shut down.
//
// The same program also builds for js/wasm, to run in a browser worker for
// the Agentiko sandbox. That build adds only files constrained to js && wasm:
// bridge_js.go serves the page's requests from this server
// (internal/browserbridge, whose package doc says what does not apply in a
// browser), egress leaves through the browser's fetch (internal/credhttp's
// package doc), and no shutdown signal ever arrives.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/plumbing/server/use"
	"github.com/krateo-platformops/plumbing/server/use/cors"
	_ "github.com/krateo-platformops/snowplow/docs"
	"github.com/krateo-platformops/snowplow/internal/authn"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/clientgolog"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	idynamic "github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/logging"
	"github.com/krateo-platformops/snowplow/internal/memlimit"
	"github.com/krateo-platformops/snowplow/internal/metrics"
	"github.com/krateo-platformops/snowplow/internal/otelresource"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	crdschema "github.com/krateo-platformops/snowplow/internal/resolvers/crds/schema"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	"github.com/krateo-platformops/snowplow/internal/telemetry/rum"
	"github.com/krateo-platformops/snowplow/internal/tracing"
	httpSwagger "github.com/swaggo/http-swagger"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/transport"
)

const (
	serviceName = "snowplow"

	// writeTimeout is the http.Server WriteTimeout. Go anchors the write
	// deadline to request-read time (t0), NOT to first-byte time
	// (net/http/server.go: deferred SetWriteDeadline(now+d) at request
	// read). So this t0-anchored deadline must clear the cache-OFF
	// heavy-path compute (~159s measured at 50K: full 50K paged LIST +
	// 50K per-item RBAC; #351/C2) before the handler's single buffered
	// Write, or the Write fails and the client gets HTTP 0. Cache-ON is
	// sub-4s so this longer deadline is never approached on the hot path
	// (zero warm blast radius). 300s = ~2x the measured worst-case
	// headroom. The LB is L4 passthrough (no HTTP timeout) so nothing
	// competes. See docs/c2-cacheoff-deliverability-trace-2026-06-13.md.
	writeTimeout = 300 * time.Second

	// idleTimeout is the http.Server IdleTimeout: how long a connection may stay
	// open without a request. It must be longer than the sender keeps its unused
	// connections, so that the sender is the first to close: if the server is, a
	// request can arrive at that very moment, and the person gets a 503. The
	// sender is the gateway; agentgateway's default is 90s
	// (crates/agentgateway/src/lib.rs, pool_idle_timeout).
	idleTimeout = 120 * time.Second
)

var (
	build string
)

// snowplowCORSOptions returns the cors.Options the server's use.CORS wrapper is
// built from (main's http.Server construction). It is extracted from the inline
// literal into a named constructor so the CORS contract — in particular the
// ExposedHeaders that let the browser frontend READ the live-refresh signalling
// headers (X-Snowplow-Refresh-Key / X-Snowplow-Refresh-Class) plus Link — is
// unit-testable without standing up the full server (H4). Returning a freshly
// built value per call (no shared package-level struct) keeps the seam free of
// mutable shared state. The returned options are byte-identical to the previous
// inline literal.
func snowplowCORSOptions() cors.Options {
	return cors.Options{
		AllowedOrigins: []string{"*"},
		AllowedMethods: []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowedHeaders: []string{
			"Accept",
			"Authorization",
			"Content-Type",
			"X-Auth-Code",
			"X-Krateo-TraceId",
			// W3C trace-context + baggage headers — REQUIRED so the
			// browser frontend can propagate traceparent/tracestate/
			// baggage into snowplow (cross-repo CORS dependency). D19a:
			// the audit session correlation id now rides `baggage`
			// (session.id), REPLACING the old X-Krateo-Correlation-Id
			// header, which is removed here.
			"traceparent",
			"tracestate",
			"baggage",
			// #1333 — the portal's write provenance on /call writes and
			// dry runs (docs/howto-frontend-call-provenance.md).
			audit.ProvenanceHeader,
			// A page may say on a /call how fresh the answer has to be: max-stale and
			// stale-if-error (docs/howto-frontend-call-older-response.md).
			"Cache-Control",
		},
		ExposedHeaders: []string{
			"Link", "X-Snowplow-Refresh-Key", "X-Snowplow-Refresh-Class",
			// #443 — the echo headers a browser client must READ to confirm a
			// dry run / field validation / raw read actually happened (a
			// missing echo means FAIL), plus the apiserver Warning header.
			handlers.HeaderDryRun,
			handlers.HeaderFieldValidation,
			handlers.HeaderRaw,
			handlers.HeaderResolveSource,
			handlers.HeaderStageOutcomes,
			"Warning",
			// #1265 P0 — the serve outcome (fresh | stale | cold) of a customer
			// /call. The SPA ignores it; a browser-side reader (the bench's
			// Chrome driver) needs it exposed like the refresh key.
			dispatchers.ServeOutcomeHeader,
			// #1265 — the closed cause token of a COLD serve (never_stored, declined,
			// evicted, stale_input_resolve, expired_ttl, ...); absent on every other
			// outcome. Identity-free.
			dispatchers.ServeCauseHeader,
			// #1324 — the digest of the bytes an armed /call wrote: the SPA
			// echoes it as `held` when it arms, so a tab that missed a frame
			// gets one catch-up frame (docs/howto-frontend-refresh-digest-catch-up.md).
			dispatchers.RefreshDigestHeader,
			// How much one /refreshes subscription may hold: the page fits its
			// set to it.
			handlers.RefreshesMaxBytesHeader,
			handlers.RefreshesMaxEntriesHeader,
			// Which optional fields a coordinate of it may carry.
			dispatchers.RefreshesAcceptsHeader,
			// How long to wait after a 503 on /refreshes or a 429 of the
			// telemetry intake. Without this entry a page on another address
			// than snowplow sees the status, but not the time.
			"Retry-After",
			// How old an answer is, in seconds: the oldest kept response in it.
			"Age",
		},
		AllowCredentials: true,
		MaxAge:           300, // Maximum value not ignored by any of major browsers
	}
}

// newServerHandler is the http.Server's handler around the route table, from
// the outside in:
//
//   - use.CORS is OUTERMOST, so it answers the OPTIONS preflight before the
//     tracing layer runs (a preflight is CORS's, not a served API request).
//   - tracing.NewServerHandler gives every served request exactly one Server
//     span named "<METHOD> <route>" with the templated http.route, and
//     extracts the inbound W3C traceparent/baggage (#1013). With tracing off
//     the global TracerProvider is the no-op default and it records nothing;
//     otelhttp's HTTP server metrics still flow when metrics are on.
//   - krateoaudit.RecordedMiddleware (#1291) is the first layer inside the
//     span: it installs the holder every audit record emitted on the request
//     sets (a RESTAction stage's, on a client span's context, included), and
//     when the handler exits, a panic included, it marks the Server span
//     krateo.audit.recorded=true when one was. The tail sampler keeps such a
//     trace whole. The attribute is a boolean, never identity (#848).
//   - slowcall.Middleware (#1054) runs inside the span, where r.Pattern
//     already names the route: it gives each API request its phase record
//     and logs one WARN line for a request slower than the page goal's bound
//     (slowcall.Bound), with the log line correlated to the span. Its writer,
//     outside the compressor, times the bytes that reach the connection.
//   - middleware.Gzip (Track 2): it compresses the handler's actual response
//     bytes while the span still measures the whole request.
//     text/event-stream (GET /refreshes) is excluded so the SSE stream keeps
//     its per-event flush (T2-2); non-gzip clients are byte-identical.
//   - slowcall.Body times the handler's writes into the compressor, so a
//     slow record splits compression from the network write. A pass-through
//     on a request without a record.
//   - dispatchers.StageOutcomesSpan is INNERMOST, around the route table
//     (#1264): when the handler returns it copies the response's
//     X-Snowplow-Stage-Outcomes (count and reason codes, no names) onto the
//     Server span, so a 200 whose stages failed is visible to the tail
//     sampler. A response without the header gets nothing.
//
// It is a function so the composition the pod serves is the one the tests
// drive (main_server_spans_test.go).
func newServerHandler(mux *http.ServeMux) http.Handler {
	return use.CORS(snowplowCORSOptions())(tracing.NewServerHandler(krateoaudit.RecordedMiddleware(slowcall.Middleware(middleware.Gzip(slowcall.Body(dispatchers.StageOutcomesSpan(mux))))), mux))
}

// newServer is the pod's http.Server. It is a function so the tests drive the
// timeouts the pod runs with (main_idle_timeout_test.go).
func newServer(port int, h http.Handler) *http.Server {
	return &http.Server{
		Addr:         fmt.Sprintf(":%d", port),
		Handler:      h,
		ReadTimeout:  10 * time.Second, // read is fast; unchanged (#351/C2)
		WriteTimeout: writeTimeout,     // 300s — clears cache-OFF heavy path (#351/C2)
		IdleTimeout:  idleTimeout,
	}
}

// newRUMIngest returns #1015's ingest, with its forwarder's worker running
// until ctx is done, when rum.CollectorURL enables it: tracing on
// (OTEL_TRACING_ENABLED, defaulting to OTEL_ENABLED) AND a collector endpoint
// set (Diego, 2026-10-30: on whenever tracing is on, no switch of its own).
// Otherwise it returns a nil http.Handler, which mountTelemetryRoute mounts as
// a 404. It is a function so the default-off contract is tested through the
// code main runs (TestS1015_DefaultOffContract).
//
// mux is snowplow's own routing table: a krateo.widget.fetch http.route must
// be one of its routes (rum.RegisteredRoutes, #1020 F3). The set is looked up
// on the live mux at request time, so routes registered after this call count.
func newRUMIngest(ctx context.Context, mux *http.ServeMux) http.Handler {
	url, ok := rum.CollectorURL()
	if !ok {
		return nil // an untyped nil: a typed (*rum.Ingest)(nil) would mount as "enabled"
	}
	fwd, err := rum.NewForwarder(url)
	if err != nil {
		// #1535: an endpoint no attempt could reach is a configuration error, reported once at start like a
		// failed tracing setup; the route stays off (404) rather than accepting spans it can never forward.
		slog.ErrorContext(ctx, "rum ingest off: collector endpoint refused", redact.UpstreamErr(err))
		return nil
	}
	fwd.Start(ctx)
	return rum.NewIngest(fwd, rum.RegisteredRoutes(mux)).WithWidgets(widgetSetFromCache)
}

// widgetsGroup is the API group of snowplow's widget kinds.
const widgetsGroup = "widgets.templates.krateo.io"

// widgetSetFromCache is the ingest's widget lookup: snowplow's own informers,
// in process, no apiserver call (cache.WatchedResource). With the cache off
// (CACHE_ENABLED=false) there are no informers, so it knows nothing and the
// three widget attributes of a browser span are dropped and counted.
func widgetSetFromCache(resource, namespace, name string) (known, exists bool) {
	return cache.WatchedResource(widgetsGroup, resource, namespace, name)
}

// newRequestChain is the middleware every route starts from. It is a function
// so the logger chain the pod runs is the one the tests drive
// (main_identity_logs_1192_test.go).
func newRequestChain(log *slog.Logger) use.Chain {
	return use.NewChain(
		use.TraceId(),
		// #1192: the request logger carries the traceId and no identity.
		middleware.RequestLogger(log),
		// Audit correlation (D19a): mint/accept the business session id and
		// write it into W3C baggage (session.id), carried on the request
		// context and serialized downstream by the Baggage propagator. The
		// AuditEvent itself is emitted as a trace-correlated OTLP LogRecord.
		// ADDITIVE — coexists with the shortid X-Krateo-TraceId and the OTel
		// traceparent; no bespoke correlation header any more.
		audit.Middleware(),
	)
}

// mountTelemetryRoute mounts #1015's browser RUM ingest, POST
// /telemetry/v1/traces, and registers it as a scoped route (scope telemetry,
// listed in requiredScopedRoutes).
//
// Enabled (ingest non-nil), the chain is: the auth-failure counter, then
// middleware.RefreshAuth, then the telemetry fall-through scope, then the
// ingest. The contract with frontend is the same `Authorization: Bearer` JWT
// as /call. RefreshAuth validates it exactly as UserConfig does (the same
// jwtutil.ValidateWithKeySource), without UserConfig's per-request
// clientconfig Secret lookup, which this route has no use for: it issues no
// apiserver read. RefreshAuth also accepts the session cookie, a superset the
// contract does not rely on. Disabled, the route answers 404 to everyone, so it exposes
// nothing, not even a 401 that would reveal it.
//
// It is a function so the route the pod serves is the one the tests drive
// (main_telemetry_1015_test.go).
func mountTelemetryRoute(mux routeRegistrar, chain use.Chain, keys jwtutil.KeySource, ingest http.Handler, aud ...jwtutil.ValidateOption) {
	var h http.Handler = http.NotFoundHandler()
	if ingest != nil {
		h = rum.CountAuthFailures(chain.Append(
			middleware.RefreshAuth(keys, aud...),
			cache.FallthroughScopeMiddleware(cache.ScopeTelemetry)).
			Then(ingest))
	}
	mux.HandleUnaudited(rum.Pattern, "browser spans forwarded to the trace plane: no platform state changes (#1015)", h)
	cache.RegisterScopedRoute(rum.Pattern, cache.ScopeTelemetry)
}

// mountCallWriteRoutes mounts the write-verb /call routes and their #443
// /call/dry-run twins on mux. Every route gets the SAME chain: userConfig (the
// caller's identity) then the call-write-* fallthrough scope, and each pattern
// is RegisterScopedRoute'd so the boot-assert catches a half-wired route.
//
// Ship D — write-verb `/call` routes also get the middleware (PM explicit).
// Write verbs are out of the read-path invariant (F-11 in the design), but
// centralizing classification prevents silent escapes: a future GET-class
// route mistakenly registered under `call-write-*` would still trip the
// counter on the wrong cell.
//
// #443 — dry-run writes use their own route rather than a /call parameter. A
// pre-#443 snowplow forwards only page/perPage, so it would turn
// POST /call?dryRun=All into a REAL create. It has no /call/dry-run pattern,
// so during a rolling deploy an old pod answers 404 and writes nothing. The
// dry-run route shares the write-verb scope of the verb it dry-runs.
//
// It is a function (not inline in main) so the route table is testable with a
// test identity middleware in place of the JWT + clientconfig lookup.
func mountCallWriteRoutes(mux routeRegistrar, chain use.Chain, userConfig func(http.Handler) http.Handler) {
	writes := []struct {
		method string
		scope  string
	}{
		{http.MethodPost, cache.ScopeCallWritePost},
		{http.MethodPut, cache.ScopeCallWritePut},
		{http.MethodPatch, cache.ScopeCallWritePatch},
		{http.MethodDelete, cache.ScopeCallWriteDelete},
	}
	for _, w := range writes {
		pattern := w.method + " /call"
		mux.HandleAudited(pattern, handlers.CallRoute(), chain.Append(
			middleware.NoStore,
			userConfig,
			cache.FallthroughScopeMiddleware(w.scope)).
			Then(handlers.Call()))
		cache.RegisterScopedRoute(pattern, w.scope)

		// DELETE has no dryRun object to validate (and no fieldValidation);
		// /call/dry-run serves only the verbs that send an object.
		if w.method == http.MethodDelete {
			continue
		}
		dryPattern := w.method + " /call/dry-run"
		mux.HandleAudited(dryPattern, handlers.CallDryRunRoute(), chain.Append(
			middleware.NoStore,
			userConfig,
			cache.FallthroughScopeMiddleware(w.scope)).
			Then(handlers.CallDryRun()))
		cache.RegisterScopedRoute(dryPattern, w.scope)
	}
}

// mountExportRoutes mounts GET and POST /export (#970) on mux behind the
// /call middleware prefix — the caller's identity (userConfig), then the
// call-generic fallthrough scope — and registers each as a scoped route, so
// the boot-assert (requiredScopedRoutes) catches a lost registration.
//
//   - GET /export: handlers.ExportGET, the export over the GET /call lane.
//   - POST /export: handlers.ExportPOST, the export with its extras in the
//     body, over exactly the POST /call/read lane (its body decode, the read
//     dispatcher, the read-only CallRead). The export's own parameters stay
//     in the query, as /call/read keeps every non-extras parameter there.
//
// It is a function (not inline in main) so the route table is testable with a
// test identity middleware, as mountCallWriteRoutes is.
func mountExportRoutes(mux routeRegistrar, chain use.Chain, userConfig func(http.Handler) http.Handler) {
	for _, r := range []struct {
		pattern string
		handler http.Handler
	}{
		{"GET /export", handlers.ExportGET()},
		{"POST /export", handlers.ExportPOST()},
	} {
		mux.HandleAudited(r.pattern, handlers.ExportRoute(), chain.Append(
			middleware.NoStore,
			userConfig,
			cache.FallthroughScopeMiddleware(cache.ScopeCallGeneric)).
			Then(r.handler))
		cache.RegisterScopedRoute(r.pattern, cache.ScopeCallGeneric)
	}
}

// mountServiceRoutes mounts the routes that are neither a caller's-identity
// route (mountCallerIdentityRoutes), the telemetry ingest (mountTelemetryRoute)
// nor a /debug route (registerDebugRoutes): the spec UI, the two probes,
// /api-info/names, /refreshes and /capabilities. main mounted them inline
// before #1831; it is a function so the OpenAPI check
// (main_openapi_1831_test.go) drives the same registration main runs.
func mountServiceRoutes(routes routeRegistrar, chain use.Chain, keys jwtutil.KeySource, aud ...jwtutil.ValidateOption) {
	// The OpenAPI spec (docs/, generated by swag) and its UI.
	routes.Handle("GET /swagger/", httpSwagger.WrapHandler)

	routes.Handle("GET /health", handlers.HealthCheck(serviceName, build, kubeutil.ServiceAccountNamespace))
	routes.Handle("GET /readyz", handlers.ReadyCheck())
	// Ship D (0.30.141, architectural-consistency invariant) —
	// /api-info/names is `/call`-class read; scope as `plurals` so the
	// invariant counter classifies any apiserver fall-through from this
	// route. cache.FallthroughScopeMiddleware is a no-op when
	// CACHE_ENABLED=false (project_caching_is_provisional).
	routes.Handle("GET /api-info/names", chain.Append(
		cache.FallthroughScopeMiddleware(cache.ScopePlurals)).
		Then(handlers.Plurals()))
	cache.RegisterScopedRoute("GET /api-info/names", cache.ScopePlurals)

	// Ship 1 (live-refresh-coherence, option A) — GET /refreshes is the
	// per-subject live-refresh SSE stream. It uses middleware.RefreshesAuth
	// (cookie-or-header JWT -> UserInfo; since #1934 also the end of the
	// person's sign-in, from memory) instead of middleware.UserConfig,
	// because a browser EventSource cannot set the Authorization header and
	// /refreshes needs no <user>-clientconfig Secret lookup (it issues ZERO
	// apiserver reads). It is DELIBERATELY NOT cache.RegisterScopedRoute'd:
	// with no apiserver reads it is outside the read-path-scoped invariant
	// (AssertReadPathsScoped, main.go below), and requiredScopedRoutes
	// (fallthrough_assert.go) does not list it. Under CACHE_ENABLED=false or
	// REFRESH_SSE_ENABLED=false the handler serves a clean idle stream
	// (transparent fallback, project_cache_off_is_transparent_fallback).
	refreshesHandler := chain.Append(
		middleware.RefreshesAuth(keys, aud...)).
		Then(handlers.Refreshes())
	routes.Handle("GET /refreshes", refreshesHandler)
	// #560 — the SAME handler on POST. The GET form carries the subscription set
	// in `?sub=`, which grows ~361 bytes per widget: a 50-widget page sends an
	// 18 KB URL and the ingress returns 431 before snowplow sees it, so live
	// refresh is structurally dead on dense pages. POST carries the identical
	// coordinate array in the body, which has no request-line limit. Same path,
	// same auth, same semantics, still zero apiserver reads — and GET stays
	// byte-identical so the server can land ahead of the client.
	routes.HandleUnaudited("POST /refreshes", "the live-refresh subscription: its coordinates ride the body; no state changes (#560)", refreshesHandler)

	// #443 — GET /capabilities: a static, unauthenticated token list a client
	// gates on by presence (a 404 means none). No identity, no apiserver call,
	// so it is outside the read-path-scoped invariant (like /refreshes).
	routes.Handle("GET /capabilities", chain.Then(handlers.CapabilitiesHandler()))
}

// The OpenAPI (Swagger 2.0) general information. swag reads it from these
// comments (scripts/swag-init.sh); main_openapi_1831_test.go checks that the
// committed docs/ are a fresh generation and that they list exactly the
// routes main serves.
//
// @title SnowPlow API
// @version 0.1.0
// @description snowplow resolves Krateo RESTAction and Widget custom resources into the JSON the Krateo frontend renders (/call), and serves the routes around that: live refresh (/refreshes), export, the RESTAction read set (/rbac), the browser trace ingest, the probes and the /debug diagnostics.
// @description An operation that lists the Bearer security scheme needs a token, as `Authorization: Bearer <JWT>` (see the scheme). The token is issued by Krateo authn; how a user obtains one (identity providers, OIDC and OAuth flows, token lifetime) is authn's documentation: https://github.com/krateo-platformops/authn
// @BasePath /
//
// @securityDefinitions.apikey Bearer
// @in header
// @name Authorization
// @description The value is `Bearer <JWT>`. snowplow accepts a JWT signed by Krateo authn with RS256; it verifies the signature with the keys authn publishes at its JWKS endpoint, and checks the expiry; a token without `exp` is refused.
// @description A token issued before the person's sign-in was ended is refused too (401, cause SessionEnded): only a new sign-in helps.
// @description The token's username and groups are the identity snowplow acts as. On the routes that take the caller's identity (/call, /call/read, /call/dry-run, /export, /list, /jq, /rbac) snowplow also reads that user's authn client configuration; a user authn has none for is answered 401.
// @description When the install sets a token audience (TOKEN_AUDIENCE), a token whose `aud` names only other audiences is refused 401; a token with no `aud` is accepted.
// @description A request refused for its credential is 401 before anything is dispatched: a Status body whose details.causes[0].reason names why (TokenMissing, TokenInvalid, TokenExpired, SessionEnded, ...) and a `WWW-Authenticate: Bearer` challenge (https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-credential-401-causes.md). A verification key snowplow cannot fetch from authn is 503.
// @description On /refreshes, /telemetry/v1/traces and the /debug routes the same JWT may come in the session cookie instead (REFRESH_SESSION_COOKIE, default krateo-session), for a browser EventSource that cannot set headers.
// @description With the public identity on (PUBLIC_IDENTITY_ENABLED), a request with no Authorization header at all to GET /call is served as the install's public identity instead of 401; no other operation is.
func main() {
	debugOn := flag.Bool("debug", env.Bool("DEBUG", false), "DEPRECATED: thin alias for --log-level=debug; use --log-level / LOG_LEVEL instead")
	blizzardOn := flag.Bool("blizzard", env.Bool("BLIZZARD", false), "dump verbose output")
	prettyLog := flag.Bool("pretty-log", env.Bool("PRETTY_LOG", true), "print a nice JSON formatted log")
	logLevelFlag := flag.String("log-level", env.String("LOG_LEVEL", "info"),
		"minimum log level: debug|info|warn|error (default info; --debug/DEBUG=true forces debug)")
	port := flag.Int("port", env.ServicePort("PORT", 8081), "port to listen on")
	authnNS := flag.String("authn-namespace", env.String("AUTHN_NAMESPACE", ""),
		"krateo authn service clientconfig secrets namespace")
	// #1596 — the name snowplow is called by as a recipient of authn's tokens:
	// <service>.<namespace>, which the chart renders from the Service it
	// creates (TOKEN_AUDIENCE in its ConfigMap; env.TOKEN_AUDIENCE overrides).
	// A token whose `aud` lists only other names is refused 401
	// TokenAudienceMismatch; one with no `aud` (every sign-in token) is
	// accepted. Empty: no audience is checked.
	tokenAudienceName := flag.String("token-audience", env.String("TOKEN_AUDIENCE", ""),
		"the audience snowplow is called by (<service>.<namespace>); a token for other audiences only is refused")
	// JWT verification keys come from authn's JWKS endpoint, not from a mounted
	// Secret: snowplow holds no copy of authn's public key, and authn can rotate
	// its keypair without a snowplow redeploy. Empty URL → derived from
	// --url-authn below, so the common case needs no extra configuration.
	jwksURL := flag.String("jwks-url", env.String("JWT_JWKS_URL", ""),
		"authn JWKS URL supplying the RS256 verification keys (empty → <url-authn>"+jwtutil.DefaultJWKSPath+")")
	jwksCacheTTL := flag.Duration("jwks-cache-ttl", env.Duration("JWT_JWKS_CACHE_TTL", 5*time.Minute),
		"how long a fetched JWKS key set is served before it is refreshed")
	jwksMinRefresh := flag.Duration("jwks-min-refresh-interval",
		env.Duration("JWT_JWKS_MIN_REFRESH_INTERVAL", 30*time.Second),
		"minimum gap between two JWKS fetch attempts; throttles refetches triggered by an unknown kid")
	jwksTimeout := flag.Duration("jwks-request-timeout", env.Duration("JWT_JWKS_REQUEST_TIMEOUT", 5*time.Second),
		"timeout for a single JWKS fetch; also bounds how long a token validation can block")
	jqModPath := flag.String("jq-modules-path", env.String(jqsupport.EnvModulesPath, ""),
		"loads JQ custom modules from the filesystem")
	// Ship Resilience-1 (0.30.162) — comma-separated list of
	// namespaces whose Deployment + Endpoints are watched for the
	// snowplow_upstream_controller_health gauge. Default
	// "krateo-system". Empty string → per-namespace Deployment +
	// Endpoints watches inert; cluster-scoped webhook-config
	// watches still run (so webhook gauge is populated). Discovery
	// of WHICH Deployments to watch is automatic via
	// MutatingWebhookConfiguration / ValidatingWebhookConfiguration
	// introspection — no hardcoded controller-name list
	// (feedback_no_special_cases).
	controllerHealthNS := flag.String("controller-health-namespaces",
		env.String("CONTROLLER_HEALTH_NAMESPACES", "krateo-system"),
		"comma-separated list of namespaces whose controllers are watched for Resilience-1 expvar gauges")

	// #57 (seed→authn→loopback token). The prewarm seed authenticates its
	// projected (audience-bound) SA token to authn for a real authn-issued
	// JWT, then propagates it through the nested loopback /call so the
	// composition-resources RAs warm (rca-prewarm-nested-loopback-jwt §5).
	urlAuthn := flag.String("url-authn", env.String("URL_AUTHN", "http://authn.krateo-system.svc.cluster.local:8082"),
		"krateo authn base URL for the seed SA→JWT token exchange (#57)")
	saTokenPath := flag.String("serviceaccount-token-path", env.String("SERVICEACCOUNT_TOKEN_PATH", ""),
		"path to the projected (audience=authn) ServiceAccount token (#57; empty → authn.DefaultTokenPath)")
	// #57 (C-b) self-loopback host: the bearer-append self-loopback arm
	// compares a resolved endpoint against this (exact scheme+host+port). A
	// /call api-step that resolves HERE is snowplow's own JWT-gated endpoint
	// and needs the seed bearer. PORT-anchored to the listen port.
	urlSelf := flag.String("url-self", env.String("URL_SELF", "http://snowplow.krateo-system.svc.cluster.local:8081"),
		"snowplow's own service URL — the self-loopback host for the #57 bearer-append arm (exact scheme+host+port match)")
	targetTokensSetting := flag.String("target-tokens", env.String("TARGET_TOKENS", ""),
		`targets that get a token made out to them from a stage with exportJwt: a JSON list of {"address": "<scheme://host:port>", "audience": "<name>"}`)
	// #1334 — opt-in per install, off by default. The chart sets it from the
	// same value (publicIdentity.enabled) that ships the impersonate grant.
	publicIdentityOn := flag.Bool("public-identity", env.Bool(envPublicIdentityEnabled, false),
		"serve requests that carry no Authorization header as the public identity (user krateo:public, group system:unauthenticated), by impersonation")

	flag.Usage = func() {
		fmt.Fprintln(flag.CommandLine.Output(), "Flags:")
		flag.PrintDefaults()
	}

	flag.Parse()

	// Ship 0.30.170-debug — enable Go runtime off-CPU profilers at boot
	// so /debug/pprof/mutex + /debug/pprof/block return non-empty data
	// under Chrome MCP cold-nav load. Required for the parallelism
	// regression investigation after Ship 0.30.169 RBAC index proved the
	// 2× ceiling is OFF-CPU (pod CPU utilization 13.43% during burst).
	// fraction=1 / rate=1 = sample every event; overhead is noise at
	// today's utilization. DEBUG BUILD — roll back to 0.30.169 once
	// profiles are captured.
	runtime.SetMutexProfileFraction(1)
	runtime.SetBlockProfileRate(1)

	// LOG_LEVEL / --log-level (#163) is the SINGLE verbosity knob: it sets the
	// slog level floor (debug|info|warn|error; default "info" → back-compatible;
	// "warn" silences snowplow's INFO firehose — ~54% of all cluster logs — with
	// ERROR/WARN intact). --debug / DEBUG=true is a DEPRECATED thin alias for
	// LOG_LEVEL=debug: it forces Debug and nothing more.
	logLevel := parseLogLevel(*logLevelFlag)
	if *debugOn {
		logLevel = slog.LevelDebug
	}
	// debugMode == "the effective level is Debug" (from LOG_LEVEL=debug OR the
	// DEBUG alias) drives the debug-only diagnostics that previously keyed off
	// DEBUG alone: plumbing's verbose HTTP request/response tracing (the
	// env.True("DEBUG") reads at call.go + the dispatchers) and the startup env
	// dump. Re-export it as the DEBUG env so those downstream readers observe it,
	// so LOG_LEVEL=debug now enables the tracing exactly as DEBUG=true always did.
	debugMode := logLevel == slog.LevelDebug
	if err := exportEnv([][2]string{
		{"DEBUG", strconv.FormatBool(debugMode)},
		{"TRACE", strconv.FormatBool(*blizzardOn)},
		{"AUTHN_NAMESPACE", *authnNS},
		{jqsupport.EnvModulesPath, *jqModPath},
	}); err != nil {
		// The logger is built from these settings below, so the reason goes to stderr directly.
		fmt.Fprintf(os.Stderr, "snowplow: %s\n", redact.Err(err))
		os.Exit(1)
	}

	// 1.12.4: the handler chain lives in buildLogHandler (log_handler.go)
	// — base text/JSON handler + the OTel trace-correlation decorator that
	// stamps trace_id/span_id on EVERY *Context record when a span is
	// active. Pretty logs keep stderr, JSON keeps stdout, exactly as
	// before. F10 asserts structurally that this assignment goes through
	// buildLogHandler; do not reconstruct the handler inline here.
	var logStream io.Writer = os.Stdout
	if *prettyLog {
		logStream = os.Stderr
	}
	lh := buildLogHandler(*prettyLog, logLevel, logStream)

	log := slog.New(lh)
	// 0.30.172: route package-level slog calls (slog.InfoContext / .Info /
	// .DebugContext etc.) through the configured handler. Without this, any
	// emission via slog.* package-level functions goes to Go's uninitialised
	// default handler (text format to stderr) and is silently filtered out
	// by the JSON-only stdout log pipeline. Specifically caught the
	// dispatcher.call.complete log from per_call_log.go (0.30.171-debug)
	// that uses slog.InfoContext(ctx, ...) and never appeared in pod logs.
	slog.SetDefault(log)
	// #1684: what client-go logs goes through slog too, without an API server's text.
	clientgolog.Install()
	if debugMode {
		logEnvironment(log)
	}

	// Soft memory limit from the container's cgroup memory limit (7/8 of it),
	// unless the operator set GOMEMLIMIT. Done before any informer or cache
	// allocates, so the whole heap's life runs under it. GOGC is the runtime
	// default (the chart no longer overrides it). See internal/memlimit.
	memlimit.Apply(log)

	// #367 — boot-time env backing for the dark shadow-parity toggle. Read ONCE
	// here, BEFORE the Phase 1 boot seed walk below, so a cold boot can run the
	// boot-walk populate arm (populate_seed_installs_total + the four classify
	// buckets) that certifies the populator keying — the walk runs during readyz,
	// before any POST /debug/shadow-parity could flip the toggle (#254/#275/#290).
	// DEFAULT-OFF: an absent SHADOW_PARITY_ENABLED leaves the dark measurement off,
	// byte-identical to before. The runtime POST override still applies. DARK:
	// changes no verdict, served byte or cache key (rbac/shadow_hook.go).
	rbac.InitShadowParityFromEnv()
	if rbac.ShadowParityEnabled() {
		// log-ctx-waiver: boot: process start, before a context exists
		log.Warn("shadow-parity ENABLED via SHADOW_PARITY_ENABLED — dark R/projection overhead active; do not run latency-acceptance on this pod",
			slog.String("subsystem", "cache"),
			slog.String("source", rbac.ShadowParitySource()),
			slog.String("hint", "boot-walk populate arm reachable this process; DARK (no verdict/byte/key change); effective state on /debug/vars snowplow_v7_shadow_parity{enabled,source}; POST /debug/shadow-parity still overrides"),
		)
	}

	// authn signs tokens asymmetrically (RS256); snowplow verifies them against
	// the public key authn publishes at its JWKS endpoint. The key set is
	// fetched lazily (first validation, NOT at boot) and cached for
	// --jwks-cache-ttl, so:
	//   - snowplow starts and serves its unauthenticated routes even when authn
	//     is not up yet, and recovers on its own once authn answers — no startup
	//     ordering dependency and no crash loop on an authn restart;
	//   - a rotated kid triggers exactly one refetch (throttled by
	//     --jwks-min-refresh-interval), so no redeploy is needed to follow a
	//     keypair rotation;
	//   - authn stays off the hot path of every token validation.
	// Absent an explicit --jwks-url, derive it from the authn base URL already
	// configured for the #57 token exchange — one URL to get wrong, not two.
	if err := checkJWKSRequestTimeout(*jwksTimeout); err != nil {
		// log-ctx-waiver: boot: process start, before a context exists
		log.Error("invalid jwks request timeout", redact.UpstreamErr(err))
		os.Exit(1)
	}
	resolvedJWKSURL := strings.TrimSpace(*jwksURL)
	if resolvedJWKSURL == "" {
		resolvedJWKSURL = jwtutil.JWKSURL(*urlAuthn)
	}
	if resolvedJWKSURL == "" {
		// log-ctx-waiver: boot: process start, before a context exists
		log.Error("no JWKS URL: set --jwks-url/JWT_JWKS_URL or --url-authn/URL_AUTHN")
		os.Exit(1)
	}
	// credhttp builds the key source's client: the one plumbing builds by
	// default (dialguard.Client) at the request timeout, positive by
	// checkJWKSRequestTimeout above. On js/wasm plumbing sets fetch's
	// credentials mode on it, so the browser attaches none of the frame's
	// cookies to the JWKS fetch (credhttp/plumbing_clients.go).
	jwtKeys := credhttp.JWKSKeySource(resolvedJWKSURL, *jwksTimeout,
		jwtutil.WithJWKSCacheTTL(*jwksCacheTTL),
		jwtutil.WithJWKSMinRefreshInterval(*jwksMinRefresh))
	tokenAudience := tokenAudienceOptions(log, *tokenAudienceName)
	log.Info("JWT verification keys sourced from authn JWKS",
		slog.String("jwks_url", resolvedJWKSURL),
		slog.Duration("cache_ttl", *jwksCacheTTL),
		slog.Duration("min_refresh_interval", *jwksMinRefresh),
		slog.Duration("request_timeout", *jwksTimeout))

	// #57 — wire the prewarm seed's authn token source + the self-loopback
	// host once at startup. The authn.Client exchanges snowplow's projected
	// (audience=authn) SA token for an authn-issued JWT, which a nested
	// loopback /call presents as a bearer snowplow's own middleware accepts
	// (rca-prewarm-nested-loopback-jwt §5). #1530: the prewarm ctx carries
	// this as a token SOURCE, asked by such a stage when it needs the token,
	// never while the ctx is built. Both are additive + degrade-safe: if
	// URL_SELF is empty the self-loopback bearer arm never fires (pre-#57
	// gate); if the token exchange fails that stage is not sent
	// (WARN+expvar, not fatal — phase1_walk C-a).
	authnClient := authn.New(*urlAuthn, *saTokenPath)
	dispatchers.SetSeedLoopbackTokenProvider(authnClient.Token)
	if err := setTargetTokens(log, *targetTokensSetting, *urlSelf, *tokenAudienceName, authnClient); err != nil {
		// log-ctx-waiver: boot: process start, before a context exists
		log.Error("invalid target tokens (--target-tokens / TARGET_TOKENS)", redact.UpstreamErr(err))
		os.Exit(1)
	}
	// R (composition-resources loopback guard) — install the SAME URL_SELF host
	// on the dispatcher-side ingest belt-and-suspenders check, mirroring
	// api.SetSelfHost below (both derive from the one URL_SELF value).
	dispatchers.SetSelfLoopbackHost(*urlSelf)
	if restactionsapi.SetSelfHost(*urlSelf) {
		log.Info("prewarm seed loopback auth wired (#57)",
			slog.String("url_authn", *urlAuthn),
			slog.String("url_self", *urlSelf),
			slog.String("hint", "seed exchanges its audience=authn SA token for a JWT + appends it on self-loopback /call steps (exact host match)"))
	} else {
		log.Info("prewarm seed self-loopback bearer arm DISABLED (#57)",
			slog.String("url_self", *urlSelf),
			slog.String("hint", "URL_SELF empty/unparseable — the self-loopback bearer-append arm is off; named-endpoint steps follow the pre-#57 gate"))
	}

	// OTel observability (ADDITIVE + default-OFF). Both Setup calls are
	// no-ops unless tracing/metrics resolve to enabled: the OTEL_ENABLED
	// master switch turns both on, and OTEL_TRACING_ENABLED /
	// OTEL_METRICS_ENABLED (each defaulting to OTEL_ENABLED) gate the
	// per-signal pipelines. With all unset they are false; in the off-path
	// they register nothing (no TracerProvider/MeterProvider,
	// no propagator, no exporter), so the global providers stay no-op and
	// every instrumentation site degrades to zero cost. This does NOT touch
	// the shortid X-Krateo-TraceId correlation id, the stdout->otel_logs log
	// pipeline, or the newRequestChain() chain below — OTel
	// coexists with all three. endTelemetry (deferred below) flushes the
	// pipelines on graceful exit; the shutdowns are no-ops when disabled.
	otelCtx := context.Background()
	// #596: OTel's default error handler uses log.Print, which slog.SetDefault
	// above turns into an INFO record that LOG_LEVEL=warn drops. Installed
	// before any exporter exists so no export failure can be swallowed.
	otelresource.InstallErrorHandler(log)
	traceShutdown, err := tracing.Setup(otelCtx, build)
	if err != nil {
		log.ErrorContext(otelCtx, "otel tracing setup failed", redact.UpstreamErr(err))
	}

	metricShutdown, err := metrics.Setup(otelCtx, build)
	if err != nil {
		log.ErrorContext(otelCtx, "otel metrics setup failed", redact.UpstreamErr(err))
	}

	// D19a — audit logs pipeline. Build the OTLP/HTTP LoggerProvider (same
	// OTEL_ENABLED gate + endpoint contract, same service.name=snowplow
	// Resource as the TracerProvider) so every AuditEvent is a first-class,
	// trace-correlated OTLP LogRecord on the shared otel_logs plane — NOT a
	// stdout JSON blob and NOT a bespoke correlation header. When the gate is
	// off, logging.Setup returns a nil provider and the audit emitter stays a
	// no-op (off-path byte-identical). This is a SEPARATE signal from the
	// existing stdout->otel-daemonset per-call diagnostic log, which is
	// untouched.
	logProvider, logShutdown, err := logging.Setup(otelCtx, build)
	if err != nil {
		log.ErrorContext(otelCtx, "otel logs setup failed", redact.UpstreamErr(err))
	}
	if logProvider != nil {
		// #1291 — the shared writer (github.com/krateo-platformops/audit),
		// declared as the request writer. Built after metrics.Setup, so its
		// krateo.audit.records.incomplete counter is on the real global
		// MeterProvider (OTLP) when metrics are on; /debug/vars mirrors it.
		audit.SetDefault(audit.New(logProvider.Logger(audit.Scope)))
		startAuditNamespaceReader(otelCtx, log)
		audit.SetBindingReader(handlers.CachedBinding)
		audit.SetRoleReader(handlers.CachedRole)
		audit.SetScopeReader(idynamic.KnownScopeForGVR)
	}

	chain := newRequestChain(log)

	// Wire the in-process RA/widget resolver seam (introduced Ship 0.30.123
	// #155 for the /call loopback; the loopback DISPATCH BRANCH was retired
	// 2026-06-22 and the seam repurposed as the in-process resolver behind the
	// DIRECT-APISERVER-PATH + `resolve: true` mechanism). When an api-step's
	// path is a direct apiserver path to a RESTAction/Widget CR with
	// resolve:true, the api resolver invokes this IN-PROCESS instead of issuing
	// an HTTP /call — so a JWT-less / SA-credentialed resolve can complete a
	// referenced-CR resolve the HTTP edge could not.
	//
	// Wired UNCONDITIONALLY at startup (NOT cache-gated): the seam is
	// cache-agnostic, so resolve:true resolves in-process under cache-ON AND
	// cache-OFF alike (Diego Option (ii) — transparent fallback). Under
	// cache-off the seam's objects.Get uses the user's own token and
	// ResolveNestedCall's in-process checkDispatchRBAC self-skips via
	// !cache.Disabled() — the user-token apiserver GET is the RBAC gate. A nil
	// resolver (this wiring skipped — tests only) is the structural fallback:
	// maybeResolveInProcess gate 2 then no-ops to the raw CR. The
	// RESOLVER_INPROCESS_NESTED_CALL flag was retired with the loopback branch;
	// the per-step `resolve` property (default true) is the only gate now.
	// Mirrors the api.resolveOnceFn seam pattern.
	restactionsapi.RegisterNestedCallResolver(dispatchers.ResolveNestedCall)

	// #57 — retired-flag startup audit. PREWARM_ENABLED and
	// RESOLVER_USE_INFORMER were folded into the single CACHE_ENABLED
	// master gate (prewarm + informer-pivot are now implicit-on-cache).
	// A stale value of either name in the env is functionally ignored
	// (the helpers no longer read them); this emits one audit line per
	// retired flag still present — Warn when set to "false" (a silent
	// behavior change: the operator asked for OFF and now gets ON) and
	// Info otherwise (a harmless no-op). Absent keys emit nothing. Placed
	// before the cache banner so the audit reads alongside the cache-mode
	// determination. See cache.AuditRetiredFlags (retired_flags.go).
	cache.AuditRetiredFlags(log)

	// Cache subsystem — Tag 0.30.4 (cache=on activation).
	//
	// When CACHE_ENABLED is unset / false / 0 / no, cache.Disabled()
	// returns true and cache.NewResourceWatcher returns (nil, nil)
	// without instantiating the dynamicinformer factory. No goroutines
	// spawn. Every consumer (objects.Get, dynamic.ListObjects,
	// rbac.UserCan, EvaluateRBAC) checks cache.Disabled() at the top
	// and falls back to the apiserver / SubjectAccessReview path.
	//
	// When CACHE_ENABLED=true:
	//   - the dynamic informer factory is constructed,
	//   - the four Role-Based Access Control GVRs are eagerly
	//     registered (Role, RoleBinding, ClusterRole, ClusterRoleBinding),
	//   - factory.Start() is invoked inside NewResourceWatcher,
	//   - cache.SetGlobal(rw) publishes the watcher for EvaluateRBAC.
	//
	// We then block (with a timeout) on WaitForCacheSync so the first
	// /call dispatched at startup does not race informer LISTs.
	cacheCtx, cacheCancel := context.WithCancel(context.Background())
	defer cacheCancel()
	// 0.30.207 — honor DEBUG on the background path. cacheCtx is a bare
	// context.Background() derivative; unlike the HTTP request path (which
	// runs middleware.RequestLogger → xcontext.WithLogger), it carries NO logger.
	// Every background-resolve site (refresher → resolveAndPopulateL1 →
	// resolver, prewarm walk, discovery refresher) calls
	// xcontext.Logger(ctx), which on a logger-less context falls back to a
	// HARDCODED slog.LevelDebug handler (plumbing/context.Logger) that
	// ignores the DEBUG env var entirely — so the hot L1-refresher loop
	// emits full-dict DEBUG lines even with DEBUG=false. Inject the
	// already-level-configured logger (Info when DEBUG=false, Debug when
	// DEBUG=true) so the background path obeys the flag. WithLogger wraps a
	// non-nil root verbatim (preserving its level), so this changes log
	// LEVEL gating only — never log content.
	cacheCtx = xcontext.BuildContext(cacheCtx, xcontext.WithLogger(log))

	// Named before the cache starts: the routes that check a token from memory
	// ask for it (api.CheckSignInFromMemory).
	cache.SetSecretsNamespace(*authnNS)

	var cacheWatcher *cache.ResourceWatcher
	if !cache.Disabled() {
		rc, rcErr := credhttp.InClusterConfig()
		if rcErr != nil {
			log.WarnContext(cacheCtx, "cache: rest.InClusterConfig failed; staying on apiserver branch",
				redact.UpstreamErr(rcErr))
		} else {
			// #237 A3 — install the reflector-path classifier BEFORE the
			// first client is built. Every informer family descends from this
			// one rest.Config (the dynamic client's streaming and standalone
			// informers, the metadata client, the streaming REST client via
			// rest.CopyConfig, and the secrets / controller-health
			// clientsets), so one wrap attributes all of them. It counts and
			// delegates — one atomic add and a non-allocating path scan; no
			// request modified, no response read.
			//
			// COMPOSED, never assigned: a bare assignment would silently drop
			// any wrapper already on the config.
			rc.WrapTransport = transport.Wrappers(rc.WrapTransport, cache.ReflectorPathWrapper())

			// #574 — probe ONCE whether the apiserver will accept an impersonated
			// dial from our ServiceAccount, and record it for the refresher.
			//
			// WHY A PROBE AND NOT A TRY/FALL-BACK: the RBAC grant ships in the
			// installer chart while this code ships in snowplow, and they roll
			// independently. If the code lands first, every impersonated read 403s
			// and background refresh stops ENTIRELY — strictly worse than the
			// partial failure it replaces. Probing once makes the rollout order
			// irrelevant, and the WARN below makes a missing grant LOUD rather than
			// silently refreshing nothing (the failure mode that let a comparable
			// bug run for days elsewhere in this platform).
			//
			// #608 — `users` alone decides whether impersonation is on at all, but a
			// cohort's dial also carries its GROUPS (and a ServiceAccount username
			// is authorised as `serviceaccounts`). Those are allowlisted by
			// resourceNames, so no single review answers for every cohort: the
			// refresher asks per principal (cache.PermittedImpersonatingRESTConfig,
			// memoized, invalidated by the RBAC snapshot generation) and a cohort
			// with a refused principal keeps the re-gated SA transport. The probe
			// still asks the kind-wide question for groups and serviceaccounts so the
			// startup log and snowplow_impersonation_probe say truthfully whether
			// grouped cohorts can be impersonated at all, instead of "granted" on
			// the strength of `users` alone (the 1.12.43 state on 057).
			cache.SetImpersonationAvailable(func() bool {
				reviewer, revErr := cache.NewSSARImpersonationReviewer(rc)
				if revErr != nil {
					log.WarnContext(cacheCtx, "cache: #574 impersonation probe could not build a clientset; refresher keeps the SA transport",
						redact.UpstreamErr(revErr))
					return false
				}
				usersOK, ssarErr := reviewer(cacheCtx, cache.ImpersonateResourceUsers, "", "")
				if ssarErr != nil {
					log.WarnContext(cacheCtx, "cache: #574 impersonation probe failed; refresher keeps the SA transport",
						redact.UpstreamErr(ssarErr))
					return false
				}
				if !usersOK {
					log.WarnContext(cacheCtx, "cache: #574 impersonation NOT granted — the refresher keeps dialling as snowplow's ServiceAccount, "+
						"so background refreshes for a per-user cohort stay re-gated and continue to fail closed",
						slog.String("needed", "impersonate on users (and allowlisted groups) in snowplow's ClusterRole"),
						slog.String("effect", "pre-#574 behaviour; this is a MISSING RBAC GRANT, not a code fault"))
					return false
				}
				// Installed only once users is granted: with impersonation off the
				// per-cohort check is never reached.
				cache.SetImpersonationReviewer(reviewer)
				groupsAll, gErr := reviewer(cacheCtx, cache.ImpersonateResourceGroups, "", "")
				sasAll, sErr := reviewer(cacheCtx, cache.ImpersonateResourceServiceAccounts, "", "")
				cache.SetImpersonationProbeResult(true, gErr == nil && groupsAll, sErr == nil && sasAll)
				switch {
				case gErr != nil || sErr != nil:
					// One line per failed probe: an error has the one key, err (#1688).
					if gErr != nil {
						log.WarnContext(cacheCtx, "cache: #574 impersonation granted for users; the groups probe FAILED — "+
							"each cohort is checked on its first refresh and falls back to the re-gated SA transport if refused",
							redact.UpstreamErr(gErr))
					}
					if sErr != nil {
						log.WarnContext(cacheCtx, "cache: #574 impersonation granted for users; the serviceaccounts probe FAILED — "+
							"each cohort is checked on its first refresh and falls back to the re-gated SA transport if refused",
							redact.UpstreamErr(sErr))
					}
				case !groupsAll:
					log.WarnContext(cacheCtx, "cache: #574 impersonation granted for users only — groups are NOT granted for every name. "+
						"A cohort whose groups are not all in rbac.impersonateGroups is refreshed over snowplow's ServiceAccount "+
						"with the re-gate instead of as the cohort (#608); read snowplow_impersonation{stat=impersonation_fallback_sa}",
						slog.String("placeholder", cache.CohortPlaceholderUsername),
						slog.Bool("serviceaccounts_all_names", sasAll),
						slog.String("needed", "the cohorts' groups in the chart value rbac.impersonateGroups"))
				default:
					log.Info("cache: #574 impersonation granted for users and every group — the refresher reads as each cell's cohort",
						slog.String("placeholder", cache.CohortPlaceholderUsername),
						slog.Bool("serviceaccounts_all_names", sasAll))
				}
				return true
			}())

			dynCli, dynErr := credhttp.Dynamic(rc)
			if dynErr != nil {
				log.WarnContext(cacheCtx, "cache: dynamic.NewForConfig failed; staying on apiserver branch",
					redact.UpstreamErr(dynErr))
			} else {
				w, wErr := cache.NewResourceWatcher(cacheCtx, dynCli)
				if wErr != nil {
					log.WarnContext(cacheCtx, "cache: NewResourceWatcher failed; staying on apiserver branch",
						redact.UpstreamErr(wErr))
				} else {
					cacheWatcher = w
					cache.SetGlobal(w)

					// Ship 0.30.233 — wire the SA *rest.Config as a
					// process singleton so the CRD-ADD discovery
					// side-effect (crd_discovery_side_effect.go) can
					// invoke DiscoverGroupResources without a per-call
					// ctx. The informer processor goroutine has no
					// InternalRESTConfigFromContext attached; the
					// singleton is the bridge between the informer
					// event surface and the discovery API. Mirrors the
					// SetGlobal pattern above — single set at startup,
					// idempotent, soft-fails to walker-only discovery
					// if ever unset.
					cache.SetProcessSARestConfig(rc)

					// Task #322 (#318-R2) Commit 1 — wire the SA-singleton
					// cached-discovery invalidation callback so the
					// CRD-lifecycle bridge (crd_discovery_side_effect.go)
					// can invalidate the dynamic-package discovery
					// singleton AFTER DiscoverGroupResources / teardown
					// without an import cycle (cache is below dynamic).
					// Same set-once-at-startup lifecycle as
					// SetProcessSARestConfig above; soft no-op if unset.
					cache.SetSADiscoveryInvalidator(idynamic.InvalidateSADiscovery)

					// Task #323 (#318-R2 Commit 2-B) — wire the per-GVR
					// compiled-CRD-schema memo reset callback so the SAME
					// CRD-lifecycle bridge resets the schema memo in lockstep
					// with the SA-discovery cache (fired right after
					// invalidateSADiscovery in triggerCRDDiscovery/Delete).
					// Same set-once-at-startup lifecycle; soft no-op if unset.
					// crds/schema is above cache in the import graph, so the
					// trampoline lives in cache and main.go injects the impl.
					cache.SetCRDSchemaInvalidator(crdschema.InvalidateCRDSchemaMemo)

					// Ship 0.30.122 R4 Lever 1: wire the in-cluster
					// *rest.Config so the composition GVR's streaming
					// ListWatch can issue raw paged-LIST HTTP requests and
					// stream the response body item-by-item (the dynamic
					// client only returns a fully-materialised list). Same
					// post-construction wiring pattern as SetMetadataClient.
					// When unset the composition GVR falls back to the
					// standard NewFilteredDynamicInformer.
					w.SetRESTConfig(rc)

					// §0.30.93 (Revision 18): wire the metadata client
					// for the metadata-only informer routing path.
					// Composition GVRs (~50K objects at production
					// scale) take this path to stay within the 1.8 GiB
					// RSS budget; RBAC GVRs and customer CRDs without
					// the `krateo.io/cache-mode: metadata` annotation
					// continue on the dynamic full-informer path.
					//
					// Failure to construct the metadata client leaves
					// rw.metaClient == nil — `EnsureResourceType` then
					// emits `cache.lazy_register.metadata_only_unwired`
					// for every Composition GVR touch (loud SRE signal
					// without crash-looping the pod).
					metaCli, metaErr := credhttp.Metadata(rc)
					if metaErr != nil {
						log.WarnContext(cacheCtx, "cache: metadata.NewForConfig failed; metadata-only routing offline (full-informer fallback)",
							redact.UpstreamErr(metaErr))
					} else {
						w.SetMetadataClient(metaCli)
					}

					// 0.30.98 Tag A: wire the discovery client for the
					// four-conjunct servability gate's conjunct 4
					// (resourceTypeConfirmed — the S4 fix). We use a RAW
					// (uncached) discovery.DiscoveryClient deliberately:
					// the discovery-refresh ticker MUST observe a
					// post-startup CRD's group/version transitioning from
					// un-served to served, and a memcache-backed client
					// would mask that transition until an explicit
					// Invalidate(). The ticker calls
					// ServerResourcesForGroupVersion once per ~30s per
					// registered group/version (deduped) — negligible
					// apiserver load.
					//
					// Failure to construct the discovery client leaves
					// rw.disco == nil; resourceTypeConfirmedLocked then
					// defaults to true (the pivot keeps its pre-0.30.98
					// HasSynced-only behaviour). The S4 fix is degraded
					// but not crash-looping — a loud WARN flags it.
					discoCli, discoErr := credhttp.Discovery(rc)
					if discoErr != nil {
						log.WarnContext(cacheCtx, "cache: discovery.NewDiscoveryClientForConfig failed; resource-type confirmation offline (S4 gate degrades to HasSynced-only)",
							redact.UpstreamErr(discoErr))
					} else {
						w.SetDiscoveryClient(discoCli)
						// Launch the ~30s discovery-refresh ticker. It
						// primes confirmation once immediately, then
						// re-confirms every registered GVR's resource
						// type on each tick — flipping post-startup CRDs
						// unconfirmed->confirmed and clearing watchBroken
						// on a successful relist. Bound by cacheCtx +
						// rw.stopCh.
						w.StartDiscoveryRefresher(cacheCtx)
					}

					// §0.30.93 annotation discovery: one apiextensions
					// LIST at startup to find CRDs carrying
					// `krateo.io/cache-mode: metadata`. Bounded by
					// 30 s; soft-fail (annotation set stays empty, the
					// static seed in `internal/cache/cache_mode.go`
					// still routes Composition GVRs to metadata-only).
					discoCtx, discoCancel := context.WithTimeout(cacheCtx, 30*time.Second)
					cache.DiscoverMetadataOnlyAnnotations(discoCtx, rc)
					discoCancel()

					// 0.30.8: wire the L1 resolved-output cache refresher.
					// Order matters: register dispatcher handlers BEFORE
					// StartRefresher so the worker pool sees them on
					// first dequeue, and BEFORE the watcher starts
					// emitting UPDATE events (which it already may be
					// doing — NewResourceWatcher calls factory.Start
					// internally for the RBAC GVRs). Idempotent on
					// duplicate calls.
					//
					// 0.30.113 Part B: pass the in-cluster *rest.Config as
					// the background-refresh SA transport — a refresh has
					// no live per-user token; the widget resolver needs an
					// apiserver client-config on the context.
					dispatchers.RegisterRefreshHandlers(rc)
					// Ship 2 Stage 2.5 / 0.30.248 (Fix v2 engine ctx
					// decoupling). The prewarm engine worker reads this
					// ctx as its long-lived runtime — it stops only on
					// process shutdown, so post-boot
					// scopeKindGVRDiscovered enqueues (from
					// cache.DiscoverGroupResources's `if added` branch)
					// are actually consumed. Pre-Fix-v2 the worker
					// inherited the boot-seed goroutine's bounded ctx
					// and died at boot-done, leaving post-boot enqueues
					// unprocessed (Trace v2 §1.5).
					//
					// MUST be wired BEFORE Phase1Warmup runs (line 594
					// below — Phase1Warmup's engineSeed closure reads
					// engineProcessCtx). Mirrors cache.StartRefresher's
					// cacheCtx-as-process-lifetime pattern (line 320).
					dispatchers.SetEngineProcessContext(cacheCtx)
					// BOOT-RACE-TOLERANT prewarm (shape A,
					// docs/prewarm-boot-race-tolerant-2026-07-03.md §2.2).
					// Register the single-object config-vars ConfigMap
					// informer on the PROCESS-LIFETIME cacheCtx (NOT p1Ctx),
					// coherent with SetEngineProcessContext just above: its
					// AddFunc/UpdateFunc enqueue a scopeKindBoot re-drive on
					// the SAME engine singleton the boot seed starts, so a
					// frontend that creates the *-config-vars ConfigMap AFTER
					// snowplow booted (fresh install, inverted order) drives
					// the prewarm walk the instant the ConfigMap lands —
					// before OR after the readiness backstop, zero restart.
					// enqueueScope is safe before the worker starts (it
					// populates the bounded dedup queue; the worker drains it
					// on StartPrewarmEngine inside Phase1Warmup's engineSeed).
					// Gated on the engine posture (#341: PREWARM_ENGINE_ENABLED
					// =true is the production posture) — the enqueue is
					// meaningless without the engine that processes boot scopes.
					if cache.PrewarmEnabled() && dispatchers.PrewarmEngineEnabled() {
						dispatchers.StartConfigVarsWatch(cacheCtx, rc, *authnNS)
						// #102 c1 — the TTL-cadenced quiet-page keep-warm sweep.
						// Anchored to the PROCESS-LIFETIME cacheCtx (same as the
						// config-vars watch + engine worker) so the ticker fires
						// for the pod lifetime. It enqueues a scopeKindKeepwarm on
						// the SAME engine singleton at TTL×3/4, re-seeding rank-1's
						// cells before they lazy-expire. Gated identically (the
						// sweep is meaningless without the engine that processes it).
						dispatchers.StartKeepwarmSweep(cacheCtx)
					}
					// Ship #98 / 0.30.215, #1571 — wire the customer
					// signal BEFORE StartRefresher so the worker pool sees
					// it on its first processNext: the count of customer
					// requests in flight (the refresher admits work while
					// customers + running refreshes fit within GOMAXPROCS)
					// and the bracket's end-of-request wake. Cache-off is a
					// no-op (StartRefresher returns early). The hooks are
					// the ONE seam between cache and dispatchers; cache
					// cannot import dispatchers (cycle).
					dispatchers.InstallRefresherCustomerSignal()
					cache.StartRefresher(cacheCtx)
					// 1.12.6 C3 — the sampled reconcile audit: every
					// DEPS_RECONCILE_PERIOD_SECONDS it samples
					// DEPS_RECONCILE_SAMPLE resident L1 entries, probes each
					// self coordinate against the informer indexer and hands
					// every ABSENT one to the dep-event worker — the safety
					// net under the event pipeline (a lost DELETE is caught
					// within ~TTL/2 instead of TTL). Cache-off / period 0 is
					// a no-op inside the Start fn. Process-lifetime cacheCtx.
					cache.StartDepsReconcile(cacheCtx)
					// #237 B — store verification. The reconcile audit above
					// compares L1 against the informer indexer, i.e. against
					// the layer under suspicion, and acts only on ABSENCE: a
					// present-but-stale object is skipped before any field is
					// compared, which is why the #237 capture read divergent:0
					// with the defect active. This compares the INDEXER
					// against the authoritative object set — on every snapshot
					// for free, and on a deadline for GVRs whose watch only
					// ever recycles and therefore never snapshot. Cache-off is
					// a no-op inside the Start fn. Process-lifetime cacheCtx.
					cache.StartStoreVerification(cacheCtx)
					// Ship #91 / 0.30.211 — Lever C async invalidator worker.
					// Bounded queue, drop-on-full. Receives raKey enqueues
					// from the deps refresh hook for stuck-false memo
					// invalidation. NOT on the refresher workqueue
					// (feedback_refresher_populate_amplification). Cache-off
					// is a no-op inside the Start fn.
					cache.StartSliceabilityReverifier(cacheCtx)

					// Wait for the informers' initial LISTs before Phase 1, so
					// its walk is not racing the initial sync. Bounded at 60 s:
					// on timeout boot continues. This bounds boot, never
					// readiness (#1231): /readyz stays 503 until the RBAC
					// snapshot is complete (cache.RBACReadiness), however long
					// that takes. The WARN names the RBAC informers still
					// listing, so a stalled sync says where it is stuck.
					syncCtx, syncCancel := context.WithTimeout(cacheCtx, 60*time.Second)
					if err := w.WaitForCacheSync(syncCtx, 60*time.Second); err != nil {
						log.WarnContext(syncCtx, "cache: initial WaitForCacheSync incomplete after 60s; boot continues, and /readyz stays NotReady until every RBAC informer has synced",
							redact.UpstreamErr(err),
							slog.Any("unsynced_rbac_informers", cache.UnsyncedRBACInformers()))
					} else {
						log.Info("cache: RBAC informers fully synced")
					}
					syncCancel()

					// Ship 0.30.189 — sentinel-collision sanity check.
					// `groupOnlyCohortSentinel` ("system:cohort:group-only:v1")
					// is the synthetic identity used to normalise the
					// authenticated-group-only cohort so the PIP seed and
					// the request-time dispatcher hash to the same L1
					// cell. Invariant: CRBsByUser[sentinel] == ∅ and
					// RBsByUserByNS[ns][sentinel] == ∅ for all ns. A real
					// User-kind subject literally named that string would
					// break the invariant (the sentinel would gain real
					// bindings → group-only cohort would leak admin-like
					// access at hash time). Standard k8s admission
					// rejects `system:*` user names; this check guards
					// against misconfigured clusters / test fixtures by
					// failing loud at boot rather than silently at
					// request time.
					if snap := cache.LiveRBACSnapshot(); snap != nil {
						const sentinel = "system:cohort:group-only:v1"
						if n := len(snap.CRBsByUser[sentinel]); n > 0 {
							log.ErrorContext(syncCtx, "cache: sentinel collision — a ClusterRoleBinding has subject Name="+sentinel,
								slog.Int("crb_count", n),
								slog.String("hint", "rename the offending subject or change groupOnlyCohortSentinel; sentinel must be unique"),
							)
							os.Exit(1)
						}
						for ns, byUser := range snap.RBsByUserByNS {
							if n := len(byUser[sentinel]); n > 0 {
								log.ErrorContext(syncCtx, "cache: sentinel collision — a RoleBinding has subject Name="+sentinel,
									slog.String("namespace", ns),
									slog.Int("rb_count", n),
									slog.String("hint", "rename the offending subject or change groupOnlyCohortSentinel; sentinel must be unique"),
								)
								os.Exit(1)
							}
						}
					}

					// Ship D.2 (0.30.143) — F-3 cache. Start the
					// AUTHN_NAMESPACE-scoped Secrets informer so the
					// per-user `<user>-clientconfig` lookup the
					// resolver mapper runs (endpoints.go:67) is
					// served from in-process instead of the
					// apiserver. Soft-fail by design — a wiring error
					// leaves the cache inert and the resolver mapper
					// falls back to plumbing's endpoints.FromSecret
					// (the pre-D.2 path).
					//
					// AUTHN_NAMESPACE empty → no-op (production sets
					// it via the chart values; dev/test may leave
					// blank). AssertSecretsInformerWired runs after
					// to surface the misconfiguration.
					if *authnNS != "" {
						if err := cache.StartSecretsInformer(cacheCtx, rc, *authnNS); err != nil {
							log.WarnContext(syncCtx, "cache: StartSecretsInformer failed; F-3 cache offline (upstream fallback)",
								slog.String("authn_ns", *authnNS),
								redact.UpstreamErr(err))
						}
					}
					cache.AssertSecretsInformerWired()

					// Ship Resilience-1 (0.30.162) — upstream-controller
					// health watch surface. Default scope is
					// krateo-system; multi-namespace via comma-
					// separated chart override. Soft-fail by design —
					// wiring errors leave the gauges publishing empty
					// maps and the rest of snowplow runs byte-
					// identical to pre-Resilience-1. CACHE_ENABLED=false
					// has already short-circuited inside Start (no
					// goroutine, no client built) — this whole block
					// only runs when cache is on.
					controllerHealthNamespaces := splitCommaList(*controllerHealthNS)
					if err := cache.StartControllerHealthInformer(cacheCtx, rc, controllerHealthNamespaces); err != nil {
						log.WarnContext(syncCtx, "cache: StartControllerHealthInformer failed; Resilience-1 gauges offline",
							redact.UpstreamErr(err))
					}

					// Tag 0.30.6 binding: walk every RestAction in the
					// cluster, derive the GVR set referenced by
					// spec.api[*].path, and eager-register the lot.
					// Bound by STARTUP_TIMEOUT_SECONDS (default 120);
					// fan-in by STARTUP_INFORMER_FANIN (default 8).
					// Soft failure: log + continue; the lazy fallback
					// in AddResourceType handles the gap.
					//
					// As of 2026-05-13 post-mortem (tag 0.30.61): gated off
					// by default because no consumer reads from the
					// eagerly-registered informers at this tag — the
					// resolver still calls apiserver directly, so eager
					// registration is pure apiserver pressure. Bench at
					// 0.30.6 showed 3× S7/S8 convergence regression + new
					// S6b VERIFY TIMEOUT vs 0.30.5. Re-enable when
					// resolver-cache wiring lands. Set
					// EAGER_REGISTER_ENABLED=true to opt-in (will cause
					// apiserver pressure at 50K scale per bench data;
					// see project_regression_journal.md 2026-05-13).
					//
					// The inventory walker (inventory.go), eager.go, and
					// the watcher.go eagerSet plumbing are intentionally
					// preserved as dormant library code.
					if os.Getenv("EAGER_REGISTER_ENABLED") == "true" {
						log.Info("eager-register: enabled via EAGER_REGISTER_ENABLED=true",
							slog.String("subsystem", "cache"))
						fanin := env.Int("STARTUP_INFORMER_FANIN", 8)
						startupTimeout := time.Duration(env.Int("STARTUP_TIMEOUT_SECONDS", 120)) * time.Second
						invCtx, invCancel := context.WithTimeout(cacheCtx, startupTimeout)
						inv, invErr := cache.CollectResourceTypesFromRestActions(invCtx, dynCli)
						if invErr != nil {
							log.WarnContext(invCtx, "cache: RestAction inventory walk failed; falling through to lazy registration",
								redact.UpstreamErr(invErr))
							// Mark eager-done with an empty set so any
							// post-startup AddResourceType is treated as
							// expected-lazy (no WARN spam).
							w.MarkEagerSet([]schema.GroupVersionResource{})
						} else {
							n, regErr := cache.EagerRegisterAll(invCtx, w, inv, fanin, startupTimeout)
							if regErr != nil {
								log.WarnContext(invCtx, "cache: eager registration WaitForCacheSync incomplete",
									slog.Int("resource_types", n),
									redact.UpstreamErr(regErr))
							}
							w.MarkEagerSet(inv)
						}
						invCancel()
					} else {
						// 0.30.9 Sub-scope B (Revision 17): lazy
						// registration of resolver-touched GVRs is
						// the production default for DELETE-evict.
						// The dispatcher hot path calls
						// cache.Global().EnsureResourceType(gvr) on
						// every dep-edge record, so the informer
						// (and the watcher.go UpdateFunc/DeleteFunc
						// handlers) comes online on first touch.
						// EAGER_REGISTER_ENABLED=true remains
						// available as an OPTIONAL warm-start knob
						// for bench/large-customer scenarios that
						// want cold-zero on the first request; the
						// cost is a startup memory burst (OOM'd at
						// 50K bench scale on 0.30.8 — see
						// project_regression_journal.md 2026-05-13).
						log.Info("eager-register: disabled (default); lazy-register-on-resolver-touch provides DELETE-evict",
							slog.String("subsystem", "cache"),
							slog.String("rationale", "0.30.9 Sub-scope B: informers wired on first dep-record via EnsureResourceType; bounded memory at production scale"),
							slog.String("override_hint", "set EAGER_REGISTER_ENABLED=true for warm-start (bench-only; costs startup memory)"),
						)
						// Mark eager-done with an empty set so any
						// post-startup AddResourceType is treated as
						// expected-lazy (no WARN spam from the eagerSet
						// gate in watcher.AddResourceType).
						w.MarkEagerSet([]schema.GroupVersionResource{})

						// 0.30.99 Tag B — startup navigation GVR-walk.
						//
						// #130 1.7.5 — IMPLICIT-ON under CACHE_ENABLED. We are
						// inside the !cache.Disabled() branch, so the cache
						// subsystem is on and the walk now runs by DEFAULT here;
						// only an explicit PREWARM_REGISTER_ENABLED=false opts
						// out (emergency lever). This INVERTS the pre-1.7.5
						// default-OFF gate. resolvePrewarmRegisterDefault encodes
						// the contract (unset/"true"/other => ON, "false" => OFF)
						// and is unit-tested. Not in the chart configmap: absent
						// now means ON (was OFF).
						//
						// Why implicit-on is safe (TRACED — supersedes the
						// obsolete default-OFF "no-consumer QPS / OOM" rationale,
						// which was falsified; the walk is NOT the "same 58 GVRs"):
						//
						//   - The walk registers ONLY the STATIC (non-JQ-templated)
						//     inventory GVR subset. Every composition.krateo.io path
						//     is JQ-templated and is REJECTED by the ${-guard in
						//     ParseAPIServerPathToGVR (inventory.go:171) — so the
						//     walk CANNOT register composition GVRs. Its incremental
						//     footprint is the trivial static/CRD-meta GVR class.
						//   - The composition informers (the OOM-relevant mass at
						//     50K) are registered LAZILY via the
						//     DiscoverGroupResources / EnsureResourceType hook on the
						//     resolver inner-call path (resolve.go) REGARDLESS of
						//     this flag. Flipping it neither adds nor removes them,
						//     so it does not touch the 0.30.8/0.30.92 OOM surface.
						//   - A consumer now EXISTS for the walk-registered
						//     informers: the #130 F1 confirm-prime + the
						//     informer-serve branch + the Phase 1 seed read them.
						//     The 0.30.61 "no consumer reads the eagerly-registered
						//     informers" regression the default-OFF gate guarded
						//     against no longer applies (pivot is implicit-on-cache,
						//     #57).
						if resolvePrewarmRegisterDefault(os.Getenv("PREWARM_REGISTER_ENABLED")) {
							log.Info("prewarm-register: enabled (implicit-on under CACHE_ENABLED; set PREWARM_REGISTER_ENABLED=false to opt out)",
								slog.String("subsystem", "cache"),
								slog.String("hint", "startup navigation GVR-walk active; registers the STATIC (non-${-templated) inventory GVR subset only — composition GVRs arrive lazily via the resolver DiscoverGroupResources hook regardless of this flag"),
							)
							// Soft failure: a LIST error is logged +
							// ignored — the lazy register-on-navigation
							// fallback still covers every GVR on first
							// request. Bound by a fresh timeout so a
							// stalled apiserver cannot wedge boot.
							pwCtx, pwCancel := context.WithTimeout(cacheCtx,
								time.Duration(env.Int("STARTUP_TIMEOUT_SECONDS", 120))*time.Second)
							reg, present, pwErr := w.PrewarmRegisterFromNavigation(pwCtx, dynCli)
							pwCancel()
							if pwErr != nil {
								log.WarnContext(pwCtx, "cache: startup navigation GVR-walk incomplete; lazy register-on-navigation covers the gap",
									redact.UpstreamErr(pwErr))
							} else {
								log.Info("cache: startup navigation GVR-walk done",
									slog.String("subsystem", "cache"),
									slog.Int("registered", reg),
									slog.Int("already_present", present))
							}
						} else {
							log.Info("prewarm-register: disabled via explicit PREWARM_REGISTER_ENABLED=false opt-out",
								slog.String("subsystem", "cache"),
								slog.String("rationale", "explicit emergency opt-out (PREWARM_REGISTER_ENABLED=false); the walk registers only the static non-${-templated inventory GVR subset — composition informers still arrive lazily via the resolver DiscoverGroupResources hook, so this opt-out does NOT change the composition-informer footprint"),
							)
						}

						// 0.30.102 Tag B — Phase 1 SA-credentialed
						// resolution walk + CRD-watch + probe-gated
						// readiness. #57: implicit-on-cache —
						// cache.PrewarmEnabled() now folds to
						// !cache.Disabled(), so reaching here (inside the
						// !cache.Disabled() block) it is always true; the
						// standalone PREWARM_ENABLED flag was retired.
						// Distinct from the 0.30.99
						// PREWARM_REGISTER_ENABLED GVR-walk above: Tag B
						// resolves the navigation roots the frontend
						// ConfigMap names, under SA identity
						// (discovering GVRs by
						// resolution, not from a configured list) and
						// BLOCKS readiness on every navigated informer
						// reaching HasSynced.
						//
						// Phase1Warmup BLOCKS on the informer sync
						// barrier, so it runs on its own goroutine — the
						// HTTP server (incl. /readyz) must come up while
						// Phase 1 is still warming so the readinessProbe
						// observes 503 during warmup. The goroutine's
						// lifecycle is bounded by both the derived timeout
						// context AND cacheCtx; it terminates when
						// Phase1Warmup returns.
						//
						// When the cache subsystem is OFF, prewarm is
						// implicit-off: this branch is unreachable (the
						// enclosing !cache.Disabled() guard) and the
						// readiness safety-net below calls
						// cache.MarkPhase1Done() immediately — /readyz
						// then returns 200 from the first probe (no-op
						// gate; transparent cache-off fallback).
						if cache.PrewarmEnabled() {
							log.Info("prewarm: Phase 1 startup warmup enabled (implicit-on-cache, #57)",
								slog.String("subsystem", "cache"),
								slog.String("hint", "SA-credentialed navigation-root resolution walk + CRD-watch; /readyz gates on Phase1Done"),
							)
							// PHASE1_TIMEOUT_SECONDS bounds the whole walk +
							// sync barrier. Default 900s — aligned with the
							// chart's startupProbe budget (failureThreshold
							// 90 * periodSeconds 10). A separate knob from
							// STARTUP_TIMEOUT_SECONDS (120s) because Phase 1
							// resolves the full navigation surface and may
							// legitimately take minutes at production scale.
							phase1Timeout := time.Duration(env.Int("PHASE1_TIMEOUT_SECONDS", 900)) * time.Second
							go func() {
								p1Ctx, p1Cancel := context.WithTimeout(cacheCtx, phase1Timeout)
								defer p1Cancel()
								if err := dispatchers.Phase1Warmup(p1Ctx, rc, *authnNS); err != nil {
									log.WarnContext(p1Ctx, "cache: Phase 1 startup warmup incomplete",
										slog.String("subsystem", "cache"),
										redact.UpstreamErr(err))
								}
								// Phase1Warmup always calls
								// cache.MarkPhase1Done internally before it
								// returns, on EVERY return including the
								// pre-walk aborts (#401: a missing SA endpoint
								// releases Ready-degraded) — /readyz is now 200.
							}()
						} else {
							// #57: PrewarmEnabled() is implicit-on-cache, so
							// inside this !cache.Disabled() block it is always
							// true — this else is defensively retained (the
							// gate symbol is preserved) but unreachable under
							// cache-on. The cache-off no-op path lives in the
							// readiness safety-net below.
							log.Info("prewarm: Phase 1 startup warmup not scheduled",
								slog.String("subsystem", "cache"),
								slog.String("rationale", "prewarm is implicit-on-cache (#57); the cache-off no-op flips Phase1Done via the readiness safety-net"),
							)
							// Nothing to warm — flip the readiness gate now
							// so /readyz is an immediate-200 no-op. #397:
							// record the none-configured readiness exit first.
							dispatchers.RecordPhase1ReadinessExitNoSeed()
							cache.MarkPhase1Done()
						}
					}
				}
			}
		}
	} else {
		// 0.30.71 — "true cache-off" diagnostic mode.
		//
		// CACHE_ENABLED=false unconditionally disables the L1
		// resolved-output cache, the typed-RBAC indexer, and the
		// informer factory. We still construct a passthrough
		// ResourceWatcher (when in-cluster config is available) so
		// the watcher API stays callable; every Get/List call routes
		// to apiserver via the dynamic client. NewResourceWatcher
		// emits the loud WARN diagnostic-mode banner so operators
		// see immediately that ALL caching is off.
		//
		// When in-cluster config or dynamic.NewForConfig fails (e.g.
		// running outside a cluster for unit tests), we fall back to
		// the pre-0.30.71 nil-watcher shape — consumers nil-check
		// cache.Global() and take their own apiserver branch.
		rc, rcErr := credhttp.InClusterConfig()
		if rcErr != nil {
			log.Info("cache: rest.InClusterConfig unavailable in disabled mode; watcher will be nil",
				redact.UpstreamErr(rcErr))
			_, _ = cache.NewResourceWatcher(cacheCtx, nil)
		} else {
			dynCli, dynErr := credhttp.Dynamic(rc)
			if dynErr != nil {
				log.WarnContext(cacheCtx, "cache: dynamic.NewForConfig failed in disabled mode; watcher will be nil",
					redact.UpstreamErr(dynErr))
				_, _ = cache.NewResourceWatcher(cacheCtx, nil)
			} else {
				w, wErr := cache.NewResourceWatcher(cacheCtx, dynCli)
				if wErr != nil {
					log.WarnContext(cacheCtx, "cache: NewResourceWatcher failed in disabled mode; watcher will be nil",
						redact.UpstreamErr(wErr))
				} else if w != nil {
					cacheWatcher = w
					cache.SetGlobal(w)
				}
			}
		}
	}
	defer func() {
		if cacheWatcher != nil {
			cacheWatcher.Stop()
			cache.SetGlobal(nil)
		}
	}()
	// Deferred after the watcher's Stop, so it runs before it: Stop waits for the
	// informers without a deadline, and the records must not wait for that. Stop itself
	// makes no record: it waits only for goroutines of the cache package, and records come
	// from the handlers and from the write stages of a request (restactions/api
	// stageRecorded), never from a background refresh. A request that outlived its 30
	// seconds can still finish during Stop; its record comes too late to be sent.
	defer endTelemetry(logShutdown, metricShutdown, traceShutdown)

	// 0.30.102 Tag B — readiness-gate safety net. The Tag B block above
	// flips the Phase1Done gate (immediately when prewarm is off, or
	// asynchronously at the tail of Phase1Warmup when on). #57: prewarm is
	// implicit-on-cache, so "prewarm off" == cache off. Several startup
	// paths bypass that block entirely: CACHE_ENABLED=false (diagnostic
	// passthrough) or a cache-setup failure (nil watcher). On any such
	// path there is nothing to warm, so /readyz must still return 200.
	// When the cache subsystem is ON AND a watcher exists, the Phase1Warmup
	// goroutine owns the flip — do NOT pre-flip here, or the
	// premature-Ready invariant breaks.
	//
	// 0.30.153 — the three-disjunct invariant is encoded in
	// cache.ShouldFlipPhase1DoneOnStartup so the cache-off case
	// (CACHE_ENABLED=false + non-nil passthrough watcher) is covered. The
	// prior 2-disjunct condition missed that case; pod was stuck
	// `{"status":"warming","phase1Done":false}` forever, Service endpoints
	// empty, snowplow LB unroutable. #57 preserves the 3-arg signature
	// (cache.PrewarmEnabled() folds to !Disabled(), so the middle disjunct
	// now equals the first) — the named helper is the regression's encoded
	// falsifier.
	if cache.ShouldFlipPhase1DoneOnStartup(
		!cache.Disabled(),
		cache.PrewarmEnabled(),
		cacheWatcher == nil,
	) {
		// #397: nothing to warm — record the none-configured readiness exit.
		dispatchers.RecordPhase1ReadinessExitNoSeed()
		cache.MarkPhase1Done()
	}

	mux := http.NewServeMux()
	// #1362: every route goes through routeTable, which refuses a /debug
	// pattern outside registerDebugRoutes (see debug_routes.go).
	routes := newRouteTable(mux)

	// #1334 — every route whose work is authorized by the caller's identity:
	// mountCallerIdentityRoutes (public_identity.go), so the route table that
	// decides which routes accept the public identity is testable.
	mountCallerIdentityRoutes(routes, chain, jwtKeys, *authnNS, newPublicIdentity(*publicIdentityOn), tokenAudience...)

	// The routes that are neither the caller's-identity routes above, the
	// telemetry ingest nor /debug: the spec UI, the probes, /api-info/names,
	// /refreshes and /capabilities (mountServiceRoutes). #1831: every route main
	// mounts goes through one of these named mount functions, so the OpenAPI
	// check (main_openapi_1831_test.go) enumerates exactly the routes served.
	mountServiceRoutes(routes, chain, jwtKeys, tokenAudience...)

	// #1015 — authenticated browser RUM ingest (POST /telemetry/v1/traces).
	// On only under the OTel trace contract with a collector endpoint
	// (rum.CollectorURL); off, the route answers 404. The forwarder's worker
	// runs until main returns.
	rumCtx, rumStop := context.WithCancel(context.Background())
	defer rumStop()
	mountTelemetryRoute(routes, chain, jwtKeys, newRUMIngest(rumCtx, mux), tokenAudience...)
	rum.RegisterExpvar()

	// Ship 0.30.249 / Task #250 Block 2a — register
	// snowplow_rbac_publish_seq (RBAC snapshot publish-sequence counter)
	// here BEFORE the mux mount accepts scrapes. Unconditionally wired
	// (cache mode-agnostic) so the Phase 6 #250 bench S8/S9 inner gate
	// can poll the value under both CACHE_ENABLED=true and =false;
	// under cache-off the value remains 0 and the bench's
	// _wait_rbac_propagation_to_snowplow times out as expected.
	cache.RegisterRBACSnapshotExpvar()
	// #247 — register the per-subject RBAC sub-generation counters next to the
	// global publish-seq above. snowplow_rbac_publish_seq counts snapshot
	// publishes; the L1 key folds the PER-SUBJECT counters, so publish_seq
	// cannot say whether a key rotation touched the reading identity or a
	// disjoint one. Unconditional (cache mode-agnostic) for the same reason the
	// publish-seq key is: a `0` must read as "no rotation", never as "not
	// instrumented".
	cache.RegisterRBACSubGenExpvar()
	// #608 — impersonation capability counters and the startup probe's answers.
	cache.RegisterImpersonationCapabilityExpvar()
	// #247 — the companion pair: how many (Cluster)RoleBinding UPDATE events
	// rotated keys for nothing. onBindingUpdate bumps every subject on every
	// UPDATE with no old-vs-new comparison, and a watch re-establishment
	// redelivers every binding as an OnUpdate, so these two say how much of the
	// rotation above is relist fan-out (same resourceVersion) versus any change
	// that touched no subject and no roleRef (the superset). Unconditional for
	// the same zero-readability reason as the keys above.
	cache.RegisterRBACBindingNoopExpvar()
	// #257 — the role-path companion: how many ClusterRole/Role UPDATEs the skip
	// suppressed (relist same-RV, or a rewrite that changed no rules) + the
	// denominator. Unconditional, same zero-readability reason as the keys above.
	cache.RegisterRBACRoleNoopExpvar()
	// Ship L2 (0.30.253) / Task #291 — register the snapshot authz memo
	// counters (hits/misses/swaps/refused/entries) next to the publish-seq
	// expvar, BEFORE the mux mount accepts scrapes, so the F1/F5 falsifiers
	// can read hit-rate + entry count over /debug/vars. Cache mode-agnostic
	// registration; the memo itself is only populated on the cache=on path.
	rbac.RegisterAuthzMemoExpvar()

	// 1.12.4 §7a — publish the build stamp as an observable. `build` is
	// stamped correctly as of 1.12.3 (the Dockerfile's -X main.build= fix),
	// but it still reaches nothing an operator can read: HealthCheck takes
	// and discards it, and the only other consumers are the three
	// default-OFF OTel Setup calls. So on a cache-on, OTel-off pod there is
	// no way to ask a running snowplow which commit it is.
	//
	// snowplow_build_info is the standard build-info idiom — a constant 1
	// carrying the identity as a label — so a dashboard can pin every other
	// panel to a commit. Registered UNCONDITIONALLY (cache mode-agnostic,
	// like the two publishers above): the build identity is not a cache
	// concept and must be readable under CACHE_ENABLED=false too.
	//
	// Do NOT re-populate /health with this instead: that handler is a
	// deliberate 17-byte static write with zero allocation, hit by the
	// kubelet every 10s.
	registerBuildInfoExpvar(build)
	// The effective GOGC and soft memory limit (and where the limit came
	// from), unconditionally, for the same reason as the build stamp.
	memlimit.PublishExpvar()

	// O-D3 (1.12.3) — the WHOLE /debug/* surface (pprof, vars, servable,
	// apistage, refreshes) is mounted here, every route behind
	// middleware.DebugAuth(jwtKeys) — the same JWT gate #69 put on
	// /debug/refreshes. Before 1.12.3 only /debug/refreshes was gated and the
	// other four were world-readable on the chart's LoadBalancer Service.
	// Extracted into a named registrar (debug_routes.go) so the gating is
	// testable against production wiring — the same shape snowplowCORSOptions
	// uses for the CORS contract. /health + /readyz above stay ANONYMOUS (the
	// kubelet presents no JWT); /swagger/ is unchanged. #1362: every route is
	// also authorized (middleware.DebugAuthz): RBAC `nonResourceURLs` for the
	// JWT's identity, so an authenticated caller without the grant gets 403.
	//
	// MUST come after the expvar publishers registered just above.
	registerDebugRoutes(routes, chain, jwtKeys, tokenAudience...)

	// The signals that start a graceful shutdown: shutdown_signals.go on a
	// server build, shutdown_signals_js.go on js/wasm, which has no SIGHUP.
	ctx, stop := signal.NotifyContext(context.Background(), shutdownSignals...)
	defer stop()

	server := newServer(*port, newServerHandler(mux))

	// #189 — self-adapt the resolved cache's generation-guard tombstone window to
	// THIS server's write deadline (the longest an in-flight resolve can run
	// before the connection is torn down, so the longest a captured generation
	// must stay comparable). No new env knob: the single source is writeTimeout
	// above (feedback_self_adapt_no_magic_env_knobs). Nil-safe when cache is off.
	cache.ResolvedCache().SetTombstoneTTL(writeTimeout)

	// Ship D (0.30.141) — architectural-consistency invariant boot
	// assert. Verifies every /call-class route is wrapped with
	// FallthroughScopeMiddleware. Test mode panics on missing routes;
	// prod logs ERROR + bumps snowplow_assertion_violations_total. The
	// invariant has no kill-switch in prod — a missing route degrades
	// invariant visibility, not service correctness.
	cache.AssertReadPathsScoped()

	go func() {
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.ErrorContext(cacheCtx, "server cannot run",
				slog.String("addr", server.Addr),
				redact.UpstreamErr(err))
		}
	}()

	// Listen for the interrupt signal.
	log.Info("server is ready to handle requests", slog.String("addr", server.Addr))
	<-ctx.Done()

	// Restore default behavior on the interrupt signal and notify user of shutdown.
	stop()
	log.Info("server is shutting down gracefully, press Ctrl+C again to force")

	ctx, cancel := context.WithTimeout(context.Background(), serverShutdownTime)
	defer cancel()

	server.SetKeepAlivesEnabled(false)
	if err := server.Shutdown(ctx); err != nil {
		log.ErrorContext(ctx, "server forced to shutdown", redact.UpstreamErr(err))
	}

	log.Info("server gracefully stopped")
}

// splitCommaList parses a comma-separated env var into a string
// slice, dropping empty entries and trimming whitespace. Used by
// the Ship Resilience-1 wiring (0.30.162) to parse
// CONTROLLER_HEALTH_NAMESPACES into the watch-scope slice. Empty
// input → empty slice (subsystem-defined behavior: the per-
// namespace Deployment + Endpoints watches stay inert; cluster-
// scoped webhook watches still run).
// resolvePrewarmRegisterDefault decides whether the startup navigation
// GVR-walk (PrewarmRegisterFromNavigation) runs, from the raw
// PREWARM_REGISTER_ENABLED env value.
//
// #130 1.7.5 — IMPLICIT-ON under CACHE_ENABLED. The walk is now enabled by
// default whenever the cache subsystem is on; only an EXPLICIT
// PREWARM_REGISTER_ENABLED=false opts out (emergency lever). This is the
// inverse of the pre-1.7.5 default-OFF gate (== "true" to enable). Rationale
// (TRACED, supersedes the obsolete "no-consumer QPS" note that justified
// default-OFF):
//
//   - The walk registers ONLY the STATIC (non-JQ-templated) inventory GVR
//     subset. JQ-templated apiserver paths — every composition.krateo.io path
//     is one — are rejected by the `${`-guard in ParseAPIServerPathToGVR
//     (inventory.go:171), so the walk CANNOT register composition GVRs. Its
//     incremental footprint is bounded to the trivial static/CRD-meta class.
//   - The composition informers (the OOM-relevant mass at 50K) are registered
//     lazily via the DiscoverGroupResources / EnsureResourceType hook on the
//     resolver inner-call path (resolve.go) REGARDLESS of this flag — flipping
//     it neither adds nor removes them.
//   - A consumer now DOES exist for the walk-registered informers: the #130 F1
//     confirm-prime + the informer-serve branch + the Phase 1 seed all read
//     them. The "walk registers informers nobody reads" regression the
//     default-OFF gate guarded against no longer applies.
//
// Contract: only the exact string "false" disables. Empty (unset), "true", and
// any other value all enable — an implicit-on lever with a single explicit
// opt-out. CACHE-off unreachability is enforced by the CALLER (this resolves
// only inside the !cache.Disabled() branch), not here.
func resolvePrewarmRegisterDefault(raw string) bool {
	return raw != "false"
}

// errJWKSRequestTimeoutNotPositive refuses a non-positive
// --jwks-request-timeout / JWT_JWKS_REQUEST_TIMEOUT at startup. The timeout
// bounds every JWKS fetch, and a token validation waits on one, so without a
// bound an authn that accepts the connection and never answers hangs every
// authentication. The default is 5 s.
var errJWKSRequestTimeoutNotPositive = errors.New("--jwks-request-timeout/JWT_JWKS_REQUEST_TIMEOUT must be positive: it bounds every JWKS fetch, and an unbounded one can hang every authentication")

// checkJWKSRequestTimeout is errJWKSRequestTimeoutNotPositive, with the value
// given, when d is not positive.
func checkJWKSRequestTimeout(d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("%w (got %s)", errJWKSRequestTimeoutNotPositive, d)
	}
	return nil
}

// parseLogLevel maps a --log-level / LOG_LEVEL string to a slog.Level for the
// handler's minimum floor (issue #163). Case- and whitespace-insensitive. Any
// unrecognised value — including the empty string and the default "info" —
// resolves to LevelInfo, so a typo never silences logs unexpectedly and the
// default behaviour is byte-identical to pre-#163.
func parseLogLevel(s string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func splitCommaList(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		out = append(out, p)
	}
	return out
}

// startAuditNamespaceReader installs the reader the audit records' preview
// flag is read through (#1291, internal/support/audit/preview.go): a
// metadata-only informer on namespaces over snowplow's own ServiceAccount,
// with a GET for a Namespace it does not hold. Without in-cluster config it
// installs none, and a record of a namespaced target is marked preview: the
// gap is recorded, never guessed.
func startAuditNamespaceReader(ctx context.Context, log *slog.Logger) {
	rc, err := credhttp.InClusterConfig()
	if err != nil {
		log.WarnContext(ctx, "audit: no in-cluster config; records of a namespaced target are marked preview", redact.UpstreamErr(err))
		return
	}
	mc, err := credhttp.Metadata(rc)
	if err != nil {
		log.WarnContext(ctx, "audit: metadata client failed; records of a namespaced target are marked preview", redact.UpstreamErr(err))
		return
	}
	audit.SetNamespaceReader(audit.StartNamespaceReader(ctx, mc))
}

// exportEnv sets each variable for the process, in order, and names the first one it could not
// set: the downstream readers (plumbing's DEBUG tracing, the authn namespace, the jq module path)
// would otherwise run with a stale value and nothing would say so.
func exportEnv(vars [][2]string) error {
	for _, kv := range vars {
		if err := os.Setenv(kv[0], kv[1]); err != nil {
			return fmt.Errorf("cannot set %s for the process: %w", kv[0], err)
		}
	}
	return nil
}
