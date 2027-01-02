package main

import (
	"log/slog"
	"net/http"

	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/server/use"

	"github.com/krateo-platformops/snowplow/docs"
	"github.com/krateo-platformops/snowplow/internal/cache"
	idynamic "github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

// envPublicIdentityEnabled is the #1334 opt-in. The chart renders it from
// publicIdentity.enabled, the same value that ships the impersonate grant, and
// refuses it in values.env so the two cannot disagree.
const envPublicIdentityEnabled = "PUBLIC_IDENTITY_ENABLED"

// newPublicIdentity returns the public identity backed by snowplow's own
// ServiceAccount transport when on, and nil (token-less requests are 401, as
// before #1334) when off.
func newPublicIdentity(on bool) *middleware.PublicIdentity {
	if !on {
		return nil
	}
	slog.Info("public identity enabled: a request with no Authorization header is served as the public identity, by impersonation",
		slog.String("identity_class", middleware.PublicIdentityClass),
		slog.String("needs", "the impersonate grant the chart value publicIdentity.enabled renders"))
	return middleware.NewPublicIdentity(idynamic.ServiceAccountEndpoint, idynamic.ServiceAccountRESTConfig)
}

// mountCallerIdentityRoutes mounts every route that is read with the sign-in of
// GET /call (#1334): those whose work is authorized by the caller's identity, and
// /rbac, /jq, /api-info/names, /capabilities and /swagger/, which answer
// everybody who is signed in alike.
//
// A route needs a token (tokenRequired, the plain UserConfig) unless it is the
// one a public page is read with: GET /call takes tokenOrPublic, UserConfig plus
// the public identity for a request with no Authorization header when public is
// non-nil (the install opted in). Every other route, one added later included,
// answers such a request 401 TokenMissing. publicRoutes1334
// (main_public_routes_table_1334_test.go) names it and is checked against every
// route main mounts, so a route is opened by changing that list too.
func mountCallerIdentityRoutes(routes routeRegistrar, chain use.Chain, keys jwtutil.KeySource, authnNS string, public *middleware.PublicIdentity, aud ...jwtutil.ValidateOption) {
	tokenOrPublic := middleware.UserConfigOrPublic(keys, authnNS, public, aud...)
	tokenRequired := middleware.UserConfig(keys, authnNS, aud...)

	routes.Handle("GET /list", chain.Append(
		middleware.NoStore,
		tokenRequired,
		cache.FallthroughScopeMiddleware(cache.ScopeList)).
		Then(handlers.List()))
	cache.RegisterScopedRoute("GET /list", cache.ScopeList)

	// Ship D — GET /call is the canonical `/call` read path. Dispatcher
	// routes into the per-group restactions / widgets handlers; for the
	// scope label we use call-generic (the dispatcher's fallthrough lane
	// is the F-1 site). The restactions / widgets dispatcher entries
	// inherit the scope via the same ctx.
	routes.Handle("GET /call", chain.Append(
		middleware.NoStore, // first, so that a refused sign-in carries it too
		tokenOrPublic,
		cache.FallthroughScopeMiddleware(cache.ScopeCallGeneric),
		handlers.Dispatcher(dispatchers.All())).
		Then(handlers.Call()))
	cache.RegisterScopedRoute("GET /call", cache.ScopeCallGeneric)

	// #186 — POST /call/read is the body-carrying READ path. It exists so a
	// large `extras` input rides the request BODY instead of the URL query,
	// where over HTTP/2 it is charged against the gateway's ~16 KiB header
	// budget and 431s before Snowplow is invoked. It shares the GET /call
	// chain — UserConfig, the call-generic read scope, and crucially
	// the dispatcher into the restactions / widgets resolve handlers — except
	// that it needs a token (above), with
	// two additions: BodyExtrasDecode (decodes {"extras":{...}} → context, so
	// the context-first util.ParseExtras returns it) runs BEFORE the
	// dispatcher, and the dispatcher is the POST variant (ReadDispatcher —
	// the plain Dispatcher is GET-only by design). The terminal fallthrough
	// is handlers.CallRead(), the READ-ONLY /call (verb forced GET, no
	// Payload): a POST /call/read to an unhandled GVR is a read passthrough,
	// never a create. Same read-path invariant as GET /call, so it is
	// RegisterScopedRoute'd + listed in requiredScopedRoutes (a boot-assert
	// fails if either half is missing).
	routes.HandleUnaudited("POST /call/read", "a read: the body carries extras and the verb sent is GET (#186); a RESTAction write stage it reaches is the stage's record", chain.Append(
		middleware.NoStore,
		tokenRequired,
		cache.FallthroughScopeMiddleware(cache.ScopeCallGeneric),
		middleware.BodyExtrasDecode,
		handlers.ReadDispatcher(dispatchers.All())).
		Then(handlers.CallRead()))
	cache.RegisterScopedRoute("POST /call/read", cache.ScopeCallGeneric)

	// GET /export — GENERIC export: any /call-resolvable list
	// (RESTAction or list/table Widget) serialized as a CSV/JSON/PDF
	// attachment. The handler re-dispatches IN-PROCESS through the same
	// dispatcher lane the GET /call route uses (identical auth, RBAC gate
	// and serve-time user-aware filtering — export can never see more
	// than the caller's own /call), then serializes the extracted rows.
	// The route shares the /call middleware chain, except that it needs a
	// token (above), so the scope classification and the read-path
	// invariant hold; a scheduled export is just a CronJob curling this
	// route (see howto/export.md).
	//
	// POST /export (#970) is the same export with the extras in the request
	// BODY, for a filter too large for the URL (the gateway 431s a long
	// ?extras=); it mirrors POST /call/read exactly. Both export routes are
	// mounted by mountExportRoutes (so the route table is testable) and are
	// required scoped routes (requiredScopedRoutes).
	mountExportRoutes(routes, chain, tokenRequired)

	// GET /rbac — RESTAction read-set enumeration for core-provider RBAC
	// pre-generation (design docs/restaction-rbac-endpoint-design.md). It
	// resolves a referenced RESTAction's api[] stages to the (group, version,
	// resource, verb) tuples a /call WOULD read, WITHOUT dispatching.
	// Authenticated with the SAME JWT+clientconfig as /call (middleware.UserConfig):
	// the JWT authenticates the caller, but the enumeration uses NONE of the
	// caller's RBAC perms (it runs under the SA), so the read-set is computable
	// before any binding exists. DELIBERATELY NOT cache.RegisterScopedRoute'd:
	// like /refreshes above, it issues ZERO per-user apiserver reads, so it sits
	// outside the read-path-scoped invariant (fallthrough_assert.go).
	routes.Handle("GET /rbac", chain.Append(tokenRequired).
		Then(handlers.RBAC()))

	// GET /api-info/names — the names of a kind. snowplow asks the apiserver with
	// its own account and keeps the answer for everybody, so the caller needs a
	// sign-in and no right of their own. A 404 says that the kind is not served.
	// The scope `plurals` classifies what the route reads from the apiserver.
	routes.Handle("GET /api-info/names", chain.Append(
		middleware.NoStore,
		tokenRequired,
		cache.FallthroughScopeMiddleware(cache.ScopePlurals)).
		Then(handlers.Plurals()))
	cache.RegisterScopedRoute("GET /api-info/names", cache.ScopePlurals)

	// #443 — GET /capabilities: a static token list a client gates on by
	// presence (a 404 means none). It makes no apiserver call, so it is outside
	// the read-path-scoped invariant (like /refreshes).
	routes.Handle("GET /capabilities", chain.Append(
		middleware.NoStore,
		tokenRequired).
		Then(handlers.CapabilitiesHandler()))

	// The OpenAPI document (docs/, generated by swag), without a page that shows it:
	// /swagger/doc.json, and 404 for every other path under /swagger/. The sign-in is
	// the Authorization header, as for GET /call.
	routes.Handle("GET /swagger/", chain.Append(
		middleware.NoStore,
		tokenRequired).
		Then(http.HandlerFunc(docs.ServeOpenAPI)))

	mountCallWriteRoutes(routes, chain, tokenRequired)

	routes.HandleUnaudited("POST /jq", "evaluates jq over the request body: no I/O, no state changes", chain.Append(tokenRequired).Then(handlers.JQ()))
}
