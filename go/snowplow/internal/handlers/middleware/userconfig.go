// userconfig.go — Ship D.3 / 0.30.151. Snowplow-local replacement
// for plumbing's `use.UserConfig` middleware, the F-3 closure that
// Ship D.2 / 0.30.143 missed.
//
// PROVENANCE / UPSTREAM DRIFT MONITOR (AC-D3.1 + AC-D3.14).
//   - Upstream module:  github.com/krateo-platformops/plumbing
//   - Upstream version: PinnedPlumbingVersion below, which must equal go.mod's
//     pin; each bump's re-audit is recorded on that constant.
//   - Upstream file:    server/use/userconfig.go
//   - Upstream func:    use.UserConfig(keys jwtutil.KeySource, authnNS string)
//                       func(http.Handler) http.Handler
//   - Upstream lines:   :23-88 at PinnedPlumbingVersion, as every :N below
//
// asymmetric-signing migration: upstream now verifies RS256 against an RSA
// public key instead of an HMAC shared secret, and resolves that key through a
// jwtutil.KeySource keyed on the token's "kid" rather than holding one parsed
// key. In production the source is a jwtutil.JWKSKeySource pointed at authn's
// /.well-known/jwks.json, which fetches and caches the key set — so snowplow no
// longer mounts authn's public key from a Secret at all, and authn can rotate
// its keypair without a snowplow redeploy. The transcription below mirrors
// upstream: every request path that used to call jwtutil.Validate(signingKey,
// ...) now calls jwtutil.ValidateWithKeySource(keys, ...). A key that cannot be
// resolved is reported 503 (our fault, retryable) rather than 401, as
// upstream does, but without the detail in the text (signing_key.go).
//
// This file is a VERBATIM transcription of `use.UserConfig`'s control
// flow with ONE intentional behaviour-additive change: the
// `endpoints.FromSecret(...)` call at upstream :66-75 is preceded by
// a cache-first lookup against the Ship D.2 in-process Secrets
// snapshot (`api.FromInformerSecret`). On any cache miss the
// VERBATIM upstream call is then issued with the IDENTICAL arguments;
// error handling on the fallback path is byte-identical to upstream
// (NotFound → 401, anything else → 500). A SECOND intentional change (#994):
// a token whose groups carry krateo:loa:2 reads the step-up Secret
// `<user>-clientconfig-stepup` instead of `<user>-clientconfig`
// (credsecret.For); every other token's Secret name is upstream's. A THIRD
// (#1029, #1076): every 401 this middleware writes keeps upstream's six Status
// fields and message and appends `details.causes[0].reason` from a closed set
// plus a WWW-Authenticate challenge (credential_status.go), so a client can
// tell a pre-dispatch rejection from a relayed upstream 401. A FOURTH (#1382,
// authn#140): the Secret is looked up under every name plumbing's
// endpoints.SessionSecretNames gives, the exact name first, and is used only
// when endpoints.OwnsSecret proves it the requester's; the apiserver re-read
// therefore GETs the Secret itself (credhttp.GetSecret) instead of calling
// endpoints.FromSecret, which returns only the Endpoint. Cache hits bypass the
// apiserver GET entirely and are byte-equivalent to what
// `endpoints.FromSecret` would have returned (gated by Ship D.2's
// TestFromInformerSecret_UpstreamFieldParity). A FIFTH (#1934, authn#260): a
// token issued before the person's sign-in was ended is refused, 401
// SessionEnded, by what the Secret says (session_ended.go).
//
// Why this lives in snowplow (not upstream): `project_no_upstream_authority`
// — we cannot patch krateoplatformops/plumbing. Substituting a
// snowplow-local middleware at the same mux mount point is the
// only in-tree way to wrap site #2 of the F-3 call graph (see
// docs/ship-d3-clientconfig-secret-cache-middleware-design.md §1).
//
// Pinned upstream version for drift monitoring (AC-D3.14). Bumping
// `plumbing` in go.mod without re-auditing this file MUST trip
// TestUserConfigMirror_PlumbingVersionPin in userconfig_test.go.
package middleware

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jwtutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

// PinnedPlumbingVersion is the upstream `plumbing` module version this
// middleware was transcribed from. AC-D3.14 — if `go.mod`'s pinned
// version drifts from this constant, `TestUserConfigMirror_PlumbingVersionPin`
// fails and the operator must re-audit upstream
// `server/use/userconfig.go` line-by-line before bumping this string.
//
// v1.14.2 → v1.15.1 (#657, for crdgen): re-audited by `diff -r` of the two
// module trees. server/, endpoints/ and jwtutil/ are byte-identical, and the
// only non-crdgen changes are helm/getter/cache and helm/utils, which
// snowplow does not import.
//
// v1.15.1 → v1.28.1 (#1135): re-audited by `git diff` of the two tags. server/
// is byte-identical, and jwtutil/ changes only the JWKS key source's default
// client (dialguard.Client, the same timeout). endpoints/ adds the
// pass-credentials-on-redirect key, which this file does not read.
//
// v1.28.1 → v1.34.0 (installer#716): re-audited by `git diff` of the two tags
// and `diff -r` of the two module trees. server/use/userconfig.go changes one
// call: the Secret name `fmt.Sprintf("%s-clientconfig",
// kubeutil.MakeDNS1123Compatible(username))` becomes
// `endpoints.SecretName(username)`, the same string (endpoints.go), which
// credsecret.SessionName also builds. jwtutil.ValidateWithKeySource now
// decodes the optional `act` and `principal` claims and refuses a signed token
// whose `act` chain is malformed (ErrTokenInvalid → 401 TokenInvalid here);
// jwt_delegation_claims_plumbing134_test.go pins both answers. The upstream
// line numbers in this file were refreshed to v1.34.0.
//
// v1.34.0 → v1.36.0 (plumbing#63, #107): re-audited by `diff -r` of the two
// module trees. server/use/userconfig.go is byte-identical (only a test is
// added beside it), so the upstream line numbers stand. jwtutil/ reports a
// token whose kid is absent from a key set fetched successfully after the
// token was issued as ErrTokenInvalid AND ErrKeyNotPublished instead of
// ErrKeyUnavailable: upstream's 503 for it becomes a 401, and here
// tokenRejected names it KeyNotPublished
// (predispatch_401_keynotpublished_test.go). The rest of the diff is docs/
// and helm/, which snowplow does not import.
//
// v1.36.0 → v1.52.0 (plumbing#138, the js/wasm dialguard; snowplow#1359):
// re-audited by `diff -r` of the two module trees. server/ and jwtutil/ are
// byte-identical, so this file's upstream line numbers stand. endpoints/
// changes only the write path, Store (now StoreWritten, reporting the Secret
// it wrote), which snowplow never calls; FromSecret and SecretName are
// unchanged. http/request wraps its clients in dialguard.RoundTripper, the
// identity on a server build.
//
// v1.52.0 → v1.54.0 (plumbing#141): re-audited by `diff -r` of the two module
// trees. server/, jwtutil/, endpoints/ and http/request's non-test files are
// byte-identical; the diff is dialguard/ (RoundTripper also sets fetch's
// credentials mode "omit" on js/wasm, still the identity on a server build),
// helm/, which snowplow does not import, and tests.
//
// v1.54.0 → v1.61.0 (#1382, for authn#140; plumbing#152): re-audited by
// `diff -r` of the module trees (v1.54.0 → v1.58.0 → v1.61.0). server/ and
// jwtutil/ are byte-identical, so this file's upstream line numbers stand.
// endpoints/ only adds names.go (UsernameAnnotation, StepUpSuffix,
// ExactSecretName, SessionSecretNames, OwnsSecret; v1.61.0 makes OwnsSecret
// also require an annotated Secret's certificate CN, when it holds one, to be
// the user, and refuses an unparseable one); FromSecret and SecretName are
// unchanged. The rest is helm/, kubeutil/objectclient and kubeutil/content,
// which snowplow does not import, usernames/ (new, not imported), signup tests
// and docs. This file now reads every name SessionSecretNames gives and uses
// a Secret only when OwnsSecret holds: the step-5 lookup's one intentional
// change for #1382.
//
// v1.61.0 → v1.68.0 (plumbing#159, the token-only endpoint's bearer token):
// re-audited by `diff -r` of the two module trees. server/, jwtutil/ and
// endpoints/ are byte-identical, so this file's upstream line numbers stand.
// The diff is kubeconfig/ (Marshal writes the endpoint's token and proxy URL
// into the kubeconfig it builds, so NewClientConfig carries a token-only
// endpoint's credential; its DEBUG round tripper logs metadata only), helm/,
// which snowplow does not import, signup/ (each CSR gets a name of its own;
// reached only through plumbing/e2e in integration tests), a comment in
// kubeutil/content, tests and docs.
//
// v1.68.0 → v1.74.0 (six releases, bumped on their own): re-audited by
// `git diff` of the two tags. server/, endpoints/, kubeconfig/, context/,
// http/ and every other package snowplow imports are byte-identical, so this
// file's upstream line numbers stand. The one imported package that changed is
// jwtutil/. v1.69.0: CreateTokenOptions.Audience, an optional "aud" on a token
// this module does not set; the validators do not check it. v1.70.0 and
// v1.71.0: NotPublished, NotPublishedSince and JWKSKeySource.NextRefresh are
// exported; nothing here calls them, and ValidateWithKeySource's own decision
// is the same code, moved. v1.73.0 and v1.74.0: helm/ only, which snowplow
// does not import.
//
// v1.72.0 IS A BEHAVIOUR CHANGE THIS FILE DEPENDS ON. A key set's time is now
// when its fetch STARTED, not when it completed. ValidateWithKeySource answers
// ErrKeyNotPublished (this file's 401, "stop retrying") for a token whose key
// id is absent from a set fetched after the token was issued, and
// ErrKeyUnavailable (503, "retry") otherwise. So a token issued while the
// fetch was on the wire, whose key the issuer published during that round
// trip, was a 401 and is now a 503 that the next refetch resolves. The window
// is one JWKS round trip, and the change only turns a wrong permanent refusal
// into a retry. No code here changes.
//
// v1.74.0 → v1.75.0 (plumbing#173, the release's one commit): re-audited by
// `git diff` of the two tags. server/, jwtutil/, endpoints/ and kubeconfig/
// are byte-identical, so this file's upstream line numbers stand. The release
// adds response.Status.Details (omitted from a body when nil; no constructor
// sets it, so every body this file writes through plumbing's response is the
// same bytes) and makes http/request.Do drop an upstream's "details".
//
// v1.75.0 → v1.84.0 (snowplow#1481): re-audited by `git diff` of the two
// tags. server/, jwtutil/, endpoints/, kubeconfig/ and context/ are
// byte-identical, so this file's upstream line numbers stand. http/response's
// New now gives 504 Timeout, 429 TooManyRequests and any other unlisted 5xx
// InternalError, and a non-2xx code it does not list is a Failure (it was a
// Success); this file writes only 500 and 503 through it (its 401s are
// credential_status.go's own), whose bodies are the same bytes.
//
// v1.84.0 → v1.85.0 (snowplow#1481): `git diff --stat` of the two tags changes
// only dialguard/ and the Makefile; every package this file transcribes is
// byte-identical.
//
// v1.85.0 → v1.103.0 (authn#167's names, bumped on their own): re-audited by
// `diff` of every package `go list -deps -test` reaches in this module, under
// every build tag and js/wasm. server/, jwtutil/, kubeconfig/, context/ and
// http/ are byte-identical, so this file's upstream line numbers stand. Two
// imported packages changed: crdgen/ (the chart guard's; see chartcrd) and
// endpoints/, which adds delegated.go (DelegatedSecretName,
// IsDelegatedSecretName, CheckDelegatedCredential; nothing here calls them
// yet, #1560) and moves names.go's certificate parsing into clientCertificate,
// which certificateCommonName now calls: OwnsSecret, SessionSecretNames and
// FromSecret return the same answers.
//
// v1.103.0 → v1.106.0 (#1504): re-audited by `diff -r` of every plumbing
// package this module imports. Only crdgen/ (the chart guard's; see chartcrd)
// changed; every package this file transcribes is byte-identical.
//
// v1.106.0 → v1.111.0 (#1596): re-audited by `diff -r` of the two module trees.
// Non-test changes are in endpoints/ (DelegatedSecretName takes the groups; a
// caller, credsecret.Select, passes them), jwtutil/ (audience options on the
// validators, not used here), and helm/, helm/v3 (not imported). server/use,
// which this file transcribes, is byte-identical.
//
// v1.111.0 → v1.147.0 (#1934): re-audited by `git diff` of the two tags, for
// every plumbing package this module imports. server/, context/, http/, env/,
// jqutil/, maps/, ptr/, kubeconfig/, signup/ and e2e/ have no change, so this
// file's upstream line numbers stand. What changed:
//   - endpoints/: adds validafter.go (CheckValidAfter and its helpers), and a
//     comment. FromSecret, the names and OwnsSecret are byte-identical.
//   - jwtutil/: BEHAVIOUR. A correctly signed token without `exp` is refused
//     (v1.143.0), and only RS256 is accepted, where RS384 and RS512 were too
//     (v1.144.0): both are this file's 401 TokenInvalid. An optional `auth_time`
//     claim is decoded, and one later than the token's `iat` refused (v1.145.0).
//     CreateToken refuses a duration that is not positive (tests only).
//   - dialguard/: Transport pings idle HTTP/2 connections (v1.146.4).
//   - crdgen/ (the chart guard's; see chartcrd), kubeutil/event and
//     kubeutil/eventrecorder (not imported).
//
// v1.147.0 → v1.148.0: re-audited by `diff -r` of the two module trees. Only
// jwtutil/ and docs/ differ. jwtutil/ decodes one more optional claim,
// `authentication_methods`; a missing or unreadable one never refuses a token,
// so every answer of this file is what it was.
const PinnedPlumbingVersion = "v1.148.0"

// UserConfig is the snowplow-local cache-aware sibling of plumbing's
// `use.UserConfig`. Signature is byte-identical (same parameters,
// same return type) so the call-site swap at `main.go`'s 7 mount
// points is a single-token replacement (`use.` → `middleware.`).
//
// Flow (verbatim from upstream except where annotated):
//
//   1.  Authorization header presence check — Unauthorized on miss.
//   2.  `Bearer ` prefix validation — Unauthorized on mismatch.
//   3.  `jwtutil.ValidateWithKeySource(keys, token)` — Unauthorized on a bad or
//       expired token, ServiceUnavailable when the key itself is unresolvable.
//
//      (#1076 — each Unauthorized in steps 1-3, and the NotFound in step 5,
//      keeps upstream's six Status fields and message and adds a pre-dispatch
//      cause plus a WWW-Authenticate challenge: credential_status.go.)
//
//   4.  `rest.InClusterConfig()` — InternalError on error.
//
//      (Steps 1-4 are byte-identical to upstream; the early `return`s
//      mean we exit before any cache lookup runs. Cache=off behaviour
//      is preserved trivially: we never reach step 5 on any of these
//      branches.)
//
//   5.  CACHE-FIRST LOOKUP — Ship D.3 change.
//       `api.FromInformerSecret(ctx, authnNS, credsecret.For(user, groups))`:
//       `<user>-clientconfig`, or `<user>-clientconfig-stepup` for a token
//       whose groups carry krateo:loa:2 (#994).
//
//       a. served=true, ferr=nil  → cache HIT. Skip the upstream
//          apiserver GET entirely; the cache's `Endpoint` value is
//          byte-equivalent to what upstream `FromSecret` would have
//          returned (Ship D.2 `TestFromInformerSecret_UpstreamFieldParity`).
//
//       b. served=false, ferr=nil → SOFT MISS (cache=off,
//          pre-readiness, NS mismatch, Secret absent in snapshot).
//          Record the fallthrough counter on the call's scope
//          context, THEN re-issue the verbatim upstream call with
//          IDENTICAL arguments (`endpoints.FromSecret(req.Context() [#1115: carries the page budget],
//          sarc, name, authnNS)`). Error handling on the re-call is
//          byte-identical to upstream :68-75: `apierrors.IsNotFound(err)`
//          → Unauthorized; any other error → InternalError.
//
//       c. served=false, ferr!=nil → CACHE HARD ERROR. The Secret is
//          present in the snapshot but its content is malformed
//          ("missed required attribute for endpoint: server-url"
//          — Ship D.2 verbatim error string). Treat as upstream's
//          non-NotFound branch → InternalError. The error string is
//          byte-identical to what upstream would deliver on the same
//          input (gated by AC-D2.6).
//
//   6-7. `xcontext.BuildContext(ctx, WithAccessToken, WithUserInfo,
//        WithUserConfig(ep))` + `next.ServeHTTP(wri, req.WithContext(ctx))`
//        — verbatim from upstream :77-83. The `ep` value flowing in
//        is byte-equivalent regardless of which branch (5.a, 5.b, 5.c)
//        produced it; the downstream contract is identical.
//
// AC-D3.3 — `cache.RecordApiserverFallthrough(ctx, ReasonSecretGet, "")`
// fires on the SOFT-MISS branch (5.b) BEFORE the upstream
// `endpoints.FromSecret` call. This is the F-3 internal counter the
// 0.30.143 baseline lacked — post-D.3 the counter and apiserver-side
// `secrets,GET` rate have the SAME denominator (each cache miss
// increments both exactly once).
//
// AC-D3.N — `ReasonSecretGet` counter recovers. Post-deploy
// `/debug/vars` will show `snowplow_apiserver_fallthrough_cells["call-*|secret-get"]`
// non-zero on the production workload. This is the empirical proof
// the middleware swap rewired the F-3 path through snowplow's local
// counter-firing wrapper rather than the un-instrumented upstream
// middleware.
//
// AC-D3.10 — `CACHE_ENABLED=false` flag-flip semantics. With caching
// disabled, `api.FromInformerSecret` returns `(zero, false, nil)`
// (the soft-miss path) on every request → the upstream `FromSecret`
// is invoked on every call → apiserver-side rate returns to within
// ±10% of the pre-D.3 baseline. The flag is verified-removable
// (`project_caching_is_provisional`).
func UserConfig(keys jwtutil.KeySource, authnNS string, opts ...jwtutil.ValidateOption) func(http.Handler) http.Handler {
	return userConfig(keys, authnNS, nil, opts)
}

// UserConfigOrPublic is UserConfig with the #1334 public identity: a request
// carrying NO Authorization header field is served as the public identity
// (public_identity.go) instead of 401 TokenMissing. A nil public is exactly
// UserConfig. Every request that carries an Authorization header — valid or
// not — takes UserConfig's path unchanged.
func UserConfigOrPublic(keys jwtutil.KeySource, authnNS string, public *PublicIdentity, opts ...jwtutil.ValidateOption) func(http.Handler) http.Handler {
	return userConfig(keys, authnNS, public, opts)
}

func userConfig(keys jwtutil.KeySource, authnNS string, public *PublicIdentity, opts []jwtutil.ValidateOption) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		fn := func(wri http.ResponseWriter, req *http.Request) {
			// #1115 — a customer request's network exchanges share the page's
			// 10 s goal budget, from its arrival (pagebudget). Set once, here,
			// where every customer request/response route enters, before the
			// clientconfig read below. A background self-loopback (#903's
			// marker) is not a customer request and carries none.
			req = withCustomerPageBudget(req)
			// #1054 — the auth phase of the request's slow-call record: JWT
			// validation plus the clientconfig lookup (and its apiserver
			// re-read on a miss). It ends before the next handler runs.
			auth := slowcall.Start(req.Context(), slowcall.PhaseAuth)
			authOpen := true
			defer func() {
				if authOpen {
					auth.End()
				}
			}()

			// Upstream :26-29 — a missing key source is a wiring bug, surfaced on every
			// request as an InternalError, before the auth-header check.
			if keys == nil {
				response.InternalError(wri, fmt.Errorf("no JWT key source configured"))
				return
			}

			// #1334 — no Authorization header field at all, and the install
			// opted in: the public identity. Decided on the header's PRESENCE
			// only, before anything is read from it, so a request that sent a
			// header of any shape keeps the 401s below.
			if public != nil && tokenless(req) {
				public.serve(wri, req, next, func() {
					authOpen = false
					auth.End()
				})
				return
			}

			// Upstream :31-35 — Authorization header presence. #1076 — the
			// 401 keeps upstream's six Status fields and message, and adds
			// the pre-dispatch cause TokenMissing (credential_status.go).
			authHeader := req.Header.Get("Authorization")
			if authHeader == "" {
				tokenMissing(wri, fmt.Errorf("missing authorization header"))
				return
			}

			// Upstream :37-41 — Bearer prefix. #1076 — a header whose scheme
			// is not Bearer presents no bearer token: TokenMissing, the cause
			// RefreshAuth gives a non-Bearer header with no session cookie.
			parts := strings.SplitN(authHeader, " ", 2)
			if len(parts) != 2 || strings.ToLower(parts[0]) != "bearer" {
				tokenMissing(wri, fmt.Errorf("invalid authorization header format"))
				return
			}

			// #1076 — `Bearer ` with an empty token presents no token either:
			// TokenMissing, as RefreshAuth treats an empty bearer. Upstream
			// hands "" to the validator, which answers ErrTokenInvalid; the
			// message (one of the six plumbing fields) stays upstream's.
			if parts[1] == "" {
				tokenMissing(wri, jwtutil.ErrTokenInvalid)
				return
			}

			// Upstream :43-58 — jwtutil.ValidateWithKeySource. Upstream answers
			// the expired and the generic-invalid branch alike with a plain
			// Unauthorized. #1076 — snowplow keeps that 401, its six Status
			// fields and its message, and adds the cause jwtutil's typed error
			// names: ErrKeyNotPublished (a retired signing key) →
			// KeyNotPublished, ErrTokenExpired → TokenExpired, anything else
			// → TokenInvalid (tokenRejected).
			// #1934 — ValidateClaimsWithKeySource is the same validation with
			// the same errors; it also returns the token's `iat`.
			claims, err := jwtutil.ValidateClaimsWithKeySource(keys, parts[1], opts...)
			userInfo := claims.UserInfo
			if err != nil {
				// Upstream — an unresolvable key (JWKS unreachable, or a kid
				// the cached set may predate) is OUR failure, not a bad
				// credential: 503 so the client retries instead of
				// re-authenticating against an authn that is merely down. It
				// carries no cause. A kid absent from a set fetched AFTER the
				// token was issued is not this: since plumbing v1.36.0
				// (plumbing#63) it is ErrKeyNotPublished, which never matches
				// ErrKeyUnavailable, and tokenRejected answers it 401
				// KeyNotPublished.
				err = withoutKeyDetail(req.Context(), err)
				if errors.Is(err, jwtutil.ErrKeyUnavailable) {
					response.ServiceUnavailable(wri, err)
					return
				}
				rejectToken(wri, req, claims, err)
				return
			}
			// #1379 re-review — the caller is verified from here on: an
			// audited route's one record (audit.OpenRecord) names them,
			// whatever exit the request takes, the credential lookup's below
			// included.
			audit.SetCaller(req.Context(), claims)

			// Ship D.3 — cache-first lookup. #994 — the Secret is chosen
			// from the VALIDATED token alone: a token whose groups carry
			// krateo:loa:2 (a step-up login, authn#49) reads its step-up
			// Secret; every other token reads its session Secret. The names
			// are built from the token's own username, never from a claim
			// or the request. There is NO fallback between the two kinds: a
			// step-up Secret that is neither in the informer nor on the
			// apiserver re-read below is a NotFound, which answers 401 like
			// any missing credential.
			//
			// #1382 — the names are plumbing's (credsecret.For): the exact
			// name (authn#140), then upstream's legacy
			// `endpoints.SecretName(username)` where it differs. A Secret
			// found under either is used only when the requester owns it
			// (endpoints.OwnsSecret): one that is another user's is a miss,
			// and when no name holds the requester's Secret the answer is
			// the NotFound 401 of a missing credential, never another
			// user's credential (api.FromInformerOwnSecret,
			// api.FromAPIServerOwnSecret).
			//
			// #1560 — credsecret.Select is the one selector, shared with
			// every RESTAction own-credential stage. A token that carries
			// `act` reads its delegated credential,
			// endpoints.DelegatedSecretName(username, outermost act.sub, groups),
			// proven the token's by endpoints.CheckDelegatedCredential with
			// the token's groups as issued; it has no step-up branch and no
			// fallback to the person's session Secret. A token without `act`
			// is chosen exactly as before.
			//
			// #1801 — a session or step-up Secret the requester owns but
			// that holds no credential material (authn stripped an expired
			// credential) is credsecret.NoCredential, never Held: both
			// readers pass it over, and the answer is the NotFound 401
			// below, before anything is sent with no credential.
			//
			// #1934 — a token issued before the person's sign-in was ended
			// (authn#260) is refused by both readers, 401 SessionEnded, even
			// when the Secret holds a credential again after a new sign-in.
			// This runs before every handler, so before any stored answer is
			// looked up.
			issuedAt := credsecret.ClaimedIssuedAt(claims)
			cred := credsecret.Select(userInfo, issuedAt)

			ep, served, ferr := api.FromInformerOwnSecret(req.Context(), authnNS, cred)
			if !served {
				if refuseEndedSignIn(wri, req, ferr) {
					return
				}
				if ferr != nil {
					// (5.c) — cache HARD ERROR (Ship D.2's verbatim
					// upstream error string for server-url missing).
					// Upstream's equivalent branch is the non-NotFound
					// arm at :73-74 → InternalError.
					audit.FailRoute(req.Context())
					response.InternalError(wri, ferr)
					return
				}
				// (5.b) — SOFT MISS. Record the fallthrough counter
				// BEFORE the upstream re-call so the per-cell rate
				// matches the apiserver-side denominator exactly
				// (AC-D3.3, AC-D3.4, AC-D3.N).
				cache.RecordApiserverFallthrough(req.Context(), cache.ReasonSecretGet, "")

				// Upstream :60-64 — InClusterConfig. Required for the
				// upstream `FromSecret` re-call below. Deferred from
				// upstream's pre-FromSecret position because:
				//
				//   (a) On cache HIT (the steady state) we don't need
				//       it — the cache supplies the Endpoint and the
				//       SA RC is irrelevant. Deferring avoids paying
				//       its cost on the hot path.
				//   (b) On cache MISS the call order vs upstream is
				//       byte-identical: InClusterConfig immediately
				//       precedes the FromSecret re-call, exactly as
				//       upstream :60-67 has it. The InClusterConfig
				//       failure mode (500 with verbatim "unable to
				//       create in cluster config" wrap) is preserved
				//       and tested by
				//       TestUserConfig_ByteEquivalence_CacheMiss.
				sarc, ierr := credhttp.InClusterConfig()
				if ierr != nil {
					audit.FailRoute(req.Context())
					response.InternalError(wri, fmt.Errorf("unable to create in cluster config: %w", ierr))
					return
				}

				// Upstream call (`use.UserConfig` :66-67), the Secret GET
				// over a hardened copy of sarc (#920: no client-side
				// limiter; #723: no redirect followed). #1382 — one GET per
				// name, in order, until one returns a Secret the requester
				// owns (api.FromAPIServerOwnSecret, over
				// credhttp.GetSecret): the Secret itself is read, not only
				// the Endpoint plumbing's FromSecret extracts, because
				// ownership is proven from its annotation or certificate.
				// For a single name and an owned Secret the observable
				// behaviour stays upstream's — gated by
				// TestUserConfig_ByteEquivalence_CacheMiss.
				// #1115 — on the request's ctx: the re-read is a network exchange of
				// this customer request and runs inside its page budget (a spent
				// budget is never sent: 504 Timeout).
				ep, ferr = api.FromAPIServerOwnSecret(req.Context(), sarc, authnNS, cred)
				if ferr != nil {
					// Upstream :68-75 — NotFound → 401, else → 500.
					// PM load-bearing pin: the IsNotFound distinction
					// MUST be preserved here (cache-miss errors must
					// route 401 vs 500 identically to upstream).
					//
					// #1029 — the NotFound 401 carries a machine-readable
					// cause chosen from the same validated groups that chose
					// the Secret (StepUpRequired + the RFC 9470 challenge for
					// a krateo:loa:2 token, SessionCredentialMissing + the
					// RFC 6750 invalid_token challenge otherwise, #1076). Its
					// kind/apiVersion/status/message/reason/code are
					// byte-identical to upstream's. Any other re-read error
					// stays upstream's 500, with no cause.
					if credhttp.WriteBudgetError(wri, ferr) {
						audit.FailRoute(req.Context())
						return
					}
					// #1934 — the copy just read says the sign-in was ended.
					if refuseEndedSignIn(wri, req, ferr) {
						return
					}
					// #1560 — the token's delegated credential exists but
					// is expired, or its groups are not the token's: 401
					// DelegatedCredentialMismatch, so the client exchanges
					// again. Nothing was sent.
					var refused *credsecret.RefusedError
					if errors.As(ferr, &refused) {
						audit.DenyRoute(req.Context(), credentialMissingReason(cred))
						credentialRefused(wri, ferr)
						return
					}
					if apierrors.IsNotFound(ferr) {
						// The verified caller's own credential is missing:
						// snowplow refuses before anything is sent, and
						// the audited route's record says why.
						audit.DenyRoute(req.Context(), credentialMissingReason(cred))
						credentialMissing(wri, cred, ferr)
						return
					}
					audit.FailRoute(req.Context())
					response.InternalError(wri, ferr)
					return
				}
			}

			// Upstream :77-81 — BuildContext with the 3 opts in the same
			// order. `ep` is byte-equivalent regardless of whether (5.a)
			// cache-hit or (5.b) upstream re-call produced it.
			// #1934 — the token's `iat` travels beside UserInfo, for a stage
			// that reads the caller's own credential again; what it says about
			// the sign-in, for the audit record.
			ctx := xcontext.BuildContext(audit.WithSignIn(credsecret.WithIssuedAt(req.Context(), issuedAt), claims),
				xcontext.WithAccessToken(parts[1]),
				xcontext.WithUserInfo(userInfo),
				xcontext.WithUserConfig(ep),
			)

			authOpen = false
			auth.End()

			// Upstream :83 — chain to next handler.
			next.ServeHTTP(wri, req.WithContext(ctx))
		}

		return http.HandlerFunc(fn)
	}
}
