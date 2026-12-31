// refreshauth.go — Ship 1 (live-refresh-coherence, option A).
//
// RefreshAuth is the SSE-specific authentication shim for GET /refreshes. It
// is a SIBLING of UserConfig (userconfig.go), deliberately NOT a modification
// of it — UserConfig is a verbatim upstream-mirror transcription with a
// drift-pin test (feedback_claim_vs_code_identity_at_diff_review), and must
// not be perturbed.
//
// WHY A SIBLING IS NEEDED (TRACED, design §4):
//   - UserConfig reads the JWT from an `Authorization: Bearer` header ONLY
//     (userconfig.go:134). A browser EventSource cannot set that header — the
//     only native credential channel is a cookie (withCredentials:true). So
//     mounting /refreshes behind UserConfig as-is would 401 every browser
//     connection.
//   - jwtutil.ValidateWithKeySource is a STATELESS RS256 signature
//     verification: UserInfo{Username,Groups} is embedded in the signed token
//     (jwtutil/create.go), with NO session store and NO server-side lookup.
//     So the identical UserInfo is recoverable from the SAME JWT regardless of
//     transport. RefreshAuth extracts the token from a header OR a cookie and
//     calls the byte-identical jwtutil.ValidateWithKeySource(keys, token).
//     (The verification key itself is fetched from authn's JWKS and cached by
//     the shared KeySource, so this stays off the per-request I/O path.)
//
// WHAT IT DELIBERATELY SKIPS:
//   - The `<user>-clientconfig` Secret / WithUserConfig lookup that UserConfig
//     performs (userconfig.go:166-232). /refreshes issues ZERO apiserver reads
//     (but for a question about the sign-in, sign_in_check.go)
//     — it never resolves a widget; it only validates the subscription
//     key-set against the connection's identity (refreshes.go) and streams
//     signals. UserInfo{Username,Groups} alone is sufficient for that
//     re-derivation. Skipping the Secret GET keeps /refreshes entirely off the
//     F-3 apiserver path (no fall-through counter, no apiserver hit), which is
//     exactly the cache-respecting invariant the feature exists to honour.
//
// WHAT IT ASKS OF THE SECRETS IN MEMORY (#1934, authn#260): whether the person's
// sign-in was ended after the token was issued (api.CheckSignIn), 401
// SessionEnded. It is the published snapshot, so with the cache off it says
// nothing. The routes behind this middleware are treated alike: /refreshes,
// /debug/* (which authorizes by the groups written in the token: an ended
// sign-in must not keep them) and the browser telemetry intake. One rule for
// every token snowplow accepts is clearer than a list of exceptions, and it
// costs a few map reads.
//
// WHEN MEMORY CANNOT SAY YET (api.ErrSignInUnknown): 503 with Retry-After
// (signInUnknown). It ends by itself with the first complete read of the
// Secrets, which normally comes before the port is opened.
// /debug/* is where an operator looks for what keeps that read from happening,
// so DebugAuth asks the apiserver instead, as UserConfig does.
//
// HOW LONG THE ANSWER HOLDS (#1934): the validator says "accepted" for this
// moment, and a stream stays open. So the moment the token stops being accepted,
// its `exp` plus the validator's leeway, goes on the context (AcceptedUntil), and
// /refreshes ends the stream then. A token without `exp` never gets here: the
// validator refuses it (TokenInvalid, since plumbing v1.143.0). The other routes
// answer once and do not read it.
//
// NO TOKEN-IN-URL: the token is read from the header or the cookie only,
// never the query string (which would leak in logs/referrer).

package middleware

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

// envRefreshSessionCookie names the cookie RefreshAuth reads the JWT from on
// the browser EventSource path. The actual portal session-cookie name is a
// cross-team / portal-chart fact (design §11, OPEN) — it is therefore
// config-driven (env), NOT a hardcoded Go literal, so the frontend owner can
// set it at deploy time without a code change (feedback_no_special_cases).
// Default below is a sensible placeholder; the header path works regardless.
const envRefreshSessionCookie = "REFRESH_SESSION_COOKIE"

// defaultRefreshSessionCookie is the cookie name used when REFRESH_SESSION_COOKIE
// is unset. Confirm against the portal's actual session cookie before relying
// on the browser path (the header path is unconditional and used by curl
// falsifiers + non-browser clients).
const defaultRefreshSessionCookie = "krateo-session"

// tokenLeeway is how long after its `exp` jwtutil still accepts a token: its
// validationLeeway, which plumbing does not export. It is no setting of ours:
// TestIssue1934_RefreshAuth_AcceptedUntilIsTheValidatorsLastMoment fails when the
// two differ.
const tokenLeeway = 5 * time.Second

type acceptedUntilKey struct{}

// AcceptedUntil is the first moment at which the token RefreshAuth validated for
// ctx is no longer accepted. ok is false on a context RefreshAuth did not make.
func AcceptedUntil(ctx context.Context) (until time.Time, ok bool) {
	until, ok = ctx.Value(acceptedUntilKey{}).(time.Time)
	return until, ok
}

// refreshSessionCookieName returns the configured session-cookie name.
func refreshSessionCookieName() string {
	if v := os.Getenv(envRefreshSessionCookie); v != "" {
		return v
	}
	return defaultRefreshSessionCookie
}

// refreshTokenFromRequest extracts the bearer JWT from, in order:
//
//	(a) the `Authorization: Bearer <jwt>` header — so curl falsifiers,
//	    polyfill clients, and non-browser callers work; then
//	(b) the session cookie (the native browser EventSource path).
//
// Returns ("", false) when neither carries a usable token.
func refreshTokenFromRequest(req *http.Request) (string, bool) {
	if authHeader := req.Header.Get("Authorization"); authHeader != "" {
		parts := strings.SplitN(authHeader, " ", 2)
		if len(parts) == 2 && strings.ToLower(parts[0]) == "bearer" && parts[1] != "" {
			return parts[1], true
		}
	}
	if ck, err := req.Cookie(refreshSessionCookieName()); err == nil && ck.Value != "" {
		return ck.Value, true
	}
	return "", false
}

// RefreshAuth is the cookie-or-header JWT auth middleware for GET /refreshes.
// On success it places UserInfo on the request context via WithUserInfo —
// the IDENTICAL placement UserConfig uses (userconfig.go:231) — so the
// downstream handler reads identity exactly as the /call path does. On any
// failure it responds 401 (Unauthorized), or 503 where the token cannot be judged
// at the moment, and does not chain.
//
// Signature mirrors UserConfig's single-key-source shape minus authnNS (no
// Secret lookup), so the mux mount is a one-line Append. As of the
// asymmetric-signing migration the "key" is resolved through a
// jwtutil.KeySource — in production authn's JWKS endpoint, fetched and cached
// (see main.go) rather than mounted from a Secret.
func RefreshAuth(keys jwtutil.KeySource, opts ...jwtutil.ValidateOption) func(http.Handler) http.Handler {
	return tokenAuth(keys, notASignInCheck, memoryOnly, opts...)
}

// RefreshesAuth is RefreshAuth for /refreshes. The one difference: a request that asks
// about the sign-in (IsSignInCheck) gets an exact answer (sign_in_check.go).
func RefreshesAuth(keys jwtutil.KeySource, opts ...jwtutil.ValidateOption) func(http.Handler) http.Handler {
	return tokenAuth(keys, IsSignInCheck, memoryOnly, opts...)
}

// memoryOnly asks nobody while memory cannot say.
func memoryOnly(*http.Request, credsecret.Credential) error { return api.ErrSignInUnknown }

// DebugAuth is RefreshAuth for /debug/*. The one difference: while memory cannot
// say whether the sign-in still stands, it asks the apiserver, so these routes
// stay usable then (file header).
func DebugAuth(keys jwtutil.KeySource, opts ...jwtutil.ValidateOption) func(http.Handler) http.Handler {
	return tokenAuth(keys, notASignInCheck, askSignIn, opts...)
}

// askSignIn is api.AskSignIn as snowplow's ServiceAccount, within the page budget
// UserConfig gives the same read: an apiserver that does not answer is a 503, not
// a request that hangs. The handler does not get the budget (a profile runs
// longer).
func askSignIn(req *http.Request, cred credsecret.Credential) error {
	rc, err := credhttp.InClusterConfig()
	if err != nil {
		return err
	}
	return api.AskSignIn(withCustomerPageBudget(req).Context(), rc, cred)
}

// tokenAuth is RefreshAuth, RefreshesAuth and DebugAuth. asks says which requests ask
// about the sign-in itself. unknown answers for memory while
// memory cannot (api.ErrSignInUnknown): nil, the refusal of an ended sign-in, or
// any other error, which is a 503.
func tokenAuth(keys jwtutil.KeySource, asks func(*http.Request) bool, unknown func(*http.Request, credsecret.Credential) error, opts ...jwtutil.ValidateOption) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		fn := func(wri http.ResponseWriter, req *http.Request) {
			if keys == nil {
				response.InternalError(wri, fmt.Errorf("no JWT key source configured"))
				return
			}

			// #1076 — every 401 here is pre-dispatch and carries the same
			// closed-set cause and challenge UserConfig's does
			// (credential_status.go).
			token, ok := refreshTokenFromRequest(req)
			if !ok {
				tokenMissing(wri, fmt.Errorf("missing credentials: no bearer header or session cookie"))
				return
			}

			// The IDENTICAL stateless validation UserConfig performs. A
			// retired signing key, an expired token and a generic-invalid one
			// map to 401 (jwtutil returns ErrKeyNotPublished /
			// ErrTokenExpired / ErrTokenInvalid; tokenRejected names which);
			// a key we cannot fetch is OUR fault, so it maps to 503 instead,
			// with no cause.
			claims, err := jwtutil.ValidateClaimsWithKeySource(keys, token, opts...)
			userInfo := claims.UserInfo
			if err != nil {
				err = withoutKeyDetail(req.Context(), err)
				if errors.Is(err, jwtutil.ErrKeyUnavailable) {
					if asks(req) {
						err = jwtutil.ErrKeyUnavailable // without what the key's server said
					}
					response.ServiceUnavailable(wri, err)
					return
				}
				if asks(req) && errors.Is(err, jwtutil.ErrAudienceMismatch) {
					// Everything else about the token is right. It opens nothing here.
					if signInStands(wri, req, claims) {
						_ = tokenRejected(wri, err)
					}
					return
				}
				rejectToken(wri, req, claims, err)
				return
			}
			// The caller is verified from here on, as UserConfig names it: an
			// audited route behind this middleware (POST /debug/shadow-parity)
			// records them whatever exit the request takes, DebugAuthz's
			// included.
			audit.SetCaller(req.Context(), claims)

			// #1934 — refused before the handler, from memory (file header).
			issuedAt := credsecret.ClaimedIssuedAt(claims)
			if asks(req) {
				if !signInStands(wri, req, claims) {
					return
				}
			} else {
				cred := credsecret.Select(userInfo, issuedAt)
				err = api.CheckSignInFromMemory(cred)
				if errors.Is(err, api.ErrSignInUnknown) {
					err = unknown(req, cred)
				}
				if refuseEndedSignIn(wri, req, err) {
					return
				}
				if err != nil {
					signInUnknown(wri, req)
					return
				}
			}

			// IDENTICAL identity placement to UserConfig (userconfig.go:231).
			// We intentionally do NOT call WithUserConfig / the Secret lookup —
			// /refreshes issues zero apiserver reads (see file header). #1934 —
			// the token's `iat` goes with it: an open stream asks again.
			// So does the moment the token stops being accepted (ExpiresAt is
			// never nil on a token that validated).
			ctx := xcontext.BuildContext(credsecret.WithIssuedAt(req.Context(), issuedAt),
				xcontext.WithUserInfo(userInfo),
			)
			ctx = context.WithValue(ctx, acceptedUntilKey{}, claims.ExpiresAt.Add(tokenLeeway))
			next.ServeHTTP(wri, req.WithContext(ctx))
		}
		return http.HandlerFunc(fn)
	}
}
