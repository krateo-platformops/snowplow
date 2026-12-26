// session_ended.go — #1934 (authn#260): the 401 SessionEnded, written by both
// auth middlewares for a token issued before the person's sign-in was ended.
//
// UserConfig asks where it reads the caller's credential
// (api.FromInformerOwnSecret, then api.FromAPIServerOwnSecret on a miss), so
// every route behind it, reads answered from the cache included, is refused
// before its handler runs. RefreshAuth reads no credential: it asks the same
// question of the Secrets snapshot in memory (api.CheckSignIn), so /refreshes,
// /debug/* and the browser telemetry intake refuse the token too, with no
// apiserver call.
//
// THE AUDIT REASON is session_credential_missing, "the verified caller's own
// credential could not be used", whatever kind the token is: the audit
// schema's session_ended (audit v0.29.0) is bound to authn's own actions, and
// its Check refuses it on snowplow's. api.SignInDenialReason is the one place
// that chooses it. The 401's cause carries the distinction.
package middleware

import (
	"errors"
	"expvar"
	"log/slog"
	"net/http"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

// signInRefusals counts the requests refused because the person's sign-in was
// ended (credsecret.SessionEnded), because the token has no `iat` to compare
// (credsecret.SignInUndated) or because that moment cannot be read
// (credsecret.SignInUnreadable), by the outcome's name. A sign-in-unreadable
// that is not zero is a broken annotation on a credential Secret: the person
// cannot use snowplow until it is repaired. No label names anybody.
var signInRefusals = expvar.NewMap("snowplow_sign_in_refusals")

// SignInRefusalCount reads one snowplow_sign_in_refusals counter (tests,
// /debug/vars).
func SignInRefusalCount(o credsecret.Outcome) int64 {
	if v, ok := signInRefusals.Get(o.String()).(*expvar.Int); ok {
		return v.Value()
	}
	return 0
}

// refuseEndedSignIn answers 401 SessionEnded, and reports that it did, when err
// is the refusal of a sign-in that was ended. Nothing was sent. The text names
// no Secret and no identity.
func refuseEndedSignIn(w http.ResponseWriter, req *http.Request, err error) bool {
	var refused *credsecret.RefusedError
	if !errors.As(err, &refused) || !refused.Outcome.EndsSignIn() {
		return false
	}
	signInRefusals.Add(refused.Outcome.String(), 1)
	audit.DenyRoute(req.Context(), api.SignInDenialReason(refused.Outcome))
	_ = preDispatchUnauthorized(w, CauseSessionEnded, refused)
	return true
}

// signInUnknownRetryAfter is a hint for the client, in seconds, not a promise:
// nobody knows when the read succeeds.
const signInUnknownRetryAfter = "5"

// signInUnknown answers 503: snowplow cannot tell at the moment whether the
// sign-in still stands (api.ErrSignInUnknown). It says nothing about the person,
// so it has no cause, like the 503 for a signing key that cannot be fetched.
// Counted, and logged once per pod, both without a name.
func signInUnknown(w http.ResponseWriter, req *http.Request) {
	if cache.BumpSignInUnknown() == 1 {
		xcontext.Logger(req.Context()).WarnContext(req.Context(), "auth.sign_in_unknown",
			slog.String("subsystem", "cache"),
			slog.String("effect", "live updates and the browser telemetry intake answer 503 until the Secrets in AUTHN_NAMESPACE have been read once"),
			slog.String("hint", "read the cache.secrets.* and StartSecretsInformer lines of this pod's start; snowplow_sign_in_unknown_total counts the refused requests"),
		)
	}
	audit.FailRoute(req.Context())
	w.Header().Set("Retry-After", signInUnknownRetryAfter)
	_ = response.ServiceUnavailable(w, api.ErrSignInUnknown)
}
