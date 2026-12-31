// sign_in_check.go — the answer to "does this sign-in still stand?" (GET /refreshes
// without a query; docs/howto-frontend-live-refresh-sse.md §12). Another service holds
// something open for as long as the answer is SignInCurrent, so that is said only when
// snowplow has really looked (api.CheckSignInNow). Everything it cannot say has an answer
// of its own:
//
//	stands       the header, on the answer the token gets anyway: the 400 of a request
//	             without a subscription, or the 401 TokenAudienceMismatch of a token
//	             made out to somebody else
//	ended        401 SessionEnded
//	cannot_tell  503 SignInUnknown, ask again
//	blocked      503 SignInBlocked, ask again: the end of the sign-in follows
//	no_secret    401 SessionCredentialMissing: asking again doesn't change it
//
// Only a token without any other fault gets here, so a forged, expired or foreign-issued
// one learns nothing about anybody's sign-in, and makes snowplow read nothing. The question
// takes no place that a /call could hold (api/sign_in_now.go): whoever asks may be the very
// service that a /call is waiting for.
package middleware

import (
	"encoding/json"
	"errors"
	"expvar"
	"net/http"

	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jwtutil"

	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// SignInHeader has exactly one value, SignInCurrent, and is absent from every answer
// that doesn't say it.
const (
	SignInHeader  = "X-Snowplow-Sign-In"
	SignInCurrent = "current"
)

// The causes of this route's two 503. They aren't in preDispatchCauses: that set is of 401s.
const (
	// CauseSignInUnknown — memory isn't sure, and the apiserver didn't answer in time; or the
	// cache is off.
	CauseSignInUnknown = "SignInUnknown"
	// CauseSignInBlocked — the person is blocked, and no end of the sign-in covers the token.
	CauseSignInBlocked = "SignInBlocked"
)

// signInChecks counts the answers by outcome. No label names anybody.
var signInChecks = func() *expvar.Map {
	m := expvar.NewMap("snowplow_sign_in_checks")
	for _, o := range []string{"stands", "ended", "cannot_tell", "blocked", "no_secret"} {
		m.Add(o, 0)
	}
	return m
}()

// SignInCheckCount reads one snowplow_sign_in_checks counter (tests).
func SignInCheckCount(outcome string) int64 {
	if v, ok := signInChecks.Get(outcome).(*expvar.Int); ok {
		return v.Value()
	}
	return 0
}

// IsSignInCheck reports whether req, to /refreshes, asks about the sign-in only: no query
// at all. A `sub` that is empty or cannot be read is a client that tried to subscribe.
func IsSignInCheck(req *http.Request) bool {
	return req.Method == http.MethodGet && req.URL.RawQuery == ""
}

func notASignInCheck(*http.Request) bool { return false }

// signInStands reports whether the sign-in behind verified claims stands, and has set the
// header then: the caller writes the answer. Otherwise the answer is written.
func signInStands(w http.ResponseWriter, req *http.Request, claims jwtutil.KrateoClaims) bool {
	err := api.CheckSignInNow(req.Context(), credsecret.Select(claims.UserInfo, credsecret.ClaimedIssuedAt(claims)))
	switch {
	case err == nil:
		signInChecks.Add("stands", 1)
		w.Header().Set(SignInHeader, SignInCurrent)
		return true
	case refuseEndedSignIn(w, req, err):
		signInChecks.Add("ended", 1)
	case errors.Is(err, api.ErrSignInNotFound):
		signInChecks.Add("no_secret", 1)
		_ = preDispatchUnauthorized(w, CauseSessionCredentialMissing, err)
	case errors.Is(err, api.ErrSignInBlocked):
		signInChecks.Add("blocked", 1)
		askAgain(w, CauseSignInBlocked, err)
	default:
		signInChecks.Add("cannot_tell", 1)
		askAgain(w, CauseSignInUnknown, api.ErrSignInUnknown)
	}
	return false
}

// askAgain writes a 503 with Retry-After: plumbing's Status and the cause.
func askAgain(w http.ResponseWriter, cause string, err error) {
	base := response.New(http.StatusServiceUnavailable, err)
	w.Header().Set("Retry-After", signInUnknownRetryAfter)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(credentialStatus{
		Kind: base.Kind, APIVersion: base.APIVersion, Status: base.Status, Message: base.Message, Reason: base.Reason, Code: base.Code,
		Details: credentialStatusDetails{Causes: []credentialStatusCause{{Reason: cause}}},
	})
}
