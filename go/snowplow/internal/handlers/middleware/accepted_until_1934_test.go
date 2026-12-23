// accepted_until_1934_test.go — #1934: AcceptedUntil is exactly the validator's
// own last moment, so an open stream neither ends while a reconnect with the same
// token would be let in again, nor outlives it.
package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/krateo-platformops/plumbing/jwtutil"

	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

func TestIssue1934_RefreshAuth_AcceptedUntilIsTheValidatorsLastMoment(t *testing.T) {
	keys := jwtutil.NewStaticKeySource(&testPrivateKey.PublicKey)
	synctest.Test(t, func(t *testing.T) { // time.Now and time.Sleep are the bubble's
		tok, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{Username: su994User, Groups: []string{su994Group},
			Duration: time.Hour, KeyID: testKeyID, PrivateKey: testPrivateKey}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		var until time.Time
		ask := func() (reached bool, rec *httptest.ResponseRecorder) {
			req := httptest.NewRequest(http.MethodGet, "/refreshes", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec = httptest.NewRecorder()
			middleware.RefreshAuth(keys)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				until, reached = middleware.AcceptedUntil(r.Context())
			})).ServeHTTP(rec, req)
			return reached, rec
		}
		if ok, rec := ask(); !ok {
			t.Fatalf("PRE: a valid token must be accepted; code=%d", rec.Code)
		}
		time.Sleep(time.Until(until) - time.Nanosecond)
		if ok, rec := ask(); !ok {
			t.Errorf("refused a moment before AcceptedUntil (code=%d): a stream would outlive its token", rec.Code)
		}
		time.Sleep(time.Nanosecond)
		if ok, rec := ask(); ok || rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), `"reason":"TokenExpired"`) {
			t.Errorf("at AcceptedUntil: accepted=%v code=%d, want 401 TokenExpired: a closed stream would be let in again", ok, rec.Code)
		}
	})
}
