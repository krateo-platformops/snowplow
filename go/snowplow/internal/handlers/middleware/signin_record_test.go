// signin_record_test.go — what a verified token says about the sign-in it comes
// from is on the audit record of the request, through the REAL
// middleware.UserConfig: when the request is served, and when it is refused
// after the token was verified. A token somebody else acts with says nothing
// about it, whatever it carries.
package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"

	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"github.com/krateo-platformops/snowplow/internal/testsupport/auditcheck"
)

func TestUserConfig_TheSignInIsOnTheRecord(t *testing.T) {
	signedIn := time.Now().Add(-time.Minute).Truncate(time.Second)
	aud := []string{"agentiko.krateo-system"}
	act := &jwtutil.Actor{Sub: d1560Actor, Principal: "agent"}
	groups := []string{su994Group}
	for _, c := range []struct {
		name   string
		act    *jwtutil.Actor
		aud    []string
		stated bool // the token carries both claims
		want   bool // the record has both
	}{
		{"the person's own", nil, nil, true, true},
		{"exchanged by the person: aud, no act", nil, aud, true, true},
		{"delegated: act", act, nil, true, false},
		{"delegated: act and aud", act, aud, true, false},
		{"says nothing", nil, nil, false, false},
	} {
		for _, served := range []bool{true, false} {
			name := c.name + ", served"
			if !served {
				name = c.name + ", refused after it was verified"
			}
			t.Run(name, func(t *testing.T) {
				held := []*corev1.Secret{}
				if served {
					held = append(held, su994Secret(credsecret.SessionNames(su994User)[0], su994Session),
						d1560Secret(t, d1560Actor, d1560Delegated, groups, time.Time{}, time.Time{}))
				}
				su994Informer(t, held...)
				su994APIServer(t)

				opts := jwtutil.CreateTokenOptions{Username: su994User, Groups: groups, Duration: time.Hour,
					KeyID: testKeyID, PrivateKey: testPrivateKey, Principal: jwtutil.PrincipalHuman, Act: c.act, Audience: c.aud}
				if c.stated {
					opts.AuthTime, opts.AuthenticationMethods = signedIn, []string{"password", "otp"}
				}
				tok, err := jwtutil.CreateToken(opts)
				if err != nil {
					t.Fatal(err)
				}

				rec := audittest.NewRecorder(t)
				audit.SetDefault(audit.New(rec.Logger(audit.Scope)))
				t.Cleanup(func() { audit.SetDefault(nil) })
				ev := audit.Event{Action: "call", HTTPMethod: http.MethodPost, Verb: "create",
					Version: "v1", Resource: "configmaps", Namespace: "team-a", ObjectName: "x"}
				h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					done := ev
					done.Outcome, done.StatusCode = audit.OutcomeSuccess, http.StatusCreated
					audit.EmitRoute(r.Context(), done)
					w.WriteHeader(http.StatusOK)
				})
				route := audit.Route{Asked: func(*http.Request) audit.Event { return ev }}
				req := httptest.NewRequest(http.MethodPost, "/call", nil)
				req.Header.Set("Authorization", "Bearer "+tok)
				w := httptest.NewRecorder()
				audit.OpenRecord(route)(audit.Middleware()(middleware.UserConfig(testKeys, testAuthnNS)(h))).ServeHTTP(w, req)
				if (w.Code == http.StatusOK) != served || (!served && w.Code != http.StatusUnauthorized) {
					t.Fatalf("SETUP: answered %d %s", w.Code, w.Body)
				}

				if bad := auditcheck.Violations(audittest.Attributes(rec.Only(t))); len(bad) > 0 {
					t.Errorf("RED: the record does not conform: %v", bad)
				}
				got := map[string]string{}
				for _, kv := range audittest.Attributes(rec.Only(t)) {
					got[string(kv.Key)] = kv.Value.Emit()
				}
				wantMethods, wantTime := "", ""
				if c.want {
					wantMethods, wantTime = `["password","otp"]`, signedIn.UTC().Format(time.RFC3339)
				}
				if m, at := got["krateo.audit.authentication.methods"], got["krateo.audit.authentication.time"]; m != wantMethods || at != wantTime {
					t.Errorf("RED: methods %q time %q, want %q %q", m, at, wantMethods, wantTime)
				}
			})
		}
	}
}
