package main

// main_sign_in_check_test.go: the question whether a sign-in still stands is answered on
// GET /refreshes and nowhere else, on the routes as main mounts them.
// A failure of the rule starts with "RED:".

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/server/use"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/telemetry/rum"
)

func TestSignInCheck_OnTheRoutesAsMounted(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	const ns, user = "krateo-system", "some.person"
	cache.ResetSecretsSnapshotForTest()
	cache.ForceSecretsCacheReadyForTest(ns)
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	name := credsecret.SessionNames(user)[0]
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		name: {ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Annotations: map[string]string{endpoints.UsernameAnnotation: user}}},
	}})

	aud := middleware.AudienceOptions("snowplow.krateo-system")
	mux := http.NewServeMux()
	routes, chain := newRouteTable(mux), use.NewChain()
	mountServiceRoutes(routes, chain, debugAuthTestKeys, aud...)
	mountTelemetryRoute(routes, chain, debugAuthTestKeys, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }), aud...)
	registerDebugRoutes(routes, chain, debugAuthTestKeys, aud...)

	token := func(audience ...string) string {
		tok, err := jwtutil.CreateToken(jwtutil.CreateTokenOptions{Username: user, Groups: []string{"devs"}, Duration: time.Hour,
			KeyID: debugAuthTestKeyID, PrivateKey: debugAuthTestPrivateKey, Audience: audience})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	telemetry := func() *http.Request {
		return httptest.NewRequest(http.MethodPost, rum.Path, nil)
	}
	for _, c := range []struct {
		what   string
		req    *http.Request
		tok    string
		code   int
		header string
	}{
		{"the question, a token of ours", httptest.NewRequest(http.MethodGet, "/refreshes", nil), token(), http.StatusBadRequest, "current"},
		{"the question, a token for another service", httptest.NewRequest(http.MethodGet, "/refreshes", nil), token("events.krateo-system"), http.StatusUnauthorized, "current"},
		{"POST /refreshes", httptest.NewRequest(http.MethodPost, "/refreshes", nil), token("events.krateo-system"), http.StatusUnauthorized, ""},
		{"telemetry, a token for another service", telemetry(), token("events.krateo-system"), http.StatusUnauthorized, ""},
		{"telemetry, a token of ours", telemetry(), token(), http.StatusAccepted, ""},
		{"/debug/vars, a token for another service", httptest.NewRequest(http.MethodGet, "/debug/vars", nil), token("events.krateo-system"), http.StatusUnauthorized, ""},
	} {
		rec := httptest.NewRecorder()
		c.req.Header.Set("Authorization", "Bearer "+c.tok)
		mux.ServeHTTP(rec, c.req)
		if got := rec.Header().Get("X-Snowplow-Sign-In"); rec.Code != c.code || got != c.header {
			t.Errorf("RED: %s: %d, header %q; want %d, %q", c.what, rec.Code, got, c.code, c.header)
		}
	}
}
