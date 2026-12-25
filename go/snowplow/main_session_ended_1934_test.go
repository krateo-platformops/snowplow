package main

// main_session_ended_1934_test.go — #1934 through the real route registrars:
// every /debug route and the browser telemetry intake, which check only the
// token, refuse one issued before the person's sign-in was ended, from memory.

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

// s1934MainEnded publishes user's session Secret, ended at end and holding a
// credential again.
func s1934MainEnded(t *testing.T, user string, end time.Time) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	name := credsecret.SessionNames(user)[0]
	cache.ResetSecretsSnapshotForTest()
	cache.ForceSecretsCacheReadyForTest("krateo-system")
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{name: {
		ObjectMeta: metav1.ObjectMeta{Namespace: "krateo-system", Name: name, Annotations: map[string]string{
			endpoints.UsernameAnnotation: user, endpoints.ValidAfterAnnotation: endpoints.FormatValidAfter(end)}},
		Data: map[string][]byte{"server-url": []byte("https://k8s.example"), "token": []byte("t")},
	}}})
}

func s1934MainToken(t *testing.T, user string, groups []string, iat time.Time) string {
	t.Helper()
	tok, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{Username: user, Groups: groups, Duration: time.Hour,
		KeyID: debugAuthTestKeyID, PrivateKey: debugAuthTestPrivateKey, Principal: jwtutil.PrincipalHuman}, iat)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// The caller holds the /debug grant through a group written in the token: an
// ended sign-in must not keep it.
func TestIssue1934_DebugRoutes_RefuseAnEndedSignIn(t *testing.T) {
	i1362Watcher(t, i1362World(t)...)
	_, h := buildProdDebugMux(t)
	now := time.Now().Truncate(time.Second)
	for name, end := range map[string]time.Time{
		"the moment is past":          now.Add(-10 * time.Minute),
		"the moment is still to come": now.Add(2 * time.Second), // authn 0.88.0
	} {
		s1934MainEnded(t, i1362Operator.user, end)
		old := s1934MainToken(t, i1362Operator.user, i1362Operator.groups, end.Add(-time.Minute))
		for _, pattern := range debugRoutePatterns {
			if code := statusForMethod(t, h, methodOf(t, pattern), debugProbePaths[pattern], old); code != http.StatusUnauthorized {
				t.Errorf("%s: %s with a token of the ended sign-in = %d, want 401", name, pattern, code)
			}
		}
		fresh := s1934MainToken(t, i1362Operator.user, i1362Operator.groups, end)
		if code := getStatus(t, h, "/debug/vars", fresh); code != http.StatusOK {
			t.Errorf("CONTROL: %s: /debug/vars with a token issued at the moment = %d, want 200", name, code)
		}
	}
}

func TestIssue1934_TelemetryIntake_RefusesAnEndedSignIn(t *testing.T) {
	const user = "s1934-rum"
	c := newCollector(t, nil)
	defer c.srv.Close()
	h := telemetryRouter(t, c.srv.URL+"/v1/traces")
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	s1934MainEnded(t, user, end)
	body := otlpBody(t, "krateo-portal", nil, widgetFetch())
	rec := postRUM(t, h, s1934MainToken(t, user, []string{"devs"}, end.Add(-time.Minute)), body)
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), `"reason":"SessionEnded"`) {
		t.Errorf("a token of the ended sign-in: %d, want 401 SessionEnded", rec.Code)
	}
	if rec := postRUM(t, h, s1934MainToken(t, user, []string{"devs"}, end.Add(time.Minute)), body); rec.Code == http.StatusUnauthorized {
		t.Error("CONTROL: a token of the new sign-in was refused")
	}
}
