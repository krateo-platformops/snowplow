// userconfig_nocredential_1801_test.go — #1801 at the auth middleware: a
// session or step-up Secret the caller owns that holds no credential material
// (authn#196 strips an expired person's certificate and key, keeping the CA,
// server URL, proxy URL and metadata) is a MISSING credential. The request is
// refused before anything is sent, with exactly the 401 (status, body, cause,
// challenge) a NotFound gets — from the informer half and from the apiserver
// re-read alike. Before #1801 it was Held, and the request went out with no
// credential, i.e. as the anonymous user.
//
// The audit denial reason of the same refusal is pinned end to end in
// main_audit_e2e_test.go (TestAudit_E2E_C_TheLoginsOwnRefusalsAreOneRowEach).
package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/server/use"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

const nc1801User = "nc1801-ann"

// nc1801Target is the cluster the stripped Secret points at: any request to it
// (directly, or through it as the proxy) fails the test.
func nc1801Target(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		t.Errorf("MUST NEVER: a request was sent with a credential-less Secret: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusTeapot)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

// nc1801Stripped is the caller's credential Secret called name as authn leaves
// it after a strip: owned (the username annotation), CA, server URL and proxy
// URL, the strip marker, and no certificate, key, token or password.
func nc1801Stripped(name, target string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: testAuthnNS, Name: name, Annotations: map[string]string{
			endpoints.UsernameAnnotation:    nc1801User,
			credsecret.StrippedAtAnnotation: "2026-01-01T00:00:00Z",
		}},
		Data: map[string][]byte{
			"server-url":                 []byte(target),
			"proxy-url":                  []byte(target),
			"certificate-authority-data": []byte("Q0E="),
		},
	}
}

type nc1801Answer struct {
	code      int
	body      string
	challenge string
	reached   bool
}

func nc1801Serve(t *testing.T, tok string) nc1801Answer {
	t.Helper()
	var a nc1801Answer
	terminal := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		a.reached = true
		w.WriteHeader(http.StatusOK)
	})
	r := httptest.NewRequest(http.MethodGet, "/call?x=1", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	use.NewChain(middleware.UserConfig(testKeys, testAuthnNS)).Then(terminal).ServeHTTP(rec, r)
	a.code, a.body, a.challenge = rec.Code, rec.Body.String(), rec.Header().Get("WWW-Authenticate")
	return a
}

func TestIssue1801_Middleware_OwnedSecretWithoutCredentialIsMissing(t *testing.T) {
	for _, kind := range []struct {
		name   string
		groups []string
		cause  string
	}{
		{"session", []string{"devs"}, middleware.CauseSessionCredentialMissing},
		{"step-up", []string{"devs", credsecret.StepUpGroup}, middleware.CauseStepUpRequired},
	} {
		name := credsecret.For(nc1801User, kind.groups)[0]
		tok := o1382Token(t, nc1801User, kind.groups...)

		// The reference: the Secret is absent from the informer and NotFound
		// on the apiserver re-read.
		su994Informer(t)
		su994APIServer(t)
		notFound := nc1801Serve(t, tok)
		if notFound.reached || notFound.code != http.StatusUnauthorized || !strings.Contains(notFound.body, kind.cause) {
			t.Fatalf("%s PRE: the NotFound reference answered reached=%v %d %s", kind.name, notFound.reached, notFound.code, notFound.body)
		}

		for _, src := range []string{"informer", "apiserver"} {
			t.Run(kind.name+"/"+src, func(t *testing.T) {
				target, hits := nc1801Target(t)
				stripped := nc1801Stripped(name, target.URL)
				if src == "informer" {
					su994Informer(t, stripped)
				} else {
					su994Informer(t)
				}
				asked := su994APIServer(t, stripped)

				got := nc1801Serve(t, tok)
				if got.reached {
					t.Fatal("MUST NEVER: the handler was reached with a credential-less endpoint")
				}
				if got != notFound {
					t.Fatalf("the refusal differs from a NotFound's:\n got  %d %q challenge %q\n want %d %q challenge %q",
						got.code, got.body, got.challenge, notFound.code, notFound.body, notFound.challenge)
				}
				if n := hits.Load(); n != 0 {
					t.Fatalf("%d requests reached the Secret's cluster", n)
				}
				// The apiserver re-read is the same one a NotFound costs: the
				// Secret's name, once.
				if a := asked(); len(a) != 1 || a[0] != name {
					t.Fatalf("the re-read asked for %v, want exactly the credential's name", a)
				}

				// CONTROL (the instrument can say yes): the same Secret with a
				// token is the caller's credential and reaches the handler.
				held := stripped.DeepCopy()
				held.Data["token"] = []byte("tok-1801")
				if src == "informer" {
					su994Informer(t, held)
				} else {
					su994Informer(t)
				}
				su994APIServer(t, held)
				if ctl := nc1801Serve(t, tok); !ctl.reached || ctl.code != http.StatusOK {
					t.Fatalf("CONTROL: an owned Secret with a token answered reached=%v %d %s", ctl.reached, ctl.code, ctl.body)
				}
			})
		}
	}
}
