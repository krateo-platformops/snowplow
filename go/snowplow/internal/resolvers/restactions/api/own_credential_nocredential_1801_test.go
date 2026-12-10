package api

// own_credential_nocredential_1801_test.go — #1801 at every RESTAction
// own-credential stage (no endpointRef: resolveOne(nil) → resolveOwn): a
// session or step-up Secret the caller owns that holds no credential material
// (authn#196 strips an expired person's certificate and key, keeping the CA,
// server URL, proxy URL and metadata) is a MISSING credential. Through the REAL
// api.Resolve, served under audit.Middleware as the pod serves a /call, from
// the informer half and from the apiserver half alike, the stages fail before
// anything is sent, with exactly the error, the output and the audit rows a
// NotFound gives. Before #1801 it was Held, and the stages dialled with no
// credential, i.e. as the anonymous user.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

const nc1801User = "nc1801-ann"

// nc1801Target is the cluster the stripped Secret points at: any request to it
// (directly, or through it as the proxy) fails the test.
func nc1801Target(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		t.Errorf("MUST NEVER: a stage dialled with a credential-less Secret: %s %s (Authorization present: %v)",
			r.Method, r.URL.Path, r.Header.Get("Authorization") != "")
		w.WriteHeader(http.StatusTeapot)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

// nc1801Stripped is the caller's credential Secret called name as authn leaves
// it after a strip: owned, CA, server URL and proxy URL, the strip marker, and
// no certificate, key, token or password.
func nc1801Stripped(name, target string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: oc1382NS, Name: name, Annotations: map[string]string{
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

// nc1801Run is what one resolve left behind: its output, the resolveOne error
// of the own-credential stage, and each audit row's decisive keys.
type nc1801Run struct {
	out  map[string]any
	err  string
	rows []map[string]string
}

// nc1801Resolve runs one RESTAction with a write own-credential stage for the
// caller (a write, so its refusal is an audit row), served through
// audit.Middleware as a /call is, then the same stage's endpoint resolve alone.
func nc1801Resolve(t *testing.T, rc *rest.Config, groups []string) nc1801Run {
	t.Helper()
	var run nc1801Run
	rec := audittest.NewRecorder(t)
	audit.SetDefault(audit.New(rec.Logger(audit.Scope)))
	t.Cleanup(func() { audit.SetDefault(nil) })
	h := audit.Middleware()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx := withUserOn1291(r.Context(), nc1801User, groups...)
		run.out = Resolve(ctx, ResolveOptions{RC: rc, AuthnNS: oc1382NS,
			RESTActionNamespace: oc1382NS, RESTActionName: "ra1801",
			Items: []*templates.API{su994Stage("create", http.MethodPost, su994WritePth)}})
	}))
	req := httptest.NewRequest(http.MethodGet, "/call?apiVersion=templates.krateo.io/v1&resource=restactions&namespace=krateo-system&name=ra1801", nil)
	req.RemoteAddr = "10.0.0.9:41000"
	h.ServeHTTP(httptest.NewRecorder(), req)
	for _, r := range rec.Records() {
		a := attrs22(r)
		row := map[string]string{"body": r.Body().AsString()}
		for _, k := range []string{krateoaudit.KeyOutcome, krateoaudit.KeyDenialReason, krateoaudit.KeyRESTActionStage,
			krateoaudit.KeyAction, krateoaudit.KeyHTTPStatusCode} {
			if v, ok := a[k]; ok {
				row[k] = v
			}
		}
		run.rows = append(run.rows, row)
	}
	m := &endpointReferenceMapper{authnNS: oc1382NS, username: nc1801User, groups: groups, rc: rc}
	if _, _, err := m.resolveOne(context.Background(), nil); err != nil {
		run.err = err.Error()
		if !apierrors.IsNotFound(err) {
			t.Fatalf("the own-credential resolve failed with %v, want a NotFound", err)
		}
	}
	return run
}

func nc1801World(t *testing.T) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	cache.SetGlobal(nil)
	prev := env.TestMode()
	env.SetTestMode(true) // keep the Secret's server-url: the target below
	t.Cleanup(func() { env.SetTestMode(prev) })
}

func TestIssue1801_Stage_OwnedSecretWithoutCredentialIsMissing(t *testing.T) {
	for _, kind := range []struct {
		name   string
		groups []string
	}{
		{"session", []string{"devs"}},
		{"step-up", []string{"devs", credsecret.StepUpGroup}},
	} {
		name := credsecret.For(nc1801User, kind.groups)[0]

		t.Run(kind.name, func(t *testing.T) {
			nc1801World(t)
			// The reference: the Secret is absent from the informer and
			// NotFound on the apiserver.
			oc1382Informer(t, []*corev1.Secret{})
			rc, _ := oc1382APIServer(t, nil)
			notFound := nc1801Resolve(t, rc, kind.groups)
			if notFound.err == "" || len(notFound.rows) == 0 {
				t.Fatalf("PRE: the NotFound reference must fail the stage and write the write stage's row; got err=%q rows=%v",
					notFound.err, notFound.rows)
			}

			for _, src := range []string{"informer", "apiserver"} {
				t.Run(src, func(t *testing.T) {
					target, hits := nc1801Target(t)
					stripped := nc1801Stripped(name, target.URL)
					if src == "informer" {
						oc1382Informer(t, []*corev1.Secret{stripped})
					} else {
						oc1382Informer(t, []*corev1.Secret{})
					}
					rc, asked := oc1382APIServer(t, nil, stripped)

					got := nc1801Resolve(t, rc, kind.groups)
					if n := hits.Load(); n != 0 {
						t.Fatalf("%d requests reached the Secret's cluster", n)
					}
					if got.err != notFound.err {
						t.Fatalf("the own-credential error reads %q, want a NotFound's %q", got.err, notFound.err)
					}
					if !reflect.DeepEqual(got.out, notFound.out) {
						t.Fatalf("the resolve output differs from a NotFound's:\n got  %v\n want %v", got.out, notFound.out)
					}
					if !reflect.DeepEqual(got.rows, notFound.rows) {
						t.Fatalf("the audit rows differ from a NotFound's:\n got  %v\n want %v", got.rows, notFound.rows)
					}
					for _, n := range asked() {
						if n != name {
							t.Fatalf("the apiserver was asked for %q; only the credential's own name may be read (%v)", n, asked())
						}
					}

					// The informer half never serves it.
					if _, served, err := FromInformerOwnSecret(context.Background(), oc1382NS, ownCred(nc1801User, kind.groups...)); served || err != nil {
						t.Fatalf("FromInformerOwnSecret served=%v err=%v; want a soft miss", served, err)
					}

					// CONTROL (the instrument can say yes): the same Secret
					// with a token is the caller's credential, and the stage
					// resolves it.
					held := stripped.DeepCopy()
					held.Data["token"] = []byte("tok-1801")
					if src == "informer" {
						oc1382Informer(t, []*corev1.Secret{held})
					} else {
						oc1382Informer(t, []*corev1.Secret{})
					}
					rc, _ = oc1382APIServer(t, nil, held)
					m := &endpointReferenceMapper{authnNS: oc1382NS, username: nc1801User, groups: kind.groups, rc: rc}
					ep, _, err := m.resolveOne(context.Background(), nil)
					if err != nil || ep.Token != "tok-1801" || ep.ServerURL != target.URL {
						t.Fatalf("CONTROL: an owned Secret with a token resolved %q/%q, %v", ep.ServerURL, ep.Token, err)
					}
				})
			}
		})
	}
}
