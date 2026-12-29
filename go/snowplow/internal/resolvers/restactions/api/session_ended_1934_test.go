package api

// session_ended_1934_test.go — #1934 at every RESTAction own-credential stage
// (no endpointRef: resolveOne(nil) → resolveOwn): when the person's sign-in was
// ended after the token was issued, the stage sends nothing, although the
// Secret holds a usable credential. The auth middleware refuses such a request
// before it starts; this is the end that arrives while a request runs. Through
// the REAL api.Resolve, from the informer half and from the apiserver half.

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

func TestIssue1934_Stage_NothingIsSentAfterTheSignInWasEnded(t *testing.T) {
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	for _, kind := range []struct {
		name   string
		groups []string
	}{
		{"session", []string{"devs"}},
		{"step-up", []string{"devs", credsecret.StepUpGroup}},
	} {
		for _, c := range []struct {
			name   string
			ctx    func(context.Context) context.Context
			limit  string
			sent   bool
			reason string
		}{
			{"old token", func(ctx context.Context) context.Context { return credsecret.WithIssuedAt(ctx, end.Add(-time.Minute)) }, endpoints.FormatValidAfter(end), false, "session_ended"},
			{"new token", func(ctx context.Context) context.Context { return credsecret.WithIssuedAt(ctx, end.Add(time.Minute)) }, endpoints.FormatValidAfter(end), true, ""},
			{"no iat on the context", func(ctx context.Context) context.Context { return ctx }, endpoints.FormatValidAfter(end), false, "session_credential_missing"},
			{"unreadable annotation", func(ctx context.Context) context.Context { return credsecret.WithIssuedAt(ctx, end.Add(time.Minute)) }, "yesterday", false, "session_credential_missing"},
		} {
			for _, src := range []string{"informer", "apiserver"} {
				t.Run(kind.name+"/"+c.name+"/"+src, func(t *testing.T) {
					nc1801World(t)
					target, dials := su994Upstream(t)
					sec := &corev1.Secret{
						ObjectMeta: metav1.ObjectMeta{Namespace: oc1382NS, Name: credsecret.For(nc1801User, kind.groups)[0],
							Annotations: map[string]string{endpoints.UsernameAnnotation: nc1801User, endpoints.ValidAfterAnnotation: c.limit}},
						Data: map[string][]byte{"server-url": []byte(target.URL), "token": []byte("tok-1934")},
					}
					if src == "informer" {
						oc1382Informer(t, []*corev1.Secret{sec})
					} else {
						oc1382Informer(t, []*corev1.Secret{})
					}
					rc, asked := oc1382APIServer(t, nil, sec)

					rec := audittest.NewRecorder(t)
					audit.SetDefault(audit.New(rec.Logger(audit.Scope)))
					t.Cleanup(func() { audit.SetDefault(nil) })
					h := audit.Middleware()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
						Resolve(c.ctx(withUserOn1291(r.Context(), nc1801User, kind.groups...)), ResolveOptions{RC: rc, AuthnNS: oc1382NS,
							RESTActionNamespace: oc1382NS, RESTActionName: "ra1934",
							Items: []*templates.API{su994Stage("create", http.MethodPost, su994WritePth)}})
					}))
					req := httptest.NewRequest(http.MethodGet, "/call?apiVersion=templates.krateo.io/v1&resource=restactions&namespace=krateo-system&name=ra1934", nil)
					req.RemoteAddr = "10.0.0.9:41000"
					h.ServeHTTP(httptest.NewRecorder(), req)

					if n := len(dials()); (n != 0) != c.sent {
						t.Fatalf("%d requests were sent with the caller's credential, want sent=%v", n, c.sent)
					}
					if src == "informer" && len(asked()) != 0 {
						t.Errorf("the apiserver was asked %d times for a Secret in memory", len(asked()))
					}
					if c.sent {
						return
					}
					recs := rec.Records()
					if len(recs) != 1 {
						t.Fatalf("%d audit rows for the write that was not sent, want 1", len(recs))
					}
					a := attrs22(recs[0])
					if a[krateoaudit.KeyOutcome] != krateoaudit.OutcomeDenied || a[krateoaudit.KeyDenialReason] != c.reason {
						t.Errorf("RED: outcome %q reason %q, want denied %s", a[krateoaudit.KeyOutcome], a[krateoaudit.KeyDenialReason], c.reason)
					}
					if said := a[krateoaudit.KeyAuthenticationStepUp] == "true"; said != (kind.name == "step-up") {
						t.Errorf("RED: the record says step-up %v for a %s token", said, kind.name)
					}
					audittest.AssertConformant(t, krateoaudit.WriterRequest, recs[0], audittest.AllowIncomplete(krateoaudit.RuleTarget))
				})
			}
		}
	}
}

// The refusal ends the read: no later name and no apiserver call may turn it
// into a credential, whatever the other Secret holds.
func TestIssue1934_OwnCredential_TheRefusalIsFinal(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	names := credsecret.SessionNames(oc1382X)
	exact := oc1382Secret(t, names[0], "tok-exact", oc1382X, "")
	legacy := oc1382Secret(t, names[1], "tok-legacy", oc1382X, "")
	exact.Annotations[endpoints.ValidAfterAnnotation] = endpoints.FormatValidAfter(end)
	cred := credsecret.Select(jwtutil.UserInfo{Username: oc1382X}, end.Add(-time.Minute))
	rc, asked := oc1382APIServer(t, nil, exact, legacy)

	ended := func(err error) bool {
		var r *credsecret.RefusedError
		return errors.As(err, &r) && r.Outcome == credsecret.SessionEnded
	}
	oc1382Informer(t, []*corev1.Secret{exact, legacy})
	if _, served, err := FromInformerOwnSecret(context.Background(), oc1382NS, cred); served || !ended(err) {
		t.Errorf("the informer half: served=%v refused=%v, want the refusal", served, ended(err))
	}
	if _, err := FromAPIServerOwnSecret(context.Background(), rc, oc1382NS, cred); !ended(err) {
		t.Errorf("the apiserver half: refused=%v, want the refusal", ended(err))
	}
	if n := len(asked()); n != 1 {
		t.Errorf("the apiserver half read %d names, want the exact one only", n)
	}
	m := &endpointReferenceMapper{authnNS: oc1382NS, username: oc1382X, issuedAt: end.Add(-time.Minute), rc: rc}
	if _, _, err := m.resolveOne(context.Background(), nil); !ended(err) {
		t.Errorf("a stage's own credential: refused=%v, want the refusal", ended(err))
	}
	if n := len(asked()); n != 1 {
		t.Errorf("the stage asked the apiserver although memory had answered (%d reads)", n)
	}
	// Another namespace's snapshot, or none, says nothing.
	if CheckSignIn("another-namespace", cred) != nil {
		t.Error("a snapshot of another namespace refused")
	}
	cache.ResetSecretsSnapshotForTest()
	if CheckSignIn(oc1382NS, cred) != nil {
		t.Error("no snapshot refused")
	}
}

// The Secrets cache becomes servable between the caller's look at memory and the
// read of the delegated Secret: memory is asked again, so the end the new copy
// carries is not missed, and nothing more is read.
func TestIssue1934_Delegated_MemoryIsAskedAgainWhenTheCacheRecovered(t *testing.T) {
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	up := newD1560Upstream(t)
	own := d1560Delegated(t, up.srv.URL, d1560TokDeleg, []string{d1560Group}, time.Time{}, time.Time{})
	up.serve(own)
	session := d1560Session(up.srv.URL)
	session.Annotations[endpoints.ValidAfterAnnotation] = endpoints.FormatValidAfter(end)
	d1560Snapshot(t, session) // the recovered cache, which the caller did not see
	read := func(iat time.Time) error {
		_, err := FromAPIServerOwnSecret(context.Background(), &rest.Config{Host: up.srv.URL}, su994NS, credsecret.Select(jwtutil.UserInfo{
			Username: d1560User, Groups: []string{d1560Group}, Act: &jwtutil.Actor{Sub: d1560Actor}}, iat))
		return err
	}
	var refused *credsecret.RefusedError
	if err := read(end.Add(-time.Minute)); !errors.As(err, &refused) || refused.Outcome != credsecret.SessionEnded {
		t.Fatalf("a token older than the end was not refused (refusal: %v)", refused != nil)
	}
	if err := read(end.Add(time.Minute)); err != nil {
		t.Fatal("CONTROL: a newer token was refused")
	}
	if gets, _ := up.record(); len(gets) != 2 {
		t.Errorf("%d reads for two tokens, want the delegated Secret only, once each", len(gets))
	}
}
