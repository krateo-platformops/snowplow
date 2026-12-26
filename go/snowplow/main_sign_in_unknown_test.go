package main

// main_sign_in_unknown_test.go — what the routes that check only the token
// answer while the Secrets have not been read: /refreshes, the browser telemetry
// intake and /debug, through the real registrars and middleware, over the real
// start of the Secrets informer. Four starts in which nothing was read (the
// first list is late, it fails, no client can be built, there is no watcher) and
// the ordinary one.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

const siuNS = "krateo-system"

// siuWorld is a pod's routes, an apiserver holding the operator's session Secret
// ended at end, and one token from before and one from after that moment.
type siuWorld struct {
	debug, refreshes, telemetry http.Handler

	secret     *corev1.Secret
	old, fresh string
	body       []byte      // a valid browser batch
	away       atomic.Bool // the apiserver answers 500

	watch k8stesting.WatchReactionFunc // decides about each watch first, when set
}

func newSIUWorld(t *testing.T) *siuWorld {
	t.Helper()
	i1362Watcher(t, i1362World(t)...) // cache on, RBAC read
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("REFRESH_SSE_ENABLED", "")
	cache.ResetSignInUnknownForTest()
	t.Cleanup(cache.ResetSignInUnknownForTest)
	siuReset(t)
	t.Cleanup(func() { siuReset(t) })
	cache.ResetPhase1DoneForTest()
	cache.MarkPhase1Done()
	t.Cleanup(cache.ResetPhase1DoneForTest)

	user, end := i1362Operator.user, time.Now().Add(-10*time.Minute).Truncate(time.Second)
	w := &siuWorld{
		secret: &corev1.Secret{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
			ObjectMeta: metav1.ObjectMeta{Namespace: siuNS, Name: credsecret.SessionNames(user)[0], Annotations: map[string]string{
				endpoints.UsernameAnnotation: user, endpoints.ValidAfterAnnotation: endpoints.FormatValidAfter(end)}},
			Data: map[string][]byte{"server-url": []byte("https://k8s.example"), "token": []byte("t")},
		},
		old:   s1934MainToken(t, user, i1362Operator.groups, end.Add(-time.Minute)),
		fresh: s1934MainToken(t, user, i1362Operator.groups, end.Add(time.Minute)),
		body:  otlpBody(t, "krateo-portal", nil, widgetFetch()),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var out any = w.secret
		name := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/"+siuNS+"/secrets/")
		if w.away.Load() {
			out = &apierrors.NewInternalError(errors.New("synthetic")).ErrStatus
		} else if name != w.secret.Name {
			out = &apierrors.NewNotFound(corev1.Resource("secrets"), name).ErrStatus
		}
		rw.Header().Set("Content-Type", "application/json")
		if s, ok := out.(*metav1.Status); ok {
			s.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}
			rw.WriteHeader(int(s.Code))
		}
		_ = json.NewEncoder(rw).Encode(out)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) { return &rest.Config{Host: srv.URL}, nil }))

	c := newCollector(t, nil)
	t.Cleanup(c.srv.Close)
	w.telemetry = telemetryRouter(t, c.srv.URL+"/v1/traces")
	_, w.debug = buildProdDebugMux(t)
	w.refreshes = middleware.RefreshAuth(debugAuthTestKeys)(handlers.Refreshes())
	return w
}

// siuReset ends whatever rebuild still runs and forgets the Secrets.
func siuReset(t *testing.T) {
	t.Helper()
	cache.ResetSecretsInformerForTest()
	siuWait(t, "the rebuild to end", func() bool {
		running, pending := cache.SecretsRebuildStateForTest()
		return !running && !pending
	})
	cache.ResetSecretsSnapshotForTest()
}

func siuWait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("RED: timed out waiting for %s", what)
		}
	}
}

// start runs the real start of the Secrets informer over a fake client holding
// the operator's Secret; list, when set, decides about each list first.
func (w *siuWorld) start(t *testing.T, list k8stesting.ReactionFunc) {
	t.Helper()
	cli := fake.NewSimpleClientset(w.secret.DeepCopy())
	if list != nil {
		cli.PrependReactor("list", "secrets", list)
	}
	if w.watch != nil {
		cli.PrependWatchReactor("secrets", w.watch)
	}
	t.Cleanup(cache.SetSecretsClientForTest(cli))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := cache.StartSecretsInformer(ctx, nil, siuNS); err != nil {
		t.Fatal(err)
	}
}

// asked is every request that only the token is checked for.
func (w *siuWorld) asked(t *testing.T, tok string) map[string]*httptest.ResponseRecorder {
	t.Helper()
	return map[string]*httptest.ResponseRecorder{
		"GET /refreshes":  i1362Drive(t, w.refreshes, http.MethodGet, "/refreshes", tok),
		"POST /refreshes": i1362Drive(t, w.refreshes, http.MethodPost, "/refreshes", tok),
		"telemetry":       postRUM(t, w.telemetry, tok, w.body),
	}
}

// wantUnknown: 503, ask again, nothing about the person.
func (w *siuWorld) wantUnknown(t *testing.T, what string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "5" {
		t.Errorf("RED: %s = %d, Retry-After %q; want 503 and 5", what, rec.Code, rec.Header().Get("Retry-After"))
		return
	}
	if s := i1362DecodeStatus(t, rec); s.Reason != "ServiceUnavailable" || strings.Contains(rec.Body.String(), `"causes"`) {
		t.Errorf("%s: body %+v, want a ServiceUnavailable Status without a cause", what, s)
	}
	for _, h := range []string{"WWW-Authenticate", handlers.RefreshesCauseHeader} {
		if v := rec.Header().Get(h); v != "" {
			t.Errorf("%s: header %s = %q, want none", what, h, v)
		}
	}
	if b := rec.Body.String(); strings.Contains(b, i1362Operator.user) || strings.Contains(b, w.secret.Name) {
		t.Errorf("%s: the answer names somebody", what)
	}
}

func siuWantEnded(t *testing.T, what string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusUnauthorized || !strings.Contains(rec.Body.String(), `"reason":"SessionEnded"`) {
		t.Errorf("RED: %s with a token of the ended sign-in = %d, want 401 SessionEnded", what, rec.Code)
	}
}

// wantUnread: nothing was read, and every route behaves so.
func (w *siuWorld) wantUnread(t *testing.T) {
	t.Helper()
	paths := i1362AuthorizedPaths()
	before := cache.SignInUnknownTotal()
	n := uint64(0)
	for which, tok := range map[string]string{"old": w.old, "fresh": w.fresh} {
		for route, rec := range w.asked(t, tok) {
			w.wantUnknown(t, route+" ("+which+" token)", rec)
			n++
		}
	}
	// What the token says by itself comes first.
	if rec := i1362Drive(t, w.refreshes, http.MethodGet, "/refreshes", mintDebugToken(t, -time.Hour)); rec.Code != http.StatusUnauthorized {
		t.Errorf("an expired token = %d, want 401", rec.Code)
	}
	// /debug is where an operator looks: it asks the apiserver.
	for _, pattern := range debugRoutePatterns {
		siuWantEnded(t, pattern, i1362Drive(t, w.debug, methodOf(t, pattern), paths[pattern], w.old))
	}
	if code := getStatus(t, w.debug, "/debug/vars", w.fresh); code != http.StatusOK {
		t.Errorf("RED: /debug/vars with a token of the new sign-in = %d, want 200", code)
	}
	w.away.Store(true)
	for _, pattern := range debugRoutePatterns {
		for which, tok := range map[string]string{"old": w.old, "fresh": w.fresh} {
			w.wantUnknown(t, pattern+" ("+which+" token, no apiserver)", i1362Drive(t, w.debug, methodOf(t, pattern), paths[pattern], tok))
			n++
		}
	}
	w.away.Store(false)
	if got := cache.SignInUnknownTotal() - before; got != n {
		t.Errorf("RED: %d requests counted, %d were answered 503", got, n)
	}
	w.wantReady(t)
}

// wantRead: the Secrets were read, and every route answers from memory.
func (w *siuWorld) wantRead(t *testing.T) {
	t.Helper()
	paths := i1362AuthorizedPaths()
	before := cache.SignInUnknownTotal()
	w.away.Store(true) // memory answers: nobody is asked
	for route, rec := range w.asked(t, w.old) {
		siuWantEnded(t, route, rec)
	}
	for _, pattern := range debugRoutePatterns {
		siuWantEnded(t, pattern, i1362Drive(t, w.debug, methodOf(t, pattern), paths[pattern], w.old))
	}
	if rec := i1362Drive(t, w.refreshes, http.MethodGet, "/refreshes", w.fresh); rec.Code != http.StatusBadRequest ||
		rec.Header().Get(handlers.RefreshesCauseHeader) != handlers.CauseSubscriptionMissing {
		t.Errorf("RED: GET /refreshes with a token of the new sign-in = %d, want 400 %s", rec.Code, handlers.CauseSubscriptionMissing)
	}
	if rec := postRUM(t, w.telemetry, w.fresh, w.body); rec.Code/100 != 2 {
		t.Errorf("RED: the telemetry intake with a token of the new sign-in = %d, want 2xx", rec.Code)
	}
	if code := getStatus(t, w.debug, "/debug/vars", w.fresh); code != http.StatusOK {
		t.Errorf("RED: /debug/vars with a token of the new sign-in = %d, want 200", code)
	}
	w.away.Store(false)
	if got := cache.SignInUnknownTotal() - before; got != 0 {
		t.Errorf("RED: %d requests counted as unknown", got)
	}
	w.wantReady(t)
}

// wantReady: the probes do not depend on it, so no pod is restarted or taken out
// of the Service for it.
func (w *siuWorld) wantReady(t *testing.T) {
	t.Helper()
	for _, p := range []string{"/health", "/readyz"} {
		if code := getStatus(t, w.debug, p, ""); code != http.StatusOK {
			t.Errorf("RED: %s = %d, want 200", p, code)
		}
	}
}

// The ordinary start: the list is there when the start returns, so no request is
// ever answered 503.
func TestSignInUnknown_TheOrdinaryStart(t *testing.T) {
	w := newSIUWorld(t)
	w.start(t, nil)
	w.wantRead(t)
}

func TestSignInUnknown_TheFirstListIsLate(t *testing.T) {
	w := newSIUWorld(t)
	t.Cleanup(cache.SetSecretsInitialSyncWaitForTest(200 * time.Millisecond))
	arrives := make(chan struct{})
	release := sync.OnceFunc(func() { close(arrives) })
	t.Cleanup(release)
	w.start(t, func(k8stesting.Action) (bool, runtime.Object, error) {
		<-arrives
		return false, nil, nil
	})
	w.wantUnread(t)
	release()
	siuWait(t, "the routes to answer again, without anyone's help", func() bool { return getStatus(t, w.refreshes, "/refreshes", w.fresh) != http.StatusServiceUnavailable })
	w.wantRead(t)
}

func TestSignInUnknown_TheFirstListFails(t *testing.T) {
	w := newSIUWorld(t)
	t.Cleanup(cache.SetSecretsInitialSyncWaitForTest(200 * time.Millisecond))
	var healed atomic.Bool
	w.start(t, func(k8stesting.Action) (bool, runtime.Object, error) {
		if healed.Load() { // a real list has a resourceVersion; the fake clientset's has none
			return true, &corev1.SecretList{ListMeta: metav1.ListMeta{ResourceVersion: "7"}, Items: []corev1.Secret{*w.secret.DeepCopy()}}, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("synthetic"))
	})
	w.wantUnread(t)
	healed.Store(true)
	siuWait(t, "the routes to answer again, without anyone's help", func() bool { return getStatus(t, w.refreshes, "/refreshes", w.fresh) != http.StatusServiceUnavailable })
	siuWait(t, "the cache to vouch for credentials again", cache.SecretsCacheServable)
	w.wantRead(t)
}

// A watch that breaks after the first list leaves the cache unable to vouch for
// credentials until a list at a later position (#1959); here every list has the
// same one. The Secrets were read all the same: no route answers 503 for it.
func TestSignInUnknown_AWatchThatBreaksLater(t *testing.T) {
	w := newSIUWorld(t)
	w.watch = func(k8stesting.Action) (bool, watch.Interface, error) {
		return true, nil, apierrors.NewForbidden(corev1.Resource("secrets"), "", errors.New("synthetic"))
	}
	w.start(t, func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.SecretList{ListMeta: metav1.ListMeta{ResourceVersion: "7"}, Items: []corev1.Secret{*w.secret.DeepCopy()}}, nil
	})
	siuWait(t, "the cache to stop vouching for credentials", func() bool { return !cache.SecretsCacheServable() })
	w.wantRead(t)
}

func TestSignInUnknown_NoClient(t *testing.T) {
	w := newSIUWorld(t)
	if err := cache.StartSecretsInformer(context.Background(), nil, siuNS); err == nil {
		t.Fatal("PRE: without a rest config there is no client")
	}
	w.wantUnread(t)
}

// The start of the informer is never reached; main named the namespace before
// (TestSignInUnknown_TheProgramWithoutAWatcher).
func TestSignInUnknown_NoWatcher(t *testing.T) {
	w := newSIUWorld(t)
	cache.SetSecretsNamespace(siuNS)
	w.wantUnread(t)
}

// An end can be written on any of the person's Secrets; /debug asks for each.
func TestSignInUnknown_DebugAsksForEverySecretOfThePerson(t *testing.T) {
	w := newSIUWorld(t)
	cache.SetSecretsNamespace(siuNS)
	names := credsecret.Select(jwtutil.UserInfo{Username: i1362Operator.user, Groups: i1362Operator.groups}, time.Now()).SignInNames()
	if len(names) < 2 {
		t.Fatalf("PRE: %d names, want the session's and the step-up's", len(names))
	}
	for i, name := range names {
		w.secret.Name = name
		siuWantEnded(t, fmt.Sprintf("/debug/vars, the end on Secret %d of %d,", i+1, len(names)), i1362Drive(t, w.debug, http.MethodGet, "/debug/vars", w.old))
		if code := getStatus(t, w.debug, "/debug/vars", w.fresh); code != http.StatusOK {
			t.Errorf("CONTROL: /debug/vars with a token of the new sign-in = %d, want 200", code)
		}
	}
}

// An end that was read is final, also before the whole list is there.
func TestSignInUnknown_AnEndThatWasReadIsARefusal(t *testing.T) {
	w := newSIUWorld(t)
	t.Cleanup(cache.SetSecretsInitialSyncWaitForTest(200 * time.Millisecond))
	arrives := make(chan struct{})
	release := sync.OnceFunc(func() { close(arrives) })
	t.Cleanup(release)
	w.start(t, func(k8stesting.Action) (bool, runtime.Object, error) {
		<-arrives
		return false, nil, nil
	})
	if s := cache.SecretsSnapshotLoad(); s == nil || s.Synced || len(s.ByName) != 0 {
		t.Fatal("PRE: an empty copy that is not the whole list")
	}
	cache.PublishPartialSecretsSnapshotForTest(map[string]*corev1.Secret{w.secret.Name: w.secret})
	for route, rec := range w.asked(t, w.old) {
		siuWantEnded(t, route, rec)
	}
	for route, rec := range w.asked(t, w.fresh) {
		w.wantUnknown(t, route, rec)
	}
}

// Nothing is to be read with the cache off, or without a namespace: as before.
func TestSignInUnknown_NothingToRead(t *testing.T) {
	w := newSIUWorld(t)
	ok := http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(http.StatusNoContent) })
	h := middleware.RefreshAuth(debugAuthTestKeys)(ok)
	cache.SetSecretsNamespace("")
	if code := getStatus(t, h, "/refreshes", w.fresh); code != http.StatusNoContent {
		t.Errorf("RED: without a namespace = %d, want the handler", code)
	}
	t.Setenv("CACHE_ENABLED", "false")
	cache.SetSecretsNamespace(siuNS)
	for name, h := range map[string]http.Handler{"RefreshAuth": h, "DebugAuth": middleware.DebugAuth(debugAuthTestKeys)(ok)} {
		if code := getStatus(t, h, "/refreshes", w.fresh); code != http.StatusNoContent {
			t.Errorf("RED: %s with the cache off = %d, want the handler", name, code)
		}
	}
}

// One warning per pod, which names nobody, and a failure in the audit record of
// the one audited route.
func TestSignInUnknown_OneWarningAndAnAuditedFailure(t *testing.T) {
	t.Cleanup(func() { rbac.SetShadowParityEnabled(false) })
	w := newSIUWorld(t)
	cache.SetSecretsNamespace(siuNS)
	w.away.Store(true)
	audit.SetNamespaceReader(e2eNamespaces{})
	rows := audittest.NewRecorder(t)
	audit.SetDefault(audit.New(rows.Logger(audit.Scope)))
	t.Cleanup(func() { audit.SetDefault(nil) })
	var logged bytes.Buffer
	mux := http.NewServeMux()
	registerDebugRoutes(newRouteTable(mux), newRequestChain(slog.New(slog.NewJSONHandler(&logged, nil))), debugAuthTestKeys)

	for range 2 {
		w.wantUnknown(t, "POST "+handlers.ShadowParityPath, i1362Drive(t, mux, http.MethodPost, handlers.ShadowParityPath+"?enabled=true", w.fresh))
	}
	if rbac.ShadowParityEnabled() {
		t.Error("RED: the toggle ran")
	}
	var warnings []string
	for line := range strings.Lines(logged.String()) {
		if strings.Contains(line, `"auth.sign_in_unknown"`) {
			warnings = append(warnings, line)
		}
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], `"level":"WARN"`) ||
		strings.Contains(warnings[0], i1362Operator.user) || strings.Contains(warnings[0], w.secret.Name) {
		t.Errorf("RED: %d warnings for two requests, want one that names nobody", len(warnings))
	}
	recs := rows.Records()
	if len(recs) != 2 {
		t.Fatalf("%d audit rows, want 2", len(recs))
	}
	for _, r := range recs {
		a := map[string]string{}
		for _, kv := range audittest.Attributes(r) {
			a[string(kv.Key)] = kv.Value.Emit()
		}
		_, hasCode := a[krateoaudit.KeyHTTPStatusCode]
		if a[krateoaudit.KeyOutcome] != krateoaudit.OutcomeFailure || hasCode || r.Body().AsString() != audit.MessageCredentialUnreadable {
			t.Errorf("RED: outcome %q, status code present %t, body %q; want a failure without a code", a[krateoaudit.KeyOutcome], hasCode, r.Body().AsString())
		}
		audittest.AssertConformant(t, audit.Writer, r)
	}
}
