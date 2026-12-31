//go:build unit

package dispatchers

// sign_in_check_busy_test.go: whoever asks whether a sign-in still stands may be the very
// service that a /call is waiting for. So the question waits for nothing that calls hold,
// and it is no customer's call: the refresher doesn't make way for it.
// A failure of the rule starts with "RED:".

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

func TestSignInCheck_IsAnsweredWhileCallsHang(t *testing.T) {
	const calls = 200
	e := orSetup(t, orFeed(""))
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	token := func(user string) string {
		tok, err := jwtutil.CreateToken(jwtutil.CreateTokenOptions{Username: user, Groups: psGroups(e.a), Duration: time.Hour, KeyID: "k", PrivateKey: key})
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	// alice's Secret is in memory, the newcomer's at the apiserver only.
	const newcomer = "newcomer"
	alice, newcomers := token(psAlice), token(newcomer)
	apiserver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		name := credsecret.SessionNames(newcomer)[0]
		if path.Base(r.URL.Path) != name {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(corev1.Secret{TypeMeta: metav1.TypeMeta{Kind: "Secret", APIVersion: "v1"}, ObjectMeta: authnMeta(psAuthnNS, name, newcomer)})
	}))
	t.Cleanup(apiserver.Close)
	t.Cleanup(credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) { return &rest.Config{Host: apiserver.URL}, nil }))
	name := credsecret.SessionNames(psAlice)[0]
	byName := map[string]*corev1.Secret{name: {ObjectMeta: authnMeta(psAuthnNS, name, psAlice)}}
	for n, s := range cache.SecretsSnapshotLoad().ByName {
		byName[n] = s
	}
	// Without a credential Secret of their own a person's call ends before the service is
	// asked. The apiserver of the test answers this token as Bob's: no right to the object.
	person := func(i int) string { return fmt.Sprintf("person-%d", i) }
	for i := range calls {
		n := credsecret.SessionNames(person(i))[0]
		byName[n] = &corev1.Secret{ObjectMeta: authnMeta(psAuthnNS, n, person(i)), Data: map[string][]byte{"server-url": []byte(e.saURL), "token": []byte("tok-" + psBob)}}
	}
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: byName})

	inside := -1
	h := middleware.RefreshesAuth(jwtutil.NewStaticKeySource(&key.PublicKey))(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		inside = CustomerInFlightCount()
		w.WriteHeader(http.StatusBadRequest)
	}))
	ask := func(tok string) (string, time.Duration) {
		req, rec := httptest.NewRequest(http.MethodGet, "/refreshes", nil), httptest.NewRecorder()
		req.Header.Set("Authorization", "Bearer "+tok)
		start := time.Now()
		h.ServeHTTP(rec, req)
		return rec.Header().Get(middleware.SignInHeader), time.Since(start)
	}
	for _, tok := range []string{alice, newcomers} {
		if got, _ := ask(tok); got != middleware.SignInCurrent || inside != 0 {
			t.Fatalf("HARNESS: at rest: %q, %d calls counted; want current and none", got, inside)
		}
	}

	free := make(chan struct{})
	e.src.says(orHangs(free))
	var all sync.WaitGroup
	t.Cleanup(all.Wait)
	t.Cleanup(sync.OnceFunc(func() { close(free) }))
	for i := range calls {
		kind := []string{"widget", "restaction"}[i%2]
		all.Go(func() { e.callAs(kind, e.user(person(i)), "") })
	}
	l1646WaitFor(t, "every call to be under way", func() bool { return CustomerInFlightCount() == calls && e.src.asked.Load() > 0 })

	answered := make(chan time.Duration, 1)
	go func() {
		got, took := ask(alice)
		if got != middleware.SignInCurrent {
			t.Errorf("RED: while %d calls hang the question is answered with %q", calls, got)
		}
		got, read := ask(newcomers)
		if got != middleware.SignInCurrent {
			t.Errorf("RED: while %d calls hang the question that needs a read is answered with %q", calls, got)
		}
		answered <- took + read
	}()
	select {
	case took := <-answered:
		t.Logf("both answered in %v while %d calls hang", took, calls)
	case <-time.After(5 * time.Second):
		t.Fatalf("RED: the question waits for the calls that hang")
	}
	if inside != calls {
		t.Errorf("RED: during the question %d calls count as a customer's, want the %d that hang", inside, calls)
	}
}
