// secrets_rebuild_wakeup_687_test.go — the #687 gap in the Secrets snapshot: a
// change that arrives while the rebuild before it is about to end must be
// published by itself, not by the next Secret event. The change here is the end
// of a sign-in (#1934): the person's older token is refused and their open
// stream closes. Real informer over a fake clientset, real middlewares.
package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

func eventually687(within time.Duration, cond func() bool) bool {
	for deadline := time.Now().Add(within); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

func TestSecretsRebuild687_AnEndInTheLastMomentOfARebuildIsNotMissed(t *testing.T) {
	seedAuthTestWidget(t) // CACHE_ENABLED=true, and a widget userA's group may read
	cache.ResetSecretsSnapshotForTest()
	cache.ResetSecretsInformerForTest()
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })

	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	name := credsecret.SessionNames("userA")[0]
	session := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: s1934NS, Name: name, ResourceVersion: "1",
			Annotations: map[string]string{endpoints.UsernameAnnotation: "userA"}},
		Data: map[string][]byte{"server-url": []byte("https://k8s.example"), "token": []byte("t")},
	}
	cli := fake.NewSimpleClientset(session.DeepCopy())
	t.Cleanup(cache.SetSecretsClientForTest(cli))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := cache.StartSecretsInformer(ctx, nil, s1934NS); err != nil {
		t.Fatal(err)
	}
	// The start publishes by itself, and its event asks for one more rebuild.
	time.Sleep(100 * time.Millisecond)
	if !eventually687(5*time.Second, func() bool { running, pending := cache.SecretsRebuildStateForTest(); return !running && !pending }) {
		t.Fatal("PRE: the rebuild never went quiet")
	}

	old, fresh := s1934Token(t, "userA", end.Add(-time.Minute)), s1934Token(t, "userA", end.Add(time.Minute))
	call := func(tok string) (reached bool, code int, body string) {
		h := middleware.UserConfig(refreshTestKeys, s1934NS)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { reached = true }))
		req := httptest.NewRequest(http.MethodGet, "/call", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return reached, rec.Code, rec.Body.String()
	}
	if reached, code, _ := call(old); !reached {
		t.Fatalf("PRE: before the end the token is served; code=%d", code)
	}
	base := refreshServer(t)
	oldStream, freshStream := s1934Open(t, base, old), s1934Open(t, base, fresh)

	// The end arrives in the window: its event finds the slot taken.
	var once sync.Once
	arrived := make(chan bool, 1)
	cache.SetSecretsRebuildExitHookForTest(func() {
		once.Do(func() {
			ended := session.DeepCopy()
			ended.ResourceVersion = "2"
			ended.Annotations[endpoints.ValidAfterAnnotation] = endpoints.FormatValidAfter(end)
			_, err := cli.CoreV1().Secrets(s1934NS).Update(ctx, ended, metav1.UpdateOptions{})
			asked := err == nil && eventually687(5*time.Second, func() bool { _, pending := cache.SecretsRebuildStateForTest(); return pending })
			time.Sleep(50 * time.Millisecond) // the event's scheduler has tried the slot by now
			arrived <- asked
		})
	})
	t.Cleanup(func() { cache.SetSecretsRebuildExitHookForTest(nil) })

	// Any other Secret starts the rebuild. It is the last event of this test but the end.
	other := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: s1934NS, Name: "other", ResourceVersion: "1"}}
	if _, err := cli.CoreV1().Secrets(s1934NS).Create(ctx, other, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case ok := <-arrived:
		if !ok {
			t.Fatal("PRE: the end did not arrive in the window")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("PRE: no rebuild reached its end")
	}

	if !eventually687(3*time.Second, func() bool {
		reached, code, body := call(old)
		return !reached && code == http.StatusUnauthorized && strings.Contains(body, `"reason":"SessionEnded"`)
	}) {
		t.Error("RED: a request with a token from before the end is still served, and no Secret event is due")
	}
	if !s1934Closes(oldStream, 3*time.Second) {
		t.Error("RED: the open stream of the ended sign-in is still open")
	}
	if reached, code, _ := call(fresh); !reached {
		t.Errorf("CONTROL: the person's new sign-in is refused; code=%d", code)
	}
	if s1934Closes(freshStream, 100*time.Millisecond) {
		t.Error("CONTROL: the stream of the person's new sign-in was closed")
	}
}
