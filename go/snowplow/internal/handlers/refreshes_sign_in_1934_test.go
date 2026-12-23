// refreshes_sign_in_1934_test.go — #1934: GET /refreshes and the end of a
// sign-in (authn#260), through the production chain (RefreshAuth → Refreshes)
// over HTTP: an open stream closes when the annotation arrives, a new one of the
// ended sign-in is refused, and nobody else's stream is touched.
package handlers

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

const s1934NS = "krateo-system"

func s1934Token(t *testing.T, user string, iat time.Time) string {
	t.Helper()
	tok, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{Username: user, Groups: []string{"devs"},
		Duration: time.Hour, KeyID: refreshTestKeyID, PrivateKey: refreshTestPrivateKey}, iat)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// s1934Publish publishes the session Secrets of users, as the informer's rebuild
// does; ends gives the valid-after of those whose sign-in was ended.
func s1934Publish(t *testing.T, ends map[string]string, users ...string) {
	t.Helper()
	by := map[string]*corev1.Secret{}
	for _, u := range users {
		s := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: s1934NS, Name: credsecret.SessionNames(u)[0],
				Annotations: map[string]string{endpoints.UsernameAnnotation: u}},
			Data: map[string][]byte{"server-url": []byte("https://k8s.example"), "token": []byte("t")},
		}
		if v, ok := ends[u]; ok {
			s.Annotations[endpoints.ValidAfterAnnotation] = v
		}
		by[s.Name] = s
	}
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: by})
}

func s1934Setup(t *testing.T) {
	t.Helper()
	seedAuthTestWidget(t) // CACHE_ENABLED=true, and a widget userA's group may read
	cache.ResetSecretsSnapshotForTest()
	cache.ForceSecretsCacheReadyForTest(s1934NS)
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
}

// s1934Open opens a stream and returns a channel closed when the server ends it.
// It returns once the stream's first bytes have arrived.
func s1934Open(t *testing.T, base, tok string) (closed <-chan struct{}) {
	t.Helper()
	resp, cancel := openStream(t, base, "?sub="+subParam(t), func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+tok) })
	t.Cleanup(func() { cancel(); _ = resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PRE: the stream must open; status %d", resp.StatusCode)
	}
	first := make([]byte, 1)
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatalf("PRE: no first byte: %v", err)
	}
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		_, _ = io.Copy(io.Discard, resp.Body)
	}()
	return ch
}

func s1934Closes(ch <-chan struct{}, within time.Duration) bool {
	select {
	case <-ch:
		return true
	case <-time.After(within):
		return false
	}
}

// The armed stream and the idle one (REFRESH_SSE_ENABLED=false) alike.
func TestIssue1934_Refreshes_AnOpenStreamClosesWhenTheSignInIsEnded(t *testing.T) {
	for _, sse := range []string{"", "false"} {
		t.Run("REFRESH_SSE_ENABLED="+sse, func(t *testing.T) {
			t.Setenv("REFRESH_SSE_ENABLED", sse)
			s1934Setup(t)
			end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
			s1934Publish(t, nil, "userA", "userB")
			base := refreshServer(t)

			old := s1934Open(t, base, s1934Token(t, "userA", end.Add(-time.Minute)))
			fresh := s1934Open(t, base, s1934Token(t, "userA", end.Add(time.Minute)))
			other := s1934Open(t, base, s1934Token(t, "userB", end.Add(-time.Minute)))

			// CONTROL: an ordinary sign-in changes the Secrets and closes nothing.
			s1934Publish(t, nil, "userA", "userB", "userC")
			if s1934Closes(old, 100*time.Millisecond) {
				t.Fatal("CONTROL: a stream closed although nobody's sign-in was ended")
			}

			before := refreshStreamsEnded.Value()
			s1934Publish(t, map[string]string{"userA": endpoints.FormatValidAfter(end)}, "userA", "userB", "userC")
			if !s1934Closes(old, 5*time.Second) {
				t.Fatal("the stream of the ended sign-in is still open")
			}
			if s1934Closes(fresh, 200*time.Millisecond) {
				t.Error("the stream of the person's new sign-in was closed")
			}
			if s1934Closes(other, 0) {
				t.Error("another person's stream was closed")
			}
			if n := refreshStreamsEnded.Value() - before; n != 1 {
				t.Errorf("snowplow_refresh_streams_ended_sign_in moved by %d, want 1", n)
			}

			// The reconnect says why.
			resp, cancel := openStream(t, base, "?sub="+subParam(t), func(r *http.Request) {
				r.Header.Set("Authorization", "Bearer "+s1934Token(t, "userA", end.Add(-time.Minute)))
			})
			defer cancel()
			defer resp.Body.Close()
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			if resp.StatusCode != http.StatusUnauthorized || !strings.Contains(string(body), `"reason":"SessionEnded"`) {
				t.Errorf("a new stream of the ended sign-in: status %d, want 401 SessionEnded", resp.StatusCode)
			}
		})
	}
}

// An end that lands after RefreshAuth let the request through and before the
// stream waits for the signal is seen by the stream's first check.
func TestIssue1934_Refreshes_AnEndBeforeTheFirstWaitIsNotMissed(t *testing.T) {
	for _, sse := range []string{"", "false"} {
		t.Run("REFRESH_SSE_ENABLED="+sse, func(t *testing.T) {
			t.Setenv("REFRESH_SSE_ENABLED", sse)
			s1934Setup(t)
			end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
			s1934Publish(t, map[string]string{"userA": endpoints.FormatValidAfter(end)}, "userA")

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ctx = xcontext.BuildContext(credsecret.WithIssuedAt(ctx, end.Add(-time.Minute)),
				xcontext.WithUserInfo(jwtutil.UserInfo{Username: "userA", Groups: []string{"devs"}}))
			done := make(chan struct{})
			go func() {
				defer close(done)
				Refreshes()(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/refreshes?sub="+subParam(t), nil).WithContext(ctx))
			}()
			if !s1934Closes(done, 5*time.Second) {
				t.Fatal("the stream is waiting although the sign-in had already been ended")
			}
		})
	}
}
