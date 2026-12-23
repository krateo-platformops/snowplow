// refreshes_token_expiry_1934_test.go — #1934: an open /refreshes stream ends when
// its token stops being accepted, armed or idle, through the production chain
// (RefreshAuth → Refreshes) over HTTP. Also what happens to it when only the
// person's credential disappears, with no end of the sign-in written.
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
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

// s1934ShortToken is userA's token, already past its `exp` and still inside the
// validator's leeway: between 2 and 3 seconds are left. until is the first moment
// it is refused, as RefreshAuth itself gives it to the handler.
func s1934ShortToken(t *testing.T) (tok string, until time.Time) {
	t.Helper()
	tok, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{Username: "userA", Groups: []string{"devs"},
		Duration: -2 * time.Second, KeyID: refreshTestKeyID, PrivateKey: refreshTestPrivateKey}, time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/refreshes", nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	var ok bool
	middleware.RefreshAuth(refreshTestKeys)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		until, ok = middleware.AcceptedUntil(r.Context())
	})).ServeHTTP(httptest.NewRecorder(), req)
	if !ok {
		t.Fatal("PRE: RefreshAuth must accept the token and say until when")
	}
	return tok, until
}

func s1934Reopen(t *testing.T, base, tok string) (int, string) {
	t.Helper()
	resp, cancel := openStream(t, base, "?sub="+subParam(t), func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+tok) })
	defer cancel()
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return resp.StatusCode, "" // a stream: its body does not end
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return resp.StatusCode, string(body)
}

func TestIssue1934_Refreshes_AStreamEndsWhenItsTokenExpires(t *testing.T) {
	for _, sse := range []string{"", "false"} {
		t.Run("REFRESH_SSE_ENABLED="+sse, func(t *testing.T) {
			t.Setenv("REFRESH_SSE_ENABLED", sse)
			s1934Setup(t)
			s1934Publish(t, nil, "userA")
			base := refreshServer(t)
			ended := refreshStreamsEnded.Value()

			longer := s1934Open(t, base, s1934Token(t, "userA", time.Now().Add(-time.Minute)))
			tok, until := s1934ShortToken(t)
			short := s1934Open(t, base, tok)

			if !s1934Closes(short, 15*time.Second) {
				t.Fatal("the stream outlives its token")
			}
			if now := time.Now(); now.Before(until) {
				t.Errorf("the stream ended %s before its token did", until.Sub(now))
			}
			if s1934Closes(longer, 100*time.Millisecond) {
				t.Error("the stream of a token that is still valid ended too")
			}
			// The ordinary answer for an expired token: nobody's sign-in was ended.
			if code, body := s1934Reopen(t, base, tok); code != http.StatusUnauthorized || !strings.Contains(body, `"reason":"TokenExpired"`) {
				t.Errorf("the reconnect: status %d, want 401 TokenExpired", code)
			}
			if n := refreshStreamsEnded.Value() - ended; n != 0 {
				t.Errorf("snowplow_refresh_streams_ended_sign_in moved by %d for an expired token", n)
			}
		})
	}
}

// The end of the sign-in and of the token at the same time: the stream returns
// once, and counts at most one ended sign-in.
func TestIssue1934_Refreshes_EndAndExpiryTogether(t *testing.T) {
	for _, sse := range []string{"", "false"} {
		t.Run("REFRESH_SSE_ENABLED="+sse, func(t *testing.T) {
			t.Setenv("REFRESH_SSE_ENABLED", sse)
			s1934Setup(t)
			end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
			s1934Publish(t, map[string]string{"userA": endpoints.FormatValidAfter(end)}, "userA")
			ended := refreshStreamsEnded.Value()

			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			defer cancel()
			ctx = xcontext.BuildContext(credsecret.WithIssuedAt(ctx, end.Add(-time.Minute)),
				xcontext.WithUserInfo(jwtutil.UserInfo{Username: "userA", Groups: []string{"devs"}}))
			done := make(chan struct{})
			go func() {
				defer close(done)
				Refreshes()(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/refreshes?sub="+subParam(t), nil).WithContext(ctx))
			}()
			if !s1934Closes(done, 5*time.Second) {
				t.Fatal("the stream is still open")
			}
			if n := refreshStreamsEnded.Value() - ended; n > 1 {
				t.Errorf("one stream counted %d times", n)
			}
		})
	}
}

// A credential that disappears WITHOUT a valid-after, stripped or with its whole
// Secret, does not end a stream and does not refuse a new one: a route that checks
// only the token has nothing to compare it with. The stream then ends with its
// token (above); /call answers 401 at once (#1801). authn's "end" and "block"
// write the moment in the same update that takes the credential out, and that ends
// the stream, also on a Secret whose credential was already gone.
func TestIssue1934_Refreshes_OnlyTheCredentialDisappears(t *testing.T) {
	for _, sse := range []string{"", "false"} {
		t.Run("REFRESH_SSE_ENABLED="+sse, func(t *testing.T) {
			t.Setenv("REFRESH_SSE_ENABLED", sse)
			s1934Setup(t)
			end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
			stripped := func(ann map[string]string) {
				ann[endpoints.UsernameAnnotation] = "userA"
				name := credsecret.SessionNames("userA")[0]
				cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{name: {
					ObjectMeta: metav1.ObjectMeta{Namespace: s1934NS, Name: name, Annotations: ann},
					Data:       map[string][]byte{"server-url": []byte("https://k8s.example")},
				}}})
			}
			s1934Publish(t, nil, "userA")
			base := refreshServer(t)
			tok := s1934Token(t, "userA", end.Add(-time.Minute))
			stream := s1934Open(t, base, tok)

			stripped(map[string]string{credsecret.StrippedAtAnnotation: endpoints.FormatValidAfter(end)})
			if s1934Closes(stream, 200*time.Millisecond) {
				t.Fatal("the stream ended on a missing credential alone: the docs say it does not")
			}
			cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{}})
			if s1934Closes(stream, 200*time.Millisecond) {
				t.Fatal("the stream ended on a missing Secret alone: the docs say it does not")
			}
			if code, _ := s1934Reopen(t, base, tok); code != http.StatusOK {
				t.Errorf("a new stream without a credential: status %d, want 200", code)
			}

			stripped(map[string]string{endpoints.ValidAfterAnnotation: endpoints.FormatValidAfter(end)})
			if !s1934Closes(stream, 5*time.Second) {
				t.Fatal("the stream is still open although the sign-in was ended")
			}
		})
	}
}
