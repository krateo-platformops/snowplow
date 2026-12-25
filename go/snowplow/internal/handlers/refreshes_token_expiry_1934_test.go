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
	"testing/synctest"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

// s1934Stream is one stream as the handler asked its deadline for it.
type s1934Stream struct {
	at       time.Time
	expire   context.CancelFunc // the token expires now
	released chan struct{}      // closed when the handler gives the deadline back
}

// s1934Clock is a deadlineFunc that expires nothing by itself, so no test here
// depends on how long a machine takes to open a stream.
type s1934Clock chan s1934Stream

func (c s1934Clock) deadline(ctx context.Context, at time.Time) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	s := s1934Stream{at: at, expire: cancel, released: make(chan struct{})}
	c <- s
	return ctx, func() { cancel(); close(s.released) } // a second release panics
}

// s1934ClockServer is refreshServer with that clock.
func s1934ClockServer(t *testing.T) (string, s1934Clock) {
	t.Helper()
	clock := make(s1934Clock, 16)
	srv := httptest.NewServer(middleware.RefreshAuth(refreshTestKeys)(refreshes(clock.deadline)))
	t.Cleanup(srv.Close)
	return srv.URL, clock
}

// next is the deadline of the stream just opened.
func (c s1934Clock) next(t *testing.T) s1934Stream {
	t.Helper()
	select {
	case s := <-c:
		return s
	case <-time.After(5 * time.Second):
		t.Fatal("the stream has no deadline: it would outlive its token")
		return s1934Stream{}
	}
}

// s1934Watched is an open stream whose bytes are kept.
type s1934Watched struct {
	drop context.CancelFunc // the connection breaks
	end  chan struct{}      // closed when the body ended
	body string             // valid once end is closed
	err  error
}

func s1934Watch(t *testing.T, base, tok string) *s1934Watched {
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
	w := &s1934Watched{drop: cancel, end: make(chan struct{})}
	go func() {
		defer close(w.end)
		rest, err := io.ReadAll(resp.Body)
		w.body, w.err = string(first)+string(rest), err
	}()
	return w
}

// s1934ExpiredToken is tok's twin an hour after its expiry.
func s1934ExpiredToken(t *testing.T) string {
	t.Helper()
	tok, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{Username: "userA", Groups: []string{"devs"},
		Duration: -time.Hour, KeyID: refreshTestKeyID, PrivateKey: refreshTestPrivateKey}, time.Now().Add(-2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	return tok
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

// An open stream ends when its token expires, and only that stream. What the
// client learns: the stream just ends, with no word why; the reason is the 401 of
// the reconnect, TokenExpired or SessionEnded. A connection that merely broke
// reconnects with the same token.
func TestIssue1934_Refreshes_AStreamEndsWhenItsTokenExpires_TheReconnectSaysWhy(t *testing.T) {
	for _, sse := range []string{"", "false"} {
		for _, c := range []struct {
			name, reason string // reason "": the reconnect is served
			ended        int64
		}{
			{"the token expires", "TokenExpired", 0},
			{"the sign-in is ended", "SessionEnded", 1},
			{"the connection breaks", "", 0},
		} {
			t.Run("REFRESH_SSE_ENABLED="+sse+"/"+c.name, func(t *testing.T) {
				t.Setenv("REFRESH_SSE_ENABLED", sse)
				s1934Setup(t)
				end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
				s1934Publish(t, nil, "userA", "userB")
				base, clock := s1934ClockServer(t)
				ended := refreshStreamsEnded.Value()

				tok := s1934Token(t, "userA", end.Add(-time.Minute))
				claims, err := jwtutil.ValidateClaimsWithKeySource(refreshTestKeys, tok)
				if err != nil {
					t.Fatal(err)
				}
				stream := s1934Watch(t, base, tok)
				its := clock.next(t)
				if its.at.Before(claims.ExpiresAt.Time) {
					t.Errorf("the deadline is %s before the token's exp", claims.ExpiresAt.Sub(its.at))
				}
				other := s1934Watch(t, base, s1934Token(t, "userB", end.Add(-time.Minute)))
				clock.next(t)
				if s1934Closes(stream.end, 100*time.Millisecond) {
					t.Fatal("CONTROL: the stream ended before anything happened")
				}

				again := tok
				switch c.name {
				case "the token expires":
					its.expire()
					again = s1934ExpiredToken(t)
				case "the sign-in is ended":
					s1934Publish(t, map[string]string{"userA": endpoints.FormatValidAfter(end)}, "userA", "userB")
				default:
					stream.drop()
				}
				if !s1934Closes(stream.end, 5*time.Second) {
					t.Fatal("the stream is still open")
				}
				if !s1934Closes(its.released, 5*time.Second) {
					t.Error("the stream has ended and its deadline was not released")
				}
				if s1934Closes(other.end, 100*time.Millisecond) {
					t.Error("another person's stream ended too")
				}
				if c.reason != "" {
					if stream.err != nil {
						t.Errorf("the stream was cut, want a clean end: %v", stream.err)
					}
					for _, line := range strings.Split(stream.body, "\n") {
						if line == ": connected" || line == ": keepalive" || line == "" || line == "event: refresh" || strings.HasPrefix(line, "data: ") {
							continue
						}
						t.Errorf("the stream said something of its own: %q", line)
					}
				}
				if n := refreshStreamsEnded.Value() - ended; n != c.ended {
					t.Errorf("snowplow_refresh_streams_ended_sign_in moved by %d, want %d", n, c.ended)
				}

				code, body := s1934Reopen(t, base, again)
				if c.reason == "" {
					if code != http.StatusOK {
						t.Errorf("the reconnect: status %d, want 200", code)
					}
				} else if code != http.StatusUnauthorized || !strings.Contains(body, `"reason":"`+c.reason+`"`) {
					t.Errorf("the reconnect: status %d, want 401 %s", code, c.reason)
				}
			})
		}
	}
}

// The stream ends when the annotation ARRIVES, not at the moment it names, which
// lies up to 2 seconds ahead with authn 0.88.0. An hour ahead here, so the arrival
// is the only thing that can have ended it, however slow the machine.
func TestIssue1934_Refreshes_AMomentThatLiesAheadEndsTheStreamAtOnce(t *testing.T) {
	for _, sse := range []string{"", "false"} {
		t.Run("REFRESH_SSE_ENABLED="+sse, func(t *testing.T) {
			t.Setenv("REFRESH_SSE_ENABLED", sse)
			s1934Setup(t)
			s1934Publish(t, nil, "userA")
			base := refreshServer(t)
			tok := s1934Token(t, "userA", time.Now().Add(-time.Minute))
			stream := s1934Watch(t, base, tok)

			s1934Publish(t, map[string]string{"userA": endpoints.FormatValidAfter(time.Now().Add(time.Hour))}, "userA")
			if !s1934Closes(stream.end, 5*time.Second) {
				t.Fatal("the stream waits for the moment")
			}
			if code, body := s1934Reopen(t, base, tok); code != http.StatusUnauthorized || !strings.Contains(body, `"reason":"SessionEnded"`) {
				t.Errorf("a new stream before the moment: status %d, want 401 SessionEnded", code)
			}
		})
	}
}

// An OPEN stream hit by both at once, in either order: it ends once, gives its
// deadline back once (a second release panics) and counts at most one ended
// sign-in.
func TestIssue1934_Refreshes_EndAndExpiryTogether(t *testing.T) {
	for _, sse := range []string{"", "false"} {
		for _, first := range []string{"expiry first", "end first"} {
			t.Run("REFRESH_SSE_ENABLED="+sse+"/"+first, func(t *testing.T) {
				t.Setenv("REFRESH_SSE_ENABLED", sse)
				s1934Setup(t)
				end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
				s1934Publish(t, nil, "userA")
				base, clock := s1934ClockServer(t)
				ended := refreshStreamsEnded.Value()

				tok := s1934Token(t, "userA", end.Add(-time.Minute))
				stream := s1934Watch(t, base, tok)
				its := clock.next(t)
				publish := func() {
					s1934Publish(t, map[string]string{"userA": endpoints.FormatValidAfter(end)}, "userA")
				}
				if first == "expiry first" {
					its.expire()
					publish()
				} else {
					publish()
					its.expire()
				}
				if !s1934Closes(stream.end, 5*time.Second) {
					t.Fatal("the stream is still open")
				}
				if stream.err != nil {
					t.Errorf("the stream was cut, want a clean end: %v", stream.err)
				}
				if !s1934Closes(its.released, 5*time.Second) {
					t.Error("the deadline was not released")
				}
				if n := refreshStreamsEnded.Value() - ended; n > 1 {
					t.Errorf("one stream counted %d times", n)
				}
				if code, body := s1934Reopen(t, base, tok); code != http.StatusUnauthorized || !strings.Contains(body, `"reason":"SessionEnded"`) {
					t.Errorf("the reconnect: status %d, want 401 SessionEnded", code)
				}
			})
		}
	}
}

// Refreshes itself runs on the real clock. RefreshAuth lets the token in on a
// bubble's clock (the year 2000), so its last moment is long past on the real one.
func TestIssue1934_Refreshes_UsesTheRealClock(t *testing.T) {
	t.Setenv("REFRESH_SSE_ENABLED", "false")
	s1934Setup(t)
	s1934Publish(t, nil, "userA") // the Secrets have been read: until then the answer is 503
	var ctx context.Context
	synctest.Test(t, func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/refreshes", nil)
		req.Header.Set("Authorization", "Bearer "+s1934Token(t, "userA", time.Now()))
		middleware.RefreshAuth(refreshTestKeys)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			ctx = r.Context()
		})).ServeHTTP(httptest.NewRecorder(), req)
	})
	if ctx == nil {
		t.Fatal("PRE: RefreshAuth must accept the token")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		Refreshes()(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/refreshes", nil).WithContext(ctx))
	}()
	if !s1934Closes(done, 5*time.Second) {
		t.Fatal("the stream outlives its token on the real clock")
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
