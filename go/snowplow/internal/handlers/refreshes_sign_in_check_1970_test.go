// refreshes_sign_in_check_1970_test.go — #1970: GET /refreshes without a
// subscription is how another service asks whether a token still counts. Through
// the production chain (RefreshAuth → Refreshes) over HTTP: the sign-in is
// checked before the subscription is read, the answers are the documented ones,
// nothing is subscribed, and the question is not counted as a browser.
package handlers

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

type s1970Answer struct {
	status      int
	body, cause string // cause: the 400's header, or the 401's first cause
	contentType string
}

// s1970Ask sends GET /refreshes+query and reads the whole answer; of an event
// stream, which has no end, it reads the head only.
func s1970Ask(t *testing.T, base, query, tok string) s1970Answer {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/refreshes"+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("no answer: %v", err)
	}
	defer resp.Body.Close()
	a := s1970Answer{status: resp.StatusCode, cause: resp.Header.Get(RefreshesCauseHeader), contentType: resp.Header.Get("Content-Type")}
	if a.contentType == "text/event-stream" {
		return a
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("the answer does not end: %v", err)
	}
	a.body = string(b)
	if a.status == http.StatusUnauthorized {
		var st struct {
			Details struct {
				Causes []struct {
					Reason string `json:"reason"`
				} `json:"causes"`
			} `json:"details"`
		}
		if err := json.Unmarshal(b, &st); err != nil || len(st.Details.Causes) == 0 {
			t.Fatalf("a 401 without a cause: %v", err)
		}
		a.cause = st.Details.Causes[0].Reason
	}
	return a
}

const (
	s1970Text  = "missing 'sub' query parameter\n" // the body before #1970, byte for byte
	s1970Plain = "text/plain; charset=utf-8"
)

// s1970Valid is the documented answer for a token that still counts.
var s1970Valid = s1970Answer{http.StatusBadRequest, s1970Text, "SubscriptionMissing", s1970Plain}

// s1970World publishes userA's sign-in, ended ten minutes ago, and returns a
// token issued before that and one issued after.
func s1970World(t *testing.T) (base, old, fresh string) {
	t.Helper()
	s1934Setup(t)
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	s1934Publish(t, map[string]string{"userA": endpoints.FormatValidAfter(end)}, "userA")
	cache.ResetLiveRefreshArmingStatsForTest()
	t.Cleanup(cache.ResetLiveRefreshArmingStatsForTest)
	return refreshServer(t), s1934Token(t, "userA", end.Add(-time.Minute)), s1934Token(t, "userA", end.Add(time.Minute))
}

// The sign-in decides first: it must be red when the subscription is read before
// the token and the end of the sign-in are checked.
func TestIssue1970_SignInCheck_TheSignInIsCheckedBeforeTheSubscription(t *testing.T) {
	t.Setenv("REFRESH_SSE_ENABLED", "")
	base, old, fresh := s1970World(t)
	expired, err := signedtoken.Create(jwtutil.CreateTokenOptions{Username: "userA", Groups: []string{"devs"},
		Duration: -time.Minute, KeyID: refreshTestKeyID, PrivateKey: refreshTestPrivateKey})
	if err != nil {
		t.Fatal(err)
	}
	streams := cache.RefreshSubscriberCount()

	for _, c := range []struct{ name, tok, cause string }{
		{"ended", old, "SessionEnded"},
		{"expired", expired, "TokenExpired"},
	} {
		if a := s1970Ask(t, base, "", c.tok); a.status != http.StatusUnauthorized || a.cause != c.cause {
			t.Errorf("RED %s: %d, cause %q; want 401 %s", c.name, a.status, a.cause, c.cause)
		}
	}
	if got, want := cache.LiveRefreshArmingStatsSnapshot(), (cache.LiveRefreshArmingStats{}); got != want {
		t.Errorf("RED counted: a refused token reached the handler: %+v", got)
	}

	if a := s1970Ask(t, base, "", fresh); a != s1970Valid {
		t.Errorf("RED valid: %+v; want %+v", a, s1970Valid)
	}
	if n := cache.RefreshSubscriberCount(); n != streams {
		t.Errorf("RED subscribed: %d subscribers, %d before", n, streams)
	}
	if got, want := cache.LiveRefreshArmingStatsSnapshot(), (cache.LiveRefreshArmingStats{SignInChecks: 1}); got != want {
		t.Errorf("RED counted: %+v; want %+v", got, want)
	}
}

// A client that tried to subscribe stays a refused browser in the counters. The
// cause says what is missing, so only an absent subscription has it.
func TestIssue1970_SignInCheck_ARefusedBrowserIsStillCountedAsOne(t *testing.T) {
	t.Setenv("REFRESH_SSE_ENABLED", "")
	base, _, fresh := s1970World(t)
	for i, c := range []struct {
		query string
		want  s1970Answer
	}{
		{"?sub=", s1970Valid},
		{"?sub=%zz", s1970Valid},
		{"?sub=!!!", s1970Answer{http.StatusBadRequest, "invalid 'sub' encoding: not base64\n", "", s1970Plain}},
	} {
		if a := s1970Ask(t, base, c.query, fresh); a != c.want {
			t.Errorf("RED %s: %+v; want %+v", c.query, a, c.want)
		}
		n := uint64(i + 1)
		if got, want := cache.LiveRefreshArmingStatsSnapshot(), (cache.LiveRefreshArmingStats{SubscribeArrived: n, SubscribeRejected: n}); got != want {
			t.Errorf("RED %s: %+v; want %+v", c.query, got, want)
		}
	}
}

// The documented "unknown": with live updates switched off a token that counts
// gets the idle stream, and an ended sign-in is still refused; with the cache
// off nobody looks at the end of a sign-in.
func TestIssue1970_SignInCheck_SwitchedOffIsNoAnswer(t *testing.T) {
	idle := s1970Answer{status: http.StatusOK, contentType: "text/event-stream"}
	for _, c := range []struct {
		name, env string
		endedCode int
	}{
		{"live updates off", "REFRESH_SSE_ENABLED", http.StatusUnauthorized},
		{"cache off", "CACHE_ENABLED", http.StatusOK},
	} {
		t.Run(c.name, func(t *testing.T) {
			base, old, fresh := s1970World(t)
			t.Setenv(c.env, "false")
			if a := s1970Ask(t, base, "", fresh); a != idle {
				t.Errorf("RED valid: %+v; want %+v", a, idle)
			}
			if got, want := cache.LiveRefreshArmingStatsSnapshot(), (cache.LiveRefreshArmingStats{IdleServedCacheOff: 1}); got != want {
				t.Errorf("RED counted: %+v; want %+v", got, want)
			}
			if a := s1970Ask(t, base, "", old); a.status != c.endedCode {
				t.Errorf("RED ended: %d, want %d", a.status, c.endedCode)
			}
		})
	}
}
