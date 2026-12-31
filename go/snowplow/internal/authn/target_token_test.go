package authn

// target_token_test.go: a person's token made out to one target, against a made-up authn
// that checks a request as authn does (authntest). The clock is synctest's. A failure of
// a rule starts with "RED:".

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/krateo-platformops/snowplow/internal/authn/authntest"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
)

const (
	ttServer = "http://authn.example.svc:8082"
	ttReport = "reports.reporting"
	ttWiki   = "wiki.docs"
)

// ttWire carries a request to h with no network. It ends when the request's context does.
func ttWire(h http.Handler) http.RoundTripper {
	return roundTripFunc(func(r *http.Request) (*http.Response, error) {
		rec, done := httptest.NewRecorder(), make(chan struct{})
		go func() { defer close(done); h.ServeHTTP(rec, r) }()
		select {
		case <-done:
			resp := rec.Result()
			resp.Request = r
			return resp, nil
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	})
}

// ttRun runs f on synctest's clock with an authn and what asks it.
func ttRun(t *testing.T, f func(t *testing.T, a *authntest.Authn, tt *TargetTokens)) {
	t.Helper()
	path := writeTokenFile(t, authntest.Own+"\n")
	synctest.Test(t, func(t *testing.T) {
		a := authntest.New(ttReport, ttWiki)
		f(t, a, NewTargetTokens(New(ttServer, path).WithHTTPClient(&http.Client{Transport: ttWire(a)})))
	})
}

func ttPerson(a *authntest.Authn, name string, life time.Duration, groups ...string) Caller {
	return Caller{Token: a.Token(name, groups, time.Now().Add(life)), Username: name, Groups: groups}
}

// ttGet is a token that must come.
func ttGet(t *testing.T, tt *TargetTokens, c Caller, audience string) string {
	t.Helper()
	token, err := tt.Token(t.Context(), c, audience)
	if err != nil {
		t.Fatalf("RED: no token: %v", err)
	}
	return token
}

func ttOutcome(err error) string {
	if e := (*TargetTokenError)(nil); errors.As(err, &e) {
		return e.Outcome
	}
	return fmt.Sprintf("%v", err)
}

// ttSlow makes every request wait first; it ends early when the asker has gone.
func ttSlow(a *authntest.Authn, d time.Duration) {
	a.Hook(func(_ http.ResponseWriter, r *http.Request) bool {
		select {
		case <-time.After(d):
			return false
		case <-r.Context().Done():
			return true
		}
	})
}

func (t *TargetTokens) heldForTest() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.cached)
}

func TestTargetToken_IsMadeOutToTheTargetAndHeld(t *testing.T) {
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ann := ttPerson(a, "anna", 8*time.Hour, "devs")
		token := ttGet(t, tt, ann, ttReport)
		c, ok := a.Decode(token)
		if !ok || c.Username != "anna" || !slices.Equal(c.Audience, []string{ttReport}) || token == ann.Token {
			t.Fatalf("RED: the token is not ann's for %s: %+v", ttReport, c)
		}
		if again := ttGet(t, tt, ann, ttReport); again != token || a.Seen() != 1 {
			t.Fatalf("RED: the second call asked again: %d requests", a.Seen())
		}
	})
}

// Whatever a token depends on is part of what it is held under.
func TestTargetToken_EachPersonGroupsAndTargetHasItsOwn(t *testing.T) {
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ann := ttPerson(a, "anna", 8*time.Hour, "devs", "ops")
		bob := ttPerson(a, "bob", 8*time.Hour, "devs", "ops")
		annAgain := ttPerson(a, "anna", 8*time.Hour, "devs", "ops")
		moved := ann
		moved.Groups = []string{"devs"}
		seen := map[string]string{}
		for i, x := range []struct {
			what     string
			caller   Caller
			audience string
		}{{"anna", ann, ttReport}, {"bob", bob, ttReport}, {"ann signed in again", annAgain, ttReport}, {"ann with other groups", moved, ttReport}, {"ann for another target", ann, ttWiki}} {
			token := ttGet(t, tt, x.caller, x.audience)
			if other, twice := seen[token]; twice || a.Seen() != i+1 {
				t.Errorf("RED: %s got the token of %q (%d requests, want %d)", x.what, other, a.Seen(), i+1)
			}
			seen[token] = x.what
			if c, _ := a.Decode(token); c.Username != x.caller.Username || !slices.Equal(c.Audience, []string{x.audience}) {
				t.Errorf("RED: %s got a token of %q for %v", x.what, c.Username, c.Audience)
			}
		}
	})
	// The parts can't run into one another.
	keys := map[targetTokenKey]string{}
	for _, c := range []Caller{{"t", "ab", nil}, {"t", "a", []string{"b"}}, {"t", "a", []string{"b", "c"}}, {"t", "a", []string{"bc"}}, {"ta", "b", nil}, {"t", "u", nil}} {
		for _, aud := range []string{"c", "bc", "cbc"} {
			k, what := targetTokenKeyOf(c, aud), fmt.Sprintf("%+v %s", c, aud)
			if other, twice := keys[k]; twice {
				t.Errorf("RED: %s and %s have one key", what, other)
			}
			keys[k] = what
		}
	}
	// A caller whose name isn't the token's gets nothing.
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ann := ttPerson(a, "anna", time.Hour)
		ann.Username = "bob"
		if _, err := tt.Token(t.Context(), ann, ttReport); ttOutcome(err) != TargetTokenUnusable {
			t.Fatalf("RED: a token of another person was taken: %v", err)
		}
	})
}

func TestTargetToken_TwoPeopleAtTheSameMoment(t *testing.T) {
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ttSlow(a, time.Second)
		var wg sync.WaitGroup
		for _, name := range []string{"anna", "bob"} {
			c := ttPerson(a, name, time.Hour, "devs")
			for range 20 {
				wg.Go(func() {
					token, err := tt.Token(t.Context(), c, ttReport)
					if got, _ := a.Decode(token); err != nil || got.Username != name {
						t.Errorf("RED: %s got a token of %q (%v)", name, got.Username, err)
					}
				})
			}
		}
		wg.Wait()
		if n := a.Seen(); n != 2 {
			t.Errorf("RED: %d exchanges for two people", n)
		}
	})
}

// Fifty wait for one exchange. The one that began it leaves: the others get the token.
func TestTargetToken_ManyWaitForOneExchange(t *testing.T) {
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ttSlow(a, time.Second)
		ann := ttPerson(a, "anna", time.Hour)
		ctx, leave := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer leave()
		var wg sync.WaitGroup
		wg.Go(func() {
			begin := time.Now()
			if _, err := tt.Token(ctx, ann, ttReport); !errors.Is(err, context.DeadlineExceeded) || time.Since(begin) != 100*time.Millisecond {
				t.Errorf("RED: the one that left was answered after %s: %v", time.Since(begin), err)
			}
		})
		synctest.Wait()
		for range 50 {
			wg.Go(func() {
				if _, err := tt.Token(t.Context(), ann, ttReport); err != nil {
					t.Errorf("RED: one that waits got no token: %v", err)
				}
			})
		}
		wg.Wait()
		if n := a.Seen(); n != 1 {
			t.Errorf("RED: %d exchanges, want 1", n)
		}
	})
}

func TestTargetToken_WhoHasLeftAsksNothing(t *testing.T) {
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ctx, leave := context.WithCancel(t.Context())
		leave()
		_, err := tt.Token(ctx, ttPerson(a, "anna", time.Hour), ttReport)
		synctest.Wait()
		if !errors.Is(err, context.Canceled) || a.Seen() != 0 {
			t.Fatalf("RED: %d requests for a caller that has left (%v)", a.Seen(), err)
		}
	})
}

// A token is used until 10 seconds before its end and is then gone; the next call has a new
// one. Its end is never after the person's own token's.
func TestTargetToken_IsRenewedBeforeItEnds(t *testing.T) {
	for _, x := range []struct {
		what      string
		own, used time.Duration
	}{
		{"a full life", 8 * time.Hour, authntest.Life - 10*time.Second},
		{"the person's token ends first", 5 * time.Minute, 5*time.Minute - 10*time.Second},
		{"a short life", 8 * time.Second, 4 * time.Second},
	} {
		t.Run(x.what, func(t *testing.T) {
			ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
				ann := ttPerson(a, "anna", x.own)
				first := ttGet(t, tt, ann, ttReport)
				time.Sleep(x.used - time.Millisecond)
				if ttGet(t, tt, ann, ttReport) != first {
					t.Fatal("RED: a token that is good for longer was not used")
				}
				time.Sleep(2 * time.Millisecond)
				synctest.Wait()
				if n := tt.heldForTest(); n != 0 {
					t.Fatalf("RED: %d tokens are held past their time", n)
				}
				if second := ttGet(t, tt, ann, ttReport); second == first || a.Seen() != 2 {
					t.Fatal("RED: a token that is about to end was given out")
				}
			})
		})
	}
	// The time that the exchange takes is not added to the life.
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ann := ttPerson(a, "anna", 8*time.Hour)
		a.Hook(func(w http.ResponseWriter, _ *http.Request) bool {
			authntest.Issue(w, authntest.Encode(map[string]any{"username": "anna", "aud": ttReport}), 60)
			time.Sleep(time.Second)
			return true
		})
		ttGet(t, tt, ann, ttReport)
		time.Sleep(49*time.Second + time.Millisecond)
		ttGet(t, tt, ann, ttReport)
		if n := a.Seen(); n != 2 {
			t.Fatalf("RED: %d exchanges: the end was counted from the answer", n)
		}
	})
}

// Every failure has its outcome and a text that names nothing, and the next call asks again.
func TestTargetToken_AFailureIsNamedAndNotKept(t *testing.T) {
	refuse := func(code int) func(http.ResponseWriter, *http.Request) bool {
		return func(w http.ResponseWriter, _ *http.Request) bool {
			authntest.Refuse(w, code, "anna devs "+ttReport)
			return true
		}
	}
	issue := func(claims map[string]any, seconds int64) func(http.ResponseWriter, *http.Request) bool {
		return func(w http.ResponseWriter, _ *http.Request) bool {
			authntest.Issue(w, authntest.Encode(claims), seconds)
			return true
		}
	}
	for _, x := range []struct {
		what, want string
		hook       func(http.ResponseWriter, *http.Request) bool
	}{
		{"401", TargetTokenRefused, refuse(401)},
		{"403", TargetTokenRefused, refuse(403)},
		{"400", TargetTokenRefused, refuse(400)},
		{"429 without Retry-After", TargetTokenRateLimited, refuse(429)},
		{"500", TargetTokenUnavailable, refuse(500)},
		{"503 without Retry-After", TargetTokenUnavailable, refuse(503)},
		{"302", TargetTokenUnusable, refuse(302)},
		{"not JSON", TargetTokenUnusable, func(w http.ResponseWriter, _ *http.Request) bool {
			_, _ = io.WriteString(w, "<html>")
			return true
		}},
		{"no audience", TargetTokenUnusable, issue(map[string]any{"username": "anna"}, 60)},
		{"another audience", TargetTokenUnusable, issue(map[string]any{"username": "anna", "aud": ttWiki}, 60)},
		{"a second audience", TargetTokenUnusable, issue(map[string]any{"username": "anna", "aud": []string{ttReport, ttWiki}}, 60)},
		{"another person", TargetTokenUnusable, issue(map[string]any{"username": "bob", "aud": ttReport}, 60)},
		{"no life", TargetTokenUnusable, issue(map[string]any{"username": "anna", "aud": ttReport}, 0)},
	} {
		t.Run(x.what, func(t *testing.T) {
			ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
				ann := ttPerson(a, "anna", time.Hour, "devs")
				before := TargetTokenExchanges()
				a.Hook(x.hook)
				token, err := tt.Token(t.Context(), ann, ttReport)
				ttFailed(t, ann, token, err, x.want, before)
				a.Hook(nil)
				if _, err := tt.Token(t.Context(), ann, ttReport); err != nil {
					t.Errorf("RED: the failure was kept: %v", err)
				}
			})
		})
	}
	t.Run("no connection", func(t *testing.T) {
		ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
			ann, before := ttPerson(a, "anna", time.Hour, "devs"), TargetTokenExchanges()
			good := tt.c.httpClient
			tt.c.httpClient = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return nil, fmt.Errorf("dial %s for anna: refused", r.URL)
			})}
			token, err := tt.Token(t.Context(), ann, ttReport)
			ttFailed(t, ann, token, err, TargetTokenUnavailable, before)
			tt.c.httpClient = good
			ttGet(t, tt, ann, ttReport)
		})
	})
	t.Run("snowplow's own token is not there", func(t *testing.T) {
		ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
			ann, before := ttPerson(a, "anna", time.Hour, "devs"), TargetTokenExchanges()
			tt.c.tokenPath += "-gone"
			token, err := tt.Token(t.Context(), ann, ttReport)
			ttFailed(t, ann, token, err, TargetTokenUnavailable, before)
			if a.Seen() != 0 {
				t.Error("RED: a request without snowplow's own token")
			}
		})
	})
	t.Run("slow", func(t *testing.T) {
		ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
			ann, before := ttPerson(a, "anna", time.Hour, "devs"), TargetTokenExchanges()
			ttSlow(a, time.Minute)
			begin := time.Now()
			token, err := tt.Token(t.Context(), ann, ttReport)
			if d := time.Since(begin); d != 2*time.Second {
				t.Errorf("RED: the exchange ended after %s, want 2s", d)
			}
			ttFailed(t, ann, token, err, TargetTokenTimedOut, before)
			a.Hook(nil)
			ttGet(t, tt, ann, ttReport)
		})
	})
}

func ttFailed(t *testing.T, c Caller, token string, err error, want string, before map[string]uint64) {
	t.Helper()
	if token != "" || ttOutcome(err) != want {
		t.Fatalf("RED: got a token: %v; outcome %q, want %q", token != "", ttOutcome(err), want)
	}
	for _, secret := range []string{c.Token, authntest.Own, c.Username, c.Groups[0], ttReport, "authn.example", delegatePath, "eyJ"} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("RED: the text %q holds %.12q", err, secret)
		}
	}
	before = maps.Clone(before)
	before[want]++
	if after := TargetTokenExchanges(); !maps.Equal(after, before) {
		t.Errorf("RED: the exchanges by outcome are %v, want %v", after, before)
	}
}

// After a 429 or a 503 with Retry-After the same request is not sent before that time,
// nobody waits for it, and a token that is held is used.
func TestTargetToken_RetryAfterIsRespected(t *testing.T) {
	for _, code := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
				ann, bob := ttPerson(a, "anna", time.Hour), ttPerson(a, "bob", time.Hour)
				held := ttGet(t, tt, bob, ttReport)
				a.Hook(func(w http.ResponseWriter, _ *http.Request) bool {
					w.Header().Set("Retry-After", "8")
					authntest.Refuse(w, code, "Wait")
					return true
				})
				if _, err := tt.Token(t.Context(), ann, ttReport); err == nil {
					t.Fatal("RED: a token out of a refusal")
				}
				a.Hook(nil)
				time.Sleep(7 * time.Second)
				begin := time.Now()
				for range 2 {
					if _, err := tt.Token(t.Context(), ann, ttReport); ttOutcome(err) != TargetTokenDeferred {
						t.Errorf("RED: before the time that authn named: %v", err)
					}
				}
				if d := time.Since(begin); d != 0 {
					t.Errorf("RED: a caller waited %s", d)
				}
				if n := a.Seen(); n != 2 {
					t.Errorf("RED: %d requests, want 2: authn was asked before the time it named", n)
				}
				if ttGet(t, tt, bob, ttReport) != held {
					t.Error("RED: a held token was not used")
				}
				time.Sleep(time.Second)
				ttGet(t, tt, ann, ttReport)
			})
		})
	}
}

// The wait that authn asks for one person and target holds back no other person and no other
// target. When it is over nothing of it is left. With everybody refused, each sends one request.
func TestTargetToken_AWaitIsOnePersonsForOneTarget(t *testing.T) {
	wait := func(w http.ResponseWriter) bool {
		w.Header().Set("Retry-After", "5")
		authntest.Refuse(w, http.StatusServiceUnavailable, "Wait")
		return true
	}
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ann, bob := ttPerson(a, "anna", time.Hour), ttPerson(a, "bob", time.Hour)
		a.Hook(func(w http.ResponseWriter, r *http.Request) bool {
			_ = r.ParseForm()
			return r.PostForm.Get("subject_token") == ann.Token && r.PostForm.Get("audience") == ttReport && wait(w)
		})
		if _, err := tt.Token(t.Context(), ann, ttReport); ttOutcome(err) != TargetTokenUnavailable {
			t.Fatalf("RED: the refusal is %v", err)
		}
		if _, err := tt.Token(t.Context(), bob, ttReport); err != nil {
			t.Errorf("RED: one person waits for the 503 of another: %v", err)
		}
		if _, err := tt.Token(t.Context(), ann, ttWiki); err != nil {
			t.Errorf("RED: a target waits for the 503 of another: %v", err)
		}
		if _, err := tt.Token(t.Context(), ann, ttReport); ttOutcome(err) != TargetTokenDeferred || a.Seen() != 3 {
			t.Errorf("RED: the one who has to wait: %v, %d requests, want 3", err, a.Seen())
		}
		if n := tt.heldForTest(); n != 3 {
			t.Errorf("RED: %d are held, want two tokens and a wait", n)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if n := tt.heldForTest(); n != 2 {
			t.Errorf("RED: %d are held, want the two tokens: a wait that is over is left in memory", n)
		}
		a.Hook(nil)
		if _, err := tt.Token(t.Context(), ann, ttReport); err != nil {
			t.Errorf("RED: after the wait: %v", err)
		}
	})
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		a.Hook(func(w http.ResponseWriter, _ *http.Request) bool { return wait(w) })
		const people = 50
		for i := range people {
			c := ttPerson(a, fmt.Sprintf("person-%d", i), time.Hour)
			for range 4 {
				if _, err := tt.Token(t.Context(), c, ttReport); err == nil {
					t.Fatal("RED: a token out of a refusal")
				}
			}
		}
		if n := a.Seen(); n != people {
			t.Errorf("RED: %d requests of %d people in one wait", n, people)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if n := tt.heldForTest(); n != 0 {
			t.Errorf("RED: %d waits are left in memory", n)
		}
	})
}

// A redirect is not followed: snowplow's own token and the person's go nowhere else.
func TestTargetToken_NoRedirectIsFollowed(t *testing.T) {
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	defer other.Close()
	for _, to := range []string{other.URL + "/delegate", "/other"} {
		for _, code := range []int{302, 307, 308} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/other" {
					elsewhere.Add(1)
				}
				http.Redirect(w, r, to, code)
			}))
			tt := NewTargetTokens(New(srv.URL, writeTokenFile(t, authntest.Own)))
			_, err := tt.Token(t.Context(), Caller{Token: "own", Username: "anna"}, ttReport)
			if ttOutcome(err) != TargetTokenUnusable {
				t.Errorf("RED: a %d gave %v", code, err)
			}
			srv.Close()
		}
	}
	if n := elsewhere.Load(); n != 0 {
		t.Errorf("RED: %d redirects were followed", n)
	}
}

func TestTargetToken_EachExchangeIsTimed(t *testing.T) {
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		var got []string
		SetTargetTokenRecorder(func(ms int64, outcome string) { got = append(got, fmt.Sprintf("%s %d", outcome, ms)) })
		defer targetTokenRecorder.Store(nil)
		ttSlow(a, 300*time.Millisecond)
		ann := ttPerson(a, "anna", time.Hour)
		ttGet(t, tt, ann, ttReport)
		ttGet(t, tt, ann, ttReport)
		ttSlow(a, time.Hour)
		_, _ = tt.Token(t.Context(), ann, ttWiki)
		if want := []string{"issued 300", "timeout 2000"}; !slices.Equal(got, want) {
			t.Errorf("RED: recorded %v, want %v", got, want)
		}
	})
}

// What a thousand people cost, and that nothing is left when their tokens have ended.
func TestTargetToken_MemoryOfAThousandPeople(t *testing.T) {
	for _, groups := range []int{10, 200} {
		ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
			const people = 1000
			var names []string
			for i := range groups {
				names = append(names, fmt.Sprintf("department-%03d-of-the-company", i))
			}
			// authn's own memory is not counted: one answer per person, made while it is sent.
			a.Hook(func(w http.ResponseWriter, r *http.Request) bool {
				_ = r.ParseForm()
				authntest.Issue(w, authntest.Encode(map[string]any{"username": r.PostForm.Get("subject_token"), "groups": names, "aud": ttReport}), 900)
				return true
			})
			heap := func() uint64 {
				runtime.GC()
				runtime.GC()
				var m runtime.MemStats
				runtime.ReadMemStats(&m)
				return m.HeapAlloc
			}
			before := heap()
			for i := range people {
				who := fmt.Sprintf("person-%d", i)
				ttGet(t, tt, Caller{Token: who, Username: who, Groups: names}, ttReport)
			}
			if n := tt.heldForTest(); n != people {
				t.Errorf("RED: %d tokens held, want %d", n, people)
			}
			t.Logf("MEMORY: 1000 people with %d groups: %d KiB", groups, (int64(heap())-int64(before))/1024)
			time.Sleep(authntest.Life)
			synctest.Wait()
			if n := tt.heldForTest(); n != 0 {
				t.Errorf("RED: %d tokens are left after their end", n)
			}
		})
	}
}

// The token's groups are those that authn keeps, and the difference to the person's own is
// no reason to refuse it.
func TestTargetToken_AuthnLeavesItsOwnGroupsOut(t *testing.T) {
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ann := ttPerson(a, "anna", time.Hour, "devs", "krateo:loa:2", "krateo:principal:human")
		c, _ := a.Decode(ttGet(t, tt, ann, ttReport))
		if !slices.Equal(c.Groups, []string{"devs", "krateo:principal:delegated"}) {
			t.Errorf("RED: the token's groups are %v", c.Groups)
		}
	})
}

// However long authn asks snowplow to wait, it is asked again after the longest that a
// page may take.
func TestTargetToken_ALongRetryAfterEndsWithThePageGoal(t *testing.T) {
	ttRun(t, func(t *testing.T, a *authntest.Authn, tt *TargetTokens) {
		ann := ttPerson(a, "anna", time.Hour)
		a.Hook(func(w http.ResponseWriter, _ *http.Request) bool {
			w.Header().Set("Retry-After", "3600")
			authntest.Refuse(w, http.StatusServiceUnavailable, "Wait")
			return true
		})
		if _, err := tt.Token(t.Context(), ann, ttReport); ttOutcome(err) != TargetTokenUnavailable {
			t.Fatalf("RED: the refusal is %v", err)
		}
		a.Hook(nil)
		time.Sleep(pagebudget.PageMaxGoal - time.Millisecond)
		if _, err := tt.Token(t.Context(), ann, ttReport); ttOutcome(err) != TargetTokenDeferred {
			t.Errorf("RED: just before the end of the wait: %v", err)
		}
		time.Sleep(time.Millisecond)
		if _, err := tt.Token(t.Context(), ann, ttReport); err != nil {
			t.Errorf("RED: after %s authn was not asked: %v", pagebudget.PageMaxGoal, err)
		}
	})
}
