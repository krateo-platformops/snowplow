// session_ended_1934_test.go — #1934 at both auth middlewares: a token issued
// before the person's sign-in was ended (authn#260) is refused, 401
// SessionEnded, although the Secret holds a credential again after a new
// sign-in; the new sign-in's token is served.
//
// Driven through the REAL UserConfig and RefreshAuth with RS256 tokens, the real
// Secrets informer (fake clientset, so the real transform runs) and the real
// apiserver re-read against a recording fake apiserver.
package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

// s1934End is when the person's sign-in was ended: a whole second in the past,
// as authn writes it.
func s1934End() time.Time { return time.Now().Add(-10 * time.Minute).Truncate(time.Second) }

// s1934Token is a valid token of su994User issued at iat (zero: no `iat`).
func s1934Token(t *testing.T, iat time.Time, act *jwtutil.Actor, groups ...string) string {
	t.Helper()
	tok, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{
		Username: su994User, Groups: groups, Act: act, Duration: time.Hour, KeyID: testKeyID, PrivateKey: testPrivateKey,
	}, iat)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

// s1934Ended is sec with the end of the person's sign-in written on it.
func s1934Ended(sec *corev1.Secret, validAfter string) *corev1.Secret {
	sec.Annotations[endpoints.ValidAfterAnnotation] = validAfter
	return sec
}

func s1934Refusals() int64 {
	return middleware.SignInRefusalCount(credsecret.SessionEnded) + middleware.SignInRefusalCount(credsecret.SignInUndated) +
		middleware.SignInRefusalCount(credsecret.SignInUnreadable)
}

func s1934IsRefusal(code int, body string) bool {
	return code == http.StatusUnauthorized && strings.Contains(body, `"causes":[{"reason":"SessionEnded",`)
}

// Ended, then signed in again: the Secret holds a new credential and keeps the
// annotation. From the informer (no apiserver call) and from the re-read.
func TestIssue1934_UserConfig_TokensOlderThanTheEndAreRefused(t *testing.T) {
	end := s1934End()
	for _, kind := range []struct {
		name   string
		groups []string
	}{
		{"session", []string{su994Group}},
		{"step-up", []string{su994Group, credsecret.StepUpGroup}},
	} {
		for _, c := range []struct {
			name   string
			iat    time.Time
			limit  string
			served bool
		}{
			{"old token", end.Add(-time.Minute), endpoints.FormatValidAfter(end), false},
			{"the second before", end.Add(-time.Second), endpoints.FormatValidAfter(end), false},
			{"at the written moment", end, endpoints.FormatValidAfter(end), true},
			{"new token", end.Add(time.Minute), endpoints.FormatValidAfter(end), true},
			{"no iat", time.Time{}, endpoints.FormatValidAfter(end), false},
			{"unreadable annotation", end.Add(time.Minute), "yesterday", false},
			{"empty annotation", end.Add(time.Minute), "", false},
		} {
			for _, src := range []string{"informer", "apiserver"} {
				t.Run(kind.name+"/"+c.name+"/"+src, func(t *testing.T) {
					name := credsecret.For(su994User, kind.groups)[0]
					sec := s1934Ended(su994Secret(name, su994Session), c.limit)
					var asked func() []string
					if src == "informer" {
						su994Informer(t, sec)
						asked = su994APIServer(t)
					} else {
						su994Informer(t)
						asked = su994APIServer(t, sec)
					}
					ended := s1934Refusals()

					res := su994Serve(t, s1934Token(t, c.iat, nil, kind.groups...))
					if c.served {
						if !res.reached || res.code != http.StatusOK {
							t.Fatalf("want it served; code=%d reached=%v", res.code, res.reached)
						}
					} else if res.reached || !s1934IsRefusal(res.code, res.body) {
						t.Fatalf("want 401 SessionEnded before the handler; code=%d reached=%v", res.code, res.reached)
					}
					moved := s1934Refusals() - ended
					if want := map[bool]int64{true: 0, false: 1}[c.served]; moved != want {
						t.Errorf("snowplow_sign_in_refusals moved by %d, want %d", moved, want)
					}
					// COST: the informer answers both ways; the re-read is the one
					// GET a miss always cost.
					if want := map[string]int{"informer": 0, "apiserver": 1}[src]; len(asked()) != want {
						t.Errorf("the apiserver was asked %d times, want %d", len(asked()), want)
					}
				})
			}
		}
	}
}

// The body names neither the person nor a Secret, and the challenge is the one
// of a token that cannot be used.
func TestIssue1934_UserConfig_TheAnswerNamesNobody(t *testing.T) {
	end := s1934End()
	su994Informer(t, s1934Ended(su994Secret(credsecret.SessionNames(su994User)[0], su994Session), endpoints.FormatValidAfter(end)))
	su994APIServer(t)
	rec, _ := c1029Serve(t, s1934Token(t, end.Add(-time.Minute), nil, su994Group))
	if !s1934IsRefusal(rec.Code, rec.Body.String()) || rec.Header().Get("WWW-Authenticate") != `Bearer error="invalid_token"` {
		t.Fatalf("code=%d challenge=%q", rec.Code, rec.Header().Get("WWW-Authenticate"))
	}
	c1029AssertPlumbingCompatible(t, rec, c1029Decode(t, rec))
	if strings.Contains(rec.Body.String(), su994User) {
		t.Error("the answer names the person or their Secret")
	}
}

// "Sign out" ends all of a person's access, and they sign in again right after:
// the everyday sequence, twice in a row. authn writes the moment as one second
// after the write, rounded up to a full second (since 0.88.0), and refuses a
// sign-in that arrives before it: for up to 2 seconds the person is refused there,
// and the new token's `iat` is the written moment at the earliest.
func TestIssue1934_UserConfig_SignOutAndInAgain(t *testing.T) {
	name := credsecret.SessionNames(su994User)[0]
	signedOut := func(moment time.Time) *corev1.Secret {
		s := s1934Ended(su994Secret(name, su994Session), endpoints.FormatValidAfter(moment))
		delete(s.Data, "token") // the end takes the credential out
		return s
	}
	signedIn := func(moment time.Time) *corev1.Secret {
		return s1934Ended(su994Secret(name, su994Session), endpoints.FormatValidAfter(moment))
	}
	refused := func(step, tok string) {
		t.Helper()
		if res := su994Serve(t, tok); res.reached || !s1934IsRefusal(res.code, res.body) {
			t.Errorf("%s: want 401 SessionEnded; code=%d reached=%v", step, res.code, res.reached)
		}
	}
	served := func(step, tok string) {
		t.Helper()
		if res := su994Serve(t, tok); !res.reached {
			t.Errorf("%s: want it served; code=%d", step, res.code)
		}
	}
	for _, later := range []time.Duration{0, 5 * time.Second} { // at the written moment; a few seconds later
		pressed := time.Now().Add(-10 * time.Minute).Truncate(time.Second).Add(300 * time.Millisecond)
		moment := pressed.Truncate(time.Second).Add(2 * time.Second)
		if got := endpoints.FormatValidAfter(pressed.Add(time.Second)); got != endpoints.FormatValidAfter(moment) {
			t.Fatal("PRE: a second after the write, rounded up")
		}
		oldTab := s1934Token(t, pressed.Add(-time.Hour), nil, su994Group)
		// From the second before the moment: later than the press, and refused.
		tooEarly := s1934Token(t, moment.Add(-time.Second), nil, su994Group)
		again := s1934Token(t, moment.Add(later), nil, su994Group)

		su994Informer(t, signedOut(moment))
		su994APIServer(t, signedOut(moment))
		refused("signed out, an old tab", oldTab)
		refused("signed out, a token of the second before the moment", tooEarly)

		// The new token is there before the watch has brought the new credential:
		// it is no older than the moment, so it is only missing its credential in
		// memory, and the re-read finds it.
		asked := su994APIServer(t, signedIn(moment))
		served("signed in, the watch is behind", again)
		if n := len(asked()); n != 1 {
			t.Errorf("the watch is behind: %d reads, want 1", n)
		}

		su994Informer(t, signedIn(moment))
		asked = su994APIServer(t)
		served("signed in again", again)
		refused("signed in again, an old tab", oldTab)
		refused("signed in again, a token of the second before the moment", tooEarly)
		if n := len(asked()); n != 0 {
			t.Errorf("signed in again: %d reads, want 0", n)
		}

		// And once more: what was the new sign-in is the old one now.
		second := moment.Add(time.Minute)
		su994Informer(t, signedIn(second))
		refused("signed out a second time, the previous sign-in", again)
		served("signed in a third time", s1934Token(t, second, nil, su994Group))
	}
}

// The moment can still lie ahead when snowplow sees it: up to 2 seconds with
// authn 0.88.0. Only the token's `iat` is compared with it, never the clock, so an
// older token is refused at once and not when the moment comes; one issued at the
// moment is served, by a request and by a new stream.
func TestIssue1934_AMomentThatLiesAhead(t *testing.T) {
	moment := time.Now().Truncate(time.Second).Add(2 * time.Second)
	su994Informer(t, s1934Ended(su994Secret(credsecret.SessionNames(su994User)[0], su994Session), endpoints.FormatValidAfter(moment)))
	su994APIServer(t)
	for _, c := range []struct {
		name   string
		iat    time.Time
		served bool
	}{
		{"an old token", moment.Add(-time.Hour), false},
		{"issued in the second before the moment", moment.Add(-time.Second), false},
		{"issued at the moment", moment, true},
	} {
		tok := s1934Token(t, c.iat, nil, su994Group)
		if res := su994Serve(t, tok); res.reached != c.served || (!c.served && !s1934IsRefusal(res.code, res.body)) {
			t.Errorf("a request, %s: served=%v code=%d, want served=%v", c.name, res.reached, res.code, c.served)
		}
		req := httptest.NewRequest(http.MethodGet, "/refreshes", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		rec, reached := p1076Serve(middleware.RefreshAuth(testKeys), req)
		if reached != c.served || (!c.served && !s1934IsRefusal(rec.Code, rec.Body.String())) {
			t.Errorf("a new stream, %s: served=%v code=%d, want served=%v", c.name, reached, rec.Code, c.served)
		}
	}
}

// With two session Secrets the later end counts, although the first one read
// holds a credential the token could use.
func TestIssue1934_UserConfig_TheLaterOfTwoEndsCounts(t *testing.T) {
	end := s1934End()
	names := credsecret.SessionNames(o1382X)
	if len(names) != 2 {
		t.Fatal("PRE: the fixture user needs an exact and a legacy name")
	}
	tok, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{Username: o1382X, Groups: []string{"devs"},
		Duration: time.Hour, KeyID: testKeyID, PrivateKey: testPrivateKey}, end.Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for i := range names {
		exact := o1382Secret(t, names[0], su994Session, o1382X, "")
		legacy := o1382Secret(t, names[1], su994Session, o1382X, "")
		older, late := exact, legacy
		if i == 0 {
			older, late = legacy, exact
		}
		s1934Ended(older, endpoints.FormatValidAfter(end.Add(-time.Hour)))

		su994Informer(t, exact, legacy)
		if res := o1382Serve(t, tok); !res.reached {
			t.Fatalf("CONTROL %d: only an older end is written; code=%d", i, res.code)
		}
		s1934Ended(late, endpoints.FormatValidAfter(end))
		su994Informer(t, exact, legacy)
		asked := su994APIServer(t, exact, legacy)
		if res := o1382Serve(t, tok); res.reached || !s1934IsRefusal(res.code, res.body) {
			t.Fatalf("%d: want 401 SessionEnded; code=%d reached=%v", i, res.code, res.reached)
		}
		if n := len(asked()); n != 0 {
			t.Errorf("%d: the refusal asked the apiserver %d times", i, n)
		}
	}
	// Another person's Secret under the shared name ends nothing.
	su994Informer(t, o1382Secret(t, names[0], su994Session, o1382X, ""),
		s1934Ended(o1382Secret(t, names[1], su994Session, o1382Y, ""), endpoints.FormatValidAfter(end)))
	if res := o1382Serve(t, tok); !res.reached {
		t.Fatalf("another person's end refused this one; code=%d", res.code)
	}
}

// A delegated token: authn deletes its Secret (DelegatedCredentialMissing); when
// a new exchange has written one again under the same name, the token issued
// before the end is still refused, by the person's session Secret.
func TestIssue1934_UserConfig_DelegatedToken(t *testing.T) {
	end := s1934End()
	act := &jwtutil.Actor{Sub: d1560Actor, Principal: "agent"}
	session := func() *corev1.Secret {
		return s1934Ended(su994Secret(credsecret.SessionNames(su994User)[0], su994Session), endpoints.FormatValidAfter(end))
	}
	again := d1560Secret(t, d1560Actor, d1560Delegated, []string{su994Group}, time.Time{}, time.Time{})
	old, fresh := s1934Token(t, end.Add(-time.Minute), act, su994Group), s1934Token(t, end.Add(time.Minute), act, su994Group)

	su994Informer(t)
	su994APIServer(t)
	if res := su994Serve(t, old); res.reached || d1560Cause(t, res.body) != "DelegatedCredentialMissing" {
		t.Fatalf("its Secret is deleted: want 401 DelegatedCredentialMissing; code=%d", res.code)
	}
	su994Informer(t, session(), again)
	asked := su994APIServer(t, again)
	if res := su994Serve(t, old); res.reached || !s1934IsRefusal(res.code, res.body) {
		t.Fatalf("issued before the end: want 401 SessionEnded; code=%d reached=%v", res.code, res.reached)
	}
	if res := su994Serve(t, fresh); !res.reached || res.ep.ServerURL != d1560Delegated {
		t.Fatalf("issued after the end: want it served its delegated credential; code=%d", res.code)
	}
	if n := len(asked()); n != 0 {
		t.Errorf("the apiserver was asked %d times, want 0", n)
	}
}

// The Secrets cache can't vouch for anything and has seen nothing about the
// person: the delegated token's own Secret is there again, and only the person's
// session Secret, read from the apiserver, says the sign-in was ended.
func TestIssue1934_UserConfig_DelegatedTokenWithoutAServableCache(t *testing.T) {
	end := s1934End()
	act := &jwtutil.Actor{Sub: d1560Actor, Principal: "agent"}
	names := credsecret.SessionNames(su994User)
	session := s1934Ended(su994Secret(names[0], su994Session), endpoints.FormatValidAfter(end))
	again := d1560Secret(t, d1560Actor, d1560Delegated, []string{su994Group}, time.Time{}, time.Time{})
	old, fresh := s1934Token(t, end.Add(-time.Minute), act, su994Group), s1934Token(t, end.Add(time.Minute), act, su994Group)
	su994Informer(t)
	cache.ResetSecretsInformerForTest()
	cache.SetSecretsCacheNamespaceForTest(su994SecretsNS)

	asked := su994APIServer(t, session, again)
	if res := su994Serve(t, old); res.reached || !s1934IsRefusal(res.code, res.body) {
		t.Fatalf("issued before the end: want 401 SessionEnded; code=%d reached=%v", res.code, res.reached)
	}
	if got := asked(); !slices.Equal(got, []string{again.Name, session.Name}) {
		t.Errorf("%d reads, want the token's own Secret and then the person's session Secret", len(got))
	}
	if res := su994Serve(t, fresh); !res.reached || res.ep.ServerURL != d1560Delegated {
		t.Fatalf("issued after the end: want it served its delegated credential; code=%d", res.code)
	}
	// Nobody can tell: the read of the session Secret fails.
	su994APIServerFailing(t, map[string]int{session.Name: http.StatusInternalServerError}, session, again)
	if res := su994Serve(t, fresh); res.reached || res.code != http.StatusInternalServerError {
		t.Fatalf("the session Secret can't be read: want 500; code=%d reached=%v", res.code, res.reached)
	}
	// No session Secret: no moment to compare, as before.
	su994APIServer(t, again)
	if res := su994Serve(t, old); !res.reached {
		t.Fatalf("no session Secret: want it served; code=%d", res.code)
	}
}

// An end this process has seen refuses even when the snapshot can no longer
// vouch for a credential (the watch broke since): the re-read is not needed.
func TestIssue1934_UserConfig_AnEndSeenIsFinalWithoutAServableCache(t *testing.T) {
	end := s1934End()
	sec := s1934Ended(su994Secret(credsecret.SessionNames(su994User)[0], su994Session), endpoints.FormatValidAfter(end))
	su994Informer(t, sec)
	cache.ResetSecretsInformerForTest()
	cache.SetSecretsCacheNamespaceForTest(su994SecretsNS)
	if cache.SecretsCacheServable() {
		t.Fatal("PRE: the cache must not be servable")
	}
	asked := su994APIServer(t, sec)
	if res := su994Serve(t, s1934Token(t, end.Add(-time.Minute), nil, su994Group)); res.reached || !s1934IsRefusal(res.code, res.body) {
		t.Fatalf("want 401 SessionEnded; code=%d", res.code)
	}
	if n := len(asked()); n != 0 {
		t.Errorf("the refusal asked the apiserver %d times", n)
	}
	// CONTROL: a newer token is served from the re-read.
	if res := su994Serve(t, s1934Token(t, end.Add(time.Minute), nil, su994Group)); !res.reached || !slices.Equal(asked(), []string{sec.Name}) {
		t.Fatalf("a newer token must be served by one re-read; code=%d, %d reads", res.code, len(asked()))
	}
}

// RefreshAuth (/refreshes, /debug/*, the telemetry intake) refuses the same
// tokens from memory, by header and by cookie, and never asks the apiserver.
func TestIssue1934_RefreshAuth_TokensOlderThanTheEndAreRefused(t *testing.T) {
	t.Setenv("REFRESH_SESSION_COOKIE", "krateo-session")
	end := s1934End()
	groups := map[string][]string{"session": {su994Group}, "step-up": {su994Group, credsecret.StepUpGroup}}
	for kind, g := range groups {
		for _, c := range []struct {
			name   string
			iat    time.Time
			limit  string
			served bool
		}{
			{"old token", end.Add(-time.Minute), endpoints.FormatValidAfter(end), false},
			{"new token", end.Add(time.Minute), endpoints.FormatValidAfter(end), true},
			{"no iat", time.Time{}, endpoints.FormatValidAfter(end), false},
			{"unreadable annotation", end.Add(time.Minute), "yesterday", false},
		} {
			for _, via := range []string{"header", "cookie"} {
				t.Run(kind+"/"+c.name+"/"+via, func(t *testing.T) {
					su994Informer(t, s1934Ended(su994Secret(credsecret.For(su994User, g)[0], su994Session), c.limit))
					asked := su994APIServer(t)
					req := httptest.NewRequest(http.MethodGet, "/refreshes", nil)
					tok := s1934Token(t, c.iat, nil, g...)
					if via == "header" {
						req.Header.Set("Authorization", "Bearer "+tok)
					} else {
						req.AddCookie(&http.Cookie{Name: "krateo-session", Value: tok})
					}
					rec, reached := p1076Serve(middleware.RefreshAuth(testKeys), req)
					if reached != c.served || (!c.served && !s1934IsRefusal(rec.Code, rec.Body.String())) {
						t.Fatalf("served=%v code=%d, want served=%v", reached, rec.Code, c.served)
					}
					if n := len(asked()); n != 0 {
						t.Errorf("the apiserver was asked %d times", n)
					}
				})
			}
		}
	}
	// Nothing in memory about the person (never signed in here, or the cache is
	// off): as before, the token alone decides.
	su994Informer(t)
	req := httptest.NewRequest(http.MethodGet, "/refreshes", nil)
	req.Header.Set("Authorization", "Bearer "+s1934Token(t, end, nil, su994Group))
	if rec, reached := p1076Serve(middleware.RefreshAuth(testKeys), req); !reached {
		t.Fatalf("no Secret in memory: want it served; code=%d", rec.Code)
	}
}
