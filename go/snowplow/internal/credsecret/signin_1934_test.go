package credsecret

// signin_1934_test.go — #1934: Credential.Check and Credential.SignIn compare
// the token's `iat` with the end of the person's sign-in
// (endpoints.ValidAfterAnnotation, authn#260).

import (
	"context"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/snowplow/internal/testsupport/delegatedcred"
)

// s1934User has two session names: the exact one and a different legacy one.
const s1934User = "s1934.ann"

var s1934End = time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)

// s1934Secret is owner's Secret called name, holding a credential, with the
// given valid-after (nil: none).
func s1934Secret(name, owner string, validAfter *string) *corev1.Secret {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{endpoints.UsernameAnnotation: owner}},
		Data:       map[string][]byte{"server-url": []byte("https://k8s.example"), "token": []byte("t")},
	}
	if validAfter != nil {
		s.Annotations[endpoints.ValidAfterAnnotation] = *validAfter
	}
	return s
}

func s1934At(t time.Time) *string { v := endpoints.FormatValidAfter(t); return &v }

func TestIssue1934_CheckComparesTheIssueTime(t *testing.T) {
	garbage, empty := "yesterday", ""
	for _, c := range []struct {
		name  string
		iat   time.Time
		limit *string
		want  Outcome
	}{
		{"no end", s1934End, nil, Held},
		{"no end, no iat", time.Time{}, nil, Held},
		{"issued before", s1934End.Add(-time.Second), s1934At(s1934End), SessionEnded},
		{"issued at the written moment", s1934End, s1934At(s1934End), Held},
		{"issued after", s1934End.Add(time.Second), s1934At(s1934End), Held},
		{"no iat", time.Time{}, s1934At(s1934End), SignInUndated},
		{"unreadable", s1934End.Add(time.Hour), &garbage, SignInUnreadable},
		{"empty", s1934End.Add(time.Hour), &empty, SignInUnreadable},
	} {
		for _, kind := range []struct {
			name   string
			groups []string
		}{{"session", nil}, {"step-up", []string{StepUpGroup}}} {
			t.Run(c.name+"/"+kind.name, func(t *testing.T) {
				cred := Select(jwtutil.UserInfo{Username: s1934User, Groups: kind.groups}, c.iat)
				sec := s1934Secret(cred.Names[0], s1934User, c.limit)
				if got := cred.Check(sec, time.Now()); got != c.want {
					t.Errorf("Check = %v, want %v", got, c.want)
				}
				if got := cred.SignIn(map[string]*corev1.Secret{sec.Name: sec}); got != c.want {
					t.Errorf("SignIn = %v, want %v", got, c.want)
				}
				if c.want != Held && !c.want.EndsSignIn() {
					t.Errorf("%v must read as an ended sign-in", c.want)
				}
			})
		}
	}
}

// An ended sign-in whose credential is gone reads as ended for an older token,
// and as a missing credential for a newer one (the person is signing in).
func TestIssue1934_EndedComesBeforeNoCredential(t *testing.T) {
	for _, c := range []struct {
		iat  time.Time
		want Outcome
	}{{s1934End.Add(-time.Minute), SessionEnded}, {s1934End.Add(time.Minute), NoCredential}} {
		cred := Select(jwtutil.UserInfo{Username: s1934User}, c.iat)
		sec := s1934Secret(cred.Names[0], s1934User, s1934At(s1934End))
		delete(sec.Data, "token")
		if got := cred.Check(sec, time.Now()); got != c.want {
			t.Errorf("Check = %v, want %v", got, c.want)
		}
	}
}

// The later of two ends counts, in either order and under any of the person's
// names; another person's Secret under one of them says nothing.
func TestIssue1934_SignInReadsEverySecretOfThePerson(t *testing.T) {
	iat := s1934End
	before, after := s1934At(s1934End.Add(-time.Hour)), s1934At(s1934End.Add(time.Hour))
	garbage := "x"
	cred := Select(jwtutil.UserInfo{Username: s1934User}, iat)
	names := AllNames(s1934User)
	if len(names) != 4 || len(cred.signInNames) != len(names) {
		t.Fatalf("PRE: the fixture needs a username with two session names and two step-up names; got %d and %d", len(names), len(cred.signInNames))
	}
	for i, late := range names {
		by := map[string]*corev1.Secret{}
		for _, n := range names {
			by[n] = s1934Secret(n, s1934User, before)
		}
		if got := cred.SignIn(by); got != Held {
			t.Errorf("name %d: every end is older than the token: SignIn = %v, want held", i, got)
		}
		by[late] = s1934Secret(late, s1934User, after)
		if got := cred.SignIn(by); got != SessionEnded {
			t.Errorf("name %d carries the later end: SignIn = %v, want session-ended", i, got)
		}
		by[late] = s1934Secret(late, "someone-else", after)
		if got := cred.SignIn(by); got != Held {
			t.Errorf("name %d is another person's: SignIn = %v, want held", i, got)
		}
		by[late] = s1934Secret(late, s1934User, &garbage)
		if got := cred.SignIn(by); got != SignInUnreadable {
			t.Errorf("name %d is unreadable: SignIn = %v, want sign-in-unreadable", i, got)
		}
		by[names[(i+1)%len(names)]] = s1934Secret(names[(i+1)%len(names)], s1934User, after)
		if got := cred.SignIn(by); got != SessionEnded {
			t.Errorf("name %d is unreadable and another says ended: SignIn = %v, want session-ended", i, got)
		}
	}
	if got := cred.SignIn(nil); got != Held {
		t.Errorf("no Secret: SignIn = %v, want held", got)
	}
}

// A delegated token is judged by the person's own Secrets, and its own Secret is
// compared too should it carry the annotation.
func TestIssue1934_DelegatedTokenFollowsThePersonsSignIn(t *testing.T) {
	now := time.Now()
	cred := Select(jwtutil.UserInfo{Username: s1934User, Groups: []string{"devs"}, Act: &jwtutil.Actor{Sub: "s1934-agent"}}, now.Add(-time.Minute))
	own := delegatedcred.Secret(t, delegatedcred.Spec{Username: s1934User, Actor: "s1934-agent", Groups: []string{"devs"},
		ServerURL: "https://k8s.example", Token: "t"})
	if own.Name != cred.Names[0] || cred.Check(own, now) != Held {
		t.Fatal("PRE: the fixture must be the token's delegated credential")
	}
	session := s1934Secret(SessionNames(s1934User)[0], s1934User, s1934At(now))
	if got := cred.SignIn(map[string]*corev1.Secret{own.Name: own, session.Name: session}); got != SessionEnded {
		t.Errorf("SignIn = %v, want session-ended: the person's sign-in was ended after the token", got)
	}
	own.Annotations[endpoints.ValidAfterAnnotation] = *s1934At(now)
	if got := cred.Check(own, now); got != SessionEnded {
		t.Errorf("Check = %v, want session-ended", got)
	}
}

// A context nobody stamped is a token with no `iat`: it refuses once there is an
// end, and never reads as "issued now".
func TestIssue1934_IssuedAtOnContext(t *testing.T) {
	if !IssuedAt(context.Background()).IsZero() || !ClaimedIssuedAt(jwtutil.KrateoClaims{}).IsZero() {
		t.Error("an absent iat must be the zero time")
	}
	c := jwtutil.KrateoClaims{RegisteredClaims: jwt.RegisteredClaims{IssuedAt: jwt.NewNumericDate(s1934End)}}
	if got := IssuedAt(WithIssuedAt(context.Background(), ClaimedIssuedAt(c))); !got.Equal(s1934End) {
		t.Errorf("iat on ctx = %v, want %v", got, s1934End)
	}
}

// BenchmarkIssue1934_SignIn is the cost per request: a person never ended, and
// one ended before the token was issued (the lasting state after an end).
func BenchmarkIssue1934_SignIn(b *testing.B) {
	for _, c := range []struct {
		name  string
		limit *string
	}{{"never-ended", nil}, {"ended-before", s1934At(s1934End)}} {
		cred := Select(jwtutil.UserInfo{Username: s1934User}, s1934End.Add(time.Hour))
		by := map[string]*corev1.Secret{}
		for _, n := range AllNames(s1934User) {
			by[n] = s1934Secret(n, s1934User, c.limit)
		}
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if cred.SignIn(by) != Held {
					b.Fatal("want held")
				}
			}
		})
	}
}
