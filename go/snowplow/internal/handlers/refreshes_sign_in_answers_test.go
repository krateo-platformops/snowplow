// refreshes_sign_in_answers_test.go: every answer to "does this sign-in still stand?"
// (GET /refreshes without a query, middleware/sign_in_check.go), over HTTP through the
// production chain with an audience of our own. A failure of the rule starts with "RED:".
package handlers

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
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

const (
	siaUser    = "user.a" // has a legacy name too, usera-clientconfig
	siaUs      = "snowplow.krateo-system"
	siaForeign = "events.krateo-system"
	siaBlocked = "authn.krateo.io/blocked"
)

// siaSecret is authn's Secret of owner under name; pairs are further annotations.
func siaSecret(name, owner string, pairs ...string) *corev1.Secret {
	s := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: s1934NS, Name: name, Annotations: map[string]string{endpoints.UsernameAnnotation: owner}},
		Data:       map[string][]byte{"server-url": []byte("https://k8s.example"), "token": []byte("t")},
	}
	for i := 0; i+1 < len(pairs); i += 2 {
		s.Annotations[pairs[i]] = pairs[i+1]
	}
	return s
}

func siaPublish(secrets ...*corev1.Secret) {
	by := map[string]*corev1.Secret{}
	for _, s := range secrets {
		by[s.Name] = s
	}
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: by})
}

func siaServer(t testing.TB) string {
	t.Helper()
	srv := httptest.NewServer(middleware.RefreshesAuth(refreshTestKeys, middleware.AudienceOptions(siaUs)...)(Refreshes()))
	t.Cleanup(srv.Close)
	return srv.URL
}

func siaToken(t testing.TB, iat time.Time, change func(*jwtutil.CreateTokenOptions)) string {
	t.Helper()
	o := jwtutil.CreateTokenOptions{Username: siaUser, Groups: []string{"devs"}, Duration: time.Hour, KeyID: refreshTestKeyID, PrivateKey: refreshTestPrivateKey}
	if change != nil {
		change(&o)
	}
	tok, err := signedtoken.CreateAt(o, iat)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func siaFor(aud string) func(*jwtutil.CreateTokenOptions) {
	return func(o *jwtutil.CreateTokenOptions) { o.Audience = []string{aud} }
}

var siaOutcomes = []string{"stands", "ended", "cannot_tell", "blocked", "no_secret"}

func siaCounts() map[string]int64 {
	m := map[string]int64{}
	for _, o := range siaOutcomes {
		m[o] = middleware.SignInCheckCount(o)
	}
	return m
}

// siaCounted: since before, exactly one question ended in outcome ("": none in any).
func siaCounted(t *testing.T, what, outcome string, before map[string]int64) {
	t.Helper()
	for o, n := range siaCounts() {
		want := int64(0)
		if o == outcome {
			want = 1
		}
		if n-before[o] != want {
			t.Errorf("RED: %s: the counter %s moved by %d, want %d", what, o, n-before[o], want)
		}
	}
}

// What the person's Secrets say, in memory and read from the apiserver, for a token of ours
// and for one made out to somebody else.
func TestSignInCheck_EveryAnswer(t *testing.T) {
	t.Setenv("REFRESH_SSE_ENABLED", "")
	s1934Setup(t)
	a := siaAPIServer(t)
	base := siaServer(t)
	iat := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	// authn writes an end a second or two ahead of its clock: only iat and valid-after count.
	ended := []string{endpoints.ValidAfterAnnotation, endpoints.FormatValidAfter(time.Now().Add(2 * time.Second))}
	earlier := []string{endpoints.ValidAfterAnnotation, endpoints.FormatValidAfter(iat.Add(-time.Minute))}
	blocked := []string{siaBlocked, endpoints.FormatValidAfter(time.Now())}
	names := credsecret.SessionNames(siaUser)
	if len(names) != 2 {
		t.Fatalf("HARNESS: the person needs an exact and a legacy name, has %d", len(names))
	}
	session, legacy, stepUp := names[0], names[1], credsecret.StepUpNames(siaUser)[0]
	stripped := siaSecret(session, siaUser)
	stripped.Data = nil
	strippedEnded := siaSecret(session, siaUser, ended...)
	strippedEnded.Data = nil

	stands := s1970Answer{status: 400, cause: "SubscriptionMissing", signIn: "current"}
	for _, c := range []struct {
		name    string
		secrets []*corev1.Secret
		own     s1970Answer // the answer to a token of ours, without body and type
		outcome string
	}{
		{"it stands", []*corev1.Secret{siaSecret(session, siaUser)}, stands, "stands"},
		{"under the legacy name", []*corev1.Secret{siaSecret(legacy, siaUser)}, stands, "stands"},
		{"signed in again after an end", []*corev1.Secret{siaSecret(session, siaUser, earlier...)}, stands, "stands"},
		{"the first sign-in was a step-up", []*corev1.Secret{siaSecret(stepUp, siaUser)}, stands, "stands"},
		{"the credential was taken out, nothing else", []*corev1.Secret{stripped}, stands, "stands"},
		{"ended", []*corev1.Secret{siaSecret(session, siaUser, ended...)}, s1970Answer{status: 401, cause: "SessionEnded"}, "ended"},
		{"ended, the credential taken out", []*corev1.Secret{strippedEnded}, s1970Answer{status: 401, cause: "SessionEnded"}, "ended"},
		{"ended under the legacy name", []*corev1.Secret{siaSecret(legacy, siaUser, ended...)}, s1970Answer{status: 401, cause: "SessionEnded"}, "ended"},
		{"ended on the step-up Secret alone", []*corev1.Secret{siaSecret(session, siaUser), siaSecret(stepUp, siaUser, ended...)}, s1970Answer{status: 401, cause: "SessionEnded"}, "ended"},
		{"ended on the session Secret alone", []*corev1.Secret{siaSecret(session, siaUser, ended...), siaSecret(stepUp, siaUser)}, s1970Answer{status: 401, cause: "SessionEnded"}, "ended"},
		{"the moment cannot be read", []*corev1.Secret{siaSecret(session, siaUser, endpoints.ValidAfterAnnotation, "soon")}, s1970Answer{status: 401, cause: "SessionEnded"}, "ended"},
		{"blocked, no end yet", []*corev1.Secret{siaSecret(session, siaUser, blocked...)}, s1970Answer{status: 503, cause: "SignInBlocked", retryAfter: "5"}, "blocked"},
		{"blocked, the end is an older one", []*corev1.Secret{siaSecret(session, siaUser, append(blocked, earlier...)...)}, s1970Answer{status: 503, cause: "SignInBlocked", retryAfter: "5"}, "blocked"},
		{"blocked on the step-up Secret alone", []*corev1.Secret{siaSecret(session, siaUser), siaSecret(stepUp, siaUser, blocked...)}, s1970Answer{status: 503, cause: "SignInBlocked", retryAfter: "5"}, "blocked"},
		{"blocked and ended", []*corev1.Secret{siaSecret(session, siaUser, append(blocked, ended...)...)}, s1970Answer{status: 401, cause: "SessionEnded"}, "ended"},
		{"no Secret", nil, s1970Answer{status: 401, cause: "SessionCredentialMissing"}, "no_secret"},
		{"somebody else's Secret under the legacy name", []*corev1.Secret{siaSecret(legacy, "usera")}, s1970Answer{status: 401, cause: "SessionCredentialMissing"}, "no_secret"},
	} {
		t.Run(c.name, func(t *testing.T) {
			a.holds(c.secrets...)
			foreign := c.own
			if c.outcome == "stands" {
				foreign.status, foreign.cause = 401, "TokenAudienceMismatch"
			}
			type question struct {
				what, tok string
				want      s1970Answer
			}
			for _, k := range []question{
				{"a token without an audience", siaToken(t, iat, nil), c.own},
				{"a token for us", siaToken(t, iat, siaFor(siaUs)), c.own},
				{"a delegated token", siaToken(t, iat, func(o *jwtutil.CreateTokenOptions) { o.Act = &jwtutil.Actor{Sub: "agent"} }), c.own},
				{"a token for another service", siaToken(t, iat, siaFor(siaForeign)), foreign},
			} {
				for _, from := range []string{"in memory", "from the apiserver"} {
					what := c.name + ": " + k.what + ", " + from
					reads := from != "in memory" || c.outcome == "no_secret"
					if from == "in memory" {
						siaPublish(c.secrets...)
					} else {
						cache.ResetSecretsSnapshotForTest()
					}
					before, mismatches, gets := siaCounts(), siaMismatches(), a.count(&a.gets)
					got := s1970Ask(t, base, "", k.tok)
					got.body, got.contentType = "", ""
					if got != k.want {
						t.Errorf("RED: %s: %+v, want %+v", what, got, k.want)
					}
					siaCounted(t, what, c.outcome, before)
					if n := siaMismatches() - mismatches; n != 0 {
						t.Errorf("RED: %s: the counter of foreign audiences moved by %d", what, n)
					}
					if n := a.count(&a.gets) - gets; (n > 0) != reads {
						t.Errorf("RED: %s: %d GETs, want some: %t", what, n, reads)
					}
				}
			}
		})
	}
}

// siaMismatches is the sum of snowplow_token_audience_mismatch over all classes.
func siaMismatches() int64 {
	var n int64
	for _, class := range []string{"unknown", "human", "agent", "service", "system"} {
		n += middleware.AudienceMismatchCount(class)
	}
	return n
}

// The status, the headers and the body of each answer, as a line ANSWER {...} in the log. A
// 503 says nothing that reads like a refusal, whatever the server of the keys said.
func TestSignInCheck_TheExactAnswers(t *testing.T) {
	s1934Setup(t)
	a := siaAPIServer(t)
	refuses := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	t.Cleanup(refuses.Close)
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	with := func(keys string) string {
		srv := httptest.NewServer(middleware.RefreshesAuth(jwtutil.NewJWKSKeySource(keys), middleware.AudienceOptions(siaUs)...)(Refreshes()))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	iat := time.Now().Add(-10 * time.Minute)
	own, foreign := siaToken(t, iat, nil), siaToken(t, iat, siaFor(siaForeign))
	session := credsecret.SessionNames(siaUser)[0]
	stands := []*corev1.Secret{siaSecret(session, siaUser)}
	base := siaServer(t)
	for _, c := range []struct {
		name, base, tok string
		secrets         []*corev1.Secret
		fails           bool // the apiserver
		status          int
		cause           string
	}{
		{"stands", base, own, stands, false, 400, ""},
		{"stands, a token for another service", base, foreign, stands, false, 401, "TokenAudienceMismatch"},
		{"ended", base, own, []*corev1.Secret{siaSecret(session, siaUser, endpoints.ValidAfterAnnotation, endpoints.FormatValidAfter(time.Now()))}, false, 401, "SessionEnded"},
		{"no Secret", base, own, nil, false, 401, "SessionCredentialMissing"},
		{"nobody can tell", base, own, nil, true, 503, "SignInUnknown"},
		{"blocked", base, own, []*corev1.Secret{siaSecret(session, siaUser, siaBlocked, "x")}, false, 503, "SignInBlocked"},
		{"the server of the keys refuses", with(refuses.URL), own, stands, false, 503, ""},
		{"the server of the keys is gone", with(gone.URL), own, stands, false, 503, ""},
	} {
		a.with(func() { a.fails = c.fails })
		a.holds(c.secrets...)
		siaPublish(c.secrets...)
		req, err := http.NewRequest(http.MethodGet, c.base+"/refreshes", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+c.tok)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		line, err := json.Marshal(map[string]any{"case": c.name, "status": resp.StatusCode, "headers": resp.Header, "body": string(body)})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("ANSWER %s", line)
		if resp.StatusCode != c.status || !strings.Contains(string(body), c.cause) {
			t.Errorf("RED: %s: %d %s; want %d %s", c.name, resp.StatusCode, body, c.status, c.cause)
		}
		if c.status != http.StatusServiceUnavailable {
			continue
		}
		for _, word := range []string{"forbidden", "unauthorized", "not allowed", "permission denied"} {
			if strings.Contains(strings.ToLower(string(body)), word) {
				t.Errorf("RED: %s: the 503 says %q: %s", c.name, word, body)
			}
		}
	}
}

// A delegated Secret is no sign-in: authn deletes it with the end, so it alone says nothing.
func TestSignInCheck_ADelegatedSecretIsNoSignIn(t *testing.T) {
	s1934Setup(t)
	act := &jwtutil.Actor{Sub: "agent"}
	iat := time.Now().Add(-time.Minute)
	names := credsecret.Select(jwtutil.UserInfo{Username: siaUser, Groups: []string{"devs"}, Act: act}, iat).Names
	if len(names) == 0 || !credsecret.IsDelegatedName(names[0]) {
		t.Fatal("HARNESS: not a delegated name")
	}
	siaPublish(siaSecret(names[0], siaUser))
	siaAPIServer(t).holds(siaSecret(names[0], siaUser))
	a := s1970Ask(t, siaServer(t), "", siaToken(t, iat, func(o *jwtutil.CreateTokenOptions) { o.Act = act }))
	if a.status != 401 || a.cause != "SessionCredentialMissing" || a.signIn != "" {
		t.Errorf("RED: %+v; want 401 SessionCredentialMissing", a)
	}
}

// A token without a name in it (authn issues none) is nobody's: no Secret counts for it, not
// even one under the name that an empty username gives, and nothing says that a sign-in stands.
func TestSignInCheck_ATokenThatNamesNobody(t *testing.T) {
	s1934Setup(t)
	api := siaAPIServer(t)
	base := siaServer(t)
	for what, secrets := range map[string][]*corev1.Secret{
		"no Secret":                         nil,
		"a Secret under the empty name":     {siaSecret(credsecret.SessionNames("")[0], siaUser)},
		"a Secret that names nobody either": {siaSecret(credsecret.SessionNames("")[0], "")},
	} {
		api.holds(secrets...)
		siaPublish(secrets...)
		for _, aud := range []string{siaUs, siaForeign} {
			tok := siaToken(t, time.Now().Add(-time.Minute), func(o *jwtutil.CreateTokenOptions) { siaFor(aud)(o); o.Username = "" })
			before := siaCounts()
			a := s1970Ask(t, base, "", tok)
			if a.status != 401 || a.cause != "SessionCredentialMissing" || a.signIn != "" {
				t.Errorf("RED: %s, for %s: %d %s, header %q; want 401 SessionCredentialMissing without the header", what, aud, a.status, a.cause, a.signIn)
			}
			siaCounted(t, what, "no_secret", before)
		}
	}
}

// Whatever else is wrong with a token, its answer is that of the same token when the person
// has ended their sign-in: it says nothing about it. It makes nobody read anything either.
func TestSignInCheck_ATokenWithAnotherFaultLearnsNothing(t *testing.T) {
	s1934Setup(t)
	api := siaAPIServer(t)
	base := siaServer(t)
	other, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	iat := time.Now().Add(-10 * time.Minute)
	for _, aud := range []string{siaUs, siaForeign} {
		for _, c := range []struct {
			name, cause string
			change      func(*jwtutil.CreateTokenOptions)
		}{
			{"expired", "TokenExpired", func(o *jwtutil.CreateTokenOptions) { o.Duration = -time.Minute }},
			{"signed with another key", "TokenInvalid", func(o *jwtutil.CreateTokenOptions) { o.PrivateKey = other }},
			{"an actor without a name", "TokenInvalid", func(o *jwtutil.CreateTokenOptions) { o.Act = &jwtutil.Actor{} }},
		} {
			tok := siaToken(t, iat, func(o *jwtutil.CreateTokenOptions) { siaFor(aud)(o); c.change(o) })
			var answers []s1970Answer
			for _, sec := range []*corev1.Secret{
				siaSecret(credsecret.SessionNames(siaUser)[0], siaUser),
				siaSecret(credsecret.SessionNames(siaUser)[0], siaUser, endpoints.ValidAfterAnnotation, endpoints.FormatValidAfter(time.Now())),
				nil, // nothing in memory
			} {
				if sec == nil {
					cache.ResetSecretsSnapshotForTest()
				} else {
					siaPublish(sec)
				}
				before := siaCounts()
				a := s1970Ask(t, base, "", tok)
				if a.status != 401 || a.cause != c.cause || a.signIn != "" {
					t.Errorf("RED: %s, for %s: %d %s, header %q; want 401 %s without the header", c.name, aud, a.status, a.cause, a.signIn, c.cause)
				}
				siaCounted(t, c.name, "", before)
				answers = append(answers, a)
			}
			if n := api.count(&api.gets); n != 0 {
				t.Errorf("RED: %s, for %s: %d GETs so far, want none", c.name, aud, n)
			}
			if answers[0] != answers[1] || answers[0] != answers[2] {
				t.Errorf("RED: %s, for %s: the answer depends on the sign-in", c.name, aud)
			}
		}
	}
}

// While the Secrets aren't all read, or aren't followed, and the apiserver answers with
// errors, nothing is said, not even about a person whose Secret is there. An end that was
// read is an end.
func TestSignInCheck_OnlyFromSecretsThatAreFollowed(t *testing.T) {
	session := credsecret.SessionNames(siaUser)[0]
	iat := time.Now().Add(-10 * time.Minute)
	stands := siaSecret(session, siaUser)
	ended := siaSecret(session, siaUser, endpoints.ValidAfterAnnotation, endpoints.FormatValidAfter(time.Now()))
	for _, c := range []struct {
		name string
		set  func(s *corev1.Secret)
		end  string // the cause for an ended sign-in
	}{
		{"not all of them read yet", func(s *corev1.Secret) {
			cache.PublishPartialSecretsSnapshotForTest(map[string]*corev1.Secret{s.Name: s})
		}, "SessionEnded"},
		{"nothing read yet", func(*corev1.Secret) { cache.ResetSecretsSnapshotForTest() }, "SignInUnknown"},
		{"the watch is not being read", func(s *corev1.Secret) { siaPublish(s); cache.SetSecretsFollowedForTest(false) }, "SessionEnded"},
		{"no namespace", func(s *corev1.Secret) { cache.ForceSecretsCacheReadyForTest(""); siaPublish(s) }, "SignInUnknown"},
	} {
		t.Run(c.name, func(t *testing.T) {
			s1934Setup(t)
			api := siaAPIServer(t)
			api.with(func() { api.fails = true })
			base := siaServer(t)
			for _, aud := range []string{siaUs, siaForeign} {
				tok := siaToken(t, iat, siaFor(aud))
				c.set(stands)
				before := siaCounts()
				if a := s1970Ask(t, base, "", tok); a.status != 503 || a.cause != "SignInUnknown" || a.retryAfter != "5" || a.signIn != "" {
					t.Errorf("RED: %s: it stands: %+v; want 503 SignInUnknown, Retry-After 5", aud, a)
				}
				siaCounted(t, c.name, "cannot_tell", before)
				c.set(ended)
				if a := s1970Ask(t, base, "", tok); a.cause != c.end || a.signIn != "" {
					t.Errorf("RED: %s: ended: %+v; want %s", aud, a, c.end)
				}
			}
		})
	}
}

// A token made out to somebody else opens nothing: with a subscription, by POST and on the
// other routes it gets what it always got, counted as before and without the header.
func TestSignInCheck_AForeignTokenOpensNothing(t *testing.T) {
	t.Setenv("REFRESH_SSE_ENABLED", "")
	s1934Setup(t)
	siaPublish(siaSecret(credsecret.SessionNames(siaUser)[0], siaUser))
	aud := middleware.AudienceOptions(siaUs)
	reached := 0
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached++ })
	tok := siaToken(t, time.Now().Add(-time.Minute), siaFor(siaForeign))
	for _, c := range []struct {
		name, method, target string
		h                    http.Handler
	}{
		{"a subscription", http.MethodGet, "/refreshes?sub=" + subParam(t), middleware.RefreshesAuth(refreshTestKeys, aud...)(next)},
		{"an empty subscription", http.MethodGet, "/refreshes?sub=", middleware.RefreshesAuth(refreshTestKeys, aud...)(next)},
		{"POST", http.MethodPost, "/refreshes", middleware.RefreshesAuth(refreshTestKeys, aud...)(next)},
		{"the telemetry intake", http.MethodPost, "/v1/traces", middleware.RefreshAuth(refreshTestKeys, aud...)(next)},
		{"the telemetry intake's check, by GET", http.MethodGet, "/v1/traces", middleware.RefreshAuth(refreshTestKeys, aud...)(next)},
		{"/debug", http.MethodGet, "/debug/vars", middleware.DebugAuth(refreshTestKeys, aud...)(next)},
		{"the question itself", http.MethodGet, "/refreshes", middleware.RefreshesAuth(refreshTestKeys, aud...)(next)},
	} {
		question := c.name == "the question itself"
		before, mismatches := siaCounts(), siaMismatches()
		req, rec := httptest.NewRequest(c.method, c.target, nil), httptest.NewRecorder()
		req.Header.Set("Authorization", "Bearer "+tok)
		c.h.ServeHTTP(rec, req)
		if rec.Code != 401 || reached != 0 {
			t.Errorf("RED: %s: %d, the handler was reached %d times; want 401 and none", c.name, rec.Code, reached)
		}
		if has := rec.Header().Get("X-Snowplow-Sign-In") != ""; has != question {
			t.Errorf("RED: %s: the answer has the header: %t", c.name, has)
		}
		want := int64(1)
		if question {
			want = 0
			siaCounted(t, c.name, "stands", before)
		} else {
			siaCounted(t, c.name, "", before)
		}
		if n := siaMismatches() - mismatches; n != want {
			t.Errorf("RED: %s: the counter of foreign audiences moved by %d, want %d", c.name, n, want)
		}
	}
}

// The answers of the question are its own: the other routes, and a subscription, keep
// theirs, and none of them has the header or is counted.
func TestSignInCheck_TheOtherRoutesKeepTheirAnswers(t *testing.T) {
	s1934Setup(t)
	tok := siaToken(t, time.Now().Add(-time.Minute), nil)
	for name, secrets := range map[string][]*corev1.Secret{
		"no Secret": nil,
		"blocked":   {siaSecret(credsecret.SessionNames(siaUser)[0], siaUser, siaBlocked, "x")},
	} {
		siaPublish(secrets...)
		for route, auth := range map[string]func(http.Handler) http.Handler{
			"/refreshes?sub=x": middleware.RefreshesAuth(refreshTestKeys),
			"/v1/traces":       middleware.RefreshAuth(refreshTestKeys),
			"/debug/vars":      middleware.DebugAuth(refreshTestKeys),
		} {
			before := siaCounts()
			req, rec := httptest.NewRequest(http.MethodGet, route, nil), httptest.NewRecorder()
			req.Header.Set("Authorization", "Bearer "+tok)
			auth(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })).ServeHTTP(rec, req)
			if rec.Code != http.StatusNoContent || rec.Header().Get("X-Snowplow-Sign-In") != "" {
				t.Errorf("RED: %s, %s: %d; want 204 without the header", name, route, rec.Code)
			}
			siaCounted(t, name+", "+route, "", before)
		}
	}
}

// BenchmarkSignInCheck is one question with 5,000 people's Secrets in memory: the check of
// the signature, the Secrets, the answer.
func BenchmarkSignInCheck(b *testing.B) {
	b.Setenv("CACHE_ENABLED", "true")
	cache.ResetSecretsSnapshotForTest()
	cache.ForceSecretsCacheReadyForTest(s1934NS)
	b.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	secrets := []*corev1.Secret{siaSecret(credsecret.SessionNames(siaUser)[0], siaUser)}
	for i := range 5000 {
		u := "someone" + strconv.Itoa(i)
		secrets = append(secrets, siaSecret(credsecret.SessionNames(u)[0], u))
	}
	siaPublish(secrets...)
	h := middleware.RefreshesAuth(refreshTestKeys, middleware.AudienceOptions(siaUs)...)(Refreshes())
	for name, aud := range map[string]string{"own": siaUs, "foreign": siaForeign} {
		tok := siaToken(b, time.Now().Add(-time.Minute), siaFor(aud))
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				req, rec := httptest.NewRequest(http.MethodGet, "/refreshes", nil), httptest.NewRecorder()
				req.Header.Set("Authorization", "Bearer "+tok)
				h.ServeHTTP(rec, req)
				if rec.Header().Get("X-Snowplow-Sign-In") != "current" {
					b.Fatal(rec.Code)
				}
			}
		})
	}
}
