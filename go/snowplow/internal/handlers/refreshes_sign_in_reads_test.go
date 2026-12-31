// refreshes_sign_in_reads_test.go: what is read from the apiserver for "does this sign-in
// still stand?" when memory isn't sure (restactions/api/sign_in_now.go): the current state,
// for few at once, for a short time, and nothing is kept of it.
// A failure of the rule starts with "RED:".
package handlers

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// siaAPI is the apiserver, for a GET of one Secret. What it answers is settled when the
// question arrives, also if the answer has to wait.
type siaAPI struct {
	mu          sync.Mutex
	secrets     map[string]*corev1.Secret
	fails       bool
	held        chan struct{} // answers wait until it is closed
	takes       time.Duration
	gets        int
	asked       int // of them with a query: such a GET need not be answered with the current state
	under, most int
}

func siaAPIServer(t testing.TB) *siaAPI {
	t.Helper()
	a := &siaAPI{}
	srv := httptest.NewServer(a)
	restore := credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) { return &rest.Config{Host: srv.URL}, nil })
	t.Cleanup(func() {
		a.release()
		for deadline := time.Now().Add(10 * time.Second); api.SignInReadsUnderWayForTest() != 0; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Error("RED: a read never ends")
				break
			}
		}
		restore()
		srv.Close()
	})
	return a
}

func (a *siaAPI) with(f func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	f()
}

func (a *siaAPI) holds(secrets ...*corev1.Secret) {
	by := map[string]*corev1.Secret{}
	for _, s := range secrets {
		by[s.Name] = s
	}
	a.with(func() { a.secrets = by })
}

func (a *siaAPI) hold() { a.with(func() { a.held = make(chan struct{}) }) }

func (a *siaAPI) release() {
	a.with(func() {
		if a.held != nil {
			close(a.held)
			a.held = nil
		}
	})
}

func (a *siaAPI) count(n *int) (v int) {
	a.with(func() { v = *n })
	return v
}

func (a *siaAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.gets++
	if r.URL.RawQuery != "" {
		a.asked++
	}
	a.under++
	a.most = max(a.most, a.under)
	sec, fails, held, takes := a.secrets[path.Base(r.URL.Path)], a.fails, a.held, a.takes
	a.mu.Unlock()
	defer a.with(func() { a.under-- })
	time.Sleep(takes)
	if held != nil {
		select {
		case <-held:
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if fails || sec == nil {
		code, reason := http.StatusNotFound, metav1.StatusReasonNotFound
		if fails {
			code, reason = http.StatusInternalServerError, metav1.StatusReasonInternalError
		}
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: metav1.StatusFailure, Reason: reason, Code: int32(code)})
		return
	}
	sec = sec.DeepCopy()
	sec.TypeMeta = metav1.TypeMeta{Kind: "Secret", APIVersion: "v1"}
	_ = json.NewEncoder(w).Encode(sec)
}

func siaWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("HARNESS: after 10 s still not: %s", what)
		}
	}
}

type siaLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *siaLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *siaLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// After a break the copy in memory is an old one, and a sign-in that has just been written
// isn't in it yet. Every question then gets what is so at that moment.
func TestSignInCheck_TheCurrentStateWhenMemoryIsNotSure(t *testing.T) {
	const content = "the-content-of-a-secret"
	said := &siaLog{}
	was := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(said, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(was) })
	s1934Setup(t)
	a := siaAPIServer(t)
	base := siaServer(t)
	session := credsecret.SessionNames(siaUser)[0]
	secret := func(pairs ...string) *corev1.Secret {
		s := siaSecret(session, siaUser, pairs...)
		s.Data["token"] = []byte(content)
		return s
	}
	stands := secret()
	tok := siaToken(t, time.Now().Add(-10*time.Minute), siaFor(siaForeign))
	for _, memory := range []string{"the old copy has the sign-in", "a sign-in that has just been written"} {
		if memory == "the old copy has the sign-in" {
			siaPublish(stands)
			cache.SetSecretsFollowedForTest(false)
		} else {
			siaPublish()
			cache.SetSecretsFollowedForTest(true)
		}
		for _, c := range []struct {
			name          string
			now           []*corev1.Secret
			cause, header string
		}{
			{"it stands", []*corev1.Secret{stands}, "TokenAudienceMismatch", "current"},
			{"ended", []*corev1.Secret{secret(endpoints.ValidAfterAnnotation, endpoints.FormatValidAfter(time.Now()))}, "SessionEnded", ""},
			{"blocked", []*corev1.Secret{secret(siaBlocked, "x")}, "SignInBlocked", ""},
			{"deleted", nil, "SessionCredentialMissing", ""},
			{"signed in again", []*corev1.Secret{stands}, "TokenAudienceMismatch", "current"},
		} {
			a.holds(c.now...)
			before := a.count(&a.gets)
			if got := s1970Ask(t, base, "", tok); got.cause != c.cause || got.signIn != c.header {
				t.Errorf("RED: %s: %s: %s, header %q; want %s, %q", memory, c.name, got.cause, got.signIn, c.cause, c.header)
			}
			if n := a.count(&a.gets) - before; n != 4 {
				t.Errorf("RED: %s: %s: %d GETs, want one for each of the person's 4 names", memory, c.name, n)
			}
		}
	}
	if n := a.count(&a.asked); n != 0 {
		t.Errorf("RED: %d GETs had a query; want none: only a plain GET gives the current state", n)
	}
	if strings.Contains(said.String(), content) {
		t.Error("RED: the content of a Secret is in the log")
	}
}

// Many questions about one person are few reads. None of them gets the result of a read that
// was sent before it came: the sign-in may have ended since.
func TestSignInCheck_ManyQuestionsAboutOnePerson(t *testing.T) {
	const more = 99
	s1934Setup(t)
	a := siaAPIServer(t)
	var arrived atomic.Int64
	inner := middleware.RefreshesAuth(refreshTestKeys)(Refreshes())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Add(1)
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	session := credsecret.SessionNames(siaUser)[0]
	tok := siaToken(t, time.Now().Add(-10*time.Minute), nil)
	a.holds(siaSecret(session, siaUser))
	a.hold()

	answers := make([]s1970Answer, 1+more)
	var all sync.WaitGroup
	ask := func(i int) { all.Go(func() { answers[i] = s1970Ask(t, srv.URL, "", tok) }) }
	ask(0)
	siaWait(t, "the first read is under way", func() bool { return a.count(&a.gets) == 1 })
	for i := range more {
		ask(1 + i)
	}
	siaWait(t, "every question has arrived", func() bool { return arrived.Load() == 1+more })
	time.Sleep(100 * time.Millisecond) // from the door to the line
	a.holds(siaSecret(session, siaUser, endpoints.ValidAfterAnnotation, endpoints.FormatValidAfter(time.Now())))
	a.release()
	all.Wait()

	if answers[0].signIn != "current" {
		t.Errorf("HARNESS: the first question, answered before the end: %+v", answers[0])
	}
	old, other := 0, 0
	for _, got := range answers[1:] {
		switch {
		case got.signIn == "current":
			old++
		case got.cause != "SessionEnded":
			other++
		}
	}
	if old != 0 || other != 0 {
		t.Errorf("RED: of %d questions that came during the first read %d got its old result, and %d something other than the end", more, old, other)
	}
	// A question that was slow to get in line may have needed a third read.
	if n := a.count(&a.gets); n > 3*4 {
		t.Errorf("RED: %d GETs for %d questions about one person; want 4 for each of two reads", n, 1+more)
	}
}

// An apiserver that doesn't answer: everybody hears in time that nobody knows, few GETs are
// under way, and who is in memory isn't kept waiting.
func TestSignInCheck_AnApiserverThatDoesNotAnswer(t *testing.T) {
	const people = 100
	s1934Setup(t)
	a := siaAPIServer(t)
	a.hold()
	base := siaServer(t)
	siaPublish(siaSecret(credsecret.SessionNames(siaUser)[0], siaUser))
	known := siaToken(t, time.Now().Add(-time.Minute), nil)
	toks := siaPeople(t, people)

	answers, took := make([]s1970Answer, people), make([]time.Duration, people)
	var all sync.WaitGroup
	for i := range people {
		all.Go(func() {
			start := time.Now()
			answers[i] = s1970Ask(t, base, "", toks[i])
			took[i] = time.Since(start)
		})
	}
	siaWait(t, "a read is under way", func() bool { return a.count(&a.gets) > 0 })
	start := time.Now()
	if got := s1970Ask(t, base, "", known); got.signIn != "current" || time.Since(start) > 500*time.Millisecond {
		t.Errorf("RED: somebody whose Secret is in memory: %+v after %v; want current at once", got, time.Since(start))
	}
	time.Sleep(300 * time.Millisecond)
	if n, places := a.count(&a.most), min(runtime.GOMAXPROCS(0), 32); n > places {
		t.Errorf("RED: %d GETs at once, want at most %d", n, places)
	}
	all.Wait()
	for i, got := range answers {
		if got.status != 503 || got.cause != "SignInUnknown" || got.retryAfter != "5" || got.signIn != "" {
			t.Fatalf("RED: person %d: %+v; want 503 SignInUnknown", i, got)
		}
	}
	if longest := slices.Max(took); longest >= 2*time.Second {
		t.Errorf("RED: an answer took %v; who asks waits 2 s", longest)
	} else {
		t.Logf("the longest of %d answers took %v", people, longest)
	}
}

// siaPeople is a token for each of n people.
func siaPeople(t testing.TB, n int) []string {
	t.Helper()
	toks := make([]string, n)
	for i := range toks {
		toks[i] = siaToken(t, time.Now().Add(-time.Minute), func(o *jwtutil.CreateTokenOptions) { o.Username = "someone" + strconv.Itoa(i) })
	}
	return toks
}

// BenchmarkSignInCheckAfterAStart is 5,000 questions at the same moment with nothing in
// memory, and an apiserver that takes 2 ms for a GET: about as many people, and about one.
func BenchmarkSignInCheckAfterAStart(b *testing.B) {
	const questions = 5000
	b.Setenv("CACHE_ENABLED", "true")
	cache.ResetSecretsSnapshotForTest()
	cache.ForceSecretsCacheReadyForTest(s1934NS)
	b.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	a := siaAPIServer(b)
	a.takes = 2 * time.Millisecond
	toks := siaPeople(b, questions)
	secrets := make([]*corev1.Secret, questions)
	for i := range secrets {
		u := "someone" + strconv.Itoa(i)
		secrets[i] = siaSecret(credsecret.SessionNames(u)[0], u)
	}
	a.holds(secrets...)
	h := middleware.RefreshesAuth(refreshTestKeys)(Refreshes())
	for _, c := range []struct {
		name   string
		people int
	}{{"5000-people", questions}, {"one-person", 1}} {
		b.Run(c.name, func(b *testing.B) {
			var took []time.Duration
			var stands, unknown atomic.Int64
			before := a.count(&a.gets)
			rounds := 0
			for b.Loop() {
				rounds++
				round := make([]time.Duration, questions)
				var all sync.WaitGroup
				for i := range questions {
					all.Go(func() {
						req, rec := httptest.NewRequest(http.MethodGet, "/refreshes", nil), httptest.NewRecorder()
						req.Header.Set("Authorization", "Bearer "+toks[i%c.people])
						start := time.Now()
						h.ServeHTTP(rec, req)
						round[i] = time.Since(start)
						switch {
						case rec.Header().Get("X-Snowplow-Sign-In") == "current":
							stands.Add(1)
						case rec.Code == http.StatusServiceUnavailable:
							unknown.Add(1)
						default:
							b.Errorf("RED: %d", rec.Code)
						}
					})
				}
				all.Wait()
				took = append(took, round...)
			}
			slices.Sort(took)
			b.ReportMetric(float64(took[len(took)*95/100].Milliseconds()), "p95-ms")
			b.ReportMetric(float64(took[len(took)-1].Milliseconds()), "longest-ms")
			b.ReportMetric(float64(stands.Load())/float64(rounds), "stands/round")
			b.ReportMetric(float64(unknown.Load())/float64(rounds), "503/round")
			b.ReportMetric(float64(a.count(&a.gets)-before)/float64(rounds), "GETs/round")
		})
	}
}
