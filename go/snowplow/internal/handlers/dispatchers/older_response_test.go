//go:build unit

package dispatchers

// older_response_test.go: a /call that says an older response will do
// (api/external_response_kept.go), on the real widget and RESTAction handlers. The
// RESTAction reads an object of the cluster and a named endpoint, which the test plays.
// A failure of the rule starts with "RED:".

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
)

const (
	orOpening = "max-stale"
	orSecond  = "stale-if-error=3600"
	orTitle   = `${ (.feed.value|tostring) + "|" + (.target.data.password? // "none" | tostring) }`
)

// orSource is the service outside.
type orSource struct {
	url    string
	asked  atomic.Int64
	answer atomic.Pointer[http.HandlerFunc]
}

func (s *orSource) says(h http.HandlerFunc) { s.answer.Store(&h) }

func orGood(value string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprintf(w, `{"value":%q}`, value) }
}

func orStatus(code int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(code) }
}

// orHangs answers when free is closed or its reader has left.
func orHangs(free <-chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-free:
			orGood("late")(w, r)
		case <-r.Context().Done():
		}
	}
}

type orEnv struct {
	*n1255Env
	t   *testing.T
	src *orSource
	ra  *unstructured.Unstructured
}

func orFeed(filter string) map[string]any {
	s := k1221FeedStage()
	if filter != "" {
		s["filter"] = filter
	}
	return s
}

func orSetup(t *testing.T, feed map[string]any) *orEnv {
	t.Helper()
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	ra := k1221RA(k1221TargetStage(k1221Shapes[0]), feed)
	e := &orEnv{n1255Env: n1255SetupWith(t, ra, false), t: t, src: &orSource{}, ra: ra}
	if err := unstructured.SetNestedSlice(e.cr.Object, []any{map[string]any{"forPath": "title", "expression": orTitle}}, "spec", "widgetDataTemplate"); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.src.asked.Add(1)
		w.Header().Set("Content-Type", "application/json")
		(*e.src.answer.Load())(w, r)
	}))
	t.Cleanup(srv.Close)
	e.src.url = srv.URL
	e.src.says(orGood("fig-one"))
	e.secret("v1", "")
	t.Cleanup(setFetchObjectForTest(func(r *http.Request) objects.Result {
		if r.Header.Get("X-Test-Restaction") != "" {
			return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
		}
		return objects.Result{GVR: h1WidgetGVR, Unstructured: e.cr.DeepCopy()}
	}))
	return e
}

// secret publishes the endpoint's Secret in the given version. Its UID is the test's
// own, so no test finds a response of another one.
func (e *orEnv) secret(version, url string) {
	byName := maps.Clone(e.secrets)
	ep := e.secrets[k1221EP].DeepCopy()
	ep.UID, ep.ResourceVersion = types.UID(e.t.Name()), version
	ep.Data["server-url"] = []byte(e.src.url)
	if url != "" {
		ep.Data["server-url"] = []byte(url)
	}
	byName[k1221EP] = ep
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: byName})
}

func (e *orEnv) user(name string) context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: name, Groups: psGroups(e.a)}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.saURL, Token: "tok-" + name}),
		xcontext.WithAccessToken("jwt-"+name))
}

// call is one /call of the widget with these words in Cache-Control ("": no header).
func (e *orEnv) call(ctx context.Context, words string) *httptest.ResponseRecorder {
	return e.callAs("widget", ctx, words)
}

func (e *orEnv) callAs(kind string, ctx context.Context, words string) *httptest.ResponseRecorder {
	req, rec := httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx), httptest.NewRecorder()
	if words != "" {
		req.Header.Set("Cache-Control", words)
	}
	if kind == "restaction" {
		req.Header.Set("X-Test-Restaction", "1")
		(&restActionHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.saURL}}).ServeHTTP(rec, req)
	} else {
		(&widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.saURL}}).ServeHTTP(rec, req)
	}
	return rec
}

// want: a 200 that holds the figure; age < 0: without Age; and so many requests to the
// service since the test began.
func (e *orEnv) want(what string, rec *httptest.ResponseRecorder, figure string, age int, asked int64) {
	e.t.Helper()
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), figure) {
		e.t.Errorf("RED: %s: want a 200 with %q, got %d: %s", what, figure, rec.Code, psTrunc(rec.Body.String(), 400))
	}
	if n := e.src.asked.Load(); n != asked {
		e.t.Errorf("RED: %s: the service was asked %d time(s) so far, want %d", what, n, asked)
	}
	got, ok := rec.Header()["Age"]
	if age < 0 {
		if ok {
			e.t.Errorf("RED: %s: Age %v on a live answer", what, got)
		}
		return
	}
	if n, err := strconv.Atoi(rec.Header().Get("Age")); err != nil || n < age || n > age+20 {
		e.t.Errorf("RED: %s: Age %v, want about %d", what, got, age)
	}
}

// first is the live read that the kept response comes from.
func (e *orEnv) first() {
	e.t.Helper()
	if rec := e.call(e.aliceCtx, ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"title":"fig-one|`) || e.src.asked.Load() != 1 {
		e.t.Fatalf("SETUP: the first read must ask and render the figure (code %d, asked %d): %s", rec.Code, e.src.asked.Load(), psTrunc(rec.Body.String(), 600))
	}
}

func TestOlderResponse_AnOpeningGetsItAtOnceAndTheSecondReadTheLiveOne(t *testing.T) {
	for _, kind := range []string{"widget", "restaction"} {
		t.Run(kind, func(t *testing.T) {
			e := orSetup(t, orFeed(""))
			e.want("the first read", e.callAs(kind, e.aliceCtx, ""), "fig-one", -1, 1)
			api.AgeKeptResponsesForTest(100 * time.Second)
			e.src.says(orGood("fig-two"))
			e.want("the opening", e.callAs(kind, e.aliceCtx, orOpening), "fig-one", 100, 1)
			e.want("the second read", e.callAs(kind, e.aliceCtx, orSecond), "fig-two", -1, 2)
			e.want("the next opening", e.callAs(kind, e.aliceCtx, orOpening), "fig-two", 0, 2)
			e.want("an opening that takes 60 seconds", e.callAs(kind, e.aliceCtx, "max-stale=60"), "fig-two", 0, 2)
			api.AgeKeptResponsesForTest(100 * time.Second)
			e.want("an opening that takes 60 seconds, later", e.callAs(kind, e.aliceCtx, "max-stale=60"), "fig-two", -1, 3)
			for _, k := range e.store.KeysForTest() {
				if c, ok := e.store.GetNoTouch(k); ok && c != nil && strings.Contains(string(c.Raw()), "fig-") {
					t.Errorf("RED: a finished answer with the figure in it is stored")
				}
			}
		})
	}
}

func TestOlderResponse_WithoutTheWordsEveryReadIsLive(t *testing.T) {
	e := orSetup(t, orFeed(""))
	e.first()
	for i, words := range []string{"", "no-cache", "max-age=0", "max-stale, no-cache", "max-stale=0", "max-stale=x", "no-store, stale-if-error=3600"} {
		figure := fmt.Sprintf("figure-%d", i)
		e.src.says(orGood(figure))
		e.want("a read with "+strconv.Quote(words), e.call(e.aliceCtx, words), figure, -1, int64(i+2))
	}
	e.src.says(orStatus(http.StatusServiceUnavailable))
	if rec := e.call(e.aliceCtx, ""); strings.Contains(rec.Body.String(), "figure-") || rec.Header().Get("Age") != "" {
		t.Errorf("RED: a read without the words got an older response when the service failed")
	}
}

// The filter rejects an answer that says it is an error, as a RESTAction can.
const orRejects = `if .feed.error then error("the service reports an error") else .feed end`

func TestOlderResponse_WhenTheServiceFailsTheSecondReadGetsIt(t *testing.T) {
	never := make(chan struct{})
	raw := func(s string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, s) }
	}
	for name, c := range map[string]struct {
		says http.HandlerFunc
		used bool
	}{
		"503":              {orStatus(http.StatusServiceUnavailable), true},
		"500":              {orStatus(http.StatusInternalServerError), true},
		"429":              {orStatus(http.StatusTooManyRequests), true},
		"unreadable":       {raw(`{"value":`), true},
		"error after rows": {raw("{\"value\":\"part\"}\nCode: 159. Timeout exceeded"), true},
		"200 with error":   {raw(`{"value":"part","error":"timeout"}`), true},
		"hangs":            {orHangs(never), true},
		"404":              {orStatus(http.StatusNotFound), false},
		"400":              {orStatus(http.StatusBadRequest), false},
	} {
		t.Run(name, func(t *testing.T) {
			e := orSetup(t, orFeed(orRejects))
			e.first()
			api.AgeKeptResponsesForTest(100 * time.Second)
			e.src.says(c.says)
			read := func(words string) *httptest.ResponseRecorder {
				// What is left of the page's 10 seconds: enough for a loaded machine.
				return e.call(pagebudget.WithCustomer(e.aliceCtx, time.Now().Add(5*time.Second-pagebudget.PageMaxGoal)), words)
			}
			rec := read(orSecond)
			asked := e.src.asked.Load()
			if asked < 2 {
				t.Fatalf("SETUP: the second read must ask the service, asked %d time(s) in all", asked)
			}
			if !c.used {
				if strings.Contains(rec.Body.String(), `"title":"fig-one|`) || rec.Header().Get("Age") != "" {
					t.Errorf("RED: an answer that says no is covered up by the older one")
				}
				return
			}
			e.want("the second read", rec, `"title":"fig-one|`, 100, asked)
			e.want("the next opening", read(orOpening), `"title":"fig-one|`, 100, asked)
		})
	}
	t.Run("refuses the connection", func(t *testing.T) {
		e := orSetup(t, orFeed(""))
		e.first()
		api.AgeKeptResponsesForTest(100 * time.Second)
		// The address of a service changes with its Secret, so the server itself goes: the
		// kept response is the one of this version.
		e.src.says(func(w http.ResponseWriter, _ *http.Request) {
			if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = c.Close()
			}
		})
		rec := e.call(e.aliceCtx, orSecond)
		e.want("the second read", rec, `"title":"fig-one|`, 100, e.src.asked.Load())
	})
}

func TestOlderResponse_ARefusalAndANewSecretEndIt(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			e := orSetup(t, orFeed(""))
			e.first()
			e.src.says(orStatus(code))
			if rec := e.call(e.aliceCtx, orSecond); strings.Contains(rec.Body.String(), `"title":"fig-one|`) || rec.Header().Get("Age") != "" {
				t.Errorf("RED: the service refused, and the older response is shown")
			}
			e.src.says(orGood("fig-two"))
			e.want("the next opening", e.call(e.aliceCtx, orOpening), "fig-two", -1, 3)
		})
	}
	t.Run("a new version of the Secret", func(t *testing.T) {
		e := orSetup(t, orFeed(""))
		e.first()
		e.src.says(orGood("fig-two"))
		e.secret("v2", "")
		e.want("the opening", e.call(e.aliceCtx, orOpening), "fig-two", -1, 2)
	})
	t.Run("a Secret without a version", func(t *testing.T) {
		e := orSetup(t, orFeed(""))
		e.secret("", "")
		e.first()
		e.src.says(orGood("fig-two"))
		e.want("the opening", e.call(e.aliceCtx, orOpening), "fig-two", -1, 2)
	})
}

// Bob gets the figure that Alice's read brought: he would have sent the same request with
// the endpoint's own login. All else in his answer is his own.
func TestOlderResponse_WhoMayReadWhatIsDecidedAnewInBothReads(t *testing.T) {
	e := orSetup(t, orFeed(""))
	bob := e.user(psBob)
	first := e.call(e.aliceCtx, "")
	if !psHasSentinel(first.Body.Bytes()) {
		t.Fatalf("SETUP: Alice must see the object that only she may read: %s", psTrunc(first.Body.String(), 400))
	}
	if own := e.call(bob, ""); own.Code != http.StatusOK || psHasSentinel(own.Body.Bytes()) || !strings.Contains(own.Body.String(), `"title":"fig-one|none"`) {
		t.Fatalf("SETUP: Bob may read the widget, and not the object (code %d): %s", own.Code, psTrunc(own.Body.String(), 600))
	}
	e.src.says(orStatus(http.StatusServiceUnavailable))
	for what, words := range map[string]string{"opening": orOpening, "second read": orSecond} {
		alice, his := e.call(e.aliceCtx, words), e.call(bob, words)
		if !psHasSentinel(alice.Body.Bytes()) || !strings.Contains(alice.Body.String(), `"title":"fig-one|`) {
			t.Errorf("RED: Alice's %s lacks the object or the figure: %s", what, psTrunc(alice.Body.String(), 400))
		}
		if psHasSentinel(his.Body.Bytes()) {
			t.Errorf("RED: Bob's %s holds what only Alice may read", what)
		}
		if !strings.Contains(his.Body.String(), `"title":"fig-one|`) || his.Header().Get("Age") == "" {
			t.Errorf("RED: Bob's %s lacks the figure or its age (Age %q): %s", what, his.Header().Get("Age"), psTrunc(his.Body.String(), 400))
		}
	}
}

// A stage that sends the person's own sign-in is that person's: never for another one,
// nor again for the same.
func TestOlderResponse_AStageThatSendsThePersonsSignInIsAlwaysLive(t *testing.T) {
	feed := orFeed("")
	feed["exportJwt"] = true
	e := orSetup(t, feed)
	e.src.says(func(w http.ResponseWriter, r *http.Request) { orGood("for-"+r.Header.Get("Authorization"))(w, r) })
	e.want("Alice's first read", e.call(e.aliceCtx, ""), "for-Bearer jwt-"+psAlice, -1, 1)
	e.want("Bob's opening", e.call(e.user(psBob), orOpening), "for-Bearer jwt-"+psBob, -1, 2)
	e.want("Alice's opening", e.call(e.aliceCtx, orOpening), "for-Bearer jwt-"+psAlice, -1, 3)
	e.src.says(orStatus(http.StatusServiceUnavailable))
	if rec := e.call(e.aliceCtx, orSecond); strings.Contains(rec.Body.String(), "for-Bearer") {
		t.Errorf("RED: a response to a person's own sign-in was kept")
	}
}

func TestOlderResponse_AnOpeningDoesNotWaitForABuildThatWaitsForTheService(t *testing.T) {
	build := map[string]func(e *orEnv){
		"another person's page": func(e *orEnv) { e.call(e.aliceCtx, "") },
		"the seed": func(e *orEnv) {
			saEP := endpoints.Endpoint{ServerURL: e.saURL, Token: "tok-" + psAlice}
			ctx := withCohortSeedContext(context.Background(), seedTarget{Username: psAlice, Groups: psGroups(e.a)},
				saEP, &rest.Config{Host: e.saURL, BearerToken: saEP.Token})
			if err := seedOneWidget(ctx, liveEntry(e.cr, h1WidgetGVR, unpaginatedPrewarm), psAuthnNS, seedModeBoot); err != nil {
				e.t.Logf("the seed ended with: %v", err)
			}
		},
	}
	for who, begins := range build {
		t.Run(who, func(t *testing.T) {
			e := orSetup(t, orFeed(""))
			// The response comes from a /call of the RESTAction, so that nothing is known yet
			// about the widget, which may be stored for a time: the seed doesn't skip it.
			e.want("the first read", e.callAs("restaction", e.aliceCtx, ""), "fig-one", -1, 1)
			api.AgeKeptResponsesForTest(100 * time.Second)
			e.cr.SetAnnotations(map[string]string{externalCacheTTLAnnotation: "60"})
			free := make(chan struct{})
			release := sync.OnceFunc(func() { close(free) })
			e.src.says(orHangs(free))
			var all sync.WaitGroup
			t.Cleanup(all.Wait)
			t.Cleanup(release)
			all.Go(func() { begins(e) })
			l1646WaitFor(t, "the build to ask the service", func() bool { return e.src.asked.Load() == 2 })
			if !buildInFlight(e.key(e.aliceCtx)) {
				t.Fatal("SETUP: the build must be in flight under the widget's key")
			}
			opened := make(chan *httptest.ResponseRecorder, 1)
			all.Go(func() { opened <- e.call(e.aliceCtx, orOpening) })
			select {
			case rec := <-opened:
				e.want("the opening", rec, `"title":"fig-one|`, 100, 2)
				if !buildInFlight(e.key(e.aliceCtx)) {
					t.Fatal("RED: the opening came only when somebody else's build had ended")
				}
			case <-time.After(20 * time.Second):
				t.Fatal("RED: the opening waits for a service through somebody else's build")
			}
			// Anybody else waits for that build while its answer may be stored: the page's, not
			// the seed's, which stores nothing that a service outside said.
			joined := buildJoinTotal.Load()
			building, _ := builds.m.Load(e.key(e.aliceCtx))
			all.Go(func() { e.call(e.aliceCtx, "") })
			if who == "the seed" {
				nsSoon(t, "a read without the word doesn't wait for the seed", func() bool { return buildJoinTotal.Load() == joined+1 })
				// The same build, not one that the read began itself once the seed had ended.
				if now, _ := builds.m.Load(e.key(e.aliceCtx)); now == nil || now != building {
					t.Fatal("RED: the read went on only when the seed had ended")
				}
				return
			}
			l1646WaitFor(t, "a read without the word to wait for the build", func() bool { return buildJoinWaiting.Load() == 1 })
		})
	}
}

// The word is on every part of a page. A part that asks nobody outside is computed once,
// however many open the page.
func TestOlderResponse_AThousandOpeningsOfAnOrdinaryPartComputeItOnce(t *testing.T) {
	const people = 1000
	e := j1646Setup(t)
	ctx, words := h1ReqCtx(h1User), map[string]string{"Cache-Control": orOpening}
	stop := make(chan struct{})
	defer close(stop)
	codes := make(chan int, people)
	open := func() { codes <- e.serve(ctx, words).Code }
	go open()
	<-e.entered
	go func() {
		for {
			select {
			case <-e.entered:
			case <-stop:
				return
			}
		}
	}()
	for range people - 1 {
		go open()
	}
	// Each of the others waits for the first, or computes for itself.
	l1646WaitFor(t, "everybody to have come", func() bool { return buildJoinWaiting.Load()+e.resolve.Load() == people })
	close(e.gate)
	for range people {
		if c := <-codes; c != http.StatusOK {
			t.Fatalf("RED: an opening ended with %d", c)
		}
	}
	if n := e.resolve.Load(); n != 1 {
		t.Fatalf("RED: %d openings computed an ordinary part %d times, want once", people, n)
	}
}

func TestOlderResponse_AWidgetThatMayBeStoredForATime(t *testing.T) {
	setup := func(t *testing.T) (*orEnv, string) {
		e := orSetup(t, orFeed(""))
		e.first() // the response is kept, and no answer is stored
		e.cr.SetAnnotations(map[string]string{externalCacheTTLAnnotation: "60"})
		key := e.key(e.aliceCtx)
		if e.store.Has(key) {
			t.Fatal("SETUP: no answer may be stored yet")
		}
		return e, key
	}
	t.Run("younger", func(t *testing.T) {
		e, key := setup(t)
		api.AgeKeptResponsesForTest(30 * time.Second)
		e.want("the opening", e.call(e.aliceCtx, orOpening), "fig-one", -1, 1)
		c, ok := e.store.GetNoTouch(key)
		if !ok || !c.ExternalTTL {
			t.Fatalf("RED: the answer must be stored (stored=%v)", ok)
		}
		if c.TTLOverride > 30*time.Second || c.TTLOverride < 5*time.Second {
			t.Errorf("RED: an answer with a response of 30 s is stored for %s, want the rest of the 60 s", c.TTLOverride)
		}
	})
	t.Run("older", func(t *testing.T) {
		e, key := setup(t)
		api.AgeKeptResponsesForTest(90 * time.Second)
		e.want("the opening", e.call(e.aliceCtx, orOpening), "fig-one", 90, 1)
		if e.store.Has(key) {
			t.Errorf("RED: an answer with an older response in it is stored")
		}
	})
	t.Run("the service fails", func(t *testing.T) {
		e, key := setup(t)
		e.src.says(orStatus(http.StatusServiceUnavailable))
		e.want("the second read", e.call(e.aliceCtx, orSecond), "fig-one", 0, 2)
		if e.store.Has(key) {
			t.Errorf("RED: an answer with a response from before the failure is stored")
		}
	})
	t.Run("a live read", func(t *testing.T) {
		e, key := setup(t)
		e.want("the read", e.call(e.aliceCtx, ""), "fig-one", -1, 2)
		if c, ok := e.store.GetNoTouch(key); !ok || c.TTLOverride != 60*time.Second {
			t.Errorf("RED: a live answer must be stored for the whole time (stored=%v)", ok)
		}
	})
}

// An answer made of several parts is as old as its oldest one: two services in one
// RESTAction, one of them through a nested RESTAction, and the inline child of a widget.
func TestOlderResponse_TheOldestPartDecidesTheAge(t *testing.T) {
	// What is resolved inside another answer takes these two from the pod, not from the
	// handler. Without them it stops before its first stage, and says nothing.
	inPod := func(t *testing.T, e *orEnv) {
		t.Setenv("AUTHN_NAMESPACE", psAuthnNS)
		t.Cleanup(api.SetInClusterConfigForTest(func() (*rest.Config, error) { return &rest.Config{Host: e.saURL}, nil }))
	}
	for name, down := range map[string]string{"the first is older": "/feed", "the last is older": "/second"} {
		t.Run(name, func(t *testing.T) {
			e := orSetup(t, orFeed(""))
			inPod(t, e)
			api.RegisterNestedCallResolver(ResolveNestedCall)
			t.Cleanup(func() { api.RegisterNestedCallResolver(nil) })
			second := orFeed("")
			second["name"], second["path"], second["dependsOn"] = "second", "/second", map[string]any{"name": "nested"}
			e.ra = k1221RA(map[string]any{"name": "nested", "resolve": true, "path": "/apis/" + h1RAGVR.Group + "/" + h1RAGVR.Version +
				"/namespaces/" + h1NS + "/restactions/" + psRAName}, second)
			e.ra.SetName("outer")
			e.src.says(func(w http.ResponseWriter, r *http.Request) { orGood("one"+r.URL.Path)(w, r) })
			first := e.callAs("restaction", e.aliceCtx, "")
			if e.src.asked.Load() != 2 || !strings.Contains(first.Body.String(), "one/feed") || !strings.Contains(first.Body.String(), "one/second") {
				t.Fatalf("SETUP: the first read must ask both (asked %d): %s", e.src.asked.Load(), psTrunc(first.Body.String(), 600))
			}
			api.AgeKeptResponsesForTest(100 * time.Second)
			up := map[string]string{"/feed": "/second", "/second": "/feed"}[down]
			e.src.says(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == down {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				orGood("two"+r.URL.Path)(w, r)
			})
			// The second read gets one of them live, so in the opening after it both are kept,
			// and differ in age.
			for _, words := range []string{orSecond, orOpening} {
				rec := e.callAs("restaction", e.aliceCtx, words)
				e.want("a read with "+words, rec, "one"+down, 100, 4)
				if !strings.Contains(rec.Body.String(), "two"+up) {
					t.Errorf("RED: a read with %s lacks the newer figure: %s", words, psTrunc(rec.Body.String(), 400))
				}
			}
		})
	}
	t.Run("an inline child", func(t *testing.T) {
		e := orSetup(t, orFeed(""))
		inPod(t, e)
		// The child is the widget of the other tests, as its informer holds it. Its parent
		// has no data of its own.
		e.cr = h1WidgetUnstructured(map[string]any{"resourcesRefs": map[string]any{"items": []any{map[string]any{
			"id": "child", "apiVersion": h1WidgetGVR.GroupVersion().String(), "resource": h1WidgetGVR.Resource,
			"namespace": h1NS, "name": h1WName, "verb": "GET", "inline": true}}}})
		e.cr.SetName("parent")
		e.want("the first read", e.call(e.aliceCtx, ""), `"title":"fig-one"`, -1, 1)
		api.AgeKeptResponsesForTest(100 * time.Second)
		e.src.says(orGood("fig-two"))
		e.want("the opening", e.call(e.aliceCtx, orOpening), `"title":"fig-one"`, 100, 1)
		e.want("the second read", e.call(e.aliceCtx, orSecond), `"title":"fig-two"`, -1, 2)
	})
}

// The renewal of a stored answer runs the handler with a copy of the /call that found it
// stale.
func TestOlderResponse_TheRenewalOfAStoredAnswerIsLive(t *testing.T) {
	e := orSetup(t, orFeed(""))
	e.first()
	api.AgeKeptResponsesForTest(100 * time.Second)
	req := httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(e.aliceCtx)
	req.Header.Set("Cache-Control", orOpening)
	key := e.key(e.aliceCtx)
	t.Cleanup(func() { demandTemplates.Delete(key) })
	tpl := setDemandTemplate(key, req)
	if got := tpl.req.Header.Get("Cache-Control"); got != "" {
		t.Errorf("RED: the renewal says %q", got)
	}
	demandRevalidateOnce(&widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.saURL}}, tpl.req, key, time.Now(), "test")
	if n := e.src.asked.Load(); n != 2 {
		t.Errorf("RED: the renewal made do with an older response: the service was asked %d time(s) in all, want 2", n)
	}
	if req.Header.Get("Cache-Control") != orOpening {
		t.Error("RED: the page's own request was changed")
	}
}
