// secrets_watch_recovery_1959_test.go — #1959: one failed LIST or WATCH start on
// authn's Secrets must not turn the in-memory credential lookup off for the life
// of the pod, and the copy must not be used again before it holds what happened
// in the gap.
//
// The real UserConfig, the real Secrets informer and client, and an apiserver
// over HTTP that lists, streams and watches Secrets with resourceVersions,
// counts the single-Secret GETs, and can be told to refuse. Each arm runs with
// client-go's streaming list (as production does) and with the classic one.
package middleware_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
)

type event1959 struct {
	rv   int
	kind string
	obj  *corev1.Secret
}

type apiserver1959 struct {
	mu       sync.Mutex
	streams  bool // answers a streaming list; otherwise it refuses one with 400
	rv       int
	secrets  map[string]*corev1.Secret
	events   []event1959
	changed  chan struct{} // closed and replaced at every change
	down     bool          // LIST and WATCH starts answer 500; a GET works
	noGets   bool          // a GET of one Secret answers 500
	failNext int           // so many LIST or WATCH starts answer 500
	cuts     int           // open watches of an earlier cut end
	hangUp   bool          // the connection of a watch ends with it
	holds    bool          // a list doesn't get to its end: the streaming one to its bookmark
	tooOld   int           // so many watches that aren't lists are told that their position is too old
	refused  int
	lists    int // successful lists, of either kind
	gets     int
}

func (a *apiserver1959) update(f func()) {
	a.mu.Lock()
	defer a.mu.Unlock()
	f()
	close(a.changed)
	a.changed = make(chan struct{})
}

// put, remove and tick each move the position; tick is a write of some other
// Secret of the cluster, which only a list or a bookmark shows.
func (a *apiserver1959) put(sec *corev1.Secret) {
	a.update(func() {
		a.rv++
		sec = sec.DeepCopy()
		sec.ResourceVersion = strconv.Itoa(a.rv)
		kind := "ADDED"
		if a.secrets[sec.Name] != nil {
			kind = "MODIFIED"
		}
		a.secrets[sec.Name] = sec
		a.events = append(a.events, event1959{a.rv, kind, sec})
	})
}
func (a *apiserver1959) remove(name string) {
	a.update(func() {
		a.rv++
		sec := a.secrets[name].DeepCopy()
		sec.ResourceVersion = strconv.Itoa(a.rv)
		delete(a.secrets, name)
		a.events = append(a.events, event1959{a.rv, "DELETED", sec})
	})
}
func (a *apiserver1959) tick() { a.update(func() { a.rv++ }) }
func (a *apiserver1959) bookmark() {
	a.update(func() {
		a.rv++
		a.events = append(a.events, event1959{a.rv, "BOOKMARK", &corev1.Secret{ObjectMeta: metav1.ObjectMeta{ResourceVersion: strconv.Itoa(a.rv)}}})
	})
}
func (a *apiserver1959) goDown() { a.update(func() { a.down = true; a.cuts++ }) }
func (a *apiserver1959) comeUp() { a.update(func() { a.down = false }) }
func (a *apiserver1959) count(n *int) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return *n
}

func (a *apiserver1959) status(w http.ResponseWriter, code int, reason string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": reason, "code": code, "message": "synthetic"})
}

func typed1959(s *corev1.Secret) *corev1.Secret {
	s = s.DeepCopy()
	s.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}
	return s
}

func (a *apiserver1959) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	collection := "/api/v1/namespaces/" + su994SecretsNS + "/secrets"
	if name, one := strings.CutPrefix(r.URL.Path, collection+"/"); one {
		a.mu.Lock()
		a.gets++
		sec, fails := a.secrets[name], a.noGets
		a.mu.Unlock()
		if fails {
			a.status(w, http.StatusInternalServerError, "InternalError")
			return
		}
		if sec == nil {
			a.status(w, http.StatusNotFound, "NotFound")
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(typed1959(sec))
		return
	}
	if r.URL.Path != collection {
		a.status(w, http.StatusNotFound, "NotFound")
		return
	}
	q := r.URL.Query()
	watching, streaming := q.Get("watch") == "true" || q.Get("watch") == "1", q.Get("sendInitialEvents") == "true"

	a.mu.Lock()
	refuse := a.down
	if a.failNext > 0 {
		a.failNext--
		refuse = true
	}
	if refuse {
		a.refused++
		a.mu.Unlock()
		a.status(w, http.StatusInternalServerError, "InternalError")
		return
	}
	if streaming && !a.streams {
		a.mu.Unlock()
		a.status(w, http.StatusBadRequest, "BadRequest")
		return
	}
	all := make([]corev1.Secret, 0, len(a.secrets))
	for _, s := range a.secrets {
		all = append(all, *typed1959(s))
	}
	pos, cuts := a.rv, a.cuts
	if a.hangUp && watching {
		w.Header().Set("Connection", "close")
	}
	if !watching || streaming {
		a.lists++
	}
	tooOld := watching && !streaming && a.tooOld > 0
	if tooOld {
		a.tooOld--
	}
	a.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	if tooOld {
		// Not flushed: the end of the answer arrives with its one event.
		_ = json.NewEncoder(w).Encode(map[string]any{"type": "ERROR", "object": map[string]any{"kind": "Status", "apiVersion": "v1",
			"status": "Failure", "reason": "Expired", "code": http.StatusGone, "message": "synthetic"}})
		return
	}
	if !watching {
		if !a.held(r) {
			return
		}
		_ = json.NewEncoder(w).Encode(corev1.SecretList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "SecretList"},
			ListMeta: metav1.ListMeta{ResourceVersion: strconv.Itoa(pos)}, Items: all})
		return
	}
	send := func(kind string, obj *corev1.Secret) {
		_ = json.NewEncoder(w).Encode(map[string]any{"type": kind, "object": typed1959(obj)})
	}
	w.WriteHeader(http.StatusOK)
	if streaming {
		for i := range all {
			send("ADDED", &all[i])
		}
		w.(http.Flusher).Flush()
		if !a.held(r) {
			return
		}
		send("BOOKMARK", &corev1.Secret{ObjectMeta: metav1.ObjectMeta{ResourceVersion: strconv.Itoa(pos),
			Annotations: map[string]string{metav1.InitialEventsAnnotationKey: "true"}}})
	} else {
		pos, _ = strconv.Atoi(q.Get("resourceVersion"))
	}
	for {
		a.mu.Lock()
		var next []event1959
		for _, e := range a.events {
			if e.rv > pos {
				next = append(next, e)
			}
		}
		changed, cut := a.changed, a.cuts != cuts
		a.mu.Unlock()
		if cut {
			return
		}
		for _, e := range next {
			send(e.kind, e.obj)
			pos = e.rv
		}
		w.(http.Flusher).Flush()
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

// held waits while a list may not get to its end. False: who asked has gone.
func (a *apiserver1959) held(r *http.Request) bool {
	for {
		a.mu.Lock()
		holds, changed := a.holds, a.changed
		a.mu.Unlock()
		if !holds {
			return true
		}
		select {
		case <-changed:
		case <-r.Context().Done():
			return false
		}
	}
}

// start1959 runs the Secrets informer against a new apiserver. failFirst LIST or
// WATCH starts are refused.
func start1959(t *testing.T, streams bool, failFirst int, secrets ...*corev1.Secret) *apiserver1959 {
	t.Helper()
	a, _ := dial1959(t, streams, failFirst, nil, secrets...)
	return a
}

// dial1959 is start1959 with a dialer of the test's own (nil: the usual one), and the server.
func dial1959(t *testing.T, streams bool, failFirst int, dial func(context.Context, string, string) (net.Conn, error), secrets ...*corev1.Secret) (*apiserver1959, *httptest.Server) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	t.Setenv("TEST_MODE", "true")
	cache.ResetFallthroughCountersForTest()
	reset := func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() }
	reset()
	t.Cleanup(reset)

	a := &apiserver1959{streams: streams, rv: 100, secrets: map[string]*corev1.Secret{}, changed: make(chan struct{}), failNext: failFirst, hangUp: dial != nil}
	for _, s := range secrets {
		a.put(s)
	}
	srv := httptest.NewServer(a)
	t.Cleanup(srv.Close)
	rc := &rest.Config{Host: srv.URL, BearerToken: "tok-sa", Dial: dial}
	t.Cleanup(credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) { return rest.CopyConfig(rc), nil }))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := cache.StartSecretsInformer(ctx, rc, su994SecretsNS); err != nil {
		t.Fatal(err)
	}
	return a, srv
}

// ask serves one signed-in request and says whether it was answered from memory:
// without a single Secret GET.
func (a *apiserver1959) ask(t *testing.T, tok string) (su994Result, bool) {
	t.Helper()
	before := a.count(&a.gets)
	res := su994Serve(t, tok)
	return res, a.count(&a.gets) == before
}

func eventually1959(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second) // client-go waits 0.8 s after the first failure, doubling
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("after 30 s still not: %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// gap cuts the watch and lets no new one start. The copy is known to be old when
// it returns.
func (a *apiserver1959) gap(t *testing.T) {
	t.Helper()
	a.goDown()
	eventually1959(t, "the copy is out of use while LIST and WATCH fail", func() bool { return !cache.SecretsCacheServable() })
}

func both1959(t *testing.T, f func(t *testing.T, streams bool)) {
	t.Run("streaming list", func(t *testing.T) { f(t, true) })
	t.Run("classic list", func(t *testing.T) { f(t, false) })
}

func session1959(url string) *corev1.Secret {
	return su994Secret(credsecret.SessionNames(su994User)[0], url)
}

// The LIST fails for a while, then works, and nothing changed meanwhile. While it
// fails every answer costs a GET; afterwards none does.
func TestIssue1959_UserConfig_TheLookupComesFromMemoryAgain(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		a := start1959(t, streams, 0, session1959(su994Session))
		tok := su994Token(t, su994Group)
		if res, mem := a.ask(t, tok); !res.reached || !mem {
			t.Fatalf("PRE: want the first answer from memory; code=%d mem=%v", res.code, mem)
		}
		a.gap(t)
		refused := a.count(&a.refused)
		eventually1959(t, "another attempt of the informer is refused", func() bool {
			res, mem := a.ask(t, tok)
			if !res.reached || mem || res.ep.ServerURL != su994Session {
				t.Fatalf("while the LIST fails the apiserver must be asked; code=%d mem=%v", res.code, mem)
			}
			return a.count(&a.refused) > refused
		})
		a.tick()
		a.comeUp()
		eventually1959(t, "the lookup comes from memory again", func() bool {
			res, mem := a.ask(t, tok)
			if !res.reached {
				t.Fatalf("code=%d", res.code)
			}
			return mem
		})
		for range 20 {
			if _, mem := a.ask(t, tok); !mem {
				t.Fatal("a Secret GET after the recovery")
			}
		}
	})
}

// The first LIST at boot fails.
func TestIssue1959_UserConfig_AFailedFirstList(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		a := start1959(t, streams, 2, session1959(su994Session)) // the streaming list and the classic one after it
		if a.count(&a.refused) != 2 {
			t.Fatal("PRE: the first two attempts must be refused")
		}
		tok := su994Token(t, su994Group)
		eventually1959(t, "the lookup comes from memory", func() bool {
			res, mem := a.ask(t, tok)
			return res.reached && mem
		})
	})
}

// The Secret changes in the gap: no answer from memory has the old one.
func TestIssue1959_UserConfig_ASecretChangedInTheGap(t *testing.T) {
	const newer = "https://newer.su994.example/k8s"
	both1959(t, func(t *testing.T, streams bool) {
		a := start1959(t, streams, 0, session1959(su994Session))
		tok := su994Token(t, su994Group)
		a.gap(t)
		a.put(session1959(newer))
		a.comeUp()
		eventually1959(t, "the lookup comes from memory again", func() bool {
			res, mem := a.ask(t, tok)
			if !res.reached || res.ep.ServerURL != newer {
				t.Fatalf("mem=%v: code=%d endpoint=%q, want the new one", mem, res.code, res.ep.ServerURL)
			}
			return mem
		})
	})
}

// The person's sign-in is ended in the gap (and they signed in anew, so the
// Secret holds a credential): the older token is refused all along, in the end
// from memory.
func TestIssue1959_UserConfig_ASignInEndedInTheGap(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		end := s1934End()
		a := start1959(t, streams, 0, session1959(su994Session))
		old, fresh := s1934Token(t, end.Add(-time.Minute), nil, su994Group), s1934Token(t, end.Add(time.Minute), nil, su994Group)
		if res, mem := a.ask(t, old); !res.reached || !mem {
			t.Fatalf("PRE: before the end the token is served from memory; code=%d mem=%v", res.code, mem)
		}
		a.gap(t)
		a.put(s1934Ended(session1959(su994Session), endpoints.FormatValidAfter(end)))
		a.comeUp()
		eventually1959(t, "the lookup comes from memory again", func() bool {
			servable := cache.SecretsCacheServable()
			res, _ := a.ask(t, old)
			if res.reached || !s1934IsRefusal(res.code, res.body) {
				t.Fatalf("servable=%v: a token from before the end is served; code=%d", servable, res.code)
			}
			return servable
		})
		if res, mem := a.ask(t, old); !mem || !s1934IsRefusal(res.code, res.body) {
			t.Fatalf("want the refusal from memory; code=%d mem=%v", res.code, mem)
		}
		if res, mem := a.ask(t, fresh); !mem || !res.reached {
			t.Fatalf("want the newer token served from memory; code=%d mem=%v", res.code, mem)
		}
	})
}

// The Secret is deleted in the gap: the person is never served again, and the
// copy does not have it when it counts as healthy.
func TestIssue1959_UserConfig_ASecretDeletedInTheGap(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		sec := session1959(su994Session)
		a := start1959(t, streams, 0, sec)
		tok := su994Token(t, su994Group)
		if res, mem := a.ask(t, tok); !res.reached || !mem {
			t.Fatalf("PRE: code=%d mem=%v", res.code, mem)
		}
		a.gap(t)
		a.remove(sec.Name)
		a.comeUp()
		eventually1959(t, "the copy is in use again", func() bool {
			servable := cache.SecretsCacheServable()
			if servable && cache.SecretsSnapshotLoad().ByName[sec.Name] != nil {
				t.Fatal("the copy counts as healthy and still has the deleted Secret")
			}
			if res := su994Serve(t, tok); res.reached || res.code != http.StatusUnauthorized {
				t.Fatalf("servable=%v: want 401 without the handler; code=%d reached=%v", servable, res.code, res.reached)
			}
			return servable
		})
	})
}

// The new list answers with the position of the error. Nothing says then that it
// is a new one, so the apiserver is still asked; the next bookmark ends that.
func TestIssue1959_UserConfig_AListAtTheSamePositionWaitsForABookmark(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		a := start1959(t, streams, 0, session1959(su994Session))
		tok := su994Token(t, su994Group)
		a.gap(t)
		lists := a.count(&a.lists)
		a.comeUp()
		eventually1959(t, "the informer lists again", func() bool { return a.count(&a.lists) > lists })
		for until := time.Now().Add(time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
			if res, mem := a.ask(t, tok); mem || !res.reached {
				t.Fatalf("same position: want it served through the apiserver; code=%d mem=%v", res.code, mem)
			}
		}
		a.bookmark()
		eventually1959(t, "the lookup comes from memory after the bookmark", func() bool {
			_, mem := a.ask(t, tok)
			return mem
		})
	})
}
