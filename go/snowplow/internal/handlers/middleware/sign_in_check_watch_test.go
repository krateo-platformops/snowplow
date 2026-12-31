// sign_in_check_watch_test.go: "this sign-in stands" is never said from an old copy of the
// Secrets (internal/cache/secrets_watch_stream.go): after a break the apiserver is asked. The real informer and client against an
// apiserver over HTTP (secrets_watch_recovery_1959_test.go), whose connections the test cuts
// and refuses. A failure of the rule starts with "RED:".
package middleware_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

// sicWorld is an apiserver that can also be out of reach.
type sicWorld struct {
	*apiserver1959
	t      *testing.T
	srv    *httptest.Server
	refuse atomic.Bool  // a new connection is refused
	dials  atomic.Int64 // so many were
	tok    string
}

func sicStart(t *testing.T, streams bool, failFirst int) *sicWorld {
	t.Helper()
	w := &sicWorld{t: t, tok: s1934Token(t, s1934End().Add(-time.Minute), nil, su994Group)}
	var d net.Dialer
	w.apiserver1959, w.srv = dial1959(t, streams, failFirst, func(ctx context.Context, network, addr string) (net.Conn, error) {
		if w.refuse.Load() {
			w.dials.Add(1)
			return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
		}
		return d.DialContext(ctx, network, addr)
	}, session1959(su994Session))
	return w
}

// ask is the question; it returns "current", the cause, or both joined.
func (w *sicWorld) ask() string {
	w.t.Helper()
	req, rec := httptest.NewRequest(http.MethodGet, "/refreshes", nil), httptest.NewRecorder()
	req.Header.Set("Authorization", "Bearer "+w.tok)
	middleware.RefreshesAuth(testKeys)(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.WriteHeader(http.StatusBadRequest)
	})).ServeHTTP(rec, req)
	said := rec.Header().Get("X-Snowplow-Sign-In")
	for _, cause := range []string{"SignInUnknown", "SignInBlocked", "SessionEnded", "SessionCredentialMissing"} {
		if strings.Contains(rec.Body.String(), `"reason":"`+cause+`"`) {
			said += cause
		}
	}
	return said
}

func (w *sicWorld) until(what, want string) {
	w.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for got := w.ask(); got != want; got = w.ask() {
		if time.Now().After(deadline) {
			w.t.Fatalf("RED: after 30 s still not: %s: %q, want %q", what, got, want)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// never: for d, the question is never answered with "current".
func (w *sicWorld) never(what string, d time.Duration) {
	w.t.Helper()
	for until := time.Now().Add(d); time.Now().Before(until); time.Sleep(5 * time.Millisecond) {
		if got := w.ask(); strings.Contains(got, "current") {
			w.t.Fatalf("RED: %s: the sign-in is said to stand (SecretsCacheServable: %t)", what, cache.SecretsCacheServable())
		}
	}
}

// lived lets the open watch deliver something, so that its end is an ordinary one for
// client-go: a watch without an event that ends within a second makes it list again.
func (w *sicWorld) lived() {
	w.t.Helper()
	const name = "another-secret"
	w.put(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: su994SecretsNS, Name: name}})
	eventually1959(w.t, "an event arrives", func() bool { return cache.SecretsSnapshotLoad().ByName[name] != nil })
}

func sicEnded() *corev1.Secret {
	return s1934Ended(session1959(su994Session), endpoints.FormatValidAfter(s1934End()))
}

func (w *sicWorld) end() { w.put(sicEnded()) }

// quietly changes what a GET is answered with, and no watch says so: an event that is still
// on its way.
func (w *sicWorld) quietly(sec *corev1.Secret) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.secrets[sec.Name] = sec
}

func (w *sicWorld) follows(what string, want bool) {
	w.t.Helper()
	for deadline := time.Now().Add(30 * time.Second); cache.SecretsCurrent() != want; time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			w.t.Fatalf("RED: after 30 s still not: %s: the copy counts as current: %t", what, !want)
		}
	}
}

// says asks once. read says whether the apiserver had to be asked for it.
func (w *sicWorld) says(what, want string, read bool) {
	w.t.Helper()
	before := w.count(&w.gets)
	if got := w.ask(); got != want {
		w.t.Fatalf("RED: %s: %q, want %q", what, got, want)
	}
	if n := w.count(&w.gets) - before; (n > 0) != read {
		w.t.Fatalf("RED: %s: %d GETs, want some: %t", what, n, read)
	}
}

// The connection breaks and new ones are refused; client-go
// tries again and again. The sign-in is ended meanwhile.
func TestSignInCheck_AConnectionThatIsRefused(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		w := sicStart(t, streams, 0)
		w.until("the sign-in stands", "current")
		w.lived()
		w.refuse.Store(true)
		w.srv.CloseClientConnections()
		w.until("the break is seen", "SignInUnknown")
		w.end()
		w.never("the apiserver is out of reach", 1500*time.Millisecond)
		t.Logf("SecretsCacheServable while connections are refused: %t", cache.SecretsCacheServable())
		w.refuse.Store(false)
		eventually1959(t, "the end arrives", func() bool {
			got := w.ask()
			if strings.Contains(got, "current") {
				t.Fatal("RED: after the break: the sign-in is said to stand, and it was ended in the gap")
			}
			return got == "SessionEnded"
		})
	})
}

// A watch that is cut and opened again at once, and one that ended in order while no new
// one could be opened: what was not delivered may still be on its way, so the apiserver is
// asked until the position has moved on (a bookmark does it).
func TestSignInCheck_AWatchThatIsOpenedAgainAfterABreak(t *testing.T) {
	for how, breaks := range map[string]func(w *sicWorld){
		"cut": func(w *sicWorld) { w.srv.CloseClientConnections() },
		"no new one": func(w *sicWorld) {
			w.refuse.Store(true)
			w.update(func() { w.cuts++ })
			eventually1959(w.t, "a new watch is refused", func() bool { return w.dials.Load() > 0 })
			w.refuse.Store(false)
		},
	} {
		t.Run(how, func(t *testing.T) {
			both1959(t, func(t *testing.T, streams bool) {
				w := sicStart(t, streams, 0)
				w.until("the sign-in stands", "current")
				w.lived()
				breaks(w)
				w.follows("the break is seen", false)
				w.says("after the break it stands", "current", true)
				w.quietly(sicEnded())
				for until := time.Now().Add(3 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
					w.says("no news since the break, and it was ended", "SessionEnded", true)
				}
				w.quietly(session1959(su994Session))
				w.bookmark()
				w.follows("the copy counts again after the bookmark", true)
				w.says("after the bookmark", "current", false)
			})
		})
	}
}

// The apiserver ends every watch after some minutes, in order. The next one goes on where it
// stopped: the answer is back without any news.
func TestSignInCheck_AWatchThatEndsInOrder(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		w := sicStart(t, streams, 0)
		w.until("the sign-in stands", "current")
		w.lived()
		w.update(func() { w.cuts++ })
		time.Sleep(50 * time.Millisecond)
		w.follows("the copy counts in the next watch", true)
		w.says("in the next watch", "current", false)
		w.end()
		w.until("the next watch brings the end", "SessionEnded")
	})
}

// listsAnew: a new list is under way and doesn't get to its end, and the sign-in is ended
// meanwhile. The copy is the one from before the list, whatever led to it.
func (w *sicWorld) listsAnew(leadTo func(lists int)) {
	w.t.Helper()
	lists := w.count(&w.lists)
	w.update(func() { w.holds = true })
	eventually1959(w.t, "a new list is under way", func() bool {
		leadTo(lists)
		return w.count(&w.lists) > lists
	})
	w.end()
	w.never("a new list is under way, and the sign-in was ended", time.Second)
	w.says("a new list is under way", "SessionEnded", true)
	w.update(func() { w.holds = false })
	w.follows("the copy counts again after the new list and the news", true)
	w.says("after the new list", "SessionEnded", false)
}

// A watch that ends in order within a second and without an event makes client-go list again.
func TestSignInCheck_ANewListAfterAnOrderlyEnd(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		w := sicStart(t, streams, 0)
		w.until("the sign-in stands", "current")
		w.listsAnew(func(lists int) {
			w.update(func() {
				if w.lists == lists {
					w.cuts++
				}
			})
		})
	})
}

// The next watch after an orderly end is told that its position is too old (410): changes
// were missed, and client-go lists again.
func TestSignInCheck_ANewListAfterAPositionThatIsTooOld(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		w := sicStart(t, streams, 0)
		w.until("the sign-in stands", "current")
		w.lived()
		told := false
		w.listsAnew(func(int) {
			if !told {
				told = true
				w.update(func() { w.tooOld = 1; w.cuts++ })
			}
		})
		if n := w.count(&w.tooOld); n != 0 {
			t.Fatal("HARNESS: no watch was told that its position is too old")
		}
	})
}

// A sign-in that has just been written: the watch hasn't brought it yet.
func TestSignInCheck_ASignInThatHasJustBeenWritten(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		w := sicStart(t, streams, 0)
		sec := session1959(su994Session)
		w.remove(sec.Name)
		eventually1959(t, "the Secret is gone from memory", func() bool { return cache.SecretsSnapshotLoad().ByName[sec.Name] == nil })
		w.says("there is no Secret", "SessionCredentialMissing", true)
		w.quietly(sec)
		w.says("the Secret has just been written", "current", true)
		w.put(sec)
		eventually1959(t, "the Secret is in memory", func() bool { return cache.SecretsSnapshotLoad().ByName[sec.Name] != nil })
		w.says("the watch has brought it", "current", false)
	})
}

// LIST and WATCH answer with an error, from the start and later, and then GET as well.
func TestSignInCheck_AnApiserverThatAnswersWithErrors(t *testing.T) {
	both1959(t, func(t *testing.T, streams bool) {
		w := sicStart(t, streams, 2)
		w.until("the sign-in stands after a failed first list", "current")
		w.follows("the Secrets are read after a failed first list", true)
		w.goDown()
		w.follows("the errors are seen", false)
		w.says("LIST and WATCH fail", "current", true)
		w.update(func() { w.noGets = true })
		w.says("everything fails", "SignInUnknown", true)
		w.update(func() { w.noGets = false })
		w.end()
		w.says("ended while LIST and WATCH fail", "SessionEnded", true)
		w.never("LIST and WATCH fail", time.Second)
		w.comeUp()
		eventually1959(t, "the end arrives", func() bool {
			got := w.ask()
			if strings.Contains(got, "current") {
				t.Fatal("RED: after the errors: the sign-in is said to stand, and it was ended in the gap")
			}
			return got == "SessionEnded"
		})
	})
}
