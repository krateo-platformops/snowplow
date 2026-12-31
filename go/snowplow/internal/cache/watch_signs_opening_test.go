// watch_signs_opening_test.go: what an opened watch is worth (watch_signs.go, AN OPENED
// WATCH). client-go gives an opened watch also when nothing has answered, and the API
// server opens one only to say that its position is gone.
package cache

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
)

// saysExpired is a watch from a position the API server no longer has: opened, and one error.
func saysExpired() watch.Interface {
	w := watch.NewFakeWithChanSize(1, false)
	w.Action(watch.Error, &metav1.Status{Status: metav1.StatusFailure, Code: http.StatusGone, Reason: metav1.StatusReasonExpired})
	return w
}

// openFix is one type whose watches the test opens itself, through the listener that the
// informers' watches go through.
type openFix struct {
	t      *testing.T
	offset atomic.Int64
	book   *watchSignBook
	signs  *watchSigns
	beside *watchSigns
	next   func() (watch.Interface, error)
}

type openStub struct {
	dynamic.ResourceInterface
	f *openFix
}

func (s openStub) Watch(context.Context, metav1.ListOptions) (watch.Interface, error) {
	return s.f.next()
}

func newOpenFix(t *testing.T) *openFix {
	t.Helper()
	f := &openFix{t: t, book: newWatchSignBook()}
	base := time.Now()
	t.Cleanup(SetWatchSignsClockForTest(func() time.Time { return base.Add(time.Duration(f.offset.Load())) }))
	gvr := schema.GroupVersionResource{Group: "opening.krateo.io", Version: "v1", Resource: "types"}
	f.signs = &watchSigns{gvr: gvr, book: f.book}
	f.beside = &watchSigns{gvr: schema.GroupVersionResource{Resource: "beside"}, book: f.book}
	f.book.live[gvr] = f.signs
	return f
}

// at is the time since the start; pass lets d pass.
func (f *openFix) at() time.Duration    { return time.Duration(f.offset.Load()) }
func (f *openFix) pass(d time.Duration) { f.offset.Add(int64(d)) }

func (f *openFix) quiet() bool {
	_, q := f.book.watchSignsAt().quiet.gvrs[f.signs.gvr]
	return q
}

func (f *openFix) want(what string, want bool) {
	f.t.Helper()
	if got := f.quiet(); got != want {
		f.t.Fatalf("%s, %v after the start: quiet = %v, want %v", what, f.at(), got, want)
	}
}

// open opens a watch as the informer does.
func (f *openFix) open(src watch.Interface, err error) (watch.Interface, error) {
	f.next = func() (watch.Interface, error) { return src, err }
	return signedNamespace{openStub{f: f}, func() *watchSigns { return f.signs }}.Watch(context.Background(), metav1.ListOptions{AllowWatchBookmarks: true})
}

// toItsEnd reads w until it gives nothing more, as the informer does: it stops a watch that
// gives an error. By then the end has been noted.
func (f *openFix) toItsEnd(w watch.Interface) {
	f.t.Helper()
	late := time.After(30 * time.Second)
	for {
		select {
		case ev, ok := <-w.ResultChan():
			if !ok {
				return
			}
			if ev.Type == watch.Error {
				w.Stop()
			}
		case <-late:
			f.t.Fatal("the watch does not end")
		}
	}
}

// a sign on src, taken by the informer behind w.
func (f *openFix) sign(src *watch.FakeWatcher, w watch.Interface) {
	f.t.Helper()
	src.Action(watch.Bookmark, signBookmark(f.signs.gvr, "5000", false))
	select {
	case <-w.ResultChan():
	case <-time.After(30 * time.Second):
		f.t.Fatal("the sign does not come through")
	}
}

// 17. A connection is lost, and every try to watch again comes to nothing in one of the ways
// there are, while another type is heard: the type is quiet 75 s after its own last sign, and
// stays quiet. Faults: the opening counts for good; an error does not take it back; it ends the
// silence; the end of a long open watch counts for a type that sends periodic signs, too; what
// the other type is sent counts.
func TestWatchSigns_17_AnOpeningThatComesToNothing(t *testing.T) {
	ways := map[string]func(f *openFix){
		// What client-go gives when each of its 11 tries was cut off or timed out.
		"an empty watch": func(f *openFix) {
			w, err := f.open(watch.NewEmptyWatch(), nil)
			if err != nil {
				f.t.Fatal(err)
			}
			f.toItsEnd(w)
		},
		"410 as the first event": func(f *openFix) {
			w, err := f.open(saysExpired(), nil)
			if err != nil {
				f.t.Fatal(err)
			}
			f.toItsEnd(w)
		},
		// As from an API server that is about to go, or a cache there that is not ready.
		"closed after 9 s without an event": func(f *openFix) {
			src := watch.NewFake()
			w, err := f.open(src, nil)
			if err != nil {
				f.t.Fatal(err)
			}
			f.pass(9 * time.Second)
			src.Stop()
			f.toItsEnd(w)
		},
		"refused": func(f *openFix) {
			if _, err := f.open(nil, errors.New("refused")); err == nil {
				f.t.Fatal("a refused watch is said to be open")
			}
		},
	}
	for name, try := range ways {
		for _, periodic := range []bool{true, false} {
			for _, late := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, periodic signs %v, late %v", name, periodic, late), func(t *testing.T) {
					f := newOpenFix(t)
					f.pass(time.Second)
					src := watch.NewFakeWithChanSize(1, false)
					w, err := f.open(src, nil)
					if err != nil {
						t.Fatal(err)
					}
					last := f.at()
					if periodic {
						f.sign(src, w)
					}
					if late {
						for range 10 {
							f.pass(time.Minute)
							if periodic {
								f.sign(src, w)
								last = f.at()
							}
						}
					}
					f.pass(2 * time.Second)
					if late && !periodic {
						last = f.at() // it was open for ten minutes until now, so the connection has lived
					}
					src.Stop()
					f.toItsEnd(w)
					for range 60 {
						f.beside.heard(watch.Event{Type: watch.Modified, Object: swapObj(f.beside.gvr, "b", "1", "v")})
						f.want("the last try has come to nothing", f.at() > last+watchQuietLimit)
						f.pass(5 * time.Second)
						f.want("before the next try", f.at() > last+watchQuietLimit)
						try(f)
					}
					if !f.quiet() {
						t.Fatal("setup: the tries were over before the type could turn quiet")
					}
					if turn := f.book.view.Load().turn; turn != 0 {
						t.Fatalf("the silence was over %d times in between", turn)
					}
				})
			}
		}
	}
}

// 18. Two calm hours in which the watch is renewed every 5 to 10 minutes, as client-go does:
// no silence, neither while a new watch has not sent its first sign nor between two watches.
// Fault: the end of a watch that was open for long does not count.
func TestWatchSigns_18_CalmHours(t *testing.T) {
	renew := func(t *testing.T, f *openFix, src *watch.FakeWatcher, w watch.Interface) (*watch.FakeWatcher, watch.Interface) {
		t.Helper()
		src.Stop()
		f.toItsEnd(w)
		f.want("between two watches", false)
		f.pass(time.Second)
		f.want("just before the next watch", false)
		next := watch.NewFakeWithChanSize(1, false)
		w, err := f.open(next, nil)
		if err != nil {
			t.Fatal(err)
		}
		return next, w
	}
	first := func(t *testing.T, f *openFix) (*watch.FakeWatcher, watch.Interface) {
		t.Helper()
		src := watch.NewFakeWithChanSize(1, false)
		w, err := f.open(src, nil)
		if err != nil {
			t.Fatal(err)
		}
		return src, w
	}
	// The signs come 61 s apart, and one 2 s before the end of the watch (cacher, nextBookmarkTime).
	t.Run("with periodic signs", func(t *testing.T) {
		f := newOpenFix(t)
		src, w := first(t, f)
		for i := 0; f.at() < 2*time.Hour; i++ {
			for left := time.Duration(300+i*37%300) * time.Second; left > 2*time.Second; {
				step := min(61*time.Second, left-2*time.Second)
				f.pass(step)
				left -= step
				f.want("just before a sign", false)
				f.sign(src, w)
			}
			f.pass(2 * time.Second)
			src, w = renew(t, f, src, w)
		}
	})
	// An API server that never sends a sign, and nothing happens on any type.
	t.Run("without any", func(t *testing.T) {
		f := newOpenFix(t)
		src, w := first(t, f)
		for i := 0; f.at() < 2*time.Hour; i++ {
			for range 30 + i*7%30 {
				f.pass(10 * time.Second)
				f.want("nothing to report", false)
			}
			src, w = renew(t, f, src, w)
		}
		// A dead connection is noticed there, too: client-go's health check ends the watch
		// with an error. Faults: that end counts as a sign; it is not looked at.
		f.pass(10 * time.Minute)
		src.Action(watch.Error, &metav1.Status{Status: metav1.StatusFailure, Code: http.StatusInternalServerError})
		f.toItsEnd(w)
		f.want("the connection was found dead", true)
	})
	// Fault: the end of a long open watch counts for more than 75 s.
	t.Run("without any, and then the watch is over", func(t *testing.T) {
		f := newOpenFix(t)
		src, w := first(t, f)
		f.pass(10 * time.Minute)
		src.Stop()
		f.toItsEnd(w)
		f.pass(watchQuietLimit)
		f.want("75 s after the end", false)
		f.pass(1)
		f.want("later than 75 s after the end", true)
	})
}

// 19. What client-go gives, by its own code: the ways of arm 17 are not made up. It takes the
// 10 s in which client-go tries again by itself.
func TestWatchSigns_19_WhatClientGoGives(t *testing.T) {
	t.Parallel()
	gvr := schema.GroupVersionResource{Group: "opening.krateo.io", Version: "v1", Resource: "types"}
	open := func(t *testing.T, host string) (watch.Interface, error) {
		t.Helper()
		dyn, err := dynamic.NewForConfig(&rest.Config{Host: host})
		if err != nil {
			t.Fatal(err)
		}
		return dyn.Resource(gvr).Namespace("").Watch(context.Background(), metav1.ListOptions{ResourceVersion: "1"})
	}
	first := func(t *testing.T, w watch.Interface) (watch.Event, bool) {
		t.Helper()
		defer w.Stop()
		select {
		case ev, ok := <-w.ResultChan():
			return ev, ok
		case <-time.After(30 * time.Second):
			t.Fatal("neither an event nor an end")
			return watch.Event{}, false
		}
	}
	serve := func(t *testing.T, h http.HandlerFunc) string {
		t.Helper()
		s := httptest.NewServer(h)
		t.Cleanup(s.Close)
		return s.URL
	}
	t.Run("accepted and closed at once", func(t *testing.T) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		var taken atomic.Int64
		var done sync.WaitGroup
		done.Go(func() {
			for {
				c, err := l.Accept()
				if err != nil {
					return
				}
				taken.Add(1)
				_, _ = c.Read(make([]byte, 1<<16)) // the request: else the client could fail while writing it
				_ = c.Close()
			}
		})
		t.Cleanup(func() { _ = l.Close(); done.Wait() })
		w, err := open(t, "http://"+l.Addr().String())
		if err != nil {
			t.Fatalf("an error: %v; want an opened watch", err)
		}
		if ev, ok := first(t, w); ok {
			t.Fatalf("an event: %v; want a watch that is closed already", ev)
		}
		if n := taken.Load(); n < 2 {
			t.Fatalf("%d tries to connect, want several", n)
		}
	})
	t.Run("answered with 410 on the opened watch", func(t *testing.T) {
		w, err := open(t, serve(t, func(rw http.ResponseWriter, _ *http.Request) {
			rw.Header().Set("Content-Type", "application/json")
			_, _ = rw.Write([]byte(`{"type":"ERROR","object":{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","reason":"Expired","code":410}}` + "\n"))
		}))
		if err != nil {
			t.Fatalf("an error: %v; want an opened watch", err)
		}
		if ev, ok := first(t, w); !ok || ev.Type != watch.Error {
			t.Fatalf("event %v, %v; want an error event", ev, ok)
		}
	})
	t.Run("opened and closed", func(t *testing.T) {
		w, err := open(t, serve(t, func(rw http.ResponseWriter, _ *http.Request) {
			rw.Header().Set("Content-Type", "application/json")
			rw.WriteHeader(http.StatusOK)
		}))
		if err != nil {
			t.Fatalf("an error: %v; want an opened watch", err)
		}
		if ev, ok := first(t, w); ok {
			t.Fatalf("an event: %v; want the end", ev)
		}
	})
	t.Run("refused by the API server", func(t *testing.T) {
		if _, err := open(t, serve(t, func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(http.StatusForbidden) })); err == nil {
			t.Fatal("no error")
		}
	})
	t.Run("nobody listens", func(t *testing.T) {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := l.Addr().String()
		_ = l.Close()
		if _, err := open(t, "http://"+addr); err == nil {
			t.Fatal("no error")
		}
	})
}
