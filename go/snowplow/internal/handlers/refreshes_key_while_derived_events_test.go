package handlers

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The key changes while an open stream derives it for one of its parts. The parts before that
// one were derived from the old bindings, those after it from the new ones. The next change of
// each has to be told. The parts before and after are the counter-test: for them the change
// comes at another moment.
func TestRefreshesKey_ItChangesWhileItIsDerived(t *testing.T) {
	for _, tc := range []struct {
		what, class string
		served      bool // before the change too, by another binding
	}{
		{"a RESTAction that is served now", "restactions", false},
		{"a RESTAction, another binding", "restactions", true},
		{"a widget, another binding", "widgets", true},
		{"a full list, another binding", cache.CacheEntryClassRAFullList, true},
		{"a shared part that is served now", cache.CacheEntryClassWidgetContent, false},
	} {
		t.Run(tc.what, func(t *testing.T) {
			parts := []string{"before", "middle", "after"}
			s := setupTwoReads(t, parts...)
			switch {
			case tc.served:
				s.bind(t, readerOf(tc.class), "m-binding")
			case gvrOf(tc.class) == panelGVR:
				withoutBinding(t, s.dyn, "devs-bind")
			}
			names, sub := map[string]string{}, []part{}
			for i, p := range parts {
				names[p] = strings.Repeat([]string{"0a", "0b", "0c"}[i], 32)
				c := coordinateOf(tc.class, p)
				c["key"] = names[p]
				sub = append(sub, part{p, c})
			}
			frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(sub...), nil)
			defer cancel()
			eventsOf(frames, len(parts), 150*time.Millisecond) // of the opening

			h := holdRead(t, tc.class, "middle", tc.served)
			create819(t, s.dyn, crb819GVR, bindingTo("content-reader", "z-unrelated")) // moves the class
			h.wait(t)
			s.bind(t, readerOf(tc.class), "a-binding") // the first by its name
			h.goOn()
			told := inOrder(eventsOf(frames, len(parts), 2*twice), nameOf)
			for _, p := range parts {
				if !slices.Contains(told, names[p]) {
					t.Errorf("RED: %s, the part %s: no event for the change of the key", tc.what, p)
				}
			}
			for _, p := range parts {
				now := keyNow(tc.class, p)
				if now == "" {
					t.Fatal("HARNESS: the part has no key")
				}
				cache.PublishRefresh(now)
				if got := eventsOf(frames, 1, 150*time.Millisecond); len(got) != 1 || got[0].key != names[p] {
					t.Errorf("RED: %s, the part %s: %d events for its next change, want one", tc.what, p, len(got))
				}
			}
		})
	}
}

// toldPage reads its part before it opens its stream, and then when it is told and only then.
type toldPage struct {
	class, name string
	content     bool // what is in the part has a binding of its own

	mu     sync.Mutex
	shows  bool
	events int
}

// read asks the judge that /call asks. No answer is made here: what the page then shows is
// everything or nothing.
func (p *toldPage) read(told int) {
	may := func(target rbac.ObjectTarget) bool {
		check := rbac.ObjectCheck("userA", []string{"devs"}, "get", target)
		check.SkipBindingUID = true
		yes, _, err := rbac.EvaluateRBAC(context.Background(), check)
		return yes && err == nil
	}
	shows := may(rbac.TargetOf(gvrOf(p.class), evictTestNS, p.name)) &&
		(!p.content || may(rbac.ObjectTarget{Resource: "configmaps", Namespace: evictTestNS, Name: "content"}))
	p.mu.Lock()
	defer p.mu.Unlock()
	p.shows, p.events = shows, p.events+told
}

func (p *toldPage) now() (shows bool, events int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.shows, p.events
}

// comesTo waits until the page shows its part, or shows nothing.
func (p *toldPage) comesTo(shows bool) bool {
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if now, _ := p.now(); now == shows {
			return true
		}
	}
	return false
}

// rests waits until the page has been told nothing for a while: one change can bring two events.
func (p *toldPage) rests() {
	_, last := p.now()
	for since := time.Now(); time.Since(since) < 250*time.Millisecond; time.Sleep(5 * time.Millisecond) {
		if _, events := p.now(); events != last {
			last, since = events, time.Now()
		}
	}
}

// follow reads at every event for as long as the test runs.
func (p *toldPage) follow(t *testing.T, frames <-chan wireFrame) {
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			case <-frames:
				p.read(1)
			}
		}
	}()
	t.Cleanup(func() { close(stop); <-done })
}

// A part, or what is in it, is served and not served in turns, through one binding, and the
// last change is noted only after it is published. The page follows with its reads. Once as it
// comes, once with everything after the first change in the middle of a derivation, and once
// with each change after the page has followed the one before. Then the part is served for
// good: the page shows it, and its next change is told.
//
// What is in a shared part has no binding of its own: every person gets the same.
func TestRefreshesKey_ServedAndNotServedInTurns(t *testing.T) {
	for _, tc := range []struct {
		what, class string
		content     bool // the binding is that of the content, not that of the part
	}{
		{"a RESTAction, the part", "restactions", false},
		{"a RESTAction, the content", "restactions", true},
		{"a widget, the part", "widgets", false},
		{"a widget, the content", "widgets", true},
		{"a shared part, the part", cache.CacheEntryClassWidgetContent, false},
	} {
		for _, how := range []string{"as it comes", "in the middle of a derivation", "one step after the other"} {
			what := tc.what + ", " + how
			t.Run(what, func(t *testing.T) {
				const w = "comes-and-goes"
				s := setupTwoReads(t, w)
				withoutBinding(t, s.dyn, "devs-bind")
				role, other := readerOf(tc.class), "content-reader"
				if tc.content {
					role, other = other, role
				}
				s.bind(t, other, "b-stays")
				s.bind(t, role, "a-binding")
				page := &toldPage{class: tc.class, name: w, content: tc.class != cache.CacheEntryClassWidgetContent}
				if page.read(0); !page.shows {
					t.Fatalf("HARNESS: %s: both bindings are there, and the page does not show the part", what)
				}
				c := coordinateOf(tc.class, w)
				c["key"] = strings.Repeat("0a", 32)
				frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, c}), nil)
				defer cancel()
				eventsOf(frames, 1, 150*time.Millisecond) // of the opening
				page.follow(t, frames)

				bind := func() { create819(t, s.dyn, crb819GVR, bindingTo(role, "a-binding")) }
				unbind := func() {
					if err := s.dyn.Resource(crb819GVR).Delete(context.Background(), "a-binding", metav1.DeleteOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				h := &held{on: make(chan struct{})}
				if how == "in the middle of a derivation" {
					h = holdLook(t, tc.class, w, func(rbac.EvaluateOptions, bool) bool { return true })
				}
				note := sync.OnceFunc(func() { close(s.goOnLate) })
				defer note()
				left := int64(3) // changes, of which the last one is noted late
				if how == "one step after the other" {
					s.change(t, 1, unbind)
					if !page.comesTo(false) {
						t.Fatalf("RED: %s: the first change is noted, and the page has not followed it", what)
					}
					s.change(t, 1, bind)
					if !page.comesTo(true) {
						t.Fatalf("RED: %s: the second change is noted, and the page has not followed it", what)
					}
					page.rests()
					left = 1
				}
				_, before := page.now()
				s.late.Store(s.delivered.Load() + left)
				unbind()
				if left == 3 {
					if h.at != nil {
						h.wait(t)
					}
					bind()
					unbind()
				}
				select {
				case <-s.atLate: // the last change is known, and not noted
				case <-time.After(10 * time.Second):
					t.Fatal("HARNESS: the changes were not delivered")
				}
				if err := cache.Global().WaitRBACQuiescentForTest(10 * time.Second); err != nil {
					t.Fatalf("HARNESS: %v", err)
				}
				if hasCRB("a-binding")(cache.RBACSnapshotForTest()) {
					t.Fatal("HARNESS: the last change is not published")
				}
				h.goOn()
				if !page.comesTo(false) { // nothing changes after it, so it stays so
					t.Errorf("RED: %s: the last change is published, and the page has not followed it", what)
				}
				note()
				page.rests()
				shows, events := page.now()
				if shows {
					t.Errorf("RED: %s: the last change is noted, and the page has not followed it", what)
				}
				if events == before {
					t.Errorf("RED: %s: no event has come", what)
				}
				t.Logf("%s: %d events", what, events-before)

				s.bind(t, role, "for-good")
				if !page.comesTo(true) {
					t.Errorf("RED: %s: the part is served for good, and the page does not show it", what)
				}
				page.rests()
				_, events = page.now()
				cache.PublishRefresh(keyNow(tc.class, w))
				for end := time.Now().Add(3 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
					if _, n := page.now(); n > events {
						break
					}
				}
				page.rests()
				if _, n := page.now(); n != events+1 {
					t.Errorf("RED: %s: %d events for the next change, want one", what, n-events)
				}
			})
		}
	}
}
