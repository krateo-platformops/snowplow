package handlers

// refreshes_key_parts_test.go — a named part that is served or not served while the stream is
// open, for every class of answers: the key of most classes changes with that, the key of a
// shared part stays the same.

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

var everyClass = []string{"restactions", "widgets", cache.CacheEntryClassRAFullList, cache.CacheEntryClassWidgetContent}

// The names that the page sends: of the part that is not always served, and of one that is.
var goesName, staysName = strings.Repeat("0a", 32), strings.Repeat("0b", 32)

// setupGoes is setupTwoReads with two parts of the class. "stays" is always served. "goes" is
// served through the binding "a-binding", which is for every part.
func setupGoes(t *testing.T, class string) *twoReads {
	t.Helper()
	s := setupTwoReads(t, "goes", "stays")
	withoutBinding(t, s.dyn, "devs-bind")
	gvr := gvrOf(class)
	create819(t, s.dyn, cr819GVR, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": map[string]any{"name": "stays-reader"},
		"rules": []any{map[string]any{"apiGroups": []any{gvr.Group}, "resources": []any{gvr.Resource}, "resourceNames": []any{"stays"}, "verbs": []any{"get"}}}})
	awaitPublished(t, "stays-reader", func(s *cache.RBACSnapshot) bool { return s.ClusterRolesByName["stays-reader"] != nil })
	if err := cache.Global().WaitRBACQuiescentForTest(10 * time.Second); err != nil {
		t.Fatalf("HARNESS: %v", err)
	}
	s.bind(t, "stays-reader", "stays-binding")
	checkServed(t, class, "goes", false)
	checkServed(t, class, "stays", true)
	s.bind(t, readerOf(class), "a-binding")
	checkServed(t, class, "goes", true)
	if class == cache.CacheEntryClassWidgetContent {
		storeShared(t, "goes")
	}
	return s
}

// checkServed checks the test's own setting with the judge that /call asks. The key does not
// tell: a RESTAction has one that names no binding.
func checkServed(t *testing.T, class, name string, want bool) {
	t.Helper()
	check := rbac.ObjectCheck("userA", []string{"devs"}, "get", rbac.TargetOf(gvrOf(class), evictTestNS, name))
	check.SkipBindingUID = true
	if may, _, err := rbac.EvaluateRBAC(context.Background(), check); err != nil || may != want {
		t.Fatalf("HARNESS: %s: %q is served: %v (%v), want %v", class, name, may, err, want)
	}
}

func (s *twoReads) unbind(t *testing.T, name string) {
	t.Helper()
	s.change(t, 1, func() {
		if err := s.dyn.Resource(crb819GVR).Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	})
}

// openGoes opens a stream for both parts and returns when the events of the opening are over.
func openGoes(t *testing.T, base, class string) (<-chan wireFrame, context.CancelFunc) {
	t.Helper()
	var parts []part
	for _, p := range []struct{ widget, name string }{{"goes", goesName}, {"stays", staysName}} {
		c := coordinateOf(class, p.widget)
		c["key"] = p.name
		parts = append(parts, part{p.widget, c})
	}
	frames, cancel := openArmedStreamSub(t, base, subOfParts(parts...), nil)
	eventsOf(frames, 2, 150*time.Millisecond) // without `held` there is one for each part
	return frames, cancel
}

// comes waits for an event on name, and returns the names of those before it.
func comes(frames <-chan wireFrame, name string, wait time.Duration) (before []string, came bool) {
	for end := time.After(wait); ; {
		select {
		case f := <-frames:
			if f.key == name {
				return before, true
			}
			before = append(before, f.key)
		case <-end:
			return before, false
		}
	}
}

// told waits for the event of a change of the key, and for a second one, which it can bring.
func told(t *testing.T, frames <-chan wireFrame, what string) {
	t.Helper()
	if _, came := comes(frames, goesName, 3*time.Second); !came {
		t.Errorf("RED: %s, and no event has come", what)
	}
	drain1324(frames, twice)
}

// hearsOfIt checks that the stream is on the part's key of now and brings its next change once.
func hearsOfIt(t *testing.T, frames <-chan wireFrame, class, what string) {
	t.Helper()
	checkServed(t, class, "goes", true)
	now := keyNow(class, "goes")
	if !cache.HasRefreshSubscriber(now) {
		t.Errorf("RED: %s, and the stream is not on the part", what)
	}
	cache.PublishRefresh(now)
	if got := eventsOf(frames, 1, 150*time.Millisecond); len(got) != 1 || got[0].key != goesName {
		t.Errorf("RED: %s: %d events for the next change, want one", what, len(got))
	}
}

// onStaysOnly checks that the stream is on the other part and on nothing else.
func onStaysOnly(t *testing.T, class, what string) {
	t.Helper()
	if n := cache.RefreshBroadcasterStatsSnapshot().ArmedKeys; n != 1 || !cache.HasRefreshSubscriber(keyNow(class, "stays")) {
		t.Errorf("RED: %s, and the stream is on %d keys, want only that of the other part", what, n)
	}
}

// A part that is not served when the stream opens gets one event, and the stream is not on it
// until it is served.
func TestRefreshesKey_APartThatIsNotServedAtTheOpening(t *testing.T) {
	for _, class := range everyClass {
		t.Run(class, func(t *testing.T) {
			s := setupGoes(t, class)
			s.unbind(t, "a-binding")
			checkServed(t, class, "goes", false)
			c := coordinateOf(class, "goes")
			c["key"] = goesName
			other := coordinateOf(class, "stays")
			other["key"] = staysName
			frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{"goes", c}, part{"stays", other}), nil)
			defer cancel()
			framesAre(t, frames, class+": the stream opens", goesName, staysName)
			onStaysOnly(t, class, class+": the part is not served at the opening")
			s.bind(t, readerOf(class), "again")
			told(t, frames, class+": the part is served")
			hearsOfIt(t, frames, class, class+": the part is served")
		})
	}
}

// Served, not served, served again: an event for each. While the part is not served the
// stream has no key for it, so a change and a deletion bring no event.
func TestRefreshesKey_APartThatIsServedAndThenNot(t *testing.T) {
	for _, class := range everyClass {
		t.Run(class, func(t *testing.T) {
			s := setupGoes(t, class)
			frames, cancel := openGoes(t, refreshServer(t), class)
			defer cancel()
			hearsOfIt(t, frames, class, class+": the part is served")
			before := keyNow(class, "goes")
			s.unbind(t, "a-binding")
			told(t, frames, class+": the part is not served")
			if cache.HasRefreshSubscriber(before) {
				t.Errorf("RED: %s: the part is not served, and the stream is on its key", class)
			}
			onStaysOnly(t, class, class+": the part is not served")
			for what, publish := range map[string]func(string){"changes": cache.PublishRefresh, "is deleted": cache.PublishEviction} {
				publish(before)
				cache.PublishRefresh(keyNow(class, "stays")) // is written after it
				got, came := comes(frames, staysName, 10*time.Second)
				if !came {
					t.Errorf("RED: %s: the other part is served, and no event has come for its change", class)
				}
				if got = append(got, drain1324(frames, 300*time.Millisecond)...); slices.Contains(got, goesName) {
					t.Errorf("RED: %s: the part is not served, it %s, and an event comes", class, what)
				}
			}
			s.bind(t, readerOf(class), "again")
			told(t, frames, class+": the part is served again")
			hearsOfIt(t, frames, class, class+": the part is served again")
		})
	}
}

// The part changes twice, between served and not served, while snowplow writes another event.
// Every named part is derived again then, and told.
func TestRefreshesKey_TwoChangesWhileAnEventIsWritten(t *testing.T) {
	for _, class := range everyClass {
		for _, served := range []bool{false, true} { // before the two changes, and after
			what := class + ", served and then not"
			if served {
				what = class + ", not served and then served"
			}
			t.Run(what, func(t *testing.T) {
				s := setupGoes(t, class)
				var hold atomic.Bool
				writing, goOn := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(goOn) })
				defer release()
				frames, cancel := openGoes(t, serverWith(t, func(name string) {
					if name == staysName && hold.CompareAndSwap(true, false) {
						close(writing)
						<-goOn
					}
				}), class)
				defer cancel()
				if !served {
					s.unbind(t, "a-binding")
					told(t, frames, what+": the part is not served")
				}
				reads := func(want bool) { // the page
					t.Helper()
					checkServed(t, class, "goes", want)
				}
				hold.Store(true)
				cache.PublishRefresh(keyNow(class, "stays"))
				select {
				case <-writing:
				case <-time.After(3 * time.Second):
					t.Fatalf("RED: %s: the other part changes, and no event is written", what)
				}
				if served {
					s.unbind(t, "a-binding")
					reads(false)
					s.bind(t, readerOf(class), "a-binding")
				} else {
					s.bind(t, readerOf(class), "a-binding")
					reads(true)
					s.unbind(t, "a-binding")
				}
				reads(served)
				release()
				told(t, frames, what)
				if served {
					hearsOfIt(t, frames, class, what)
				}
			})
		}
	}
}

// The part changes, and is not served any more at the same moment. Two names stand for one
// shared part: its key is derived for the first name before that, and for the second after it.
// The second name gets its event at once, then the first the one of the change, and then both
// that of the key.
func TestRefreshesKey_TheKeyGoesWhileAChangeIsAnnounced(t *testing.T) {
	const class = cache.CacheEntryClassWidgetContent
	s := setupGoes(t, class)
	k := keyNow(class, "goes")
	first, second := goesName, strings.Repeat("0c", 32)
	var parts []part
	for _, name := range []string{first, second} {
		c := coordinateOf(class, "goes")
		c["key"] = name
		parts = append(parts, part{"goes", c})
	}
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(parts...), []string{k})
	defer cancel()
	eventsOf(frames, 2, 150*time.Millisecond) // of the opening
	h := holdRead(t, class, "goes", true)
	cache.PublishRefresh(k)
	h.wait(t)
	s.unbind(t, "a-binding")
	checkServed(t, class, "goes", false)
	h.goOn()
	var got []string
	for end := time.After(1500 * time.Millisecond); end != nil; {
		select {
		case f := <-frames:
			got = append(got, f.key)
		case <-end:
			end = nil
		}
	}
	if len(got) == 0 || got[0] != second {
		t.Errorf("RED: the change is announced under both names: %v, want the second name first", got)
	}
	if !slices.Contains(got, first) || cache.HasRefreshSubscriber(k) {
		t.Errorf("RED: the part is not served: events on %v, and the stream is on its key: %v", got, cache.HasRefreshSubscriber(k))
	}
}

// The class moves while the object is not there. A shared part keeps its key, and its next
// event comes. The key of another part folds the class of before: the stream leaves it, and
// follows the part again at the next move of the class. Then the object goes again, and the
// binding too.
func TestRefreshesKey_TheClassMovesWhileTheObjectIsGone(t *testing.T) {
	for _, class := range []string{"widgets", cache.CacheEntryClassWidgetContent} {
		t.Run(class, func(t *testing.T) {
			s := setupGoes(t, class)
			frames, cancel := openGoes(t, refreshServer(t), class)
			defer cancel()
			before := keyNow(class, "goes")
			deleteObject(t, s.dyn, "goes")
			drain1324(frames, 250*time.Millisecond)
			s.bind(t, "content-reader", "z-unrelated")
			told(t, frames, class+": the class has moved, and the object is gone")
			shared := class == cache.CacheEntryClassWidgetContent
			if on := cache.HasRefreshSubscriber(before); on != shared {
				t.Errorf("RED: %s: the object is gone, the class has moved, and the stream is on the key of before: %v, want %v", class, on, shared)
			}
			putBack(t, s.dyn, "goes")
			drain1324(frames, 300*time.Millisecond)
			if shared {
				hearsOfIt(t, frames, class, class+": the object is back")
			}
			s.bind(t, "content-reader", "z-another")
			told(t, frames, class+": the class has moved, and the object is back")
			hearsOfIt(t, frames, class, class+": the class has moved, and the object is back")

			before = keyNow(class, "goes")
			deleteObject(t, s.dyn, "goes")
			drain1324(frames, 250*time.Millisecond)
			s.unbind(t, "a-binding")
			told(t, frames, class+": the object is gone, and the binding too")
			if cache.HasRefreshSubscriber(before) {
				t.Errorf("RED: %s: the object is gone, the binding too, and the stream is on the key of before", class)
			}
		})
	}
}

// putBack creates a widget and waits until snowplow has it.
func putBack(t *testing.T, dyn *dynamicfake.FakeDynamicClient, name string) {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": panelGVR.Group + "/" + panelGVR.Version, "kind": "Panel",
		"metadata": map[string]any{"name": name, "namespace": evictTestNS}, "spec": map[string]any{},
	}}
	if _, err := dyn.Resource(panelGVR).Namespace(evictTestNS).Create(context.Background(), obj, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, p := cache.Global().LiveObject(panelGVR, evictTestNS, name); p == cache.ObjectPresent {
			return
		}
		if time.Now().After(end) {
			t.Fatal("HARNESS: the object is not back")
		}
	}
}

// One shared part three times on a page: under two names, and once without. The stream stays
// on its key for the one without, as for a page that sends no names. The two names stand for
// no key while the part is not served.
func TestRefreshesKey_ASharedPartWithTwoNamesAndWithout(t *testing.T) {
	const class = cache.CacheEntryClassWidgetContent
	s := setupGoes(t, class)
	k := keyNow(class, "goes")
	names := []string{goesName, strings.Repeat("0c", 32)}
	parts := []part{{"goes", coordinateOf(class, "goes")}}
	for _, n := range names {
		c := coordinateOf(class, "goes")
		c["key"] = n
		parts = append(parts, part{"goes", c})
	}
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(parts...), []string{k})
	defer cancel()
	eventsOf(frames, 2, 150*time.Millisecond) // of the opening
	both := func(what string) {
		t.Helper()
		got := inOrder(eventsOf(frames, 2, twice), nameOf)
		for i, n := range names {
			if !slices.Contains(got, n) {
				t.Errorf("RED: %s, and no event has come under the name %d", what, i+1)
			}
		}
	}
	all := append([]string{k}, names...)
	cache.PublishRefresh(k)
	framesAre(t, frames, "a change", all...)
	for i := range 2 {
		s.unbind(t, "a-binding")
		both(fmt.Sprintf("the part is not served, time %d", i+1))
		cache.PublishRefresh(k)
		framesAre(t, frames, "a change while it is not served", k)
		s.bind(t, readerOf(class), "a-binding")
		both(fmt.Sprintf("the part is served again, time %d", i+1))
		cache.PublishRefresh(k)
		framesAre(t, frames, "a change after that", all...)
	}
}
