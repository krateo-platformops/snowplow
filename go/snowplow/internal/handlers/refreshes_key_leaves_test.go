package handlers

// refreshes_key_leaves_test.go — the stored answer of a part leaves the store by itself: it is
// too old, or it can't be refreshed any more. A page that has sent a key for the part hears of
// it like of every other event: once, under that name, with the key that the stream is on now.
// Over the real chain: RefreshAuth, the handler, the bytes on the wire.

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// leaving is a store whose answers a test puts and removes.
type leaving struct {
	*cache.ResolvedCacheStore
	keys []string
}

func newLeaving(t *testing.T) *leaving {
	t.Helper()
	l := &leaving{}
	l.ResolvedCacheStore = evictionWiring(t, &l.keys)
	return l
}

// puts stores an answer of the class for a widget. Nothing records what it depends on, so it
// has an age limit.
func (l *leaving) puts(t *testing.T, class, key, name string) {
	t.Helper()
	l.keys = append(l.keys, key)
	body := []byte(servedNow)
	if class == cache.CacheEntryClassWidgetContent {
		body = shell1328()
	}
	l.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: body, Inputs: &cache.ResolvedKeyInputs{
		CacheEntryClass: class, Group: panelGVR.Group, Version: panelGVR.Version, Resource: panelGVR.Resource,
		Namespace: evictTestNS, Name: name,
	}})
	if !l.Has(key) {
		t.Fatal("HARNESS: the answer is not stored")
	}
}

// The ways in which the store removes an answer by itself.
const (
	personReads   = "too old, a person reads"
	snowplowReads = "too old, snowplow reads"
	unrefreshable = "it can't be refreshed any more"
)

var waysToLeave = []string{personReads, snowplowReads, unrefreshable}

// later does something two hours later: an answer with an age limit is too old by then.
func (l *leaving) later(do func()) {
	defer l.SetClockForTest(func() time.Time { return time.Now().Add(2 * time.Hour) })()
	do()
}

// leaves stores an answer and lets it leave.
func (l *leaving) leaves(t *testing.T, class, key, name, how string) {
	t.Helper()
	l.puts(t, class, key, name)
	switch how {
	case personReads:
		l.later(func() { l.Get(key) })
	case snowplowReads:
		l.later(func() { l.GetNoTouch(key) })
	case unrefreshable:
		if e, ok := l.GetNoTouch(key); ok {
			l.EvictUnrefreshable(key, e)
		}
	}
	if l.Has(key) {
		t.Fatal("HARNESS: the answer is still stored")
	}
}

// openNamed opens a stream for one widget under each of the names, and returns when the events
// of the opening are over: without `held` there is one for each name.
func openNamed(t *testing.T, base, class, widget, key string, names ...string) (<-chan wireFrame, func()) {
	t.Helper()
	var parts []part
	var want []string
	for _, n := range names {
		c := coordinateOf(class, widget)
		c["key"] = n
		parts = append(parts, part{widget, c})
		want = append(want, n+" "+key)
	}
	frames, cancel := openArmedStreamSub(t, base, subOfParts(parts...), []string{key})
	framesSay(t, frames, "the stream opens", want...)
	return frames, cancel
}

// One event under the name, for each way to leave. The part goes on: the next answer changes,
// and leaves.
func TestRefreshesKey_TheAnswerOfAPartLeaves(t *testing.T) {
	const w = "key-leaves"
	name := strings.Repeat("0a", 32)
	for _, class := range []string{"widgets", cache.CacheEntryClassWidgetContent} {
		for _, how := range waysToLeave {
			t.Run(class+", "+how, func(t *testing.T) {
				setupKeys(t, w)
				l, k := newLeaving(t), keyNow(class, w)
				l.puts(t, class, k, w)
				frames, cancel := openNamed(t, refreshServer(t), class, w, k, name)
				defer cancel()
				for i := range 2 {
					l.leaves(t, class, k, w, how)
					framesSay(t, frames, fmt.Sprintf("the answer leaves, time %d", i+1), name+" "+k)
					l.puts(t, class, k, w) // the page has read
					cache.PublishRefresh(k)
					framesSay(t, frames, fmt.Sprintf("the next answer changes, time %d", i+1), name+" "+k)
				}
			})
		}
	}
}

// The key of the part changes with the widget, which is no event by itself. The answer under
// the key of before leaves: one event, with the key of now. Then the answer under that one
// leaves, and the one of before once more, which the stream has nothing to do with any more.
func TestRefreshesKey_TheAnswerLeavesAfterTheKeyHasChanged(t *testing.T) {
	const w = "key-leaves-later"
	name := strings.Repeat("0a", 32)
	for _, how := range waysToLeave {
		t.Run(how, func(t *testing.T) {
			dyn := setupKeys(t, w)
			l, k := newLeaving(t), widgetsKey819(t, w)
			l.puts(t, "widgets", k, w)
			frames, cancel := openNamed(t, refreshServer(t), "widgets", w, k, name)
			defer cancel()
			now := otherExtras(t, dyn, k, w)
			framesSay(t, frames, "the widget is edited")
			l.leaves(t, "widgets", k, w, how)
			framesSay(t, frames, "the answer under the key of before leaves", name+" "+now)
			armedOn(t, "after that", now)
			for i := range 2 {
				l.leaves(t, "widgets", now, w, how)
				framesSay(t, frames, fmt.Sprintf("the answer under the key of now leaves, time %d", i+1), name+" "+now)
			}
			l.leaves(t, "widgets", k, w, how)
			framesSay(t, frames, "another one leaves under the key of before")
		})
	}
}

// The answer leaves and the key changes while snowplow writes another event: the page hears of
// the part once, with the key of now, and of nothing that it doesn't know.
func TestRefreshesKey_TheAnswerLeavesWhileTheKeyChanges(t *testing.T) {
	names := []string{"key-leaves-a", "key-leaves-b"}
	nameA, nameB := strings.Repeat("0a", 32), strings.Repeat("0b", 32)
	dyn := setupKeys(t, names...)
	l, a, b := newLeaving(t), widgetsKey819(t, names[0]), widgetsKey819(t, names[1])
	l.puts(t, "widgets", a, names[0])
	l.puts(t, "widgets", b, names[1])
	hold := make(chan struct{}, 1)
	writing, goOn := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(goOn) })
	defer release()
	base := serverWith(t, func(string) {
		select {
		case <-hold:
			close(writing)
			<-goOn
		default:
		}
	})
	frames, cancel := openArmedStreamSub(t, base, subOfParts(
		part{names[0], map[string]any{"key": nameA}},
		part{names[1], map[string]any{"key": nameB}},
	), []string{a, b})
	defer cancel()
	framesSay(t, frames, "the stream opens", nameA+" "+a, nameB+" "+b)
	hold <- struct{}{}
	cache.PublishRefresh(b)
	select {
	case <-writing:
	case <-time.After(5 * time.Second):
		t.Fatal("RED: the other part changes, and no event is written")
	}
	l.leaves(t, "widgets", a, names[0], unrefreshable)
	now := moveClass(t, dyn, a, names[0], "devs-more")
	nowB := widgetsKey819(t, names[1])
	release()
	framesSay(t, frames, "the answer has left, and the key has changed", nameB+" "+b, nameA+" "+now, nameB+" "+nowB)
}

// One answer for three parts of a page, two of them with a name: each hears of it once. Then
// the key changes. The part without a name stays on the one of before, as on a stream without
// names; the two others go on together.
func TestRefreshesKey_AnAnswerOfSeveralPartsLeaves(t *testing.T) {
	const w = "key-leaves-shared"
	a, b := strings.Repeat("0a", 32), strings.Repeat("0b", 32)
	for _, how := range waysToLeave {
		t.Run(how, func(t *testing.T) {
			dyn := setupKeys(t, w)
			l, k := newLeaving(t), widgetsKey819(t, w)
			l.puts(t, "widgets", k, w)
			frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(
				part{w, map[string]any{"key": a}}, part{w, map[string]any{"key": b}}, part{w, nil}, part{w, map[string]any{"key": a}},
			), []string{k})
			defer cancel()
			all := func(on string) []string { return []string{a + " " + on, b + " " + on, k + " " + on} }
			framesSay(t, frames, "the stream opens", all(k)...)
			l.leaves(t, "widgets", k, w, how)
			framesSay(t, frames, "the answer leaves", all(k)...)

			now := otherExtras(t, dyn, k, w)
			l.leaves(t, "widgets", k, w, how)
			got := inOrder(eventsOf(frames, 3, twice), func(f wireFrame) string { return f.key + " " + f.on })
			want := []string{a + " " + now, b + " " + now, k + " " + k}
			if slices.Sort(want); !slices.Equal(got, want) {
				t.Errorf("RED: the answer under the key of before leaves: the events say %q, want %q", got, want)
			}
			l.leaves(t, "widgets", now, w, how)
			framesSay(t, frames, "the answer under the key of now leaves", a+" "+now, b+" "+now)
			l.leaves(t, "widgets", k, w, how)
			framesSay(t, frames, "one leaves under the key of before", k+" "+k)
		})
	}
}

// A page that sends no key: the event has the key and no second word, as before.
func TestRefreshesKey_TheAnswerOfAPartWithoutANameLeaves(t *testing.T) {
	const w = "key-leaves-without"
	for _, class := range []string{"widgets", cache.CacheEntryClassWidgetContent} {
		for _, how := range waysToLeave {
			t.Run(class+", "+how, func(t *testing.T) {
				setupKeys(t, w)
				l, k := newLeaving(t), keyNow(class, w)
				l.puts(t, class, k, w)
				frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, coordinateOf(class, w)}), []string{k})
				defer cancel()
				framesSay(t, frames, "the stream opens")
				for i := range 2 {
					l.leaves(t, class, k, w, how)
					framesSay(t, frames, fmt.Sprintf("the answer leaves, time %d", i+1), k+" ")
				}
			})
		}
	}
}

// The answers are too old when the stream opens: its own check removes them, which is told, and
// then finds them absent. One event for each part, whatever the page holds. Thirty are more
// than go out at once.
func TestRefreshesKey_TheStreamOpensOnAnswersThatAreTooOld(t *testing.T) {
	for _, class := range []string{"widgets", cache.CacheEntryClassWidgetContent} {
		for _, n := range []int{1, 30} {
			t.Run(fmt.Sprintf("%s, %d", class, n), func(t *testing.T) {
				widgets := make([]string, n)
				for i := range widgets {
					widgets[i] = fmt.Sprintf("key-aged-%02d", i)
				}
				setupKeys(t, widgets...)
				l := newLeaving(t)
				var parts []part
				var want, keys []string
				for i, w := range widgets {
					k, name := keyNow(class, w), fmt.Sprintf("%064x", i+1)
					l.puts(t, class, k, w)
					c := coordinateOf(class, w)
					c["key"], c["held"] = name, "none"
					parts, keys, want = append(parts, part{w, c}), append(keys, k), append(want, name+" "+k)
				}
				l.later(func() {
					frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(parts...), keys)
					defer cancel()
					events := eventsOf(frames, n, twice)
					for _, k := range keys {
						if l.Has(k) {
							t.Fatal("HARNESS: the opening has not removed an answer that is too old")
						}
					}
					slices.Sort(want)
					if got := inOrder(events, func(f wireFrame) string { return f.key + " " + f.on }); !slices.Equal(got, want) {
						t.Errorf("RED: %d parts whose answers are too old: %d events, want one for each, under its name: %q", n, len(got), got)
					}
				})
			})
		}
	}
}

// A stream goes over to a key whose answer is too old by then, and somebody was served an
// older one there, so snowplow looks at it as the stream comes. That removes it. The page that
// comes hears of its new key anyway, and that is its one event. A page that was on that key
// already hears that the answer has left.
func TestRefreshesKey_TheStreamMovesToAnAnswerThatIsTooOld(t *testing.T) {
	const w = "key-leaves-move"
	name := strings.Repeat("0a", 32)
	dyn := setupKeys(t, w)
	l, k := newLeaving(t), widgetsKey819(t, w)
	cache.ResetStaleOwedForTest()
	t.Cleanup(cache.ResetStaleOwedForTest)
	l.puts(t, "widgets", k, w)
	base := refreshServer(t)
	frames, cancel := openNamed(t, base, "widgets", w, k, name)
	defer cancel()
	now := otherExtras(t, dyn, k, w)
	framesSay(t, frames, "the widget is edited")
	other, cancelOther := openArmedStreamSub(t, base, subOfParts(part{w, nil}), []string{now})
	defer cancelOther()
	framesSay(t, other, "another page opens")
	l.puts(t, "widgets", now, w)
	cache.MarkStaleOwed(now, []byte(heldThen))
	l.later(func() {
		cache.PublishRefresh(k)
		framesSay(t, frames, "the stream moves to an answer that is too old", name+" "+now)
	})
	if l.Has(now) {
		t.Fatal("HARNESS: the answer that is too old is still stored: snowplow has not looked at it")
	}
	framesSay(t, other, "the same for the page that was there already", now+" ")
	l.leaves(t, "widgets", now, w, unrefreshable)
	framesSay(t, frames, "the next answer leaves", name+" "+now)
	framesSay(t, other, "the next answer leaves, for the other page", now+" ")
}
