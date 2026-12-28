package handlers

// refreshes_key_frames_test.go — the bytes of an event, and the key that it says the stream is
// on. A page compares that key with the one of its answer, and opens the stream again when the
// two differ: so it has to be right after every change, there and back.

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// A page that sends no key gets the bytes it got before the field existed. One key in the set,
// and every event says the key of the stream after the name.
func TestRefreshesKey_TheBytesOfAnEvent(t *testing.T) {
	names := []string{"key-bytes-a", "key-bytes-b"}
	setupKeys(t, names...)
	a, b, name := widgetsKey819(t, names[0]), widgetsKey819(t, names[1]), strings.Repeat("0a", 32)
	base := refreshServer(t)
	for what, tc := range map[string]struct {
		key    string // sent for the first part, "" for none
		first  string // the event for it when the stream opens
		second string // the event for a change of the other part
	}{
		"no part has a key": {"", "event: refresh\ndata: " + a + "\n\n", "event: refresh\ndata: " + b + "\n\n"},
		"one part has one":  {name, "event: refresh\ndata: " + name + " " + a + "\n\n", "event: refresh\ndata: " + b + " " + b + "\n\n"},
	} {
		t.Run(what, func(t *testing.T) {
			put1324(t, a, names[0], servedNow)
			put1324(t, b, names[1], servedNow)
			more := map[string]any{"held": cache.ContentDigest([]byte(heldThen))}
			if tc.key != "" {
				more["key"] = tc.key
			}
			resp, cancel := openStream(t, base, "?sub="+subOfParts(part{names[0], more}, part{names[1], nil}), func(req *http.Request) {
				req.Header.Set("Authorization", "Bearer "+mintToken(t, "userA"))
			})
			defer cancel()
			defer resp.Body.Close()
			late := time.AfterFunc(5*time.Second, cancel)
			defer late.Stop()
			comes := func(step, want string) {
				t.Helper()
				got := make([]byte, len(want))
				if n, err := io.ReadFull(resp.Body, got); err != nil || string(got) != want {
					t.Fatalf("RED: %s, %s: %q (%v), want %q", what, step, got[:n], err, want)
				}
			}
			comes("the stream opens", ": connected\n\n"+tc.first)
			for range 2 { // the second time shows that nothing came in between
				cache.PublishRefresh(b)
				comes("a change", tc.second)
			}
			cancel()
			awaitUnarmed1324(t, b)
		})
	}
}

// An opening says something of a part only when the page has to read it, and then under which
// key the stream follows it. A part that isn't there and one that is not served look the same.
func TestRefreshesKey_WhatAnOpeningSays(t *testing.T) {
	const there, gone, w = "key-says-there", "key-says-gone", "key-says-not-served"
	s := setupTwoReads(t, there, gone)
	s.bind(t, "restaction-reader", "reads-restactions")
	deleteObject(t, s.dyn, gone)
	k, name := keyNow("widgets", there), strings.Repeat("0a", 32)
	put1324(t, k, there, servedNow)
	base := refreshServer(t)
	for _, tc := range []struct {
		what, class, widget string
		held                string
		want                []string
	}{
		{"the content is the same, and the key another one", "widgets", there, cache.ContentDigest([]byte(servedNow)), nil},
		{"the content is another one", "widgets", there, cache.ContentDigest([]byte(heldThen)), []string{name + " " + k}},
		{"the page shows nothing", "widgets", there, "none", []string{name + " " + k}},
		{"the widget is not there", "widgets", gone, "none", []string{name + " none"}},
		{"a RESTAction that is not there", "restactions", w, "none", []string{name + " " + keyNow("restactions", w)}},
	} {
		c := coordinateOf(tc.class, tc.widget)
		c["key"], c["held"] = name, tc.held
		frames, cancel := openArmedStreamSub(t, base, subOfParts(part{tc.widget, c}), nil)
		framesSay(t, frames, tc.what, tc.want...)
		cancel()
	}
	withoutBinding(t, s.dyn, "devs-bind")
	withoutBinding(t, s.dyn, "reads-restactions")
	for class, widget := range map[string]string{"widgets": there, "restactions": w} {
		c := coordinateOf(class, widget)
		c["key"], c["held"] = name, "none"
		frames, cancel := openArmedStreamSub(t, base, subOfParts(part{widget, c}), nil)
		framesSay(t, frames, class+": the part is not served", name+" none")
		cancel()
	}
}

// lastSays is what the last event for "goes" says that the stream is on.
func lastSays(t *testing.T, frames <-chan wireFrame, what string) (on string) {
	t.Helper()
	for _, f := range eventsOf(frames, 1, twice) {
		if f.key == goesName {
			on = f.on
		}
	}
	if on == "" {
		t.Errorf("RED: %s, and no event for the part says the key", what)
	}
	return on
}

// A part is served, not served and served again, with and without the object. After every
// change of the key the last event says the key that the stream is on. When that is the key of
// now, the page has nothing to do with its stream; when it is another one or none, its answer
// tells it to open it again.
func TestRefreshesKey_ServedNotServedAndServedAgain(t *testing.T) {
	for _, class := range []string{"widgets", cache.CacheEntryClassWidgetContent} {
		t.Run(class, func(t *testing.T) {
			s := setupGoes(t, class)
			frames, cancel := openGoes(t, refreshServer(t), class)
			defer cancel()
			reader := readerOf(class)

			s.unbind(t, "a-binding")
			saysNow(t, class+": not served", lastSays(t, frames, class+": not served"), "none")
			s.bind(t, reader, "a-binding")
			saysNow(t, class+": served again", lastSays(t, frames, class+": served again"), keyNow(class, "goes"))
			hearsOfIt(t, frames, class, class+": served again")

			s.bind(t, "content-reader", "z-one") // two changes, and the page has not read
			s.bind(t, "content-reader", "z-two")
			saysNow(t, class+": two other bindings", lastSays(t, frames, class+": two other bindings"), keyNow(class, "goes"))

			// The object goes, the class moves, and the object comes back as it was.
			deleteObject(t, s.dyn, "goes")
			drain1324(frames, twice)
			s.bind(t, "content-reader", "z-three")
			on := lastSays(t, frames, class+": the class has moved, and the object is gone")
			putBack(t, s.dyn, "goes")
			want := "none" // the page opens the stream again when it is served
			if class == cache.CacheEntryClassWidgetContent {
				want = keyNow(class, "goes") // it need not
			}
			saysNow(t, class+": the class has moved while the object was gone", on, want)

			// The binding goes and comes back too, all before the page reads.
			s.bind(t, "content-reader", "z-four")
			drain1324(frames, twice)
			s.unbind(t, "a-binding")
			deleteObject(t, s.dyn, "goes")
			s.bind(t, reader, "a-binding")
			on = lastSays(t, frames, class+": the binding goes and comes back while the object is gone")
			putBack(t, s.dyn, "goes")
			saysNow(t, class+": the binding goes and comes back while the object is gone", on, "none")
			if now := keyNow(class, "goes"); now == "" || cache.HasRefreshSubscriber(now) {
				t.Errorf("HARNESS: %s: the object is back, its key is %q, and the stream is on it", class, now)
			}
			framesAre(t, frames, class+": the object is back") // no event: the page learns it from its answer
		})
	}
}
