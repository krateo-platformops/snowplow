package handlers

// refreshes_watch_signs_test.go: an open page is told once when an answer it shows may be
// old because nothing has been heard of a type it was made from, and once when that is
// over, with the refresh event it already knows (cache.WatchSignNotes). At the real
// handler, at its real heartbeat, so this arm takes about 65 s.
//
// Faults that turn it red: the notes are not asked at the heartbeat; the frame is not
// written; nothing is told at the end.

import (
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestRefreshes_WatchSigns_OneFrameAtEachSide(t *testing.T) {
	// The clock of the signs stands still: with the real one the type would go quiet by
	// itself after 75 s, and the frames of that start would pass for those of the end.
	at := time.Now()
	t.Cleanup(cache.SetWatchSignsClockForTest(func() time.Time { return at }))
	names := []string{"watchsigns-0", "watchsigns-1"}
	seedPanels(t, names)
	var keys []string
	store := evictionWiring(t, &keys)
	for _, n := range names {
		k := expectedKey(t, n)
		keys = append(keys, k)
		putSelfEntry(store, k, n)
	}
	base := refreshServer(t)
	stream, cancel := openSPAStream(t, base, store, names, nil)
	t.Cleanup(cancel)
	awaitArmed(t, keys, 1)
	time.Sleep(300 * time.Millisecond) // what the arm itself writes
	atStart := stream.eventCount("refresh")

	await := func(what string, want int) {
		t.Helper()
		deadline := time.Now().Add(2*refreshHeartbeatInterval + 5*time.Second)
		for stream.eventCount("refresh")-atStart < want && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(200 * time.Millisecond) // what the same pulse still writes
		if got := stream.eventCount("refresh") - atStart; got != want {
			t.Fatalf("%s: %d refresh frames, want %d (one per shown answer)", what, got, want)
		}
	}
	cache.SetWatchQuietForTest(panelGVR, true)
	await("quiet", len(names))
	time.Sleep(refreshHeartbeatInterval + time.Second) // one more pulse says nothing
	await("still quiet", len(names))
	cache.SetWatchQuietForTest(panelGVR, false)
	await("heard again", 2*len(names))
}

// The stream wakes at the moment at which the answer turns old, not at its next heartbeat,
// and a sign that comes meanwhile moves that moment. The clock is the real one.
//
// Faults that turn it red: the stream does not wake; the moment is not computed anew.
func TestRefreshes_WatchSigns_ToldAtTheKnownMoment(t *testing.T) {
	const name = "watchsigns-moment"
	setup819(t, name)
	k := widgetsKey819(t, name)
	put1324(t, k, name, `{"v":1}`)
	other := schema.GroupVersionResource{Group: "signs.krateo.io", Version: "v1", Resource: "others"} // no watch of its own gives a sign
	cache.Deps().Record(t.Context(), k, other, evictTestNS, name)
	base := refreshServer(t)
	turnsIn := func(d time.Duration) { cache.SetWatchLastSignForTest(other, 75*time.Second-d) }

	turnsIn(3 * time.Second)
	begin := time.Now()
	frames, cancel := openArmedStreamSub(t, base, sub1324([]string{name}, nil), []string{k})
	defer cancel()
	time.Sleep(time.Until(begin.Add(time.Second)))
	turnsIn(6 * time.Second) // 7 s after the beginning
	f, ok := awaitFrame(t, frames, refreshHeartbeatInterval-5*time.Second)
	if !ok || f.key != k {
		t.Fatalf("the page was not told before the first heartbeat (frame %q, %v)", f.key, ok)
	}
	if after := f.at.Sub(begin); after < 7*time.Second || after > 11*time.Second {
		t.Fatalf("the page was told %v after the beginning, want 7 s", after)
	}
	if more := drain1324(frames, 2*time.Second); len(more) != 0 {
		t.Fatalf("%d more frames for the same moment", len(more))
	}
}

// What the page read before it opened its stream is in the digest it sends.
//
// Fault that turns it red: the arm does not ask what the page has read.
func TestRefreshes_WatchSigns_WhatThePageReadBefore(t *testing.T) {
	const name = "watchsigns-before"
	for _, c := range []struct {
		what       string
		old, quiet bool // the page read that the answer may be old; it may be old now
		want       int
	}{
		{"read as old, and it is over", true, false, 1},
		{"read as old, and it still is", true, true, 0},
		{"read as current, and it still is", false, false, 0},
		{"read as current, and it is old now", false, true, 1},
	} {
		t.Run(c.what, func(t *testing.T) {
			setup819(t, name)
			k := widgetsKey819(t, name)
			put1324(t, k, name, `{"v":1}`)
			cache.Deps().Record(t.Context(), k, panelGVR, evictTestNS, name)
			cache.SetWatchQuietForTest(panelGVR, true)
			cache.SetWatchQuietForTest(panelGVR, c.quiet)
			held := cache.ContentDigest([]byte(`{"v":1}`))
			if c.old {
				held += ".old"
			}
			base := refreshServer(t)
			frames, cancel := openArmedStreamSub(t, base, sub1324([]string{name}, map[string]string{name: held}), []string{k})
			defer cancel()
			if got := drain1324(frames, time.Second); !slices.Equal(got, slices.Repeat([]string{k}, c.want)) {
				t.Fatalf("%d frames when the stream opens, want %d", len(got), c.want)
			}
		})
	}
}
