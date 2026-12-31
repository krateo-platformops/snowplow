package handlers

// refreshes_watch_signs_parts_test.go: what an open page is told of the signs of a watch
// (refreshes_watch_signs_test.go), when it named its parts itself: a note goes out under the
// name the page sent, follows the part to another key, and reaches a stream that was opened
// before snowplow could derive any key. With the real clock.
//
// Faults that turn it red: the note says the derived key; the notes begin before the stream
// has its keys; they stay with the key of before; the page is told again what it has just read.

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// Two types without a watch of their own. The answers are made from the first; the second
// only wakes the stream, which looks at everything then.
var (
	signsUsedGVR = schema.GroupVersionResource{Group: "signs.krateo.io", Version: "v1", Resource: "used"}
	signsWakeGVR = schema.GroupVersionResource{Group: "signs.krateo.io", Version: "v1", Resource: "wakes"}
)

// turnsQuietIn has gvr turn quiet that long from now.
func turnsQuietIn(gvr schema.GroupVersionResource, d time.Duration) {
	cache.SetWatchLastSignForTest(gvr, 75*time.Second-d)
}

func TestRefreshes_WatchSigns_APartWithANameOfItsOwn(t *testing.T) {
	const w = "signs-named"
	name := strings.Repeat("0a", 32)
	for _, waits := range []bool{false, true} {
		what := "snowplow has started"
		if waits {
			what = "opened too early"
		}
		t.Run(what, func(t *testing.T) {
			setupKeys(t, w)
			k := widgetsKey819(t, w)
			put1324(t, k, w, servedNow)
			cache.Deps().Record(t.Context(), k, signsUsedGVR, evictTestNS, w)
			base := refreshServer(t)
			armed := []string{k}
			if waits {
				cache.PublishRBACSnapshotForTest(nil)
				armed = nil
			}
			const quiet = 6 * time.Second // time enough to open the stream on a busy machine
			const wakes = 12 * time.Second
			begin := time.Now()
			turnsQuietIn(signsUsedGVR, quiet)
			turnsQuietIn(signsWakeGVR, wakes)
			frames, cancel := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{
				"key": name, "held": cache.ContentDigest([]byte(servedNow)),
			}}), armed)
			defer cancel()
			framesAre(t, frames, "the stream opens")
			if waits {
				cache.RebuildRBACSnapshotForTest(cache.Global())
				framesAre(t, frames, "it has its key")
				armedOn(t, "it has its key", k)
			}
			time.Sleep(time.Until(begin.Add(quiet)))
			framesSay(t, frames, "nothing is heard of a type of the answer", name+" "+k)
			turnsQuietIn(signsUsedGVR, 75*time.Second)
			cache.SetWatchQuietForTest(signsUsedGVR, false)
			time.Sleep(time.Until(begin.Add(wakes)))
			framesSay(t, frames, "it is heard again", name+" "+k)
			cancel()
			awaitUnarmed1324(t, k)
		})
	}
}

func TestRefreshes_WatchSigns_APartThatMovesToAnotherKey(t *testing.T) {
	const w = "signs-moves"
	dyn := setupKeys(t, w)
	k, name := widgetsKey819(t, w), strings.Repeat("0a", 32)
	put1324(t, k, w, servedNow)
	cache.Deps().Record(t.Context(), k, signsUsedGVR, evictTestNS, w)
	cache.SetWatchQuietForTest(signsUsedGVR, true)
	const wakes = 12 * time.Second
	begin := time.Now()
	turnsQuietIn(signsWakeGVR, wakes)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(servedNow)) + ".old",
	}}), []string{k})
	defer cancel()
	framesAre(t, frames, "the stream opens, and the page has read that its answer may be old")

	now := moveClass(t, dyn, k, w, "devs-moves")
	cache.Deps().Record(t.Context(), now, signsUsedGVR, evictTestNS, w)
	saysNow(t, "the key has changed", heard(t, frames, "the key has changed", name), now)
	if time.Since(begin) > wakes-500*time.Millisecond {
		t.Fatal("HARNESS: the change of the key took too long")
	}
	time.Sleep(time.Until(begin.Add(wakes + 100*time.Millisecond)))
	framesAre(t, frames, "the stream looks again, and the page has read all of it")

	// No other moment is known, so the end is told at a heartbeat.
	cache.SetWatchQuietForTest(signsUsedGVR, false)
	f, ok := awaitFrame(t, frames, refreshHeartbeatInterval+5*time.Second)
	if !ok || f.key != name || f.on != now {
		t.Fatalf("RED: the end is told with %q on %q (%v), want %q on %q", f.key, f.on, ok, name, now)
	}
	framesAre(t, frames, "just after the end")
}
