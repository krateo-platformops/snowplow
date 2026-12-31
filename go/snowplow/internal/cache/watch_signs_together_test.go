// watch_signs_together_test.go: what the periodic signs of one type cannot say. A list that is
// streamed anew is not in the store before it is whole, and types that have never sent a
// periodic sign are judged by their open watches (watch_signs.go). Each arm names the faults that turn
// it red.
package cache

import (
	"context"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
)

// quiet reports whether gvr itself is quiet now. An answer may be old for another reason
// too: every answer depends on the rights types.
func (f *signFix) quiet(gvr schema.GroupVersionResource) bool {
	_, q := f.rw.signs.watchSignsAt().quiet.gvrs[gvr]
	return q
}

func (f *signFix) wantQuiet(what string, gvr schema.GroupVersionResource, want bool) {
	f.t.Helper()
	if got := f.quiet(gvr); got != want {
		f.t.Fatalf("%s: %s is quiet = %v, want %v", what, gvr.Resource, got, want)
	}
}

func (f *signFix) awaitHeard(what string, gvr schema.GroupVersionResource) {
	f.t.Helper()
	f.waitFor(what, func() bool { return !f.quiet(gvr) })
}

// nothingAnswers is what client-go gives for a watch when every try to connect was cut off.
func nothingAnswers(bool) watch.Interface { return watch.NewEmptyWatch() }

// watches are the newest watch of gvr that was really opened, and whether one is open now.
func (f *signFix) watches(gvr schema.GroupVersionResource) (newest *watch.FakeWatcher, behindList, open bool) {
	f.mu.Lock()
	newest = f.newest[gvr]
	f.mu.Unlock()
	b := f.rw.signs
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.live[gvr]
	return newest, s != nil && s.filled, s != nil && s.watch != nil
}

// cutOff cuts the connection of types, without any that of all: their watches end, and
// every new one is over at once.
func (f *signFix) cutOff(types ...schema.GroupVersionResource) {
	f.t.Helper()
	if len(types) == 0 {
		types = append([]schema.GroupVersionResource{f.gvr}, RBACResourceTypes...)
	}
	for _, gvr := range types {
		if _, cut := f.answer.Load(gvr); !cut {
			f.waitFor("the watch of "+gvr.Resource, func() bool { _, _, open := f.watches(gvr); return open })
			f.answer.Store(gvr, nothingAnswers)
			w, _, _ := f.watches(gvr)
			w.Stop()
		}
		f.waitFor("the watch of "+gvr.Resource+" to be over", func() bool { _, behind, open := f.watches(gvr); return behind && !open })
	}
}

// openAgain ends what cutOff did to types, and returns once their new watches are open.
// After several tries that came to nothing client-go waits for up to a minute before the next.
func (f *signFix) openAgain(types ...schema.GroupVersionResource) {
	f.t.Helper()
	for _, gvr := range types {
		before, _, _ := f.watches(gvr)
		f.answer.Delete(gvr)
		f.waitUpTo(90*time.Second, "the new watch of "+gvr.Resource, func() bool { w, _, open := f.watches(gvr); return open && w != before })
	}
}

// allSilent cuts every connection, and 76 s pass.
func (f *signFix) allSilent() {
	f.t.Helper()
	f.cutOff()
	f.silent(76 * time.Second)
	f.want("76 s without a sign of any type", true, true)
	f.wantQuiet("76 s without a sign of any type", f.gvr, true)
}

// startList has the API server end the type's watch so that the list is streamed anew, and
// returns once that stream is open; hold: its end does not come by itself.
func (f *signFix) startList(hold bool) {
	f.t.Helper()
	if hold {
		f.holdEnd.Store(f.gvr, true)
	} else {
		f.holdEnd.Delete(f.gvr)
	}
	had, asked := f.watcherCount(), f.streamed.Load()
	f.watcher(had-1).Action(watch.Error, &metav1.Status{Status: metav1.StatusFailure, Code: 410, Reason: metav1.StatusReasonExpired})
	f.waitFor("the list to be streamed anew", func() bool { return f.watcherCount() > had && f.streamed.Load() > asked })
}

// 14. While a list is streamed anew, reads get what was there before it, however much comes.
// Faults: the opening of such a watch is a sign; an object of the list is one; the bookmark
// at its end is none.
func TestWatchSigns_14_AListStreamedAnew(t *testing.T) {
	setup := func(t *testing.T) *signFix {
		clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, true)
		f := newSignFix(t)
		if f.streamed.Load() == 0 {
			t.Fatal("setup: the first list was not streamed")
		}
		f.sign("5000")
		f.storeAt("5000")
		f.clusterSet(swapObj(f.gvr, "a", "5001", "two")) // only a list brings it
		return f
	}
	oldStore := func(t *testing.T, f *signFix) {
		t.Helper()
		if o, ok := f.storeObj(swapKey("a")); !ok || rvOf(o) != "1" {
			t.Fatalf("setup: the store has the new list already (%v)", ok)
		}
	}
	over := func(f *signFix) {
		f.t.Helper()
		f.push(watch.Bookmark, signBookmark(f.gvr, "6000", true))
		f.storeHas("5001")
		f.stays("the list is in, and this type sends periodic signs: its next one is waited for")
		f.sign("6001")
		f.ends("the periodic sign to end it")
	}

	t.Run("cut again and again", func(t *testing.T) {
		f := setup(t)
		f.startList(true)
		for range 4 {
			f.advance(20 * time.Second)
			had := f.watcherCount()
			f.watcher(had - 1).Stop()
			f.waitFor("the next try", func() bool { return f.watcherCount() > had })
		}
		oldStore(t, f)
		f.want("80 s in which the list was begun five times", true, false)
		over(f)
	})
	t.Run("a list that takes three minutes", func(t *testing.T) {
		f := setup(t)
		f.startList(true)
		for i := range 18 {
			f.advance(10 * time.Second)
			f.push(watch.Added, swapObj(f.gvr, "big"+strconv.Itoa(i), strconv.Itoa(100+i), "v"))
			if i >= 7 {
				f.want("more than 75 s of a list", true, false)
			}
		}
		oldStore(t, f)
		over(f)
	})
	t.Run("a list that takes 20 s", func(t *testing.T) {
		f := setup(t)
		f.startList(true)
		f.advance(20 * time.Second)
		f.push(watch.Bookmark, signBookmark(f.gvr, "6000", true))
		f.storeHas("5001")
		f.advance(74 * time.Second)
		f.want("74 s after the end of the list", false, false)
		f.advance(2 * time.Second)
		f.want("76 s after the end of the list", true, false)
	})
	// The end of the list is a sign of its own, not only the opening of what follows it.
	t.Run("its watch is cut soon after the list", func(t *testing.T) {
		f := setup(t)
		f.advance(50 * time.Second)
		f.startList(false)
		f.storeHas("5001")
		f.advance(40 * time.Second)
		f.cutOff(f.gvr)
		f.want("40 s after the end of the list, 90 s after the sign before", false, false)
		f.advance(36 * time.Second)
		f.want("76 s after the end of the list", true, false)
	})
}

// 15. A type without an open watch is not taken for current when its own last sign is too long
// ago, also before the first periodic sign. Faults: only types that send signs are judged; the
// time is counted from another moment; a sign of one type counts for another.
func TestWatchSigns_15_NothingFromAnyType(t *testing.T) {
	const turns = watchQuietLimit + 1
	t.Run("cut off 2 s after the start", func(t *testing.T) {
		f := newSignFix(t)
		n := NewWatchSignNotes(map[string]struct{}{signOwnKey: {}, signOtherKey: {}}, map[string]struct{}{})
		due := func(what string, want ...string) {
			t.Helper()
			if got := n.Due(); !slices.Equal(got, want) {
				t.Fatalf("%s: the page is told to read %v, want %v", what, got, want)
			}
		}
		f.silent(2 * time.Second)
		due("2 s after the start")
		if w := n.Wait(); w != turns-2*time.Second {
			t.Fatalf("the next moment is %v away, want %v", w, turns-2*time.Second)
		}
		f.cutOff()
		f.silent(73 * time.Second)
		f.want("75 s after the start", false, false)
		due("75 s after the start")
		f.silent(1)
		due("the moment", signOtherKey, signOwnKey)
		f.want("the moment", true, true)
		due("just after it")
	})
	// The same answer for hours, in a cluster where the type itself never says anything.
	t.Run("one type that never gives a sign", func(t *testing.T) {
		f := newSignFix(t)
		for i := range 300 {
			f.silent(time.Minute)
			f.besideHeard()
			f.want("minute "+strconv.Itoa(i+1), false, false)
		}
	})
	// The API server was away in the first minute, and the others are back long before this one.
	// Fault: a sign of one type counts for another.
	t.Run("one type that has no watch while others are heard", func(t *testing.T) {
		f := newSignFix(t)
		f.cutOff(f.gvr)
		f.advance(watchQuietLimit)
		f.want("75 s after its first try", false, false)
		f.advance(1)
		f.want("later than 75 s after its first try", true, false)
		for i := range 10 {
			f.advance(time.Minute)
			f.want("minute "+strconv.Itoa(i+1)+" after that", true, false)
		}
		f.openAgain(f.gvr)
		f.change("5001", "two")
		f.ends("its own event to end it")
	})
	// Fault: a type whose first list still runs is judged too.
	t.Run("a slow first list", func(t *testing.T) {
		clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, true)
		slow := schema.GroupVersionResource{Group: "slow.krateo.io", Version: "v1", Resource: "slows"}
		f := newSignFix(t, withExtraGVR(slow))
		f.holdEnd.Store(slow, true)
		f.rw.EnsureResourceType(slow)
		f.waitFor("the first list to begin", func() bool {
			f.mu.Lock()
			defer f.mu.Unlock()
			return f.newest[slow] != nil
		})
		f.allSilent()
		f.wantQuiet("its first list still runs, so nothing is read from its store", slow, false)
		f.pushOn(slow, watch.Bookmark, signBookmark(slow, "6000", true))
		f.wantQuiet("its list has just ended", slow, false)
		f.cutOff(slow)
		f.silent(76 * time.Second)
		f.wantQuiet("76 s after the end of its list", slow, true)
	})
	// Faults: the time of the first lists counts; it runs only once a watch was opened.
	t.Run("the first lists and the first try", func(t *testing.T) {
		base, offset := time.Now(), new(atomic.Int64)
		t.Cleanup(SetWatchSignsClockForTest(func() time.Time { return base.Add(time.Duration(offset.Load())) }))
		b := newWatchSignBook()
		one, two := schema.GroupVersionResource{Resource: "one"}, schema.GroupVersionResource{Resource: "two"}
		for _, gvr := range []schema.GroupVersionResource{one, two} {
			b.live[gvr] = &watchSigns{gvr: gvr, book: b}
		}
		quiet := func(what string, want int) {
			t.Helper()
			if got := len(b.watchSignsAt().quiet.gvrs); got != want {
				t.Fatalf("%s: %d types are quiet, want %d", what, got, want)
			}
		}
		offset.Add(int64(10 * time.Minute))
		quiet("ten minutes of first lists", 0)
		if next := b.watchSignsAt().next; next != math.MaxInt64 {
			t.Fatal("no type can turn quiet, and a moment for it is known")
		}
		b.live[one].tried() // and the API server does not answer
		offset.Add(int64(watchQuietLimit))
		quiet("75 s after the first try", 0)
		offset.Add(1)
		quiet("later than 75 s after the first try", 1)
		b.live[two].tried()
		quiet("another list has just ended", 1)
		offset.Add(int64(watchQuietLimit) + 1)
		quiet("later than 75 s after the first try behind that one", 2)
	})
}

// 16. Such a silence ends for each type by an event of its own, or when its own watch has been
// open for so long that a dead connection would have been closed.
func TestWatchSigns_16_TheEndWithoutAPeriodicSign(t *testing.T) {
	rights := func(f *signFix, what string, want bool) {
		f.t.Helper()
		for _, gvr := range RBACResourceTypes {
			f.wantQuiet(what, gvr, want)
		}
	}
	// Faults: an event of its own ends nothing; it ends before the event has been told.
	t.Run("an event", func(t *testing.T) {
		f := newSignFix(t)
		f.allSilent()
		f.openAgain(f.gvr)
		before := DepGenEpochNow()
		release := make(chan struct{})
		var once sync.Once
		let := func() { once.Do(func() { close(release) }) }
		f.rec.setBlock(func(e swapEvent) {
			if e.rv == "5001" {
				<-release
			}
		})
		t.Cleanup(let)
		f.change("5001", "two")
		f.change("5002", "three")
		for range 50 {
			f.wantQuiet("a listener has not been told of the event", f.gvr, true)
			time.Sleep(time.Millisecond)
		}
		let()
		f.awaitHeard("its own event to end it", f.gvr)
		if !Deps().keyDepsMovedSince(signOwnKey, before) {
			t.Fatal("it ended before the marks of the event were set")
		}
		rights(f, "nothing has come of the rights", true)
		f.want("nothing has come of the rights", true, true)
	})
	// The order that made "an event" fail once: the first watch of another type is opened only
	// when all are quiet already. Fault: the opening ends it.
	t.Run("the first watch of another type comes late", func(t *testing.T) {
		f := newOpenFix(t)
		other := &watchSigns{gvr: schema.GroupVersionResource{Resource: "late"}, book: f.book}
		f.book.live[other.gvr] = other
		w, err := f.open(watch.NewEmptyWatch(), nil)
		if err != nil {
			t.Fatal(err)
		}
		f.toItsEnd(w)
		other.tried() // and the answer is still on its way
		f.pass(76 * time.Second)
		both := func(what string) {
			t.Helper()
			f.want(what, true)
			if _, q := f.book.watchSignsAt().quiet.gvrs[other.gvr]; !q {
				t.Fatalf("%s: the other type is not quiet", what)
			}
		}
		both("76 s without a sign of any type")
		late, err := listenTo(other, watch.NewFake(), nil, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(late.Stop)
		both("the first watch of the other type has just been opened")
	})
	// Faults: an opened watch ends it at once; it ends nothing, however long it is open; the
	// time runs from the watch of before; one type's watch ends it for all.
	t.Run("a watch that is opened and stays open", func(t *testing.T) {
		f := newSignFix(t)
		f.allSilent()
		turn := WatchSignTurn()
		f.advance(200 * time.Second)
		f.openAgain(f.gvr)
		for range 50 {
			f.wantQuiet("its watch was opened, and what was missed is still to come", f.gvr, true)
			time.Sleep(time.Millisecond)
		}
		f.advance(40 * time.Second)
		f.cutOff(f.gvr)
		f.advance(40 * time.Second)
		f.openAgain(f.gvr)
		f.advance(75 * time.Second)
		f.wantQuiet("its watch is open for 75 s without a break", f.gvr, true)
		f.advance(1)
		f.wantQuiet("its watch is open for longer than 75 s", f.gvr, false)
		rights(f, "the watches of the rights were not opened again", true)
		f.openAgain(RBACResourceTypes...)
		f.advance(76 * time.Second)
		f.ends("the new watches of the rights to end it")
		if !MayBeOld(signOwnKey, turn) {
			t.Fatal("an answer that was begun during the silence is said to be current")
		}
	})
	// Fault: a type that has sent a periodic sign is still judged by its open watch.
	t.Run("a periodic sign", func(t *testing.T) {
		f := newSignFix(t)
		f.allSilent()
		f.openAgain(f.gvr)
		f.sign("5000")
		f.awaitHeard("its periodic sign to end it", f.gvr)
		f.advance(76 * time.Second)
		f.wantQuiet("76 s after its only periodic sign", f.gvr, true)
		f.advance(76 * time.Second)
		f.wantQuiet("others are heard, and it has not sent the next one", f.gvr, true)
		f.sign("5001")
		f.awaitHeard("the next one to end it", f.gvr)
	})
	// Fault: a type without a watch is taken for one on which nothing happens.
	t.Run("its watch is not opened again", func(t *testing.T) {
		f := newSignFix(t)
		f.allSilent()
		f.openAgain(RBACResourceTypes...)
		f.advance(10 * time.Minute)
		for _, gvr := range RBACResourceTypes {
			f.awaitHeard("their open watches to end it for the rights", gvr)
		}
		f.wantQuiet("it has no watch, however long others are heard", f.gvr, true)
		f.openAgain(f.gvr)
		f.wantQuiet("its watch has just been opened", f.gvr, true)
		f.change("5001", "two")
		f.awaitHeard("its own event to end it", f.gvr)
	})
	// The new watch begins at a position the API server no longer has. Faults: the opening ends
	// it; a watch that has given an error counts as open.
	t.Run("a watch that only says 410", func(t *testing.T) {
		f := newSignFix(t)
		f.allSilent()
		var told atomic.Int64
		f.answer.Store(f.gvr, func(bool) watch.Interface { told.Add(1); return saysExpired() })
		f.waitFor("two such watches", func() bool { return told.Load() >= 2 })
		f.waitFor("the last one to be over", func() bool { _, _, open := f.watches(f.gvr); return !open })
		f.wantQuiet("the list is not in yet", f.gvr, true)
		f.advance(10 * time.Minute)
		f.wantQuiet("others are heard for ten minutes", f.gvr, true)
		f.openAgain(f.gvr)
		f.wantQuiet("its watch has just been opened", f.gvr, true)
		f.advance(76 * time.Second)
		f.awaitHeard("its watch, open for 76 s, to end it", f.gvr)
	})
	// Fault: the bookmark that ends a list is no sign.
	t.Run("a list that is streamed anew", func(t *testing.T) {
		clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.WatchListClient, true)
		f := newSignFix(t)
		f.allSilent()
		f.answer.Store(f.gvr, func(streams bool) watch.Interface {
			if streams {
				return nil
			}
			return watch.NewEmptyWatch()
		})
		f.awaitHeard("the end of the list to end it", f.gvr)
		rights(f, "nothing has come of the rights", true)
	})
	// A marker that is lost with its watch. Fault: it is waited for for good.
	t.Run("the marker is lost", func(t *testing.T) {
		f := newSignFix(t)
		f.allSilent()
		f.openAgain(f.gvr)
		s := f.signs()
		s.heard(watch.Event{Type: watch.Modified, Object: swapObj(f.gvr, "a", "5001", "v")}) // and nothing is sent behind it
		f.advance(76 * time.Second)
		f.wantQuiet("the marker is still waited for", f.gvr, true)
		f.cutOff(f.gvr)
		f.advance(time.Second)
		f.openAgain(f.gvr)
		f.change("5002", "two")
		f.awaitHeard("an event on the next watch to end it", f.gvr)
	})
	// Fault: a second copy does not take over how the silence ends.
	t.Run("a second copy", func(t *testing.T) {
		f := newSignFix(t)
		f.allSilent()
		f.openAgain(f.gvr)
		had := f.watcherCount()
		f.request(reasonSchema)
		f.awaitSwaps(1)
		f.waitFor("the new copy's watch", func() bool { _, _, open := f.watches(f.gvr); return open && f.watcherCount() > had })
		f.wantQuiet("the new copy has not sent a sign", f.gvr, true)
		f.change("7001", "two")
		f.awaitHeard("an event on the new copy to end it", f.gvr)
	})
	// An answer made for one request says the same.
	t.Run("a computed answer", func(t *testing.T) {
		f := newSignFix(t)
		ctx := WithL1KeyContextFromEpoch(context.Background(), "watch-signs-c3", DepGenEpochNow(), DepKey{GVR: f.gvr, Namespace: swapNS, Name: "a"})
		if ResolvedMayBeOld(ctx, WatchSignTurn()) {
			t.Fatal("nothing is quiet and a computed answer may be old")
		}
		f.allSilent()
		if !ResolvedMayBeOld(ctx, WatchSignTurn()) {
			t.Fatal("a computed answer is said to be current")
		}
	})
}

// 6c. A part of the page has another key now, and the page is told to read it again. What it
// reads then says itself whether it may be old. Faults: the page is told once more; what was
// known of the key of before stays.
func TestWatchSigns_6c_APartThatMovesToAnotherKey(t *testing.T) {
	const moved = "watch-signs-moved"
	setup := func(t *testing.T) (f *signFix, n *WatchSignNotes, move func()) {
		f = newSignFix(t)
		Deps().Record(context.Background(), moved, f.gvr, swapNS, "a")
		f.goQuiet()
		keys := map[string]struct{}{signOwnKey: {}}
		n = NewWatchSignNotes(keys, map[string]struct{}{signOwnKey: {}})
		return f, n, func() {
			delete(keys, signOwnKey)
			keys[moved] = struct{}{}
			n.Move([]string{moved}, []string{signOwnKey})
		}
	}
	due := func(t *testing.T, n *WatchSignNotes, what string, want ...string) {
		t.Helper()
		if got := n.Due(); !slices.Equal(got, want) {
			t.Fatalf("%s: the page is told to read %v, want %v", what, got, want)
		}
	}
	t.Run("during a silence", func(t *testing.T) {
		f, n, move := setup(t)
		due(t, n, "the page knows it")
		move()
		due(t, n, "it has read the part under its new key")
		if len(n.told) != 1 {
			t.Fatalf("known of %d keys, want one", len(n.told))
		}
		f.sign("5002")
		f.ends("the sign to end it")
		due(t, n, "it is over", moved)
		due(t, n, "the next look")
	})
	t.Run("just after a silence", func(t *testing.T) {
		f, n, move := setup(t)
		f.sign("5002")
		f.ends("the sign to end it")
		move()
		due(t, n, "it has read the part since the end")
		f.advance(76 * time.Second)
		due(t, n, "the next silence", moved)
	})
}
