//go:build unit || integration

package cache_test

// provisional_awaits_1787_test.go — #1787, arm A: cache.AwaitsServable is the
// informer pivot's fall-through reason (on the resolve's ctx) plus the REAL
// watcher. Under the not-synced reason a registered informer is awaited whether
// or not it has turned servable since: the pivot decided before the dial, and
// the informer's first LIST and that dial run side by side. The not-servable
// reason (an informer that has synced; a servable informer's failed marshal)
// is never awaited: the events of a synced informer reach the cells. A type
// with no informer, a read the pivot declined for any other reason, a ctx that
// is not a resolve's and a process with no watcher are never awaited.

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestIssue1787_A_AwaitsServableFollowsThePivotsReasonAndTheWatcher(t *testing.T) {
	gate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	// The type's LIST is held: its informer is registered and not synced.
	rw, _ := w796Watcher(t, func(int64) (bool, runtime.Object, error) {
		select {
		case <-gate:
		case <-time.After(60 * time.Second):
		}
		return false, nil, nil // the fake's empty list
	})
	t.Cleanup(release) // before the watcher's Stop
	prev := cache.Global()
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(prev) })

	cold := w796GVR()
	none := schema.GroupVersionResource{Group: "g1787.example.io", Version: "v1", Resource: "nones"}
	if !rw.IsRegistered(cold) || rw.IsServable(cold) || rw.IsRegistered(none) {
		t.Fatal("PRE: one type registered and not servable, one with no informer")
	}
	resolve := cache.WithFallthroughScope(context.Background(), cache.ScopeCallRestactions)
	with := func(r cache.FallthroughReason) context.Context { return cache.WithFallthroughReason(resolve, r) }
	if cache.FallthroughReasonOf(with(cache.ReasonInformerNotSynced)) != cache.ReasonInformerNotSynced {
		t.Fatal("PRE: the resolve's ctx must carry the reason")
	}

	if !cache.AwaitsServable(with(cache.ReasonInformerNotSynced), cold) {
		t.Error("A RED: a registered informer that has not delivered its first LIST is not awaited")
	}
	for _, r := range []cache.FallthroughReason{cache.ReasonInformerNotSynced, cache.ReasonInformerNotServable} {
		if cache.AwaitsServable(with(r), none) {
			t.Errorf("A RED: a type with no informer is awaited under %s: nothing will ever say it is servable", r)
		}
	}
	// The pivot's other servability reason is an informer that HAS synced (its
	// type not confirmed, its watch broken): its events reach the cells, so
	// what is stored for it can be invalidated and it is not awaited (FV-F).
	if cache.AwaitsServable(with(cache.ReasonInformerNotServable), cold) {
		t.Error("A RED: a not-servable fall-through is awaited: only an informer that has not delivered its first LIST is")
	}
	for _, r := range []cache.FallthroughReason{cache.ReasonInformerListQuery, cache.ReasonInformerRepresentation,
		cache.ReasonInformerSubresource, cache.ReasonInformerWriteVerb, cache.ReasonInformerSensitive,
		cache.ReasonGetMissLetApiserver404, cache.ReasonInformerRBACDeny, cache.ReasonInformerUnparseable} {
		if cache.AwaitsServable(with(r), cold) {
			t.Errorf("A RED: a read the pivot declined for %q is awaited: the informer would not answer it once servable", r)
		}
	}
	if cache.AwaitsServable(resolve, cold) {
		t.Error("A RED: awaited with no fall-through reason")
	}
	// A ctx that is not a resolve's carries no reason.
	if cache.AwaitsServable(cache.WithFallthroughReason(context.Background(), cache.ReasonInformerNotSynced), cold) {
		t.Error("A RED: awaited without a resolve scope")
	}

	release()
	deadline := time.Now().Add(15 * time.Second)
	for !rw.IsServable(cold) {
		if time.Now().After(deadline) {
			t.Fatal("the type did not become servable after the release")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !cache.AwaitsServable(with(cache.ReasonInformerNotSynced), cold) {
		t.Error("A RED: the pivot's not-synced decision was withdrawn because the type turned servable while the dial was in flight")
	}

	cache.SetGlobal(nil)
	if cache.AwaitsServable(with(cache.ReasonInformerNotSynced), cold) {
		t.Error("A RED: awaited without a watcher to see the transition")
	}
}
