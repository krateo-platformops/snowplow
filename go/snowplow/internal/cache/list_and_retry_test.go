package cache

// list_and_retry_test.go — a stored full list that isn't renewed, and what is cut from it:
// where the mark that the list passes on (remarkCutsOf) meets the retries while a page is
// open (refresh_retry.go) and the answer that is only handed on (AdmitUnstored). With the
// rig of list_passes_its_mark_on_test.go; the clock of the retries is moved by hand.

import (
	"context"
	"sync/atomic"
	"testing"
)

// Nobody has the list itself on a page. Its refresh fails, and so does the one of the widget
// that it tells. The widget is on a page: it comes back when its own retry succeeds.
func TestListAndRetry_AWidgetOnAPageComesBackAfterItsListHasFailed(t *testing.T) {
	clock := retryEngineSetup(t)
	m, list, widget := oneMarkedList(t)
	page := SubscribeRefreshStream(map[string]struct{}{widget: {}})
	t.Cleanup(page.Unsub)
	var fails atomic.Bool
	m.r.handlersMu.Lock()
	real := m.r.handlers["widgets"]
	m.r.handlers["widgets"] = func(ctx context.Context, key string, in ResolvedKeyInputs) error {
		if fails.Load() {
			m.ran(key)
			return nil // nothing is stored
		}
		return real(ctx, key, in)
	}
	m.r.handlersMu.Unlock()

	m.cutFromTheMarkedList(list, widget)
	fails.Store(true)
	m.renew = func(context.Context, string) bool { return true }
	m.step()
	if _, _, ok := KnownStale(list); !ok || m.runs[list] != 1 {
		t.Fatalf("PRECONDITION: the list is known to be old: %v; refreshes %d, want 1", ok, m.runs[list])
	}
	if !InputsMovedSincePut(widget) {
		t.Fatal("RED: the list's refresh has failed, and the widget cut from it is not marked")
	}
	m.step()
	if _, _, ok := KnownStale(widget); !ok || m.runs[widget] != 2 || !m.old(widget) {
		t.Fatalf("PRECONDITION: the widget is known to be old: %v; refreshes %d, want 2; old content: %v", ok, m.runs[widget], m.old(widget))
	}

	fails.Store(false)
	m.renew = nil
	for range 3 { // the list's own retry ends, because no page shows it
		if _, ok := clock.FireNext(); !ok {
			break
		}
	}
	if m.old(widget) || m.runs[widget] != 3 {
		t.Errorf("RED: the widget has the old content: %v, after %d refreshes, want 3", m.old(widget), m.runs[widget])
	}
	if _, _, ok := KnownStale(widget); ok {
		t.Error("RED: the renewed widget still counts as old")
	}
}

// An answer that is stored is told when a list it was cut from moves on. One that is only
// handed to those who wait can't be: it isn't handed on then.
func TestListAndRetry_WhatIsHandedOnIsCutFromTheListAsItIs(t *testing.T) {
	for how, change := range map[string]func(m *markedListRig, list string){
		"unchanged": nil,
		"a new version": func(m *markedListRig, list string) {
			m.now[list].Add(1)
			gen := m.c.CaptureGen(list)
			m.c.putIfGen(WithL1KeyContext(context.Background(), list), list, m.list(list), gen)
		},
		"its refresh has failed": func(m *markedListRig, list string) {
			m.now[list].Add(1)
			terminalMark([]string{list})
			m.renew = func(context.Context, string) bool { return true }
			m.step()
			if _, _, ok := KnownStale(list); !ok {
				m.t.Fatal("PRECONDITION: the list must be known to be old")
			}
		},
		"gone": func(m *markedListRig, list string) { m.c.DeleteForTest(list) },
	} {
		t.Run(how, func(t *testing.T) {
			m, list, widget := oneMarkedList(t)
			ctx, sinks := WithChildPutGateSinks(WithL1KeyContext(context.Background(), widget))
			m.widget(ctx, widget)
			v := PutGateVerdict(sinks, "widgets")
			if len(LayeredSourcesSince(ctx, 0)) != 1 || !AdmitUnstored(ctx, v) {
				t.Fatal("PRECONDITION: the answer is cut from the stored list and may be handed on")
			}
			if change != nil {
				change(m, list)
			}
			if got, want := AdmitUnstored(ctx, v), change == nil; got != want {
				t.Errorf("RED: the answer is handed on: %v, want %v", got, want)
			}
		})
	}
}
