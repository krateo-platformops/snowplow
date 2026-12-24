//go:build unit

package cache

// issue1262_no_lasting_mark_test.go — #1262 on the REAL store: which key a declined
// refresh may mark "never refresh again". Only one whose cell stayed by its own contract
// (external-TTL). The two ways into the wrong mark, driven through the real refresher, are
// in dispatchers/issue1262_spared_cell_is_refreshed_test.go.

import (
	"context"
	"testing"
	"time"
)

func TestIssue1262_U1_OnlyACellKeptByItsContractIsMarked(t *testing.T) {
	third := PutVerdict{decision: PutDeclinePermanent, reason: PutReasonExternal, thirdPartyOnly: true}
	write := PutVerdict{decision: PutDeclinePermanent, reason: PutReasonDeclaredWrite}
	transient := PutVerdict{decision: PutDeclineTransient, reason: PutReasonStageError}
	extTTL := func(e *ResolvedEntry) { e.ExternalTTL = true; e.TTLOverride = 60 * time.Second }
	put := func(mut ...func(*ResolvedEntry)) func(*testing.T, *ResolvedCacheStore) {
		return func(t *testing.T, c *ResolvedCacheStore) { u1255Put(t, c, u1255Resolve("k"), "k", `{}`, mut...) }
	}
	none := func(*testing.T, *ResolvedCacheStore) {}
	for _, tc := range []struct {
		name            string
		before, during  func(*testing.T, *ResolvedCacheStore) // what is stored before the resolve begins, and while it runs
		v               PutVerdict
		inert           bool
		evicted, marked bool
	}{
		{name: "older cell", before: put(), during: none, v: third, evicted: true},
		{name: "newer cell stored meanwhile", before: put(), during: put(), v: third},
		{name: "no cell", before: none, during: none, v: third},
		{name: "external-TTL cell", before: put(extTTL), during: none, v: third, marked: true},
		{name: "external-TTL cell stored meanwhile", before: none, during: put(extTTL), v: third, marked: true},
		{name: "external-TTL cell, a declared write", before: put(extTTL), during: none, v: write, evicted: true},
		{name: "transient", before: put(extTTL), during: none, v: transient},
		{name: "inert", before: put(extTTL), during: none, v: third, inert: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := u1255Store(t)
			resetRefreshTerminalForTest()
			t.Cleanup(resetRefreshTerminalForTest)
			tc.before(t, c)
			u1255Change()
			ctx := u1255Resolve("k")
			if tc.inert {
				ctx = WithInert(ctx)
			}
			tc.during(t, c)
			had := c.Has("k")
			evicted, suppressed := c.DeclineRefresh(ctx, tc.v, "k")
			_, marked := RefreshSuppressedReason("k")
			if evicted != tc.evicted || c.Has("k") != (had && !tc.evicted) {
				t.Errorf("evicted=%v resident=%v, want evicted=%v", evicted, c.Has("k"), tc.evicted)
			}
			if suppressed != tc.marked || marked != tc.marked {
				t.Errorf("RED #1262: suppressed=%v and the mark is there=%v, want %v", suppressed, marked, tc.marked)
			}
			if n := refreshDeclineNotedTotal.Load(); n != 1 {
				t.Errorf("one decline was counted %d times", n)
			}
		})
	}
}

// The guard spares a body only until something changes: then the same decline evicts it.
// So a page that stays unstorable is not refreshed over and over.
func TestIssue1262_U2_TheNextChangeEndsTheSparing(t *testing.T) {
	c := u1255Store(t)
	resetRefreshTerminalForTest()
	t.Cleanup(resetRefreshTerminalForTest)
	v := PutVerdict{decision: PutDeclinePermanent, reason: PutReasonExternal}
	u1255Put(t, c, u1255Resolve("k"), "k", `{}`)
	for range 3 {
		if evicted, marked := c.DeclineRefresh(u1255Resolve("k"), v, "k"); evicted || marked {
			t.Fatalf("PRECONDITION: nothing changed since the body: evicted=%v marked=%v", evicted, marked)
		}
	}
	Deps().bumpCoordinateGen(g383Dep, "ns", "somebody-else") // any object tracked as a dependency
	if evicted, _ := c.DeclineRefresh(WithL1KeyContext(context.Background(), "k"), v, "k"); !evicted || c.Has("k") {
		t.Fatal("RED #1262: a change came and the body is still spared")
	}
}

// A plain write (a boot seed, an external-TTL page) takes the place of a cell just judged
// and marked. The mark is made under the store lock, so the write must clear it there too:
// cleared before, it would come back and stay on the new cell.
func TestIssue1262_U3_APlainWriteClearsTheMarkOfTheCellItReplaces(t *testing.T) {
	c := u1255Store(t)
	resetRefreshTerminalForTest()
	t.Cleanup(resetRefreshTerminalForTest)
	in := &ResolvedKeyInputs{CacheEntryClass: "widgets", Name: "k"}
	c.put("k", &ResolvedEntry{RawJSON: []byte(`{"old":1}`), Inputs: in})
	NoteRefreshDecline("k", "external_touched", true)

	c.mu.Lock() // the refresher is judging the old cell
	done := make(chan bool, 1)
	go func() { done <- c.put("k", &ResolvedEntry{RawJSON: []byte(`{"new":1}`), Inputs: in}) }()
	for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if _, marked := RefreshSuppressedReason("k"); !marked {
			break // cleared without the lock: the fault
		}
	}
	NoteRefreshDecline("k", "external_touched", true)
	c.mu.Unlock()
	select {
	case stored := <-done:
		if !stored {
			t.Fatal("PRECONDITION: the write was refused")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("PRECONDITION: the write never ended")
	}
	if why, marked := RefreshSuppressedReason("k"); marked {
		t.Fatalf("RED #1262: the new cell carries the mark of the one it replaced (%s)", why)
	}
}
