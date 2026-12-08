//go:build unit

package cache

// put_verdict_1699_evict_test.go — #1699 R5, on the #1255 fixtures (unit tag).

import "testing"

func TestIssue1699_R5_ReadsClockEvictsAnExternalTTLCell(t *testing.T) {
	g := freshSinks(nil, nil, nil)
	g.External.BumpThirdParty()
	ctl := PutGateVerdict(g, "widgets")
	g.External.MarkReadsClock()
	clock := PutGateVerdict(g, "widgets")

	// control: a third-party external decline of an external-TTL cell keeps it, its
	// own opt-in stores exactly that resolve
	c := u1255Store(t)
	u1255Put(t, c, u1255Resolve("k"), "k", `{"v":1}`, func(e *ResolvedEntry) { e.ExternalTTL = true })
	u1255Change()
	if c.EvictOnPermanentDecline(u1255Resolve("k"), ctl, "k") || !c.Has("k") {
		t.Fatal("control: an external decline evicted an external-TTL cell its own opt-in stores")
	}
	// a reads_clock decline proves the key unstorable whatever the opt-in: evicted
	if !c.EvictOnPermanentDecline(u1255Resolve("k"), clock, "k") || c.Has("k") {
		t.Fatal("#1699 RED: a reads_clock decline kept an external-TTL cell (its frozen now would be served until the TTL)")
	}
}
