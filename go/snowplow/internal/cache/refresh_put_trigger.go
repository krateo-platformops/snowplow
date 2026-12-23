// refresh_put_trigger.go — #1883 (#1719 item 3): the accepted refresh Puts by the
// kind of object whose event asked for the refresh. Measurement only.
//
// snowplow_refresh_cycle_put_total says how many refreshes stored the bytes that
// were already there; nothing said WHAT kept asking for them. For run 35e it took
// 15 s samples of three other counters to find that most of them came from lists
// the bench's users may not read.
//
// EXACT AND CLOSED. Every accepted refresh Put is in exactly one row, so the rows
// add up to put_total. A refresh that several kinds asked for is in the
// "__several__" row, not in each of theirs; one with no trigger (a direct
// refresh, a keep-warm enqueue, a re-run after a failure that lost its trigger)
// is in "__none__". A named row is a kind this process watches, so the set is
// bounded by the watched set, as in snowplow_deps_dirty_mark_events_by_gvr_total;
// any other kind is "__other__". A row names a kind, never an object.

package cache

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	refreshTriggerNone    = "__none__"
	refreshTriggerSeveral = "__several__"
	refreshTriggerOther   = dmGVROther
)

// RefreshPutTriggerRow is one kind's accepted refresh Puts.
type RefreshPutTriggerRow struct {
	GVR       string `json:"gvr"`
	Identical uint64 `json:"identical"`
	Changed   uint64 `json:"changed"`
}

type refreshPutTriggerCell struct{ identical, changed atomic.Uint64 }

var (
	refreshPutTriggers sync.Map // schema.GroupVersionResource -> *refreshPutTriggerCell
	refreshPutNone     refreshPutTriggerCell
	refreshPutSeveral  refreshPutTriggerCell
	refreshPutOther    refreshPutTriggerCell
)

// refreshPutTriggerWatched answers "does this process watch gvr" once per new
// kind. A var so an arm can answer without a watcher.
var refreshPutTriggerWatched = globalWatches

func refreshPutTriggerCellFor(ctx context.Context) *refreshPutTriggerCell {
	gvr, ok := RefreshTriggerGVRFromContext(ctx)
	if !ok || gvr.Empty() {
		return &refreshPutNone
	}
	if set, several := ctx.Value(ctxKeyRefreshTriggerGVR).(refreshTriggerSet); several && len(set) > 1 {
		return &refreshPutSeveral
	}
	if c, ok := refreshPutTriggers.Load(gvr); ok {
		return c.(*refreshPutTriggerCell)
	}
	if !refreshPutTriggerWatched(gvr) {
		return &refreshPutOther
	}
	c, _ := refreshPutTriggers.LoadOrStore(gvr, new(refreshPutTriggerCell))
	return c.(*refreshPutTriggerCell)
}

// noteRefreshPutTrigger counts one accepted refresh Put under its trigger.
func noteRefreshPutTrigger(ctx context.Context, identical bool) {
	c := refreshPutTriggerCellFor(ctx)
	if identical {
		c.identical.Add(1)
		return
	}
	c.changed.Add(1)
}

// RefreshPutTriggerSnapshot returns every row, sorted by kind, the three closed
// rows last and always present. expvar (refresh_cycle.go) and OTLP both read it.
func RefreshPutTriggerSnapshot() []RefreshPutTriggerRow {
	var out []RefreshPutTriggerRow
	refreshPutTriggers.Range(func(k, v any) bool {
		c := v.(*refreshPutTriggerCell)
		out = append(out, RefreshPutTriggerRow{k.(schema.GroupVersionResource).String(), c.identical.Load(), c.changed.Load()})
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].GVR < out[j].GVR })
	for _, r := range []struct {
		name string
		c    *refreshPutTriggerCell
	}{{refreshTriggerNone, &refreshPutNone}, {refreshTriggerOther, &refreshPutOther}, {refreshTriggerSeveral, &refreshPutSeveral}} {
		out = append(out, RefreshPutTriggerRow{r.name, r.c.identical.Load(), r.c.changed.Load()})
	}
	return out
}

func resetRefreshPutTriggers() {
	refreshPutTriggers.Range(func(k, _ any) bool {
		refreshPutTriggers.Delete(k)
		return true
	})
	for _, c := range []*refreshPutTriggerCell{&refreshPutNone, &refreshPutSeveral, &refreshPutOther} {
		c.identical.Store(0)
		c.changed.Store(0)
	}
}

// SetRefreshPutTriggerWatchedForTest replaces the "is this kind watched" answer
// and returns the restore. TEST-ONLY.
func SetRefreshPutTriggerWatchedForTest(w func(schema.GroupVersionResource) bool) (restore func()) {
	old := refreshPutTriggerWatched
	refreshPutTriggerWatched = w
	return func() { refreshPutTriggerWatched = old }
}
