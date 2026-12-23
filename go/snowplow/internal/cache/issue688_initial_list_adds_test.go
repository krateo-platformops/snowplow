// issue688_initial_list_adds_test.go — #688: an initial-LIST ADD that the
// handler receives AFTER the store-level syncCh has closed must not be
// treated as a live event.
//
// THE MECHANISM. syncCh[gvr] is closed by waitInformerSync polling the
// INFORMER's HasSynced, which flips once the initial LIST has been popped
// into the store. client-go hands each registered handler its notifications
// through that handler's own processorListener goroutine, so the handler can
// still be working through the initial replay after the store is synced.
// addEventPostSync reads "syncCh closed" as "post-sync", so such a replayed
// ADD used to be propagated as live: it stamped the per-GVR freshness clock
// (#655's "lastEventAgeSeconds = 8e-06 with no event ever delivered") and
// dirty-marked the dependents of an object that had not changed — at boot
// and again on every relist.
//
// WHAT THIS ARM DRIVES. A real ResourceWatcher over a fake dynamic client
// seeded with initialObjects objects; the real informer lists, syncs and
// delivers. The only thing the arm controls is TIMING: depAddDeliveryHookForTest
// holds every ADD delivery until syncCh has closed — the processorListener
// lag that CPU contention and a large initial LIST produce in production,
// made certain instead of probable. Nothing about the gate is simulated.
//
// Assertions are on the side effects themselves: the freshness stamp, the
// propagated-ADD and submitted-event counters, and the dep tracker's
// dirty-marks on a registered list dependent. A live ADD after the replay
// must still produce all of them, so the arm cannot pass by dropping
// everything.
//
// #1787 — a registration does mark the type's dependents once, when the type is first
// watched, whatever its objects are (type_watched.go). That mark has a cause of its own
// and is counted apart: exactly one at boot and one at the second registration, which is
// a new one. No production relist registers a type again (store_swap.go).

package cache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

const (
	issue688NS           = "krateo-system"
	issue688InitialCount = 6
)

func issue688GVR() schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: "widgets.templates.krateo.io", Version: "v1beta1", Resource: "paragraphs"}
}

func issue688Obj(gvr schema.GroupVersionResource, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvr.GroupVersion().String(),
		"kind":       "Paragraph",
		"metadata":   map[string]any{"namespace": issue688NS, "name": name},
		"spec":       map[string]any{"body": name},
	}}
}

// issue688Deliveries holds every dep ADD delivery until the GVR's syncCh has
// closed, and counts the deliveries that have been fully handled.
type issue688Deliveries struct {
	rw   *ResourceWatcher
	mu   sync.Mutex
	done map[schema.GroupVersionResource]int
	late int // deliveries that started only after syncCh had closed
}

func installIssue688Barrier(t *testing.T, rw *ResourceWatcher) *issue688Deliveries {
	t.Helper()
	d := &issue688Deliveries{rw: rw, done: map[schema.GroupVersionResource]int{}}
	hook := func(gvr schema.GroupVersionResource) func() {
		deadline := time.Now().Add(harnessWaitBound)
		for time.Now().Before(deadline) {
			rw.mu.RLock()
			ch := rw.syncCh[gvr]
			rw.mu.RUnlock()
			closed := false
			if ch != nil {
				select {
				case <-ch:
					closed = true
				default:
				}
			}
			if closed {
				break
			}
			time.Sleep(2 * time.Millisecond)
		}
		d.mu.Lock()
		d.late++
		d.mu.Unlock()
		return func() {
			d.mu.Lock()
			d.done[gvr]++
			d.mu.Unlock()
		}
	}
	depAddDeliveryHookForTest.Store(&hook)
	t.Cleanup(func() { depAddDeliveryHookForTest.Store(nil) })
	return d
}

func (d *issue688Deliveries) handled(gvr schema.GroupVersionResource) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.done[gvr]
}

func (d *issue688Deliveries) waitHandled(t *testing.T, gvr schema.GroupVersionResource, want int) {
	t.Helper()
	deadline := time.Now().Add(harnessWaitBound)
	for d.handled(gvr) < want {
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d ADD deliveries for %s were handled within %s", d.handled(gvr), want, gvr, harnessWaitBound)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// issue688Drain waits for the dep-event queue to empty, then a quiet period,
// so an asynchronous dirty-mark has had every chance to land before an
// absence is asserted.
func issue688Drain() {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && DepWatchStatsSnapshot().DeleteQueueDepth > 0 {
		time.Sleep(5 * time.Millisecond)
	}
	waitQuiet()
}

type issue688Reading struct {
	addPropagated   uint64
	pastSyncDropped uint64
	eventsSubmitted uint64
	dirtyMarks      uint64 // by object events
	typeWatched     uint64 // by the type's own event (#1787)
	stamp           int64
}

func issue688Read(rw *ResourceWatcher, gvr schema.GroupVersionResource) issue688Reading {
	s, typeWatched := DepWatchStatsSnapshot(), typeWatchedMarks1787()
	return issue688Reading{
		addPropagated:   s.AddPropagated,
		pastSyncDropped: s.AddInitialListPastSync,
		eventsSubmitted: s.EventsSubmitted,
		dirtyMarks:      Deps().Stats().DirtyMarkTotal - typeWatched,
		typeWatched:     typeWatched,
		stamp:           rw.lastEventUnixNano(gvr),
	}
}

// issue688Watcher builds a watcher over a fake cluster already holding
// issue688InitialCount objects of gvr. The GVR is NOT registered yet: the arm
// installs its barrier first, then registers.
func issue688Watcher(t *testing.T, gvr schema.GroupVersionResource) (*ResourceWatcher, *dynamicfake.FakeDynamicClient, *watchGate) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	sch := k8sruntime.NewScheme()
	_ = rbacv1.AddToScheme(sch)
	_ = corev1.AddToScheme(sch)
	listKinds := map[schema.GroupVersionResource]string{
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:               "RoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
		gvr: "ParagraphList",
	}
	seed := make([]k8sruntime.Object, 0, issue688InitialCount)
	for i := 0; i < issue688InitialCount; i++ {
		seed = append(seed, issue688Obj(gvr, fmt.Sprintf("p-%d", i)))
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(sch, listKinds, seed...)
	gate := newWatchGate()
	dyn.PrependWatchReactor("*", gate.reactor(dyn))

	rw, err := NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("NewResourceWatcher returned nil with CACHE_ENABLED=true")
	}
	t.Cleanup(func() {
		rw.Stop()
		time.Sleep(50 * time.Millisecond)
	})
	return rw, dyn, gate
}

func issue688Register(t *testing.T, rw *ResourceWatcher, gvr schema.GroupVersionResource) {
	t.Helper()
	_, syncCh := rw.EnsureResourceType(gvr)
	select {
	case <-syncCh:
	case <-time.After(harnessWaitBound):
		t.Fatalf("informer for %s did not sync within %s", gvr, harnessWaitBound)
	}
}

// TestIssue688_InitialListAddsDeliveredPastSyncAreNotLiveEvents covers both
// the boot registration and the relist (RemoveResourceType +
// EnsureResourceType builds a fresh informer whose LIST is again an initial
// list), then proves the gate still admits a genuinely live ADD.
func TestIssue688_InitialListAddsDeliveredPastSyncAreNotLiveEvents(t *testing.T) {
	// standalone: the group is navigation-discovered, so the GVR gets its own
	// re-creatable informer, the only shape production relists.
	// factory: the shared dynamic-factory informer that a boot registration of
	// an undiscovered group takes. No relist leg: production never relists it.
	for _, standalone := range []bool{true, false} {
		name := "factory"
		if standalone {
			name = "standalone"
		}
		t.Run(name, func(t *testing.T) { issue688Arm(t, standalone) })
	}
}

func issue688Arm(t *testing.T, standalone bool) {
	defer withCleanDepWatch(t)()
	gvr := issue688GVR()
	ResetNavigationDiscoveredGroupsForTest()
	t.Cleanup(ResetNavigationDiscoveredGroupsForTest)
	if standalone {
		AddNavigationDiscoveredGroup(gvr.Group)
	}

	// A list dependent of the GVR's namespace: what a served LIST of
	// paragraphs records. An ADD treated as live dirty-marks it.
	store := newResolvedCache(100, 1<<20, time.Hour)
	d := Deps()
	d.SetStore(store)
	const l1Key = "L1_issue688_paragraph_list"
	store.put(l1Key, &ResolvedEntry{RawJSON: []byte(`{"items":[]}`), Inputs: widgetInputs(gvr, issue688NS, "")})
	d.RecordList(context.Background(), l1Key, gvr, issue688NS)

	rw, dyn, _ := issue688Watcher(t, gvr)
	deliveries := installIssue688Barrier(t, rw)

	// --- boot: the initial LIST replay, every delivery held past syncCh ---
	before := issue688Read(rw, gvr)
	issue688Register(t, rw, gvr)
	rw.WaitTypesWatchedForTest(t, gvr)
	deliveries.waitHandled(t, gvr, issue688InitialCount)
	issue688Drain()
	after := issue688Read(rw, gvr)
	if got := after.addPropagated - before.addPropagated; got != 0 {
		t.Errorf("#688 boot: %d of %d initial-LIST ADDs delivered past syncCh were propagated as live ADDs, want 0", got, issue688InitialCount)
	}
	if got := after.eventsSubmitted - before.eventsSubmitted; got != 0 {
		t.Errorf("#688 boot: %d dep events submitted for the initial LIST, want 0", got)
	}
	if got := after.dirtyMarks - before.dirtyMarks; got != 0 {
		t.Errorf("#688 boot: %d dirty-marks on dependents of objects that did not change, want 0", got)
	}
	if got := after.typeWatched - before.typeWatched; got != 1 {
		t.Errorf("#1787 boot: the type's own event marked %d dependents, want the one", got)
	}
	// Every replayed ADD reached the post-sync side of syncCh (the barrier
	// worked) and was dropped on isInInitialList, so the arm exercised the
	// #688 window rather than passing on the old syncCh gate.
	if got := after.pastSyncDropped - before.pastSyncDropped; got != issue688InitialCount {
		t.Errorf("#688 boot: add_initial_list_past_sync moved %d, want %d", got, issue688InitialCount)
	}
	if after.stamp != 0 {
		t.Errorf("#688 boot: freshness clock stamped %s ago with no live event ever delivered, want never (0)",
			time.Since(time.Unix(0, after.stamp)))
	}

	// --- a genuinely live ADD still propagates (the arm is not vacuous) ---
	beforeLive := issue688Read(rw, gvr)
	createObj(t, rw, dyn, gvr, issue688NS, "p-live", "p-live")
	deliveries.waitHandled(t, gvr, issue688InitialCount+1)
	issue688Drain()
	afterLive := issue688Read(rw, gvr)
	if got := afterLive.addPropagated - beforeLive.addPropagated; got != 1 {
		t.Fatalf("live ADD: propagated %d, want 1", got)
	}
	if afterLive.stamp == 0 {
		t.Fatalf("live ADD did not stamp the freshness clock")
	}
	if afterLive.dirtyMarks <= beforeLive.dirtyMarks {
		t.Fatalf("live ADD did not dirty-mark the list dependent (dirty_mark_total %d → %d)", beforeLive.dirtyMarks, afterLive.dirtyMarks)
	}

	if !standalone {
		return
	}

	// --- relist: a fresh informer re-LISTs; its replay is initial again ---
	// The dependent was re-marked by the live ADD; re-Put it so a mark on the
	// relist is observable as a fresh mark.
	store.put(l1Key, &ResolvedEntry{RawJSON: []byte(`{"items":[]}`), Inputs: widgetInputs(gvr, issue688NS, "")})
	d.RecordList(context.Background(), l1Key, gvr, issue688NS)
	rw.RemoveResourceType(gvr)
	beforeRelist := issue688Read(rw, gvr)
	issue688Register(t, rw, gvr)
	rw.WaitTypesWatchedForTest(t, gvr)
	relisted := issue688InitialCount + 1
	deliveries.waitHandled(t, gvr, issue688InitialCount+1+relisted)
	issue688Drain()
	afterRelist := issue688Read(rw, gvr)
	if got := afterRelist.addPropagated - beforeRelist.addPropagated; got != 0 {
		t.Errorf("#688 relist: %d of %d re-LISTed ADDs delivered past syncCh were propagated as live ADDs, want 0", got, relisted)
	}
	if got := afterRelist.eventsSubmitted - beforeRelist.eventsSubmitted; got != 0 {
		t.Errorf("#688 relist: %d dep events submitted for the re-LIST, want 0", got)
	}
	if got := afterRelist.dirtyMarks - beforeRelist.dirtyMarks; got != 0 {
		t.Errorf("#688 relist: %d dirty-marks from the re-LIST replay, want 0", got)
	}
	if got := afterRelist.typeWatched - beforeRelist.typeWatched; got != 1 {
		t.Errorf("#1787: the new registration's own event marked %d dependents, want the one", got)
	}
	if got := afterRelist.pastSyncDropped - beforeRelist.pastSyncDropped; got != uint64(relisted) {
		t.Errorf("#688 relist: add_initial_list_past_sync moved %d, want %d", got, relisted)
	}
	if afterRelist.stamp != beforeRelist.stamp {
		t.Errorf("#688 relist: the re-LIST replay moved the freshness clock (%d → %d); only a live event may", beforeRelist.stamp, afterRelist.stamp)
	}
	deliveries.mu.Lock()
	late := deliveries.late
	deliveries.mu.Unlock()
	t.Logf("deliveries held past syncCh: %d (boot %d + live 1 + relist %d)", late, issue688InitialCount, relisted)
}

// TestIssue688_LiveAddBeforeSyncChClosesIsNotDropped is the converse window
// of the same root. syncCh closes on a 50ms poll of the informer's
// HasSynced, so a LIVE ADD the handler receives after the store has synced
// but before that poll closes syncCh was dropped as "pre-sync": its
// dependents were never dirty-marked and the freshness clock never heard it.
// syncChCloseHoldForTest holds the close, making the interval certain.
func TestIssue688_LiveAddBeforeSyncChClosesIsNotDropped(t *testing.T) {
	defer withCleanDepWatch(t)()
	gvr := issue688GVR()
	ResetNavigationDiscoveredGroupsForTest()
	t.Cleanup(ResetNavigationDiscoveredGroupsForTest)
	AddNavigationDiscoveredGroup(gvr.Group)

	store := newResolvedCache(100, 1<<20, time.Hour)
	d := Deps()
	d.SetStore(store)
	const l1Key = "L1_issue688_paragraph_list_live"
	store.put(l1Key, &ResolvedEntry{RawJSON: []byte(`{"items":[]}`), Inputs: widgetInputs(gvr, issue688NS, "")})
	d.RecordList(context.Background(), l1Key, gvr, issue688NS)

	rw, dyn, gate := issue688Watcher(t, gvr)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	hold := func() { <-release }
	syncChCloseHoldForTest.Store(&hold)
	// A defer, not a t.Cleanup: withCleanDepWatch's deferred stop joins the
	// watcher's goroutines, including every held sync-watcher, and deferred
	// calls run before cleanups. This one is deferred later, so it runs
	// first, on a pass and on a t.Fatalf alike.
	defer func() {
		syncChCloseHoldForTest.Store(nil)
		releaseAll()
	}()

	before := issue688Read(rw, gvr)
	beforeStats := DepWatchStatsSnapshot()
	_, syncCh := rw.EnsureResourceType(gvr)
	deadline := time.Now().Add(harnessWaitBound)
	for {
		rw.mu.RLock()
		gi := rw.informers[gvr]
		rw.mu.RUnlock()
		if gi != nil && gi.Informer().HasSynced() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("store for %s did not sync within %s", gvr, harnessWaitBound)
		}
		time.Sleep(2 * time.Millisecond)
	}
	gate.wait(t, gvr, harnessWaitBound)
	issue688Drain() // the initial replay is fully handled before the live ADD
	afterReplay := issue688Read(rw, gvr)

	createObj(t, rw, dyn, gvr, issue688NS, "p-live-early", "p-live-early")
	propagated := false
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if DepWatchStatsSnapshot().AddPropagated > afterReplay.addPropagated {
			propagated = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	issue688Drain()
	select {
	case <-syncCh:
		t.Fatalf("precondition: syncCh closed while held; the arm did not exercise the window")
	default:
	}
	after := issue688Read(rw, gvr)
	afterStats := DepWatchStatsSnapshot()

	if afterReplay.addPropagated != before.addPropagated || afterReplay.stamp != 0 {
		t.Errorf("the initial replay propagated %d ADDs / stamped %d, want 0 / 0",
			afterReplay.addPropagated-before.addPropagated, afterReplay.stamp)
	}
	if !propagated {
		t.Fatalf("#688 converse: a live ADD received after the store synced, before syncCh closed, was dropped as pre-sync (add_dropped_pre_sync %d → %d)",
			beforeStats.AddDroppedPreSync, afterStats.AddDroppedPreSync)
	}
	if got := afterStats.AddLivePreSyncCh - beforeStats.AddLivePreSyncCh; got != 1 {
		t.Errorf("add_live_pre_syncch moved %d, want 1", got)
	}
	if after.stamp == 0 {
		t.Errorf("the live ADD did not stamp the freshness clock")
	}
	if after.dirtyMarks <= afterReplay.dirtyMarks {
		t.Errorf("the live ADD did not dirty-mark the list dependent (dirty_mark_total %d → %d)", afterReplay.dirtyMarks, after.dirtyMarks)
	}
	releaseAll()
}
