// issue1815_type_confirmer_test.go — #1815 (seventh review of #1820):
// cache.TypeConfirmer on its own.
//
//	(c1) N types of one group/version handed over at different times (one
//	     before its read, one while the read is in flight, one after it
//	     returned) → exactly ONE discovery read for that group/version, and
//	     all N confirmed.
//	(c2) one group/version whose read hangs and one healthy group/version →
//	     the healthy one's type is confirmed; WaitUntil reports late.
//	(c3) the same type handed over twice → one read, one apply.
//	(c4) the stop path: a confirmer of a stopped watcher reads nothing, and
//	     WaitUntil reports true once Stop has begun (the waiting types leave
//	     without applying).
//
// Eighth review (a read's "not served" is trusted only from a read that
// started after the type was handed over; the confirmer never retracts):
//
//	(c5) betas is published only after the first read of its group/version
//	     (which listed alphas) → betas gets its own read and is confirmed.
//	(c6) betas is confirmed by another path while an older read, which omits
//	     it, is in flight → that read never retracts it.
//	(c7) the group/version's first read errors → a type handed over later
//	     gets its own read and is confirmed.
//
// Ninth review:
//
//	(c8) the confirmer never retracts: a FRESH read of betas' group/version
//	     (started after betas was handed over) is held and omits betas;
//	     meanwhile another path confirms betas. When the read lands betas
//	     stays confirmed, with no retraction counted and no servability-epoch
//	     bump.
package cache_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

var (
	tcGV1 = schema.GroupVersion{Group: "one.example", Version: "v1"}
	tcGV2 = schema.GroupVersion{Group: "two.example", Version: "v1"}
	tcA   = tcGV1.WithResource("alphas")
	tcB   = tcGV1.WithResource("betas")
	tcC   = tcGV1.WithResource("gammas")
	tcD   = tcGV2.WithResource("deltas")
)

// tcDiscovery counts reads per group/version. A group/version in gate waits
// for its channel before every answer; one in firstGate before its FIRST
// answer only. A group/version's first read lists only firstLists[gv] when
// set, or fails with firstErr[gv] when set; every other read lists every
// known resource.
type tcDiscovery struct {
	mu         sync.Mutex
	reads      map[string]int
	gate       map[string]chan struct{}
	firstGate  map[string]chan struct{}
	firstLists map[string][]string
	firstErr   map[string]error
}

func (d *tcDiscovery) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	d.mu.Lock()
	d.reads[gv]++
	n := d.reads[gv]
	g := d.gate[gv]
	if n == 1 && d.firstGate[gv] != nil {
		g = d.firstGate[gv]
	}
	only, onlySet := d.firstLists[gv]
	ferr := d.firstErr[gv]
	d.mu.Unlock()
	if g != nil {
		<-g
	}
	verbs := metav1.Verbs{"get", "list", "watch"}
	if n == 1 && ferr != nil {
		return nil, ferr
	}
	if n == 1 && onlySet {
		list := &metav1.APIResourceList{GroupVersion: gv}
		for _, name := range only {
			list.APIResources = append(list.APIResources, metav1.APIResource{Name: name, Verbs: verbs})
		}
		return list, nil
	}
	switch gv {
	case tcGV1.String():
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{
			{Name: tcA.Resource, Verbs: verbs}, {Name: tcB.Resource, Verbs: verbs}, {Name: tcC.Resource, Verbs: verbs},
		}}, nil
	case tcGV2.String():
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{{Name: tcD.Resource, Verbs: verbs}}}, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{Resource: gv}, "")
}

func (d *tcDiscovery) readsOf(gv schema.GroupVersion) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reads[gv.String()]
}

// newTCWatcher registers and syncs every test type BEFORE discovery is wired,
// so no registration confirm-prime reads discovery: every read counted is the
// confirmer's.
func newTCWatcher(t *testing.T, d *tcDiscovery) *cache.ResourceWatcher {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true") // the informer mode (else passthrough: nothing registers)
	kinds := rbacListKinds()          // the watcher's own RBAC informers list these
	var objs []runtime.Object
	for i, gvr := range []schema.GroupVersionResource{tcA, tcB, tcC, tcD} {
		kinds[gvr] = fmt.Sprintf("T%dList", i)
		objs = append(objs, &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": gvr.GroupVersion().String(), "kind": fmt.Sprintf("T%d", i),
			"metadata": map[string]any{"namespace": "ns", "name": "o", "resourceVersion": "1"},
		}})
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(newTestScheme(), kinds, objs...)
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	for _, gvr := range []schema.GroupVersionResource{tcA, tcB, tcC, tcD} {
		if _, ch := rw.EnsureResourceType(gvr); ch != nil {
			select {
			case <-ch:
			case <-time.After(5 * time.Second):
				t.Fatalf("%s did not sync", gvr)
			}
		}
	}
	rw.SetDiscoveryClient(d)
	for _, gvr := range []schema.GroupVersionResource{tcA, tcB, tcC, tcD} {
		snap := rw.ServabilitySnapshotFor(gvr)
		if !snap.Registered || !snap.HasSynced || snap.TypeConfirmed {
			t.Fatalf("setup: %s registered=%v synced=%v confirmed=%v, want registered, synced, not confirmed",
				gvr, snap.Registered, snap.HasSynced, snap.TypeConfirmed)
		}
	}
	return rw
}

func tcConfirmed(rw *cache.ResourceWatcher, gvr schema.GroupVersionResource) bool {
	return rw.ServabilitySnapshotFor(gvr).TypeConfirmed
}

// (c1) one read per group/version, whatever the hand-over times.
func TestIssue1815_TypeConfirmer_C1_OneReadPerGroupVersion(t *testing.T) {
	gate := make(chan struct{})
	d := newTCDiscovery()
	d.gate[tcGV1.String()] = gate
	rw := newTCWatcher(t, d)
	t.Cleanup(rw.Stop)
	c := rw.NewTypeConfirmer(context.Background())
	c.Confirm(tcA) // starts the group/version's read, held by gate
	deadline := time.Now().Add(5 * time.Second)
	for d.readsOf(tcGV1) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	c.Confirm(tcB) // while the read is in flight
	close(gate)
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c1) the confirms of alphas and betas did not land")
	}
	c.Confirm(tcC) // after the read returned
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c1) the confirm of gammas did not land")
	}
	if n := d.readsOf(tcGV1); n != 1 {
		t.Fatalf("RED #1815 (c1): %d discovery reads for %s for 3 types handed over at different times, want exactly 1", n, tcGV1)
	}
	for _, gvr := range []schema.GroupVersionResource{tcA, tcB, tcC} {
		if !tcConfirmed(rw, gvr) {
			t.Fatalf("(c1) %s is not confirmed", gvr)
		}
	}
}

// (c2) a hanging group/version holds up only its own types.
func TestIssue1815_TypeConfirmer_C2_AHangingGroupVersionHoldsUpOnlyItsOwnTypes(t *testing.T) {
	hang := make(chan struct{})
	d := newTCDiscovery()
	d.gate[tcGV1.String()] = hang
	rw := newTCWatcher(t, d)
	t.Cleanup(rw.Stop)
	t.Cleanup(func() { close(hang) }) // before Stop (LIFO): Stop waits for the read
	c := rw.NewTypeConfirmer(context.Background())
	c.Confirm(tcA)
	c.Confirm(tcD)
	if c.WaitUntil(context.Background(), time.Now().Add(500*time.Millisecond)) {
		t.Fatalf("(c2) WaitUntil reported every confirm applied although %s's read hangs", tcGV1)
	}
	if !tcConfirmed(rw, tcD) {
		t.Fatalf("RED #1815 (c2): %s (a healthy group/version) is not confirmed — %s's hanging read held it up", tcD, tcGV1)
	}
	if tcConfirmed(rw, tcA) {
		t.Fatalf("(c2) %s is confirmed although its group/version's read never returned", tcA)
	}
}

// (c3) a type handed over twice is read and applied once.
func TestIssue1815_TypeConfirmer_C3_Dedup(t *testing.T) {
	d := newTCDiscovery()
	rw := newTCWatcher(t, d)
	t.Cleanup(rw.Stop)
	c := rw.NewTypeConfirmer(context.Background())
	c.Confirm(tcD)
	c.Confirm(tcD)
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c3) the confirm did not land")
	}
	c.Confirm(tcD)
	if n := d.readsOf(tcGV2); n != 1 {
		t.Fatalf("(c3) %d reads for one type handed over three times, want 1", n)
	}
	if !tcConfirmed(rw, tcD) {
		t.Fatalf("(c3) %s is not confirmed", tcD)
	}
}

// (c4) the stop path.
func TestIssue1815_TypeConfirmer_C4_StopPath(t *testing.T) {
	// A confirmer of a stopped watcher reads nothing.
	d := newTCDiscovery()
	rw := newTCWatcher(t, d)
	rw.Stop()
	c := rw.NewTypeConfirmer(context.Background())
	c.Confirm(tcD)
	if !c.WaitUntil(context.Background(), time.Now().Add(time.Second)) {
		t.Fatalf("(c4) WaitUntil on a stopped watcher reported a confirm in flight")
	}
	if n := d.readsOf(tcGV2); n != 0 {
		t.Fatalf("(c4) a stopped watcher's confirmer made %d discovery reads, want 0", n)
	}

	// Stop while a type waits on a held read: the waiting type leaves without
	// applying, and WaitUntil reports true.
	hold := make(chan struct{})
	d2 := newTCDiscovery()
	d2.gate[tcGV1.String()] = hold
	rw2 := newTCWatcher(t, d2)
	c2 := rw2.NewTypeConfirmer(context.Background())
	c2.Confirm(tcA)
	stopped := make(chan struct{})
	go func() { rw2.Stop(); close(stopped) }() // waits for the held read
	if !c2.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c4) WaitUntil after Stop reported a confirm still in flight")
	}
	close(hold)
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatalf("(c4) Stop did not return once the held read returned")
	}
	if tcConfirmed(rw2, tcA) {
		t.Fatalf("(c4) %s was confirmed by a confirm that should have left at Stop", tcA)
	}
}

func newTCDiscovery() *tcDiscovery {
	return &tcDiscovery{reads: map[string]int{}, gate: map[string]chan struct{}{}, firstGate: map[string]chan struct{}{},
		firstLists: map[string][]string{}, firstErr: map[string]error{}}
}

// (c5) a type published only after its group/version's first read.
func TestIssue1815_TypeConfirmer_C5_ATypePublishedAfterTheFirstReadIsConfirmed(t *testing.T) {
	d := newTCDiscovery()
	d.firstLists[tcGV1.String()] = []string{tcA.Resource} // betas not published yet
	rw := newTCWatcher(t, d)
	t.Cleanup(rw.Stop)
	c := rw.NewTypeConfirmer(context.Background())
	c.Confirm(tcA)
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) || !tcConfirmed(rw, tcA) {
		t.Fatalf("(c5) setup: alphas was not confirmed by the first read")
	}
	c.Confirm(tcB) // handed over after the read that omitted it
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c5) the confirm of betas did not settle")
	}
	if !tcConfirmed(rw, tcB) {
		t.Fatalf("RED #1815 (c5): betas, published after the first read of %s, is not confirmed — it was answered from "+
			"the older read (which omitted it) instead of a read of its own (%d reads)", tcGV1, d.readsOf(tcGV1))
	}
	if n := d.readsOf(tcGV1); n != 2 {
		t.Fatalf("(c5) %d reads of %s, want 2 (the first, then betas' own)", n, tcGV1)
	}
}

// (c6) an older read's "absent" never retracts a confirm made meanwhile.
func TestIssue1815_TypeConfirmer_C6_AStaleAbsentNeverRetractsANewerConfirm(t *testing.T) {
	d := newTCDiscovery()
	hold := make(chan struct{})
	d.firstGate[tcGV1.String()] = hold
	d.firstLists[tcGV1.String()] = []string{tcA.Resource} // the held first read omits betas
	rw := newTCWatcher(t, d)
	t.Cleanup(rw.Stop)
	c := rw.NewTypeConfirmer(context.Background())
	c.Confirm(tcA) // starts the first read, held
	deadline := time.Now().Add(5 * time.Second)
	for d.readsOf(tcGV1) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	c.Confirm(tcB)                                    // joins the held read
	rw.ConfirmResourceType(context.Background(), tcB) // another path: read #2 lists betas
	if !tcConfirmed(rw, tcB) {
		t.Fatalf("(c6) setup: betas was not confirmed by the other path")
	}
	close(hold) // the stale first read (betas absent) lands now
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c6) the confirms did not settle")
	}
	if !tcConfirmed(rw, tcB) {
		t.Fatalf("RED #1815 (c6): betas, confirmed by another path while an older read was in flight, was retracted by " +
			"that read's stale \"absent\"")
	}
	if !tcConfirmed(rw, tcA) {
		t.Fatalf("(c6) alphas is not confirmed")
	}
}

// (c7) the first read errors; a later type gets its own read.
func TestIssue1815_TypeConfirmer_C7_AFirstReadErrorDoesNotSettleLaterTypes(t *testing.T) {
	d := newTCDiscovery()
	d.firstErr[tcGV1.String()] = apierrors.NewInternalError(fmt.Errorf("discovery unavailable"))
	rw := newTCWatcher(t, d)
	t.Cleanup(rw.Stop)
	c := rw.NewTypeConfirmer(context.Background())
	c.Confirm(tcA)
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c7) the confirm of alphas did not settle")
	}
	if tcConfirmed(rw, tcA) {
		t.Fatalf("(c7) setup: alphas was confirmed by a read that failed")
	}
	c.Confirm(tcB)
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c7) the confirm of betas did not settle")
	}
	if !tcConfirmed(rw, tcB) {
		t.Fatalf("RED #1815 (c7): betas is not confirmed — it was answered from the group/version's failed first read "+
			"instead of a read of its own (%d reads)", d.readsOf(tcGV1))
	}
}

// (c8) a fresh read's "absent" is not applied by the confirmer.
func TestIssue1815_TypeConfirmer_C8_TheConfirmerNeverRetracts(t *testing.T) {
	d := newTCDiscovery()
	hold := make(chan struct{})
	d.firstGate[tcGV1.String()] = hold
	d.firstLists[tcGV1.String()] = []string{tcA.Resource} // the held read omits betas
	rw := newTCWatcher(t, d)
	t.Cleanup(rw.Stop)
	c := rw.NewTypeConfirmer(context.Background())
	c.Confirm(tcB) // betas' own read (started after its hand-over), held
	deadline := time.Now().Add(5 * time.Second)
	for d.readsOf(tcGV1) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	rw.ConfirmResourceType(context.Background(), tcB) // another path: read #2 lists betas
	if !tcConfirmed(rw, tcB) {
		t.Fatalf("(c8) setup: betas was not confirmed by the other path")
	}
	epoch0 := rw.ServabilityEpoch(tcB)
	retracted0 := sumCounts(cache.ConfirmRetractedByReasonSnapshot())
	close(hold) // betas' own read lands: betas absent
	if !c.WaitUntil(context.Background(), time.Now().Add(5*time.Second)) {
		t.Fatalf("(c8) the confirm of betas did not settle")
	}
	if !tcConfirmed(rw, tcB) {
		t.Fatalf("RED #1815 (c8): betas, confirmed by another path, was retracted by the confirmer's own read — the " +
			"confirmer must apply only \"served\"")
	}
	if e := rw.ServabilityEpoch(tcB); e != epoch0 {
		t.Fatalf("RED #1815 (c8): betas' servability epoch moved %d → %d: the confirmer retracted it", epoch0, e)
	}
	if r := sumCounts(cache.ConfirmRetractedByReasonSnapshot()); r != retracted0 {
		t.Fatalf("RED #1815 (c8): %d confirm retraction(s) counted while the confirmer settled betas, want 0", r-retracted0)
	}
	if n := d.readsOf(tcGV1); n != 2 {
		t.Fatalf("(c8) %d reads of %s, want 2 (betas' own, then the other path's)", n, tcGV1)
	}
}

func sumCounts(m map[string]uint64) uint64 {
	var n uint64
	for _, v := range m {
		n += v
	}
	return n
}
