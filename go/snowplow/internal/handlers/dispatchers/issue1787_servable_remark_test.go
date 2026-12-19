package dispatchers

// issue1787_servable_remark_test.go — #1787: a resident, SERVED cell whose
// refresh reads a type that is not servable.
//
// The harness is #677's (REAL refresher pool -> resolveAndPopulateL1 ->
// restactions.Resolve -> branch C against an httptest apiserver, REAL
// informers, REAL RBAC snapshot). The "cold" type is configmaps: its informer
// starts on demand at the first read, and its LIST is held (a reactor on the
// fake dynamic client) until the arm releases it, which is the S10 shape — a
// type that has not synced yet answers a GET by name with a 404 that is not
// definite.
//
//	A  the S10 sequence end to end: a served cell, its refresh reads the cold
//	   type -> a provisional cell replaces it (its subscribers are told); the
//	   object was created before the informer syncs; the informer syncs -> the
//	   key is enqueued by the transition hook, re-resolved, Put as an ordinary
//	   cell, and a second frame reaches the armed subscriber.
//	B  the provisional write ENDS the refresh: with a 1 ms backoff nothing
//	   retries it while the type is cold (one dial), and the cell is not
//	   known-stale; the transition refreshes it.
//	B2 a refresh that read the cold type AND failed for another reason is
//	   declined as before: the served cell stays (known-stale), it is recorded
//	   against the type, and the transition re-resolves it.
//	C  a type that becomes servable with no recorded key enqueues nothing: a
//	   resident cell holding an edge on the type whose resolve never read it
//	   cold is not marked (a broad re-mark would), beside a positive control
//	   that is.
//	D  an evicted key leaves the record.

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	i1787Path   = "/api/v1/namespaces/team-a/configmaps/late1"
	i1787Marker = "CREATED-1787"
)

// i1787Setup builds the harness with a cell whose only stage GETs team-a/late1
// of the cold type. The apiserver answers 404 for it (the object did not exist
// when the stage read); the object is then created in the fake tracker, BEFORE
// the cold informer's LIST, which is held until release is called.
func i1787Setup(t *testing.T, baseDelayMS string) (e *i677Env, release func()) {
	t.Helper()
	t.Setenv("RESOLVED_CACHE_REFRESHER_BASE_DELAY_MS", baseDelayMS)
	t.Setenv("RESOLVED_CACHE_REFRESHER_MAX_DELAY_MS", baseDelayMS)
	cache.RegisterServableRemarkExpvarForTest()
	e = i677SetupCM(t, i677RAObject(i677Stage("late1", i1787Path)), false)
	e.missing["late1"] = true
	if _, err := e.dyn.Resource(i677CMGVR).Namespace("team-a").Create(context.Background(),
		n1080CM("team-a", "late1", i1787Marker), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	var once sync.Once
	e.dyn.(*dynamicfake.FakeDynamicClient).PrependReactor("list", "configmaps",
		func(k8stesting.Action) (bool, k8sruntime.Object, error) {
			select {
			case <-gate:
			case <-time.After(60 * time.Second):
			}
			return false, nil, nil // the default tracker answers
		})
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	return e, release
}

// i1787RequireProvisional: the refresh that read the cold type replaced the
// served cell with a provisional one, recorded against the type.
func i1787RequireProvisional(t *testing.T, e *i677Env) {
	t.Helper()
	if cache.Global().IsServable(i677CMGVR) {
		t.Fatal("PRE: the configmaps informer must still be cold")
	}
	got, ok := e.store.GetNoTouch(e.key)
	if !ok {
		t.Fatal("the cell left the store")
	}
	if !got.Provisional() {
		t.Fatalf("RED: a refresh that read a type that is not servable left an ORDINARY (served) cell: %s", s425Trunc(got.RawJSON))
	}
	if string(got.RawJSON) == `{"prior":true}` {
		t.Fatal("PRE: the provisional cell must hold the refresh's answer, not the prior body")
	}
	if !cache.ServableRemarkHeldForTest(i677CMGVR, e.key) {
		t.Fatal("RED: the provisional cell is not recorded against the cold type")
	}
	if _, _, stale := cache.KnownStale(e.key); stale {
		t.Fatal("RED: a provisional cell is known-stale: its refresh was a store, not a decline")
	}
}

func i1787WaitRefreshed(t *testing.T, e *i677Env) {
	t.Helper()
	i1126WaitFor(t, 20*time.Second, "the cell never showed the object (the transition hook did not refresh it)", func() bool {
		got, ok := e.store.GetNoTouch(e.key)
		return ok && strings.Contains(string(got.RawJSON), i1787Marker)
	})
}

func i1787WantFrame(t *testing.T, what string, frames <-chan string, key string) {
	t.Helper()
	select {
	case k := <-frames:
		if k != key {
			t.Fatalf("a frame for another key: %q", k)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("RED: no refresh frame reached the armed subscriber (%s)", what)
	}
}

func TestIssue1787_A_S10Sequence_ColdTypeSyncsAndPushesTheFrame(t *testing.T) {
	// No retry may rescue the cell on its own: the first backoff step is an
	// hour, so only the hook can refresh it.
	e, release := i1787Setup(t, "3600000")
	frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
	defer unsub()

	e.cycle(t)
	i1787RequireProvisional(t, e)
	// The subscribers held the served bytes: they are told the cell changed
	// (their refetch is answered live).
	i1787WantFrame(t, "the served cell was replaced by a provisional one", frames, e.key)

	release() // the informer syncs; the object was created before its LIST
	i1787WaitRefreshed(t, e)
	i1787WantFrame(t, "the transition", frames, e.key)
	if got, ok := e.store.GetNoTouch(e.key); !ok || got.Provisional() {
		t.Fatal("A RED: the transition's re-resolve left the cell provisional")
	}
	rec, enq, _, held := cache.ServableRemarkStatsForTest()
	if rec != 1 || enq != 1 || held != 0 {
		t.Fatalf("recorded/enqueued/held = %d/%d/%d, want 1/1/0", rec, enq, held)
	}
	if cache.ServableRemarkHeldForTest(i677CMGVR, e.key) {
		t.Fatal("the record outlived the enqueue")
	}
}

func TestIssue1787_B_TheProvisionalWriteEndsTheRefresh(t *testing.T) {
	// A 1 ms backoff: a refresh that ended without a store would be retried at
	// once, and exhaust its budget into known-stale.
	e, release := i1787Setup(t, "1")
	e.byPath[i1787Path] = &atomic.Int64{}
	e.cycle(t)
	time.Sleep(500 * time.Millisecond) // any retry would have dialled by now
	i1787RequireProvisional(t, e)
	if got := e.pathDials(i1787Path); got != 1 {
		t.Fatalf("B RED: the cold type was dialled %d times for one refresh: a provisional write must end it", got)
	}

	release()
	i1787WaitRefreshed(t, e)
	if _, _, stale := cache.KnownStale(e.key); stale {
		t.Fatal("B RED: the refresh the hook enqueued left the cell known-stale")
	}
}

// B2 — the rule is narrow: with another failure beside the read of the cold
// type the refresh is the decline it always was. The served cell stays, and
// the read of the cold type is still recorded (at the pivot, before the dial),
// so the transition re-resolves the cell.
func TestIssue1787_B2_ADeclinedRefreshThatReadAColdTypeIsRecorded(t *testing.T) {
	t.Setenv("RESOLVED_CACHE_REFRESHER_BASE_DELAY_MS", "3600000")
	t.Setenv("RESOLVED_CACHE_REFRESHER_MAX_DELAY_MS", "3600000")
	cache.RegisterServableRemarkExpvarForTest()
	e := i677SetupCM(t, i677RAObject(i677Stage("late1", i1787Path), i677Stage("boom", i677Boom)), false)
	e.missing["late1"] = true
	release := fv1787HoldColdType(t, &c681Env{dyn: e.dyn}, i677CMGVR)

	e.cycle(t)
	if cache.Global().IsServable(i677CMGVR) {
		t.Fatal("PRE: the configmaps informer must still be cold")
	}
	if b := e.body(t); b != `{"prior":true}` {
		t.Fatalf("B2 RED: a refresh that failed for another reason replaced the served cell: %s", b)
	}
	if got, _ := e.store.GetNoTouch(e.key); got.Provisional() {
		t.Fatal("B2 RED: a refresh that failed for another reason stored a provisional cell")
	}
	if !cache.ServableRemarkHeldForTest(i677CMGVR, e.key) {
		t.Fatal("B2 RED: the declined key is not recorded against the cold type it read")
	}
	marks := n1080CaptureMarks(t)
	release()
	i1126WaitFor(t, 20*time.Second, "B2 RED: the transition did not hand the declined cell to the refresher", func() bool {
		return marks.has(e.key)
	})
	if cache.ServableRemarkHeldForTest(i677CMGVR, e.key) {
		t.Fatal("the record outlived the enqueue")
	}
}

func TestIssue1787_C_ServableWithNoRecordedKeyEnqueuesNothing(t *testing.T) {
	e, release := i1787Setup(t, "3600000")
	e.cycle(t)
	i1787RequireProvisional(t, e)

	// A second resident cell holds an exact-object edge on the same type but its
	// resolve never read the type cold: precise means it is not touched.
	in2 := e.inputs
	in2.Name = "ra1787-bystander"
	key2 := cache.ComputeKey(in2)
	e.store.PutResolved(fixtureStoreVerdict, key2, &cache.ResolvedEntry{RawJSON: []byte(`{"bystander":true}`), Inputs: &in2})
	cache.Deps().Record(context.Background(), key2, i677CMGVR, "team-a", "late1")

	marks := n1080CaptureMarks(t)
	release()
	i1126WaitFor(t, 20*time.Second, "the positive control (the recorded key) is marked", func() bool { return marks.has(e.key) })
	if marks.has(key2) {
		t.Fatal("C RED: a resident cell that never read the type cold was re-marked (broad re-mark)")
	}
	if _, enq, _, _ := cache.ServableRemarkStatsForTest(); enq != 1 {
		t.Fatalf("enqueued_total = %d, want exactly the one recorded key", enq)
	}
}

func TestIssue1787_D_EvictedKeyLeavesTheRecord(t *testing.T) {
	e, release := i1787Setup(t, "3600000")
	e.cycle(t)
	i1787RequireProvisional(t, e)

	e.store.DeleteForTest(e.key)
	if cache.ServableRemarkHeldForTest(i677CMGVR, e.key) {
		t.Fatal("D RED: an evicted key is still recorded")
	}
	if _, _, dropped, held := cache.ServableRemarkStatsForTest(); dropped != 1 || held != 0 {
		t.Fatalf("dropped/held = %d/%d, want 1/0", dropped, held)
	}
	marks := n1080CaptureMarks(t)
	release()
	i1126WaitFor(t, 20*time.Second, "the type syncs", func() bool { return cache.Global().IsServable(i677CMGVR) })
	time.Sleep(200 * time.Millisecond) // the sync waiter's hook runs just after the sync flag
	if marks.has(e.key) {
		t.Fatal("D RED: the evicted key was enqueued")
	}
	if _, enq, _, _ := cache.ServableRemarkStatsForTest(); enq != 0 {
		t.Fatalf("enqueued_total = %d, want 0", enq)
	}
}
