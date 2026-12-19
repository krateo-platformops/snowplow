package dispatchers

// issue1787_real_event_test.go — #1787 E: the S10 sequence driven by a REAL
// informer event. The cell holds an exact edge on an object of a SYNCED type (a
// RESTAction, whose informer the #677 harness syncs) and its other api step
// GETs a still-cold type (configmaps: its LIST is refused until the arm lets it
// through; a held LIST would hold the fake client's lock and block the change
// below). The first refresh reads the cold type, so the cell becomes
// provisional. The object is then changed through the fake dynamic client: the
// real informer event dirty-marks the cell, and the mark is DROPPED (the cell is
// served to nobody and its type's transition will re-resolve it: no dial).
// When the cold type heals (its informer syncs and the discovery pass clears
// the broken watch, the production ConfirmResourceType the 30 s ticker runs),
// the hook enqueues the key: the cell shows BOTH changes, the dependency's and
// the cold type's object, and the frame reaches the armed subscriber. So the
// mark that was dropped lost nothing.

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

const i1787DepPath = "/apis/templates.krateo.io/v1/namespaces/krateo-system/restactions/dep1787"

func i1787Dep(rv, marker string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": restActionGVR.Group + "/" + restActionGVR.Version,
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": "dep1787", "namespace": i677NS, "uid": "dep1787-uid", "resourceVersion": rv},
		"spec":       map[string]any{"api": []any{}, "marker": marker},
	}}
}

func TestIssue1787_E_ARealEventWhileColdIsPickedUpByTheTransition(t *testing.T) {
	t.Setenv("RESOLVED_CACHE_REFRESHER_BASE_DELAY_MS", "3600000")
	t.Setenv("RESOLVED_CACHE_REFRESHER_MAX_DELAY_MS", "3600000")
	cache.RegisterServableRemarkExpvarForTest()
	e := i677SetupCM(t, i677RAObject(i677Stage("dep", i1787DepPath), i677Stage("late1", i1787Path)), false)
	e.missing["late1"] = true
	e.byPath[i1787Path] = &atomic.Int64{} // the apiserver counts dials of this path (set before any request)
	ctx := context.Background()
	if _, err := e.dyn.Resource(restActionGVR).Namespace(i677NS).Create(ctx, i1787Dep("1", "DEP-V1"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.dyn.Resource(i677CMGVR).Namespace("team-a").Create(ctx, n1080CM("team-a", "late1", i1787Marker), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var cold atomic.Bool
	cold.Store(true)
	e.dyn.(*dynamicfake.FakeDynamicClient).PrependReactor("list", "configmaps",
		func(k8stesting.Action) (bool, k8sruntime.Object, error) {
			if cold.Load() {
				return true, nil, errors.New("informer LIST refused for the test: this type is not synced yet")
			}
			return false, nil, nil // the default tracker answers
		})
	frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
	defer unsub()

	// The first refresh records the cell's edge on the synced object and reads
	// the cold type: a provisional cell (its subscribers are told).
	e.cycle(t)
	i1787RequireProvisional(t, e)
	i1787WantFrame(t, "the served cell was replaced by a provisional one", frames, e.key)
	skipped := cache.RefreshSkippedUnservedForTest()
	dials := e.pathDials(i1787Path)

	// A real event: the synced object changes. Its mark reaches the cell and is
	// dropped: no refresh, no dial, no frame.
	if _, err := e.dyn.Resource(restActionGVR).Namespace(i677NS).Update(ctx, i1787Dep("2", "DEP-V2"), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	i1126WaitFor(t, 20*time.Second, "E RED: the informer event's mark was not dropped as work for a cell nobody is served from", func() bool {
		return cache.RefreshSkippedUnservedForTest() > skipped
	})
	time.Sleep(300 * time.Millisecond) // a refresh it might have queued would dial now
	if got := e.pathDials(i1787Path); got != dials {
		t.Fatalf("E RED: the mark re-dialled the cold type (%d -> %d dials)", dials, got)
	}
	i1787RequireProvisional(t, e)
	select {
	case k := <-frames:
		t.Fatalf("E RED: a frame was pushed for a mark on a provisional cell: %q", k)
	default:
	}

	// The cold type heals: its LIST succeeds, the informer syncs, and the
	// discovery pass (ConfirmResourceType) clears the broken watch.
	cold.Store(false)
	rw := cache.Global()
	i1126WaitFor(t, 30*time.Second, "the cold informer syncs and the discovery pass heals its watch", func() bool {
		if !rw.IsSynced(i677CMGVR) {
			return false
		}
		rw.ConfirmResourceType(ctx, i677CMGVR)
		return rw.IsServable(i677CMGVR)
	})
	i1126WaitFor(t, 20*time.Second, "the cell shows both the dependency change and the object", func() bool {
		got, ok := e.store.GetNoTouch(e.key)
		return ok && strings.Contains(string(got.RawJSON), i1787Marker) && strings.Contains(string(got.RawJSON), "DEP-V2")
	})
	i1787WantFrame(t, "the transition", frames, e.key)
	if _, enq, _, held := cache.ServableRemarkStatsForTest(); enq != 1 || held != 0 {
		t.Fatalf("enqueued/held = %d/%d, want 1/0", enq, held)
	}
}
