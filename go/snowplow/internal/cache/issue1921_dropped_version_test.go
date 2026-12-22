// issue1921_dropped_version_test.go — when a CRD stopped serving a version, its
// informer went and nobody told the answers that depended on it. They kept their
// content, and since #1724 no time limit ended that.

package cache

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const g1921, r1921 = "composition.krateo.io", "gadgets1921"

var (
	old1921   = schema.GroupVersionResource{Group: g1921, Version: "v1-0-0", Resource: r1921}
	new1921   = schema.GroupVersionResource{Group: g1921, Version: "v2-0-0", Resource: r1921}
	other1921 = schema.GroupVersionResource{Group: g1921, Version: "v1-0-0", Resource: "others1921"}
)

// marks1921 counts the refreshes asked for, by answer, and notes when one was asked for
// while the dropped version still had its informer or could still get one.
type marks1921 struct {
	mu    sync.Mutex
	n     map[string]int
	early bool
}

func (m *marks1921) got() (map[string]int, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string]int{}
	for k, v := range m.n {
		out[k] = v
	}
	return out, m.early
}

// setup1921 has one CRD serving both versions, their informers, and stored answers that
// depend on each.
func setup1921(t *testing.T) (rw *ResourceWatcher, crd *bytesObject, update func(oldObj, newObj interface{}), m *marks1921) {
	t.Helper()
	rw, add, update := setup807(t, old1921, new1921, other1921)
	crd = crdBytesObjServing(t, g1921, r1921, []string{old1921.Version, new1921.Version}, map[string]bool{old1921.Version: true, new1921.Version: true})
	add(crd)
	waitProcessed807(t, 1, "CRD ADD")
	for _, g := range []schema.GroupVersionResource{old1921, new1921, other1921} {
		rw.EnsureResourceType(g)
		if !rw.IsRegistered(g) {
			t.Fatalf("HARNESS: %s is not registered", g)
		}
	}
	bg, d := context.Background(), Deps()
	d.RecordList(bg, "list", old1921, "ns")
	d.RecordList(bg, "list of all namespaces", old1921, "")
	d.Record(bg, "object", old1921, "ns", "a")
	d.RecordList(bg, "both versions", old1921, "ns")
	d.RecordList(bg, "both versions", new1921, "ns")
	d.RecordList(bg, "new version", new1921, "ns")
	d.RecordList(bg, "other kind", other1921, "ns")
	m = &marks1921{n: map[string]int{}}
	d.SetRefreshHook(func(k string, _ schema.GroupVersionResource) {
		early := rw.IsRegistered(old1921) || !rw.IsUnservedVersionBlocked(old1921) // blocks if the caller holds the watcher's lock
		m.mu.Lock()
		m.n[k]++
		m.early = m.early || early
		m.mu.Unlock()
	})
	return rw, crd, update, m
}

var dropped1921 = map[string]int{"list": 1, "list of all namespaces": 1, "object": 1, "both versions": 1}

func check1921(t *testing.T, m *marks1921, want map[string]int) {
	t.Helper()
	got, early := m.got()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RED #1921: refreshes asked for: %v, want %v", got, want)
	}
	if early {
		t.Error("RED #1921: a refresh was asked for while the dropped version could still be read from its informer")
	}
}

// TestIssue1921_TheCRDDropsAVersion — by the CRD's own event. A resolve that read the old
// informer and has not stored its answer yet is told as well.
func TestIssue1921_TheCRDDropsAVersion(t *testing.T) {
	_, crd, update, m := setup1921(t)
	before := depEventSeq.Load()
	update(crd, crdBytesObjServing(t, g1921, r1921, []string{new1921.Version}, map[string]bool{new1921.Version: true}))
	waitProcessed807(t, 2, "the CRD UPDATE that drops the version")
	check1921(t, m, dropped1921)
	if !Deps().depMovedSince(DepKey{GVR: old1921, Namespace: "ns", Name: listWildcard}, before) {
		t.Error("RED #1921: a resolve under way would store what it read from the old informer as current")
	}
	if Deps().depMovedSince(DepKey{GVR: new1921, Namespace: "ns", Name: listWildcard}, before) {
		t.Error("the version still served counts as changed")
	}
}

// TestIssue1921_TheWatchOfADroppedVersionIsRefused — the version stays in the CRD with
// served: false. The CRD event does not retire it then; its watch ends and the next LIST
// gets a 404 (#807). A second refusal finds nothing left to do.
func TestIssue1921_TheWatchOfADroppedVersionIsRefused(t *testing.T) {
	rw, crd, update, m := setup1921(t)
	update(crd, crdBytesObjServing(t, g1921, r1921, []string{old1921.Version, new1921.Version}, map[string]bool{new1921.Version: true}))
	waitProcessed807(t, 2, "the CRD UPDATE that stops serving the version")
	onErr := rw.watchErrorHandlerFor(old1921)
	onErr(nil, refusedListErr(old1921))
	waitProcessed807(t, 3, "the refused LIST")
	check1921(t, m, dropped1921)
	onErr(nil, refusedListErr(old1921))
	waitProcessed807(t, 4, "the second refusal")
	check1921(t, m, dropped1921)
}

type disco1921 struct{ err error }

func (d disco1921) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	if d.err != nil {
		return nil, d.err
	}
	return &metav1.APIResourceList{GroupVersion: gv}, nil // the group, without its resources
}

// TestIssue1921_AVersionThatIsOnlyMissingMarksNobody — nothing but the CRD itself says
// that a version is gone.
func TestIssue1921_AVersionThatIsOnlyMissingMarksNobody(t *testing.T) {
	both := map[string]bool{old1921.Version: true, new1921.Version: true}
	refuse := func(gvr schema.GroupVersionResource, err error) func(*testing.T, *ResourceWatcher, *bytesObject, func(a, b interface{})) uint64 {
		return func(t *testing.T, rw *ResourceWatcher, _ *bytesObject, _ func(a, b interface{})) uint64 {
			rw.watchErrorHandlerFor(gvr)(nil, err)
			if apierrors.IsNotFound(err) {
				return 2
			}
			return 1
		}
	}
	discovery := func(d disco1921) func(*testing.T, *ResourceWatcher, *bytesObject, func(a, b interface{})) uint64 {
		return func(t *testing.T, rw *ResourceWatcher, _ *bytesObject, _ func(a, b interface{})) uint64 {
			rw.SetDiscoveryClient(d)
			rw.RefreshDiscovery(context.Background())
			return 1
		}
	}
	for name, do := range map[string]func(*testing.T, *ResourceWatcher, *bytesObject, func(a, b interface{})) uint64{
		"discovery failed":      discovery(disco1921{err: errors.New("connection refused")}),
		"discovery says 404":    discovery(disco1921{err: apierrors.NewNotFound(schema.GroupResource{}, "")}),
		"discovery is cut":      discovery(disco1921{}),
		"a served version, 404": refuse(old1921, refusedListErr(old1921)),
		"a served version, 503": refuse(old1921, fmt.Errorf("failed to list: %w", apierrors.NewServiceUnavailable("etcd"))),
		"the CRD's versions can't be read": func(t *testing.T, _ *ResourceWatcher, crd *bytesObject, update func(a, b interface{})) uint64 {
			update(crd, crdBytesObjServing(t, g1921, r1921, nil, nil))
			return 2
		},
		"another version comes": func(t *testing.T, _ *ResourceWatcher, crd *bytesObject, update func(a, b interface{})) uint64 {
			update(crd, crdBytesObjServing(t, g1921, r1921, []string{old1921.Version, new1921.Version, "v3-0-0"}, map[string]bool{old1921.Version: true, new1921.Version: true, "v3-0-0": true}))
			return 2
		},
		"the same event again": func(t *testing.T, _ *ResourceWatcher, crd *bytesObject, update func(a, b interface{})) uint64 {
			update(crd, crdBytesObjServing(t, g1921, r1921, []string{old1921.Version, new1921.Version}, both))
			return 2
		},
	} {
		t.Run(name, func(t *testing.T) {
			rw, crd, update, m := setup1921(t)
			waitProcessed807(t, do(t, rw, crd, update), name)
			if got, _ := m.got(); len(got) != 0 {
				t.Errorf("refreshes asked for: %v, want none", got)
			}
			if !rw.IsRegistered(old1921) {
				t.Error("the informer of a version the CRD serves is gone")
			}
		})
	}
}

// TestIssue1921_AnAnswerNobodyWatchesKeepsItsTimeLimit — for a moment after the CRD event
// the apiserver may still answer the dropped version. A refresh in that moment succeeds,
// and no event will ever reach what it stores.
func TestIssue1921_AnAnswerNobodyWatchesKeepsItsTimeLimit(t *testing.T) {
	rw, crd, update, _ := setup1921(t)
	CompleteRBACSnapshotForTest(t)
	store := newResolvedCache(100, 1<<30, time.Hour)
	d := Deps()
	d.SetStore(store)
	put := func(key string, gvr schema.GroupVersionResource, inside func(context.Context) context.Context) bool {
		t.Helper()
		ctx := WithL1KeyContext(context.Background(), key)
		gen := store.CaptureGen(key)
		rw.EnsureResourceTypeFor(inside(ctx), gvr)
		d.RecordList(ctx, key, gvr, "ns")
		if !store.putIfGen(ctx, key, &ResolvedEntry{RawJSON: []byte(`{}`)}, gen) {
			t.Fatalf("HARNESS: %s was not stored", key)
		}
		e, ok := store.GetNoTouch(key)
		if !ok {
			t.Fatalf("HARNESS: %s is not in the store", key)
		}
		return EntryTracked(key, e)
	}
	plain := func(ctx context.Context) context.Context { return ctx }
	content := func(ctx context.Context) context.Context { return WithContentDepGenSink(ctx, old1921, "ns", "") }
	if !put("before", old1921, plain) {
		t.Fatal("HARNESS: an answer from a watched version must be tracked")
	}
	without := crdBytesObjServing(t, g1921, r1921, []string{new1921.Version}, map[string]bool{new1921.Version: true})
	update(crd, without)
	waitProcessed807(t, 2, "the CRD UPDATE that drops the version")
	if put("page", old1921, plain) {
		t.Error("RED #1921: an answer that read a version nobody watches has no time limit")
	}
	if put("page over a shared list", old1921, content) {
		t.Error("RED #1921: a page that embeds a list of a version nobody watches has no time limit")
	}
	if !put("new version", new1921, plain) {
		t.Error("an answer from the served version lost its tracking")
	}
	update(without, crd) // the CRD serves the old version again
	waitProcessed807(t, 3, "the CRD UPDATE that brings the version back")
	if !put("page", old1921, plain) {
		t.Error("an answer from the version that came back must be tracked again")
	}
}
