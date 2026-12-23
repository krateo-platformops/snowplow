package cache

// first_list_servable_1787_test.go — #1787: when a newly registered type becomes
// servable. This file uses nothing the change adds, so it runs on main too.
//
//	S1  the normal case, as a read by name registers it: discovery answers at the
//	    registration, the first LIST arrives, the type is servable. GREEN ON MAIN:
//	    the 30 s wait #1787 describes for a read by name is gone since the
//	    registration asks discovery itself (#130 F1b).
//	S2  the first LIST fails and the next one succeeds. RED ON MAIN: the watch stays
//	    marked broken until the next confirmation pass, up to 30 s away.
//	S3  discovery does not list the type yet at the registration (a CRD that was
//	    just created) and does when the first LIST arrives. RED ON MAIN, the same.
//	S4  the first LIST is refused, again and again (a type snowplow may not list):
//	    nothing is marked, and discovery is asked once, as on main. GREEN ON MAIN.
//	S5  two questions to discovery overlap, and the "not there" of the first one arrives
//	    after the "there" of the second: the type stays servable. RED ON MAIN. E11 is
//	    the same with the question that the end of the first LIST asks.
//
// No confirmation pass runs in S1 to S4: what makes the type servable is the
// registration and the first LIST alone.

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

// disco1787 answers for one type. serves decides the n-th question (1-based); it may
// block. nil: always served.
type disco1787 struct {
	gvr    schema.GroupVersionResource
	serves func(n int) (bool, error)

	mu sync.Mutex
	n  int
}

func (d *disco1787) asked() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.n
}

func (d *disco1787) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	out := &metav1.APIResourceList{GroupVersion: gv}
	if gv != d.gvr.GroupVersion().String() {
		return out, nil
	}
	d.mu.Lock()
	d.n++
	n := d.n
	d.mu.Unlock()
	served := true
	if d.serves != nil {
		var err error
		if served, err = d.serves(n); err != nil {
			return nil, err
		}
	}
	if served {
		out.APIResources = []metav1.APIResource{{Name: d.gvr.Resource, Namespaced: true, Kind: "Panel", Verbs: metav1.Verbs{"get", "list", "watch"}}}
	}
	return out, nil
}

// fix1787 is a real watcher with one type, not registered yet, whose n-th LIST can
// be held (holds) or fail (listErr).
type fix1787 struct {
	rw    *ResourceWatcher
	gvr   schema.GroupVersionResource
	disco *disco1787

	mu      sync.Mutex
	holds   map[int64]chan struct{}
	listErr func(n int) error
	lists   int
}

func newFix1787(t *testing.T) *fix1787 {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	ResetResourceVerbsMemoForTest()
	t.Cleanup(ResetResourceVerbsMemoForTest)
	name := strings.ToLower(strings.NewReplacer("/", "", "_", "").Replace(strings.TrimPrefix(t.Name(), "TestIssue1787_")))
	gvr := schema.GroupVersionResource{Group: "x1787.krateo.io", Version: "v1", Resource: "p" + name}
	f := &fix1787{gvr: gvr, disco: &disco1787{gvr: gvr}, holds: map[int64]chan struct{}{}}

	sch := k8sruntime.NewScheme()
	_ = rbacv1.AddToScheme(sch)
	kinds := rbacListKinds()
	kinds[gvr] = "PanelList"
	fake := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(sch, kinds)
	fake.PrependReactor("list", gvr.Resource, func(a k8stesting.Action) (bool, k8sruntime.Object, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.lists++
		if f.listErr != nil {
			if err := f.listErr(f.lists); err != nil {
				return true, nil, err
			}
		}
		obj, err := fake.Tracker().List(gvr, gvr.GroupVersion().WithKind("Panel"), a.GetNamespace())
		if err != nil {
			return true, nil, err
		}
		if l, ok := obj.(*unstructured.UnstructuredList); ok {
			l.SetResourceVersion(clusterListRV) // a recovered watch is told by its position
		}
		return true, obj, nil
	})
	// Navigation-discovered: the informer is the watcher's own, so the type can be
	// torn down and registered again.
	AddNavigationDiscoveredGroup(gvr.Group)
	t.Cleanup(ResetNavigationDiscoveredGroupsForTest)
	rw, err := NewResourceWatcher(context.Background(), newHoldListDynamic(fake, gvr, func(n int64) <-chan struct{} {
		f.mu.Lock()
		defer f.mu.Unlock()
		if ch, ok := f.holds[n]; ok {
			return ch
		}
		return nil
	}))
	if err != nil || rw == nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	t.Cleanup(rw.Stop)
	rw.SetDiscoveryClient(f.disco)
	f.rw = rw
	return f
}

// hold holds the n-th LIST of the type (1-based) until the returned func is called.
func (f *fix1787) hold(t *testing.T, n int64) (release func()) {
	ch := make(chan struct{})
	f.mu.Lock()
	f.holds[n] = ch
	f.mu.Unlock()
	var once sync.Once
	release = func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	return release
}

func (f *fix1787) register(t *testing.T) {
	t.Helper()
	if added, _ := f.rw.EnsureResourceType(f.gvr); !added {
		t.Fatal("PRECONDITION: the type was not registered")
	}
}

func (f *fix1787) wantServable(t *testing.T, within time.Duration, red string) {
	t.Helper()
	for end := time.Now().Add(within); !f.rw.IsServable(f.gvr); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("RED #1787: %s: not servable %s after its registration, with no confirmation pass: %+v", red, within, f.rw.ServabilitySnapshotFor(f.gvr))
		}
	}
}

func TestIssue1787_S1_TheNormalCaseIsServableAtTheFirstList(t *testing.T) {
	f := newFix1787(t)
	f.register(t)
	f.wantServable(t, 5*time.Second, "a type discovery serves")
	if n := f.disco.asked(); n != 1 {
		t.Errorf("discovery was asked %d times for one registration, want once", n)
	}
}

func TestIssue1787_S2_AFirstListThatFailedOnce(t *testing.T) {
	f := newFix1787(t)
	f.listErr = func(n int) error {
		if n == 1 {
			return errors.New("the first LIST fails for the test")
		}
		return nil
	}
	f.register(t)
	f.wantServable(t, 20*time.Second, "the first LIST failed and the second one succeeded")
}

func TestIssue1787_S3_ATypeDiscoveryListsOnlyAfterTheRegistration(t *testing.T) {
	f := newFix1787(t)
	f.disco.serves = func(n int) (bool, error) { return n > 1, nil }
	release := f.hold(t, 1)
	f.register(t)
	release()
	f.wantServable(t, 5*time.Second, "discovery did not list the type at its registration")
	if n := f.disco.asked(); n != 2 {
		t.Errorf("discovery was asked %d times, want twice: at the registration and after the first LIST", n)
	}
}

func TestIssue1787_S4_ATypeThatIsRefused(t *testing.T) {
	f := newFix1787(t)
	f.listErr = func(int) error {
		return apierrors.NewForbidden(f.gvr.GroupResource(), "", errors.New("refused for the test"))
	}
	Deps().RecordList(context.Background(), t.Name(), f.gvr, "ns")
	t.Cleanup(func() { Deps().RemoveL1Key(t.Name()) })
	marks := Deps().dirtyMarkTotal.Load()
	f.register(t)
	waitFor(t, 30*time.Second, "the first LIST to be refused three times", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.lists >= 3
	})
	if got := Deps().dirtyMarkTotal.Load() - marks; got != 0 || Deps().gvrLastTypeBumpSeq(f.gvr) != 0 {
		t.Errorf("RED #1787: %d cells were marked for a type snowplow may not list (type event %d)", got, Deps().gvrLastTypeBumpSeq(f.gvr))
	}
	if n := f.disco.asked(); n != 1 {
		t.Errorf("RED #1787: discovery was asked %d times for a refused type, want once, as on main", n)
	}
	if f.rw.IsServable(f.gvr) {
		t.Error("PRECONDITION: a refused type is not servable")
	}
}

// overlap1787 lets one question to discovery overlap a newer one: ask sends it (or has
// already led to it), discovery says "not there" and the answer is held; then the type is
// there and a pass confirms it; then the old answer arrives: arrived waits until it has
// been dealt with. The type must still be servable. A "not there" that is asked after that
// must count (the control).
func (f *fix1787) overlap1787(t *testing.T, number int, ask, arrived func()) {
	t.Helper()
	var mu sync.Mutex
	there := true
	set := func(v bool) { mu.Lock(); there = v; mu.Unlock() }
	asked, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	f.disco.serves = func(n int) (bool, error) {
		mu.Lock()
		answer := there
		mu.Unlock()
		if n == number {
			close(asked)
			<-held
		}
		return answer, nil
	}
	set(false)
	over := make(chan struct{})
	go func() { defer close(over); ask() }()
	select {
	case <-asked:
	case <-time.After(15 * time.Second):
		t.Fatal("PRECONDITION: the first of the two questions was not asked")
	}
	set(true)
	f.rw.RefreshDiscovery(context.Background())
	if !f.rw.IsServable(f.gvr) {
		t.Fatalf("PRECONDITION: the newer answer confirms the type: %+v", f.rw.ServabilitySnapshotFor(f.gvr))
	}
	release()
	<-over
	arrived()
	if !f.rw.IsServable(f.gvr) {
		t.Fatalf("RED #1787: an older question's \"not there\" made the type unready again: %+v", f.rw.ServabilitySnapshotFor(f.gvr))
	}
	set(false)
	f.rw.RefreshDiscovery(context.Background())
	if f.rw.IsServable(f.gvr) {
		t.Error("CONTROL: a \"not there\" that was asked after the last \"there\" must count")
	}
}

func TestIssue1787_S5_AnOlderNotThereDoesNotUndoANewerThere(t *testing.T) {
	for name, ask := range map[string]func(*fix1787){
		"one": func(f *fix1787) { f.rw.ConfirmResourceType(context.Background(), f.gvr) },
		"some": func(f *fix1787) {
			f.rw.ConfirmResourceTypes(context.Background(), []schema.GroupVersionResource{f.gvr})
		},
		"all": func(f *fix1787) { f.rw.RefreshDiscovery(context.Background()) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFix1787(t)
			f.register(t) // served: the registration's own question is the only one
			f.wantServable(t, 5*time.Second, "a type discovery serves")
			f.overlap1787(t, 2, func() { ask(f) }, func() {}) // ask returns when its answer has been dealt with
		})
	}
}
