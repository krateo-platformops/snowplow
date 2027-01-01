package cache

// store_swap_fixture_test.go — #870: the fixture the build-and-swap arms run
// on. A REAL ResourceWatcher whose informers really list, sync and deliver,
// over a fake dynamic client where:
//
//   - every WATCH of the arm's GVR is a separate FakeWatcher the arm can drive
//     (watchOf: the watch of one copy; watcher(0): the first copy's), and none
//     delivers anything unless the arm pushes it — a store can be made to
//     diverge from the cluster exactly as #237 measured it;
//   - the cluster's truth is the fake's tracker, which every LIST reads;
//   - the n-th LIST of the GVR can be HELD outside the fake's reactor lock;
//   - a recording consumer handler (a registered handler extension) sees every
//     delivery the adapter makes, with its kind, key, resourceVersion and the
//     object's spec value, and can BLOCK a delivery (to hold a listener).
//
// The GVR's group is navigation-discovered, so its informer is OWNED (the
// standalone path, the production streaming path's stand-in without a
// *rest.Config).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	metadatafake "k8s.io/client-go/metadata/fake"
	k8stesting "k8s.io/client-go/testing"
	clientcache "k8s.io/client-go/tools/cache"
)

const swapNS = "swap"

// swapEvent is one delivery the recording consumer saw.
type swapEvent struct {
	kind  string // add | update | delete
	key   string
	rv    string
	v     string // spec.v of the delivered object ("" for a delete)
	oldRV string // the old side's resourceVersion (update, delete)
	inst  string // filled by the fixture: never compared
}

func (e swapEvent) String() string {
	return fmt.Sprintf("%s(%s rv=%s v=%s old=%s)", e.kind, e.key, e.rv, e.v, e.oldRV)
}

// swapRecorder is the recording consumer. block, when set, is called for every
// delivery BEFORE it is recorded; it may block (to hold the listener).
type swapRecorder struct {
	mu     sync.Mutex
	events []swapEvent
	block  func(e swapEvent)
}

func (r *swapRecorder) record(e swapEvent) {
	r.mu.Lock()
	b := r.block
	r.mu.Unlock()
	if b != nil {
		b(e)
	}
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *swapRecorder) setBlock(b func(e swapEvent)) {
	r.mu.Lock()
	r.block = b
	r.mu.Unlock()
}

func (r *swapRecorder) all() []swapEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]swapEvent(nil), r.events...)
}

func (r *swapRecorder) forKey(key string) []swapEvent {
	var out []swapEvent
	for _, e := range r.all() {
		if e.key == key {
			out = append(out, e)
		}
	}
	return out
}

func (r *swapRecorder) since(n int) []swapEvent {
	all := r.all()
	if n > len(all) {
		return nil
	}
	return all[n:]
}

func specV(obj any) string {
	b, ok := itemBytes(obj)
	if !ok {
		return ""
	}
	var m struct {
		Spec struct {
			V string `json:"v"`
		} `json:"spec"`
	}
	_ = json.Unmarshal(b, &m)
	return m.Spec.V
}

func rvOf(obj any) string { return stateOf(obj, obj != nil).rv }

func keyOf(obj any) string {
	k, _ := clientcache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	return k
}

func (r *swapRecorder) handler() clientcache.ResourceEventHandler {
	return clientcache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			r.record(swapEvent{kind: "add", key: keyOf(obj), rv: rvOf(obj), v: specV(obj)})
		},
		UpdateFunc: func(oldObj, newObj any) {
			r.record(swapEvent{kind: "update", key: keyOf(newObj), rv: rvOf(newObj), v: specV(newObj), oldRV: rvOf(oldObj)})
		},
		DeleteFunc: func(obj any) {
			if t, ok := obj.(clientcache.DeletedFinalStateUnknown); ok {
				obj = t.Obj
			}
			r.record(swapEvent{kind: "delete", key: keyOf(obj), oldRV: rvOf(obj)})
		},
	}
}

// swapFix is one arm's world.
type swapFix struct {
	t    *testing.T
	gvr  schema.GroupVersionResource
	fake *dynamicfake.FakeDynamicClient
	rw   *ResourceWatcher
	rec  *swapRecorder

	mu       sync.Mutex
	watchers []*watch.FakeWatcher
	newest   map[schema.GroupVersionResource]*watch.FakeWatcher // of every type
	holds    map[int64]chan struct{}
	lists    int64
	listErr  func(n int64) error
	extra    []schema.GroupVersionResource
	meta     *metadatafake.FakeMetadataClient // the metadata-only variant's cluster
	hdyn     holdListDynamic                  // counts every LIST of the GVR as it is ISSUED
	factory  bool                             // the GVR's informer comes from the shared factory (not owned)
	watchErr atomic.Bool                      // every new WATCH of the GVR fails
	answer   sync.Map                         // type -> func(streams bool) watch.Interface: what its next watches are, a real one when that is nil
	taken    sync.Map                         // the FakeWatchers somebody listens to
	holdEnd  sync.Map                         // a list streamed for a type in here never ends by itself
	streamed atomic.Int64                     // the streamed lists of the GVR that were asked for
	fenceN   int                              // fences written so far
}

// takenWatch says when somebody begins to listen to it: by then its opening has been noted.
type takenWatch struct {
	*watch.FakeWatcher
	taken func()
}

func (w takenWatch) ResultChan() <-chan watch.Event {
	w.taken()
	return w.FakeWatcher.ResultChan()
}

type swapFixOpt func(*swapFix)

// withListErr makes the n-th LIST of the GVR fail with the returned error.
func withListErr(f func(n int64) error) swapFixOpt { return func(s *swapFix) { s.listErr = f } }

// withFactoryBuilt leaves the GVR's group off the navigation-discovered set,
// so its informer comes from the shared dynamic factory (not owned).
func withFactoryBuilt() swapFixOpt { return func(s *swapFix) { s.factory = true } }

// withExtraGVR makes the fake cluster serve another GVR too (silent watch,
// tracker LIST).
func withExtraGVR(g schema.GroupVersionResource) swapFixOpt {
	return func(s *swapFix) { s.extra = append(s.extra, g) }
}

// swapObj is one object of the fixture GVR.
func swapObj(gvr schema.GroupVersionResource, name, rv, v string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": gvr.GroupVersion().String(),
		"kind":       "Panel",
		"metadata": map[string]any{
			"namespace": swapNS, "name": name, "resourceVersion": rv, "uid": "uid-" + name,
		},
		"spec": map[string]any{"v": v},
	}}
}

// newSwapFix builds the fixture with objs seeded and the GVR registered and
// servable. The recording consumer is attached to every instance of the GVR.
func newSwapFix(t *testing.T, gvr schema.GroupVersionResource, objs []*unstructured.Unstructured, opts ...swapFixOpt) *swapFix {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	resetVerificationForArm(t)
	ResetListCellsForTest()
	t.Cleanup(ResetListCellsForTest)
	f := &swapFix{t: t, gvr: gvr, rec: &swapRecorder{}, holds: map[int64]chan struct{}{},
		newest: map[schema.GroupVersionResource]*watch.FakeWatcher{}}
	for _, o := range opts {
		o(f)
	}

	// The recording consumer, through the real extension registry (so it is
	// wrapped by the real adapter on every instance).
	saved := HandlerExtensionsSnapshot()
	ResetHandlerExtensionsForTest()
	for _, e := range saved {
		RegisterHandlerExtension(e)
	}
	RegisterHandlerExtension(HandlerExtension{
		Name:      "swap-recorder-" + t.Name(),
		Predicate: func(g schema.GroupVersionResource) bool { return g == gvr },
		Handlers: func(*ResourceWatcher, schema.GroupVersionResource) clientcache.ResourceEventHandler {
			return f.rec.handler()
		},
	})
	t.Cleanup(func() {
		ResetHandlerExtensionsForTest()
		for _, e := range saved {
			RegisterHandlerExtension(e)
		}
	})

	sch := k8sruntime.NewScheme()
	_ = rbacv1.AddToScheme(sch)
	kinds := rbacListKinds()
	kinds[gvr] = "PanelList"
	for _, g := range f.extra {
		kinds[g] = "PanelList"
	}
	f.fake = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(sch, kinds)
	for _, o := range objs {
		if err := f.fake.Tracker().Create(gvr, o.DeepCopy(), o.GetNamespace()); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	f.fake.PrependWatchReactor("*", func(a k8stesting.Action) (bool, watch.Interface, error) {
		if a.GetResource() == gvr && f.watchErr.Load() {
			return true, nil, apierrors.NewInternalError(errors.New("watch refused"))
		}
		lo, ok := a.(interface{ GetListOptions() metav1.ListOptions })
		streams := ok && lo.GetListOptions().SendInitialEvents != nil && *lo.GetListOptions().SendInitialEvents
		if answer, ok := f.answer.Load(a.GetResource()); ok {
			if w := answer.(func(streams bool) watch.Interface)(streams); w != nil {
				return true, w, nil
			}
		}
		w := watch.NewFakeWithChanSize(256, false)
		t.Cleanup(w.Stop)
		// With the feature on (the package's TestMain turns it off) a list is streamed.
		if streams {
			evs := silentWatchInitialEvents(t, f.fake, a.GetResource(), kinds[a.GetResource()], a.GetNamespace())
			if _, held := f.holdEnd.Load(a.GetResource()); held {
				evs = evs[:len(evs)-1]
			}
			for _, e := range evs {
				w.Action(e.Type, e.Object)
			}
			if a.GetResource() == gvr {
				f.streamed.Add(1)
			}
		}
		f.mu.Lock()
		f.newest[a.GetResource()] = w
		if a.GetResource() == gvr {
			f.watchers = append(f.watchers, w)
		}
		f.mu.Unlock()
		return true, takenWatch{w, func() { f.taken.Store(w, true) }}, nil
	})
	f.fake.PrependReactor("list", gvr.Resource, func(a k8stesting.Action) (bool, k8sruntime.Object, error) {
		f.mu.Lock()
		f.lists++
		n := f.lists
		le := f.listErr
		f.mu.Unlock()
		if le != nil {
			if err := le(n); err != nil {
				return true, nil, err
			}
		}
		obj, err := f.fake.Tracker().List(gvr, gvr.GroupVersion().WithKind("Panel"), a.GetNamespace())
		if err != nil {
			return true, nil, err
		}
		if l, ok := obj.(*unstructured.UnstructuredList); ok {
			l.SetResourceVersion(clusterListRV)
		}
		return true, obj, nil
	})

	if !f.factory {
		AddNavigationDiscoveredGroup(gvr.Group)
	}
	t.Cleanup(ResetNavigationDiscoveredGroupsForTest)

	f.hdyn = newHoldListDynamic(f.fake, gvr, func(n int64) <-chan struct{} {
		f.mu.Lock()
		defer f.mu.Unlock()
		if ch, ok := f.holds[n]; ok {
			return ch
		}
		return nil
	})
	rw, err := NewResourceWatcher(context.Background(), f.hdyn)
	if err != nil || rw == nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	f.rw = rw
	t.Cleanup(rw.Stop)
	prev := Global()
	SetGlobal(rw)
	t.Cleanup(func() { SetGlobal(prev) })

	_, syncCh := rw.EnsureResourceType(gvr)
	select {
	case <-syncCh:
	case <-time.After(30 * time.Second):
		t.Fatal("the GVR's informer never synced")
	}
	f.waitFor("the GVR to be servable", func() bool { return rw.IsServable(gvr) })
	rw.WaitTypesWatchedForTest(t, gvr) // #1787
	f.waitFor("the live copy's watch", func() bool { return f.watcherCount() >= 1 })
	rw.WaitToldForTest(t) // the dep handler too: a swap counts as changed what a handler was never told of
	return f
}

// newSwapFixCluster is newSwapFix for objects of any namespace (a
// cluster-scoped GVR's objects have none).
func newSwapFixCluster(t *testing.T, gvr schema.GroupVersionResource, objs ...*unstructured.Unstructured) *swapFix {
	t.Helper()
	return newSwapFix(t, gvr, objs)
}

// holdList holds the n-th LIST of the GVR (1-based: 1 is the live copy's).
// Returns the release func.
func (f *swapFix) holdList(n int64) func() {
	ch := make(chan struct{})
	f.mu.Lock()
	f.holds[n] = ch
	f.mu.Unlock()
	var once sync.Once
	rel := func() { once.Do(func() { close(ch) }) }
	f.t.Cleanup(rel)
	return rel
}

// listCount is how many LISTs of the GVR have been ISSUED (a held one
// counts as soon as it is issued).
func (f *swapFix) listCount() int64 {
	if f.hdyn.lists == nil {
		return 0
	}
	return f.hdyn.lists.Load()
}

func (f *swapFix) watcherCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.watchers)
}

// watcher returns the i-th watch of the GVR in the order they were opened (0 =
// the first copy's: newSwapFix waits for it). A copy can be installed before its
// watch is open, so with two copies built after the first one the order says
// nothing about whose watch it is: then use watchOf.
func (f *swapFix) watcher(i int) *watch.FakeWatcher {
	f.waitFor(fmt.Sprintf("watch #%d", i), func() bool { return f.watcherCount() > i })
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.watchers[i]
}

// watchOf returns the open watch of copy in itself, and waits for it.
func (f *swapFix) watchOf(in *storeInstance) *watch.FakeWatcher {
	f.t.Helper()
	var w *watch.FakeWatcher
	f.waitFor("the copy's own watch", func() bool {
		f.rw.signs.mu.Lock()
		defer f.rw.signs.mu.Unlock()
		if in.signs.watch == nil {
			return false
		}
		tw, ok := in.signs.watch.src.(takenWatch)
		w = tw.FakeWatcher
		return ok
	})
	return w
}

// writeMuted writes o to the cluster and on the watch of the muted copy c, and
// returns once c's dep handler was told of it (seen only). It runs in a step
// hook, on the install's goroutine: a write that does not arrive is an error
// of its own, so that what the test misses later is not taken for a lost change.
func (f *swapFix) writeMuted(c *storeInstance, o *unstructured.Unstructured) {
	f.t.Helper()
	f.clusterSet(o)
	f.watchOf(c).Modify(o)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok, _ := c.depAdpt.seenObject(keyOf(o)); ok && rvOf(v) == o.GetResourceVersion() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	f.t.Errorf("setup: the new copy was not told of the write to %s within 10 s", keyOf(o))
}

// toldAll waits until every handler of copy c was last told of key at version rv.
// client-go writes the store first and sends to the handlers after that. So a
// write that is only in the store can still be overtaken by the install's own
// unmute, and is then delivered live instead of muted.
func (f *swapFix) toldAll(c *storeInstance, key, rv string) {
	f.t.Helper()
	f.waitFor("every handler to be told of "+key+" at rv "+rv, func() bool {
		for _, a := range c.adaptersSnapshot() {
			if v, ok, _ := a.seenObject(key); !ok || rvOf(v) != rv {
				return false
			}
		}
		return true
	})
}

// sentAll is toldAll for a copy with a handler that is held and can be told
// nothing: it waits until all that c's watch was given so far is on its way to
// every handler. client-go sends one change to all of them before it takes the
// next, so this is so once the dep handler was told of a later one. That one is
// an object of its own, which is gone again at the end.
func (f *swapFix) sentAll(c *storeInstance) {
	f.t.Helper()
	o := swapObj(f.gvr, "zzlater", "1", "later")
	o.SetNamespace(fenceNS)
	told := func(there bool) func() bool {
		return func() bool { _, ok, _ := c.depAdpt.seenObject(keyOf(o)); return ok == there }
	}
	w := f.watchOf(c)
	w.Add(o.DeepCopy())
	f.waitFor("the dep handler to be told of a later object", told(true))
	w.Delete(o.DeepCopy())
	f.waitFor("the dep handler to be told that it is gone", told(false))
}

// clusterSet writes the cluster's truth (the tracker) without any watch
// delivering it: the store diverges.
func (f *swapFix) clusterSet(o *unstructured.Unstructured) {
	f.t.Helper()
	if f.meta != nil {
		pm := &metav1.PartialObjectMetadata{
			TypeMeta:   metav1.TypeMeta{APIVersion: f.gvr.GroupVersion().String(), Kind: "Panel"},
			ObjectMeta: metav1.ObjectMeta{Namespace: o.GetNamespace(), Name: o.GetName(), ResourceVersion: o.GetResourceVersion(), UID: "u"},
		}
		if err := f.meta.Tracker().Update(f.gvr, pm, o.GetNamespace()); err != nil {
			f.t.Fatalf("metadata cluster set: %v", err)
		}
		return
	}
	if err := f.fake.Tracker().Update(f.gvr, o.DeepCopy(), o.GetNamespace()); err != nil {
		if err := f.fake.Tracker().Create(f.gvr, o.DeepCopy(), o.GetNamespace()); err != nil {
			f.t.Fatalf("cluster set: %v", err)
		}
	}
}

func (f *swapFix) clusterDelete(name string) {
	f.t.Helper()
	if err := f.fake.Tracker().Delete(f.gvr, swapNS, name); err != nil {
		f.t.Fatalf("cluster delete: %v", err)
	}
}

// live is the GVR's live instance.
func (f *swapFix) live() *storeInstance { return f.rw.liveInstance(f.gvr) }

// storeObj reads the live store's object for key.
func (f *swapFix) storeObj(key string) (any, bool) {
	in := f.live()
	if in == nil {
		return nil, false
	}
	return in.storeGet(key)
}

func (f *swapFix) waitFor(what string, cond func() bool) {
	f.t.Helper()
	f.waitUpTo(30*time.Second, what, cond)
}

func (f *swapFix) waitUpTo(d time.Duration, what string, cond func() bool) {
	f.t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !cond() {
		f.t.Fatalf("timed out waiting for %s", what)
	}
}

// request asks for a build with reason and keys.
func (f *swapFix) request(reason string, keys ...string) {
	f.t.Helper()
	if !f.rw.requestStoreBuild(f.gvr, reason, keys) {
		f.t.Fatalf("the %s build request was refused", reason)
	}
}

// requestHeld is request with the new copy's LIST held: the copy cannot sync,
// and so cannot be installed, before release is called. A copy read only after
// the request may already be installed on a busy machine, and the build slot is
// then empty.
func (f *swapFix) requestHeld(reason string, keys ...string) (cand *storeInstance, release func()) {
	f.t.Helper()
	release = f.holdList(f.listCount() + 1)
	f.request(reason, keys...)
	if cand = f.rw.storeBuildForTest(f.gvr); cand == nil {
		f.t.Fatal("setup: the request opened no build")
	}
	return cand, release
}

// awaitSwaps waits until n swaps have been installed and the live copy's swap
// has COMPLETED: its delivered channel is closed after step 6, so every key of
// M is queued to every listener and the ledger is open (#928 F4 — the swap's
// own completion event, not a state set at step 3). No build may be in
// progress and no copy retiring.
func (f *swapFix) awaitSwaps(n uint64) {
	f.t.Helper()
	var in *storeInstance
	f.waitFor(fmt.Sprintf("%d swap(s) installed", n), func() bool {
		if StoreSwapStatsSnapshot().Swaps < n {
			return false
		}
		f.rw.mu.RLock()
		defer f.rw.mu.RUnlock()
		in = f.rw.instances[f.gvr]
		return in != nil && in.passedSt3 && f.rw.builds[f.gvr] == nil && len(f.rw.retiring[f.gvr]) == 0
	})
	select {
	case <-in.delivered:
	case <-time.After(30 * time.Second):
		f.t.Fatalf("swap %d was installed but never completed its delivery (step 6)", n)
	}
}

// fenceNS / fenceKey: the fence object (fence) lives in its own namespace, so
// it is in no arm's cell partition and no arm's key set.
const fenceNS = "zzfence-ns"

var fenceKey = fenceNS + "/zzfence"

// fence writes the fence object through the LIVE copy's own watch and waits
// until EVERY adapter of the live instance has recorded it in seen, which each
// does after its consumer returned. A listener is FIFO, so
// every notification queued before the fence has been delivered once the
// fence is seen: a negative check after the fence is decided by an event,
// never by a sleep (#928 F4). Arms that count events skip fenceKey.
func (f *swapFix) fence() {
	f.t.Helper()
	w := f.watchOf(f.live())
	f.mu.Lock()
	f.fenceN++
	n := f.fenceN
	f.mu.Unlock()
	rv := strconv.Itoa(1000 + n)
	o := swapObj(f.gvr, "zzfence", rv, "fence")
	o.SetNamespace(fenceNS)
	f.clusterSet(o)
	if n == 1 {
		w.Add(o.DeepCopy())
	} else {
		w.Modify(o.DeepCopy())
	}
	f.waitFor("the fence at every listener of the live copy", func() bool {
		in := f.live()
		if in == nil {
			return false
		}
		for _, a := range in.adaptersSnapshot() {
			v, ok, _ := a.seenObject(fenceKey)
			if !ok || rvOf(v) != rv {
				return false
			}
		}
		return true
	})
}

// withoutFence drops the fence object's own events.
func withoutFence(evs []swapEvent) []swapEvent {
	var out []swapEvent
	for _, e := range evs {
		if e.key != fenceKey {
			out = append(out, e)
		}
	}
	return out
}

// settle waits until the consumer has received n events in total.
func (f *swapFix) settle(n int) {
	f.t.Helper()
	f.waitFor(fmt.Sprintf("%d consumer events (have %d)", n, len(f.rec.all())), func() bool { return len(f.rec.all()) >= n })
}

func keysOf(evs []swapEvent) string {
	var out []string
	for _, e := range evs {
		out = append(out, e.String())
	}
	sort.Strings(out)
	return strings.Join(out, " ")
}

// swapGVR returns a fresh GVR per arm, so no package-global per-GVR state
// (epochs, list cells, the comparator record) leaks between arms.
func swapGVR(t *testing.T) schema.GroupVersionResource {
	name := strings.ToLower(strings.NewReplacer("/", "", "_", "", "-", "").Replace(t.Name()))
	if len(name) > 40 {
		name = name[len(name)-40:]
	}
	return schema.GroupVersionResource{Group: "swap870.krateo.io", Version: "v1", Resource: "p" + name}
}

func swapKey(name string) string { return swapNS + "/" + name }

// unused guard for imports kept for arms in sibling files.
var _ = metav1.ListOptions{}
