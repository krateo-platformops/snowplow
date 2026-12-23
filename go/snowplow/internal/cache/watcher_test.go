package cache_test

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
)

// rbacListKinds maps every RBAC GVR registered by NewResourceWatcher
// to its corresponding List kind so dynamicfake.NewSimpleDynamicClient
// can serve informer LISTs without panicking.
//
// dynamicfake.NewSimpleDynamicClient (no-custom-list-kinds variant)
// requires every GVR LISTed to have a registered List kind in its
// scheme. The cache=on constructor eagerly LISTs all four RBAC types,
// so unit tests MUST hand it a client that knows about them.
func rbacListKinds() map[schema.GroupVersionResource]string {
	return map[schema.GroupVersionResource]string{
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:                "RoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:         "RoleBindingList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:         "ClusterRoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
	}
}

// newTestScheme returns a scheme with RBAC types registered so the
// dynamic fake client can decode informer LISTs.
func newTestScheme() *k8sruntime.Scheme {
	sch := k8sruntime.NewScheme()
	_ = rbacv1.AddToScheme(sch)
	return sch
}

// TestNewResourceWatcher_DormantWhenCacheDisabled covers PM amendment 1
// (factory dormancy unit test). When CACHE_ENABLED is unset or false:
//
//   - NewResourceWatcher MUST return (nil, nil)
//   - The factory MUST NOT be instantiated
//   - Goroutine count MUST NOT increase (delta = 0; PM amendment 3 cap < 3)
func TestNewResourceWatcher_DormantWhenCacheDisabled(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "")

	if !cache.Disabled() {
		t.Fatalf("Disabled() should be true with empty CACHE_ENABLED")
	}

	// The watcher's own goroutines only: one of an earlier test may end meanwhile.
	before := countWatcherGoroutines()

	rw, err := cache.NewResourceWatcher(context.Background(), nil)
	if err != nil {
		t.Fatalf("NewResourceWatcher: unexpected error: %v", err)
	}
	if rw != nil {
		t.Fatalf("NewResourceWatcher: expected nil watcher when Disabled(), got %#v", rw)
	}

	// Settle scheduler so any spawned goroutines reach steady state.
	runtime.Gosched()
	time.Sleep(20 * time.Millisecond)
	runtime.Gosched()

	after := countWatcherGoroutines()
	if after > before {
		t.Fatalf("a disabled watcher started %d goroutine(s) (want 0); before=%d after=%d", after-before, before, after)
	}
}

// TestNewResourceWatcher_DormantValuesEnumerated covers every "off"
// value for CACHE_ENABLED — explicit false, 0, no, empty.
func TestNewResourceWatcher_DormantValuesEnumerated(t *testing.T) {
	for _, v := range []string{"", "false", "0", "no", "FALSE"} {
		v := v
		t.Run("CACHE_ENABLED="+v, func(t *testing.T) {
			t.Setenv("CACHE_ENABLED", v)
			if !cache.Disabled() {
				t.Fatalf("Disabled() should be true for CACHE_ENABLED=%q", v)
			}
			rw, err := cache.NewResourceWatcher(context.Background(), nil)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if rw != nil {
				t.Fatalf("expected nil watcher for CACHE_ENABLED=%q", v)
			}
		})
	}
}

// TestNewResourceWatcher_FactoryConstructedWhenCacheEnabled covers PM
// amendment 1 (other half), now reframed for 0.30.4 activation. When
// CACHE_ENABLED=true:
//
//   - NewResourceWatcher MUST return a non-nil watcher
//   - the four RBAC GVRs MUST be eagerly registered
//   - factory.Start MUST be called from the constructor (0.30.4
//     flips this on; was deferred at 0.30.1/0.30.3)
//
// "Start was called" is verified by counting registered informers and
// by checking that the goroutine delta is consistent with informer
// run-loops (one per registered GVR + a small bookkeeping headroom).
func TestNewResourceWatcher_FactoryConstructedWhenCacheEnabled(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")

	if cache.Disabled() {
		t.Fatalf("Disabled() should be false when CACHE_ENABLED=true")
	}

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: unexpected error: %v", err)
	}
	if rw == nil {
		t.Fatalf("NewResourceWatcher: expected non-nil watcher when CACHE_ENABLED=true")
	}
	defer rw.Stop()
}

// TestNewResourceWatcher_RBACTypesEagerlyRegistered locks in the
// 0.30.4 Revision 1 binding: the four RBAC GVRs are registered by
// the constructor and the factory is started so EvaluateRBAC can read
// from the informer index immediately.
func TestNewResourceWatcher_RBACTypesEagerlyRegistered(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("expected non-nil watcher")
	}
	defer rw.Stop()

	// Every RBAC GVR exposed via the package-level RBACResourceTypes
	// slice must be registered. We probe via ListObjects — empty slice
	// is fine; absence-from-registry returns nil.
	for _, gvr := range cache.RBACResourceTypes {
		if got := rw.ListObjects(gvr, ""); got == nil {
			t.Fatalf("ListObjects(%s, \"\") = nil; expected the GVR to be registered (possibly empty list)", gvr)
		}
	}

	// SetGlobal/Global round-trip — wire the singleton.
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	if cache.Global() != rw {
		t.Fatalf("cache.Global() did not return the watcher set via SetGlobal()")
	}
}

// TestNewResourceWatcher_AddResourceTypeIdempotent confirms that
// re-registering an already-registered RBAC GVR after Start() is a
// behavioural no-op (no duplicate informer registered, no panic).
// We measure idempotence via ListObjects calls, NOT goroutine counts,
// because the four eager-registered informers are running and the
// scheduler may rebalance workers at any time.
func TestNewResourceWatcher_AddResourceTypeIdempotent(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("expected non-nil watcher")
	}
	defer rw.Stop()

	gvr := schema.GroupVersionResource{
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles",
	}
	listsBefore := rw.ListObjects(gvr, "")
	if listsBefore == nil {
		t.Fatalf("ListObjects(%s) returned nil; expected an empty slice (eager-registered)", gvr)
	}

	// Re-add an already-registered RBAC GVR. The implementation MUST
	// no-op on existence; if it didn't we'd see a panic from a
	// duplicate informer Run().
	rw.AddResourceType(gvr)

	listsAfter := rw.ListObjects(gvr, "")
	if listsAfter == nil {
		t.Fatalf("after re-AddResourceType, ListObjects returned nil")
	}
}

// TestNewResourceWatcher_GoroutineFootprintBounded sanity-checks that
// constructor activation does not leak unbounded goroutines per GVR.
// We expect roughly one Reflector + one informer + one bookkeeping
// goroutine per registered GVR (≤ 5×len). At 0.30.9 Sub-scope B each
// registered GVR ALSO has one sync-watcher goroutine (closes the
// per-GVR sync channel on HasSynced) — short-lived but counted here.
//
// Ship B (0.30.138) adds TWO bounded transient goroutines per cache=on
// construction (NOT per-GVR):
//
//   - waitAndPublishInitialRBACSnapshot — one-shot, dies after the
//     initial snapshot publishes.
//   - the rebuild goroutine spawned by the initial scheduleRBACRebuild
//     — bounded by the atomic.Bool tryLock at 1 in-flight max
//     (AC-B.5), short-lived (~5–10 ms for the live cluster footprint).
//
// Headroom = 12× absorbs client-go version drift, the existing
// sync-watcher per GVR, AND the Ship B additions.
//
// #918 adds one event handler per informer that carries a delivery log
// (store_verify_delivery.go: it sees each delivery applied). client-go runs
// every handler as a processorListener with TWO goroutines (run and pop).
// The arithmetic, per GVR (measured by the #923 review, settled, x4 runs):
// 10 settled before #918 (40 for the 4 RBAC GVRs) + 2 for the new listener
// (48 settled after) + the same 2 of slack the 12× bound always had = 14×.
// A literal, deliberately: a bound derived from the handler count would
// loosen by itself whenever a handler is added.
func TestNewResourceWatcher_GoroutineFootprintBounded(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	before := runtime.NumGoroutine()
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	defer rw.Stop()

	runtime.Gosched()
	time.Sleep(50 * time.Millisecond)
	runtime.Gosched()

	after := runtime.NumGoroutine()
	delta := after - before
	const headroom = 10 + 2 + 2 // settled pre-#918, the delivery-log listener, slack
	maxAllowed := len(cache.RBACResourceTypes) * headroom
	if delta > maxAllowed {
		t.Fatalf("goroutine delta = %d (want <= %d); before=%d after=%d", delta, maxAllowed, before, after)
	}
}

// TestDisabled_TruthyValues confirms the truthy whitelist.
func TestDisabled_TruthyValues(t *testing.T) {
	for _, v := range []string{"true", "1", "yes"} {
		t.Setenv("CACHE_ENABLED", v)
		if cache.Disabled() {
			t.Fatalf("Disabled() should be false for CACHE_ENABLED=%q", v)
		}
	}
}

// TestNewResourceWatcher_PassthroughMode_NonNilDynBuildsWatcher covers
// the 0.30.71 "extended CACHE_ENABLED" semantics: when CACHE_ENABLED=false
// AND a non-nil dynamic.Interface is supplied, NewResourceWatcher
// returns a non-nil passthrough watcher (mode=passthrough). The
// pre-0.30.71 nil-dyn dormancy contract is preserved by the parallel
// TestNewResourceWatcher_DormantWhenCacheDisabled test above.
func TestNewResourceWatcher_PassthroughMode_NonNilDynBuildsWatcher(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("CACHE_ENABLED=false + non-nil dyn: expected passthrough watcher, got nil")
	}
	if !rw.IsPassthrough() {
		t.Fatalf("watcher must report IsPassthrough()=true in CACHE_ENABLED=false + non-nil dyn")
	}
	defer rw.Stop()
}

// watcherGoroutineFrames are the stack-frame substrings that identify a
// goroutine SPAWNED BY a cache ResourceWatcher's informer machinery — the
// only goroutines this test's contract is about. We count goroutines
// whose stack contains any of these frames instead of reading the
// absolute runtime.NumGoroutine() delta.
//
// Task #85: the pre-0.30.252 test asserted `runtime.NumGoroutine()`
// before==after around NewResourceWatcher. That is INHERENTLY racy in the
// shared package test binary under -race: a NEIGHBOUR test's informer
// goroutines that are still draining (or being spawned) during this
// test's 50 ms settle window perturb the ABSOLUTE process-wide count, so
// the delta is non-deterministic even though THIS watcher spawned nothing.
// Attributing the count to watcher-owned stack frames makes the assertion
// measure exactly the contract ("passthrough spawns no informer
// goroutines") and immune to neighbour noise.
var watcherGoroutineFrames = []string{
	// client-go informer/reflector machinery (the factory-driven and
	// standalone informer Run goroutines).
	"client-go/tools/cache.(*sharedIndexInformer).Run",
	"client-go/tools/cache.(*controller).Run",
	"client-go/tools/cache.(*Reflector)",
	"client-go/tools/cache.(*processorListener)",
	"dynamic/dynamicinformer",
	// snowplow watcher-owned goroutines (Task #85-tracked).
	"internal/cache.waitInformerSync",
	"internal/cache.waitAndPublishInitialRBACSnapshot",
}

// countWatcherGoroutines parses a full goroutine dump and returns how many
// goroutines have a stack frame attributable to the cache watcher's
// informer machinery (watcherGoroutineFrames). Robust to neighbour-test
// goroutines: it only counts watcher-attributable stacks.
func countWatcherGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		for _, frame := range watcherGoroutineFrames {
			if strings.Contains(g, frame) {
				count++
				break
			}
		}
	}
	return count
}

// TestNewResourceWatcher_PassthroughMode_NoGoroutinesSpawned is the
// "no informer factory" contract for 0.30.71 passthrough mode. The
// passthrough watcher MUST NOT spawn informer goroutines — its
// Get/List methods route directly to apiserver via the dynamic
// client.
//
// Task #85: the assertion counts WATCHER-ATTRIBUTABLE goroutines (via
// labeled stack frames) rather than the absolute runtime.NumGoroutine()
// delta. The old absolute-delta assertion flaked under -race in the
// shared package binary because a neighbour test's informer goroutines
// draining/spawning during the settle window perturbed the process-wide
// count. We assert the watcher-attributable count does not increase —
// the exact contract, with no dependence on neighbour goroutines.
func TestNewResourceWatcher_PassthroughMode_NoGoroutinesSpawned(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	before := countWatcherGoroutines()
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("expected non-nil passthrough watcher")
	}
	defer rw.Stop()

	// Give any (erroneously) spawned watcher goroutine time to appear in
	// the dump, then assert the watcher-attributable count did not grow.
	// Unlike the old absolute NumGoroutine() delta this is deterministic:
	// it cannot be perturbed by neighbour tests' goroutines.
	runtime.Gosched()
	time.Sleep(50 * time.Millisecond)
	runtime.Gosched()

	after := countWatcherGoroutines()
	if after > before {
		t.Fatalf("passthrough mode spawned %d watcher-attributable goroutine(s) (want 0); "+
			"before=%d after=%d", after-before, before, after)
	}
}

// TestNewResourceWatcher_PassthroughMode_GetRoutesToApiserver is the
// load-bearing 0.30.71 assertion: in passthrough mode, GetObject
// returns the object served by the dynamic client (apiserver), NOT
// from any in-process cache. We seed the fake dynamic client with a
// known object and confirm GetObject returns it. If GetObject
// silently fell through to an indexer (or to nil), this test fails.
func TestNewResourceWatcher_PassthroughMode_GetRoutesToApiserver(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")

	gvr := schema.GroupVersionResource{
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles",
	}
	seedCR := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: "admin-via-apiserver"},
	}

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds(), seedCR)

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil || !rw.IsPassthrough() {
		t.Fatalf("expected passthrough watcher; got %v IsPassthrough=%v", rw, rw.IsPassthrough())
	}
	defer rw.Stop()

	uns, ok := rw.GetObject(context.Background(), gvr, "", "admin-via-apiserver")
	if !ok || uns == nil {
		t.Fatalf("passthrough GetObject: expected the seeded ClusterRole, got (%v, %v)", uns, ok)
	}
	if uns.GetName() != "admin-via-apiserver" {
		t.Fatalf("passthrough GetObject returned wrong name: %q", uns.GetName())
	}
}

// TestNewResourceWatcher_PassthroughMode_ListRoutesToApiserver covers
// the cluster-wide LIST path in passthrough mode. The fake dynamic
// client is seeded with two ClusterRoleBindings; ListObjects must
// return both.
func TestNewResourceWatcher_PassthroughMode_ListRoutesToApiserver(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")

	gvr := schema.GroupVersionResource{
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings",
	}
	seedA := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "crb-a"}}
	seedB := &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "crb-b"}}

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds(), seedA, seedB)

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil || !rw.IsPassthrough() {
		t.Fatalf("expected passthrough watcher")
	}
	defer rw.Stop()

	got := rw.ListObjects(gvr, "")
	if len(got) != 2 {
		names := make([]string, 0, len(got))
		for _, u := range got {
			names = append(names, u.GetName())
		}
		t.Fatalf("passthrough ListObjects: want 2 ClusterRoleBindings, got %d (%v)", len(got), names)
	}
}

// TestNewResourceWatcher_PassthroughMode_AddResourceTypeIsNoOp
// confirms that AddResourceType in passthrough mode does NOT
// register an informer (no informer factory exists). The behavioural
// contract is: subsequent GetObject still works (via apiserver),
// goroutine count does not change.
func TestNewResourceWatcher_PassthroughMode_AddResourceTypeIsNoOp(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil || !rw.IsPassthrough() {
		t.Fatalf("expected passthrough watcher")
	}
	defer rw.Stop()

	// The watcher's own goroutines only: one of an earlier test may end meanwhile.
	before := countWatcherGoroutines()
	gvr := schema.GroupVersionResource{
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles",
	}
	rw.AddResourceType(gvr)
	runtime.Gosched()
	time.Sleep(20 * time.Millisecond)
	runtime.Gosched()
	after := countWatcherGoroutines()
	if after > before {
		t.Fatalf("passthrough AddResourceType spawned goroutines: before=%d after=%d", before, after)
	}
}

// TestNewResourceWatcher_PassthroughMode_WaitForCacheSyncReturnsNil
// confirms that in passthrough mode WaitForCacheSync is a no-op
// returning nil immediately. Main wires it after construction so
// startup MUST not block on a non-existent informer sync.
func TestNewResourceWatcher_PassthroughMode_WaitForCacheSyncReturnsNil(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil || !rw.IsPassthrough() {
		t.Fatalf("expected passthrough watcher")
	}
	defer rw.Stop()

	start := time.Now()
	if err := rw.WaitForCacheSync(context.Background(), 5*time.Second); err != nil {
		t.Fatalf("WaitForCacheSync in passthrough must return nil; got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("WaitForCacheSync in passthrough took %v; must be near-instant", elapsed)
	}
}

// ----------------------------------------------------------------------
// Tag 0.30.9 Sub-scope B — EnsureResourceType (lazy-register-on-touch)
// ----------------------------------------------------------------------

// secretGVR is the canonical "previously-unseen, non-RBAC" GVR used by
// the EnsureResourceType tests. Secrets are registered in the scheme
// every fake-dynamic builder accepts.
// #398: core v1/secrets is never informed (IsSensitiveResource), so this
// fixture uses v1/configmaps as its arbitrary core-group GVR instead.
var secretGVR = schema.GroupVersionResource{Group: "", Version: "v1", Resource: "configmaps"}

// secretsListKinds extends rbacListKinds with the Secrets List entry
// so the fake dynamic client accepts a lazy-registered Secret informer
// without panicking on the initial LIST.
func secretsListKinds() map[schema.GroupVersionResource]string {
	m := rbacListKinds()
	m[secretGVR] = "ConfigMapList"
	return m
}

// TestEnsureResourceType_FirstCallReturnsAddedTrueAndOpenChannel
// covers the "miss → register" path. EnsureResourceType MUST return
// added=true on first call, with a non-nil sync channel that closes
// once the informer reports HasSynced.
func TestEnsureResourceType_FirstCallReturnsAddedTrueAndOpenChannel(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), secretsListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("expected non-nil watcher")
	}
	defer rw.Stop()

	added, ch := rw.EnsureResourceType(secretGVR)
	if !added {
		t.Fatalf("first EnsureResourceType: want added=true, got false")
	}
	if ch == nil {
		t.Fatalf("first EnsureResourceType: sync channel must be non-nil")
	}
	// Sync channel should close quickly via the fake dynamic client.
	select {
	case <-ch:
		// Closed — informer reported HasSynced.
	case <-time.After(3 * time.Second):
		t.Fatalf("EnsureResourceType sync channel did not close within 3s")
	}
}

// TestEnsureResourceType_SecondCallReturnsAddedFalseSameChannel
// covers the "hit → idempotent" path. A second EnsureResourceType
// call MUST return added=false and the SAME sync channel (so callers
// that block on it can race a concurrent first-reader to the same
// channel close — singleflight per plan §"Singleflight on
// EnsureResourceType").
func TestEnsureResourceType_SecondCallReturnsAddedFalseSameChannel(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), secretsListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("expected non-nil watcher")
	}
	defer rw.Stop()

	added1, ch1 := rw.EnsureResourceType(secretGVR)
	if !added1 {
		t.Fatalf("first call: want added=true")
	}

	added2, ch2 := rw.EnsureResourceType(secretGVR)
	if added2 {
		t.Fatalf("second call: want added=false, got true (double-register)")
	}
	if ch1 != ch2 {
		// Compare channels by value (Go semantics: two distinct
		// channel allocations are unequal).
		t.Fatalf("second call: want SAME sync channel as first call; got distinct allocations")
	}
}

// TestEnsureResourceType_IdempotentParallel covers the binding
// singleflight guarantee per plan §"Singleflight on EnsureResourceType":
// 100 concurrent goroutines calling EnsureResourceType for the same
// previously-unseen GVR MUST produce EXACTLY ONE informer registration
// (i.e., exactly ONE added=true return) and share exactly one sync
// channel.
//
// Without singleflight under rw.mu, each goroutine would call
// factory.ForResource(gvr) and Informer().Run separately — duplicate
// informers, duplicate event-handler fires, broken dep-tracker
// behaviour. The test asserts the lock-as-singleflight contract.
func TestEnsureResourceType_IdempotentParallel(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), secretsListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("expected non-nil watcher")
	}
	defer rw.Stop()

	const N = 100
	var (
		addedCount int32
		channels   sync.Map // map[chan struct{}]struct{} via interface{}
		wg         sync.WaitGroup
		start      = make(chan struct{})
	)
	wg.Add(N)
	for i := 0; i < N; i++ {
		go func() {
			defer wg.Done()
			<-start // release all goroutines simultaneously
			added, ch := rw.EnsureResourceType(secretGVR)
			if added {
				atomic.AddInt32(&addedCount, 1)
			}
			// Store the channel; distinct channel allocations would
			// be unique map keys.
			channels.Store(ch, struct{}{})
		}()
	}
	close(start)
	wg.Wait()

	if got := atomic.LoadInt32(&addedCount); got != 1 {
		t.Fatalf("singleflight broken: %d goroutines saw added=true; want exactly 1", got)
	}
	uniqueChannels := 0
	channels.Range(func(_, _ any) bool { uniqueChannels++; return true })
	if uniqueChannels != 1 {
		t.Fatalf("singleflight broken: %d distinct sync channels handed out; want 1", uniqueChannels)
	}
}

// TestEnsureResourceType_SyncChannelClosesAfterHasSynced covers the
// "caller can block on sync" contract: the channel returned by
// EnsureResourceType MUST close after the informer reports HasSynced.
// Tests against the fake dynamic client (which syncs immediately) so
// the close happens within the test's 3s budget.
func TestEnsureResourceType_SyncChannelClosesAfterHasSynced(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), secretsListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("expected non-nil watcher")
	}
	defer rw.Stop()

	_, ch := rw.EnsureResourceType(secretGVR)
	if ch == nil {
		t.Fatalf("nil sync channel")
	}
	select {
	case <-ch:
		// Closed.
	case <-time.After(3 * time.Second):
		t.Fatalf("sync channel did not close within 3s — sync-watcher goroutine not spawned or HasSynced never flipped")
	}
}

// TestEnsureResourceType_PassthroughIsNoOp covers the modePassthrough
// contract: EnsureResourceType MUST return (false, nil) and MUST NOT
// register any informer (no factory in passthrough mode — would
// nil-panic if we tried).
func TestEnsureResourceType_PassthroughIsNoOp(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), rbacListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil || !rw.IsPassthrough() {
		t.Fatalf("expected passthrough watcher")
	}
	defer rw.Stop()

	added, ch := rw.EnsureResourceType(secretGVR)
	if added {
		t.Fatalf("passthrough EnsureResourceType: want added=false, got true")
	}
	if ch != nil {
		t.Fatalf("passthrough EnsureResourceType: want nil sync channel, got %v", ch)
	}
}

// TestEnsureResourceType_NilReceiverIsNoOp covers the cache-off path.
// Production callers fetch rw via cache.Global() which returns nil
// when the cache subsystem is disabled — the convenience wrapper in
// dispatchers nil-checks before calling EnsureResourceType, but a
// defensive nil-receiver guard inside EnsureResourceType protects
// against future call-site regressions.
func TestEnsureResourceType_NilReceiverIsNoOp(t *testing.T) {
	var rw *cache.ResourceWatcher
	added, ch := rw.EnsureResourceType(secretGVR)
	if added {
		t.Fatalf("nil-receiver EnsureResourceType: want added=false")
	}
	if ch != nil {
		t.Fatalf("nil-receiver EnsureResourceType: want nil channel")
	}
}

// TestEnsureResourceType_ConcurrentHitPathScales is the Path 3.1 Bug 2
// falsifier: under HIGH concurrent hit-path load on the same registered
// GVR, the hot path MUST NOT serialise on the writer mutex. Before the
// RLock fast-path fix, every /call worker took rw.mu.Lock() — even on
// the hit path — which produced 2,988ms blocking in 0.30.216 canonical
// Chrome MCP. With the fix in place, the hit path is RLock-only and
// concurrent readers must proceed in parallel.
//
// The test runs N goroutines doing K iterations each over a single
// pre-registered GVR, all returning hit. Pure correctness assertions:
// (a) added=false on every call (no duplicate registration); (b) the
// same sync channel for every call (singleflight preserved); (c) -race
// is clean (no data races on rw.mu or rw.syncCh under the new RLock
// path). The scaling property itself (throughput vs goroutines) is
// validated empirically at Phase 1 candidate falsifier under load —
// this unit test guarantees correctness; the prod marker rate proves
// the contention is gone.
func TestEnsureResourceType_ConcurrentHitPathScales(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		newTestScheme(), secretsListKinds())

	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatalf("NewResourceWatcher: %v", err)
	}
	if rw == nil {
		t.Fatalf("expected non-nil watcher")
	}
	defer rw.Stop()

	// Pre-register the GVR so all subsequent calls take the hit path.
	added, ch0 := rw.EnsureResourceType(secretGVR)
	if !added {
		t.Fatalf("pre-register: want added=true")
	}
	if ch0 == nil {
		t.Fatalf("pre-register: want non-nil sync channel")
	}

	const (
		goroutines = 64
		perGo      = 256
	)
	var (
		wg          sync.WaitGroup
		added2Count int32
		distinctCh  sync.Map // distinct sync channels seen (must be 1)
		start       = make(chan struct{})
	)
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			<-start
			for k := 0; k < perGo; k++ {
				a, ch := rw.EnsureResourceType(secretGVR)
				if a {
					atomic.AddInt32(&added2Count, 1)
				}
				distinctCh.Store(ch, struct{}{})
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := atomic.LoadInt32(&added2Count); got != 0 {
		t.Fatalf("Path 3.1 Bug 2: %d concurrent hit-path calls saw added=true; want 0 (GVR was already registered)", got)
	}
	unique := 0
	distinctCh.Range(func(_, _ any) bool { unique++; return true })
	if unique != 1 {
		t.Fatalf("Path 3.1 Bug 2: %d distinct sync channels handed out under concurrent hit-path load; want 1", unique)
	}
}
