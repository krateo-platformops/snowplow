package api

// copy_1928_test.go — #1928: a reader that joins a read already in flight has data as old
// as that read, although it began later itself. Its own write must be checked against the
// age of the read. (The rest of #1928 is tested in handlers/dispatchers.)
//
// Mutation: do not note the age of a joined read → RED.

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// putCopy1928 stores e as the content copy of (gvr, ns, name) the way a fill does: the
// store records when the resolve that read it began. Readers take only such a copy (#1928).
func putCopy1928(store *cache.ResolvedCacheStore, gvr schema.GroupVersionResource, ns, name string, e *cache.ResolvedEntry) bool {
	key := cache.ComputeKey(contentKeyInputs(gvr, ns, name))
	ctx := cache.WithContentDepGenSink(context.Background(), gvr, ns, name)
	return store.PutResolvedIfGen(ctx, fixtureStoreVerdict, key, e, store.CaptureGen(key))
}

func TestSharedCopy1928_AJoinedReadIsAsOldAsItsBeginning(t *testing.T) {
	const outer = "L1_outer_1928"
	dyn := newFill710Watcher(t, 5)
	store := cache.ResolvedCache()
	fill710Reset(t)
	resetContentFlightsForTest()
	call := httpcall.RequestOptions{RequestInfo: httpcall.RequestInfo{
		Path: "/apis/composition.krateo.io/v1/namespaces/" + r1Ns + "/fullstackapps/" + stamp765Item, Verb: ptr.To(http.MethodGet)}}
	read := func(ctx context.Context) chan bool {
		done := make(chan bool, 1)
		go func() { _, served, ok, _, _ := apistageContentServe(ctx, store, call, false); done <- ok && served }()
		return done
	}
	wantServed := func(who string, done chan bool) {
		t.Helper()
		select {
		case ok := <-done:
			if !ok {
				t.Fatalf("PRECONDITION: %s was not served", who)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("PRECONDITION: %s never returned", who)
		}
	}

	_, hasRead, release := stamp765HoldDispatches(t, 1)
	first := read(r1Ctx())
	stamp765WaitClosed(t, "the first read never started", hasRead[0])

	// The object changes. The change has its number; it has not reached the object yet.
	numbered, goOn := make(chan struct{}), make(chan struct{})
	letItGo := sync.OnceFunc(func() { close(goOn) })
	t.Cleanup(letItGo)
	var once atomic.Bool
	t.Cleanup(cache.SetDepBumpHookForTest(func(stage string) {
		if stage == "after_add" && once.CompareAndSwap(false, true) {
			close(numbered)
			<-goOn
		}
	}))
	before := cache.DepGenEpochNow()
	if _, err := dyn.Resource(r1FsaGVR).Namespace(r1Ns).Update(context.Background(), fill710FSA(1, r1FreshManaged), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	stamp765WaitClosed(t, "the change never arrived", numbered)

	ctx := cache.WithL1KeyContext(r1Ctx(), outer) // the second reader begins now
	second := read(ctx)
	if !fill710WaitFor(10*time.Second, func() bool { return ContentFillStatsSnapshot().Joined["absent"] == 1 }) {
		t.Fatal("PRECONDITION: the second reader did not join the first one's read")
	}
	letItGo()
	if !fill710WaitFor(10*time.Second, func() bool { return cache.ContentCoordinateMovedSince(r1FsaGVR, r1Ns, stamp765Item, before) }) {
		t.Fatal("PRECONDITION: the change never reached the object")
	}
	release[0]()
	wantServed("the first reader", first)
	wantServed("the second reader", second)

	var refreshed atomic.Int64
	t.Cleanup(cache.SetDepGenRemarkObserverForTest(func(key, reason string) {
		if key == outer && reason == "moved" {
			refreshed.Add(1)
		}
	}))
	cache.Deps().Record(ctx, outer, r1FsaGVR, r1Ns, stamp765Item) // as the resolver does for the call
	if !store.PutResolvedIfGen(ctx, fixtureStoreVerdict, outer, &cache.ResolvedEntry{RawJSON: []byte(`{}`)}, store.CaptureGen(outer)) {
		t.Fatal("PRECONDITION: the second reader's answer was not stored")
	}
	if got := refreshed.Load(); got != 1 {
		t.Fatalf("RED: the second reader's answer holds what was read before the change and is refreshed %d times, want once", got)
	}
}
