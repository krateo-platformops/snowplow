package api

// one_wait_test.go: a LIST of a type whose informer does not sync waits for the
// informer (5 s) before it asks the apiserver. When the apiserver can't list the
// type either, later reads must not wait again. Waits are counted
// (serve_miss_total: sync_timeout is a wait that ran out), never timed.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

// oneWaitHangs as liveCode: the live LIST stays open until its caller leaves.
const oneWaitHangs = 0

const oneWaitLong = 90 * time.Second

// oneWaitRig is one type with two sources: the informer's LIST (informerCode) and
// the live LIST (liveCode). 200 is a list with one item.
type oneWaitRig struct {
	t            *testing.T
	rw           *cache.ResourceWatcher
	rc           *rest.Config
	informerCode atomic.Int64
	liveCode     atomic.Int64
	inNamespace  sync.Map // namespace -> the code of its live LIST, instead of liveCode
	liveLists    atomic.Int64
	hanging      chan struct{}
	before       map[string]uint64
}

func oneWaitMisses() map[string]uint64 {
	m := map[string]uint64{}
	for _, c := range ServeMissSnapshot() {
		m[c.Reason] = c.Count
	}
	return m
}

func newOneWaitRig(t *testing.T, informerCode, liveCode int64) *oneWaitRig {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	resetInternalClientCacheForTest()
	t.Cleanup(resetInternalClientCacheForTest)
	// A group found by navigation gets an informer of its own, which is built anew
	// when the type comes back.
	cache.ResetNavigationDiscoveredGroupsForTest()
	cache.AddNavigationDiscoveredGroup(serve1aGVR.Group)
	t.Cleanup(cache.ResetNavigationDiscoveredGroupsForTest)

	r := &oneWaitRig{t: t, hanging: make(chan struct{}, 8)}
	r.informerCode.Store(informerCode)
	r.liveCode.Store(liveCode)

	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	rbacGroup := "rbac.authorization.k8s.io"
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		serve1aGVR: serve1aListKind,
		{Group: rbacGroup, Version: "v1", Resource: "roles"}:               "RoleList",
		{Group: rbacGroup, Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
		{Group: rbacGroup, Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
		{Group: rbacGroup, Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
	})
	dyn.PrependReactor("list", serve1aGVR.Resource, func(k8stesting.Action) (bool, runtime.Object, error) {
		switch r.informerCode.Load() {
		case http.StatusOK:
			l := &unstructured.UnstructuredList{}
			l.SetAPIVersion(serve1aAPIVersion)
			l.SetKind(serve1aListKind)
			l.SetResourceVersion("900")
			l.Items = append(l.Items, *serve1aItem(0, "from-the-informer", "ns"))
			return true, l, nil
		case http.StatusNotFound:
			return true, nil, apierrors.NewNotFound(serve1aGVR.GroupResource(), "")
		}
		return true, nil, apierrors.NewInternalError(errors.New("no conversion"))
	})
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil || rw == nil {
		t.Fatalf("SETUP: NewResourceWatcher: %v, %v", rw, err)
	}
	r.rw = rw
	t.Cleanup(rw.Stop)

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.liveLists.Add(1)
		code := int(r.liveCode.Load())
		if _, rest, ok := strings.Cut(req.URL.Path, "/namespaces/"); ok {
			ns, _, _ := strings.Cut(rest, "/")
			if c, ok := r.inNamespace.Load(ns); ok {
				code = c.(int)
			}
		}
		if code == oneWaitHangs {
			r.hanging <- struct{}{}
			<-req.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		if code != http.StatusOK {
			fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":%q,"code":%d}`,
				map[int]string{403: "Forbidden", 500: "InternalError"}[code], code)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": serve1aAPIVersion, "kind": serve1aListKind,
			"metadata": map[string]any{"resourceVersion": "900"},
			"items":    []any{serve1aItem(1, "from-the-apiserver", "ns").Object}})
	}))
	t.Cleanup(srv.Close)
	r.rc = &rest.Config{Host: srv.URL, BearerToken: "fake-sa-jwt",
		TLSClientConfig: rest.TLSClientConfig{CAData: pemEncodeCert(srv.Certificate())}}

	rw.EnsureResourceType(serve1aGVR)
	if s := rw.ServabilitySnapshotFor(serve1aGVR); !s.Registered || s.HasSynced {
		t.Fatalf("SETUP: the informer must be registered and unsynced: %+v", s)
	}
	r.before = oneWaitMisses()
	return r
}

// read is one read of a prewarm pass.
func (r *oneWaitRig) read(ctx context.Context) ([]byte, error) {
	return r.readPath(ctx, serve1aListPath)
}

func (r *oneWaitRig) readPath(ctx context.Context, path string) ([]byte, error) {
	ctx = cache.WithServeWatcher(cache.WithInternalRESTConfig(ctx, r.rc), r.rw)
	raw, served, err := dispatchViaInternalRESTConfig(ownClusterCtx(ctx), httpcall.RequestOptions{
		RequestInfo: httpcall.RequestInfo{Path: path},
	})
	if err == nil && !served {
		r.t.Errorf("SETUP: the read was not this dispatcher's")
	}
	return raw, err
}

func (r *oneWaitRig) fails() {
	r.t.Helper()
	if _, err := r.read(context.Background()); err == nil {
		r.t.Fatal("RED: the read of a type that can't be listed has no error")
	}
}

func (r *oneWaitRig) answers(want string) {
	r.t.Helper()
	raw, err := r.read(context.Background())
	if err != nil {
		r.t.Fatalf("RED: the read failed, want %s: %v", want, err)
	}
	if names := serve1aItemsFromRaw(r.t, raw); len(names) != 1 || names[0] != want {
		r.t.Fatalf("RED: the read has %v, want [%s]", names, want)
	}
}

// waited checks how many waits ran out, and how many reads asked the apiserver
// without one, since the rig was made.
func (r *oneWaitRig) waited(when string, ranOut, skipped uint64) {
	r.t.Helper()
	now := oneWaitMisses()
	if got := now["sync_timeout"] - r.before["sync_timeout"]; got != ranOut {
		r.t.Fatalf("RED: %s: %d waits ran out, want %d", when, got, ranOut)
	}
	if got := now["wait_skipped"] - r.before["wait_skipped"]; got != skipped {
		r.t.Fatalf("RED: %s: %d waits skipped, want %d", when, got, skipped)
	}
}

func (r *oneWaitRig) until(what string, cond func(cache.ServabilitySnapshot) bool) {
	r.t.Helper()
	for end := time.Now().Add(oneWaitLong); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if cond(r.rw.ServabilitySnapshotFor(serve1aGVR)) {
			return
		}
	}
	r.t.Fatalf("SETUP: never so: %s", what)
}

func TestOneWait_ATypeThatCannotBeRead(t *testing.T) {
	r := newOneWaitRig(t, 500, 500)
	for i := 0; i < 4; i++ {
		r.fails()
	}
	r.waited("4 reads", 1, 3)
	if got := r.liveLists.Load(); got != 4 {
		t.Fatalf("RED: %d live LISTs for 4 reads, want 4: each read asks", got)
	}

	// It can be read again: the next read has it, and the note is gone.
	r.liveCode.Store(200)
	r.answers("from-the-apiserver")
	r.waited("the read that succeeds", 1, 4)
	r.liveCode.Store(500)
	r.fails()
	r.waited("the read after a success", 2, 4)
}

// Only the first LIST of a large type is slow: its live LIST succeeds, so each read
// gives the informer its chance, as before.
func TestOneWait_ASlowTypeIsWaitedForEachTime(t *testing.T) {
	r := newOneWaitRig(t, 500, 200)
	r.answers("from-the-apiserver")
	r.answers("from-the-apiserver")
	r.waited("2 reads", 2, 0)
}

func TestOneWait_TwoReadsAtTheSameMoment(t *testing.T) {
	r := newOneWaitRig(t, 500, 500)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := r.read(context.Background()); err == nil {
				t.Error("RED: the read of a type that can't be listed has no error")
			}
		}()
	}
	wg.Wait()
	r.fails()
	r.waited("2 reads at once and one after them", 2, 1)
}

// A caller that leaves during the LIST says nothing about the type.
func TestOneWait_ACallerThatLeavesNotesNothing(t *testing.T) {
	r := newOneWaitRig(t, 500, oneWaitHangs)
	ctx, leave := context.WithCancel(context.Background())
	defer leave()
	done := make(chan error, 1)
	go func() { _, err := r.read(ctx); done <- err }()
	select {
	case <-r.hanging:
	case <-time.After(oneWaitLong):
		t.Fatal("SETUP: the live LIST was never sent")
	}
	leave()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("SETUP: the read that was left has no error")
		}
	case <-time.After(oneWaitLong):
		t.Fatal("SETUP: the read did not end with its caller")
	}
	r.liveCode.Store(500)
	r.fails()
	r.waited("the read after the one that was left", 2, 0)
}

// A 403 is about the account and the place it asks, not about the type.
func TestOneWait_ARefusalNotesNothing(t *testing.T) {
	r := newOneWaitRig(t, 500, 403)
	r.fails()
	r.fails()
	r.waited("2 reads answered with 403", 2, 0)
}

// The informer is asked before the note.
func TestOneWait_ASyncedInformerIsUsedAtOnce(t *testing.T) {
	r := newOneWaitRig(t, 500, 500)
	r.fails()
	r.waited("the first read", 1, 0)
	r.informerCode.Store(200)
	r.until("the informer serves", func(s cache.ServabilitySnapshot) bool {
		return s.HasSynced && s.WatchHealthy && s.TypeConfirmed
	})
	r.answers("from-the-informer")
	r.waited("the read of a synced informer", 1, 0)
	if got := r.liveLists.Load(); got != 1 {
		t.Fatalf("RED: %d live LISTs, want 1: the synced informer was not used", got)
	}
}

// A type that is removed and comes back has a new informer, and no note.
func TestOneWait_ANewInformerStartsWithoutTheNote(t *testing.T) {
	r := newOneWaitRig(t, 500, 500)
	r.fails()
	r.rw.RemoveResourceType(serve1aGVR)
	if r.rw.ServabilitySnapshotFor(serve1aGVR).Registered {
		t.Fatal("SETUP: the type is still registered")
	}
	r.rw.EnsureResourceType(serve1aGVR)
	r.fails()
	r.waited("one read before and one after the type came back", 2, 0)
}

// An informer whose LIST is refused (404) is not waited for anyway. No wait ran
// out, so nothing is noted: if the refusal ends, the informer gets its wait.
func TestOneWait_ARefusedInformerNotesNothing(t *testing.T) {
	r := newOneWaitRig(t, 404, 500)
	r.until("the informer's LIST is refused", func(s cache.ServabilitySnapshot) bool { return s.ListRefused })
	r.fails()
	r.waited("the read of a refused type", 0, 0)
	r.informerCode.Store(500)
	r.until("the refusal is over", func(s cache.ServabilitySnapshot) bool { return !s.ListRefused })
	r.fails()
	r.waited("the read after the refusal", 1, 0)
}

// A namespace without objects of the type has nothing to convert: its LIST succeeds while
// the type still can't be read.
func TestOneWait_ANamespaceSaysNothingAboutAnother(t *testing.T) {
	r := newOneWaitRig(t, 500, 500)
	r.inNamespace.Store("b", 200)
	in := func(ns string, ok bool) {
		t.Helper()
		_, err := r.readPath(context.Background(), "/apis/"+serve1aAPIVersion+"/namespaces/"+ns+"/"+serve1aGVR.Resource)
		if (err == nil) != ok {
			t.Fatalf("SETUP: the read in %s: %v, want success = %v", ns, err, ok)
		}
	}
	in("a", false)
	in("b", true)
	in("a", false)
	r.waited("a fails, b succeeds, a again", 1, 2)

	r.inNamespace.Store("a", 200)
	in("a", true)
	r.inNamespace.Store("a", 500)
	in("a", false)
	r.waited("a after a success of its own", 2, 3)
}

// A LIST with a selector may leave out what can't be read.
func TestOneWait_ASelectorSaysNothingAboutTheType(t *testing.T) {
	r := newOneWaitRig(t, 500, 500)
	r.fails()
	r.liveCode.Store(200)
	if _, err := r.readPath(context.Background(), serve1aListPath+"?labelSelector=a%3Db"); err != nil {
		t.Fatalf("SETUP: the read with a selector: %v", err)
	}
	r.liveCode.Store(500)
	r.fails()
	r.waited("one without a selector, one with, one without", 1, 2)
}
