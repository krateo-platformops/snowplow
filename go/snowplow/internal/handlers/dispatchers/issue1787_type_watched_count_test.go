package dispatchers

// issue1787_type_watched_count_test.go — #1787: what the event "snowplow now watches this
// type" costs. A page that reads three types nobody watched yet is computed
//
//	2 times  if their events come while it is computed the first time
//	4 times  if they come one by one after it was stored: once, and once per event
//	1 time   if it begins after them, and so is every later one
//
// The page counts in issue1787_full_list_test.go (apiref) are those of a widget that is
// cut from a stored full list.

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sdynamic "k8s.io/client-go/dynamic"
)

// t1787Three is a page with one stage for each of three types. Nobody watches them yet,
// and the first LIST of each is held until its own release. An answer from the apiserver
// says "k":"v", one from the informer holds t1787New.
type t1787Three struct {
	*i677Env
	gvrs    []schema.GroupVersionResource
	release []func()
	dialled atomic.Int64 // requests for the three objects
}

func newT1787Three(t *testing.T) *t1787Three {
	t.Helper()
	p := &t1787Three{}
	var stages []map[string]any
	var names []string
	for _, res := range []string{"configmaps", "services", "endpoints"} {
		p.gvrs, names = append(p.gvrs, schema.GroupVersionResource{Version: "v1", Resource: res}), append(names, res)
		stages = append(stages, i677Stage(res, "/api/v1/namespaces/team-a/"+res+"/three"))
	}
	const rg = "rbac.authorization.k8s.io"
	objs := []k8sruntime.Object{
		&rbacv1.Role{TypeMeta: metav1.TypeMeta{APIVersion: rg + "/v1", Kind: "Role"}, ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "t1787"},
			Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: names, Verbs: []string{"get"}}}},
		&rbacv1.RoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: rg + "/v1", Kind: "RoleBinding"}, ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "t1787"},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rg, Name: i677Rep}}, RoleRef: rbacv1.RoleRef{APIGroup: rg, Kind: "Role", Name: "t1787"}},
	}
	gates := map[string]chan struct{}{}
	for _, g := range p.gvrs {
		objs = append(objs, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": i677Kinds[g.Resource],
			"metadata": map[string]any{"namespace": "team-a", "name": "three"}, "data": map[string]any{"v": t1787New}}})
		gate := make(chan struct{})
		gates[g.Resource] = gate
		p.release = append(p.release, sync.OnceFunc(func() { close(gate) }))
		defer func(i int) { t.Cleanup(p.release[i]) }(len(p.release) - 1) // before the watcher stops
	}
	p.i677Env = i677SetupWith(t, i677RAObject(stages...), false, func(c k8sdynamic.Interface) k8sdynamic.Interface { return t1787Gated{c, gates} }, objs...)
	count := func(path string) {
		if strings.HasSuffix(path, "/three") {
			p.dialled.Add(1)
		}
	}
	p.onDial.Store(&count)
	return p
}

// t1787Gated holds the LIST of a type until its gate opens. Not a reactor of the fake
// client: one that waits keeps the client's one lock, and with it every other type.
type t1787Gated struct {
	k8sdynamic.Interface
	gates map[string]chan struct{}
}

// IsWatchListSemanticsUnSupported is the fake client's own answer, which embedding it as an
// interface hides: it cannot stream a first LIST (it sends no closing bookmark), and an
// informer that is not told so waits for one forever.
func (t1787Gated) IsWatchListSemanticsUnSupported() bool { return true }

func (c t1787Gated) Resource(g schema.GroupVersionResource) k8sdynamic.NamespaceableResourceInterface {
	return t1787GatedResource{c.Interface.Resource(g), c.gates[g.Resource]}
}

type t1787GatedResource struct {
	k8sdynamic.NamespaceableResourceInterface
	gate chan struct{}
}

// An informer lists through Namespace, also for all namespaces.
func (r t1787GatedResource) Namespace(ns string) k8sdynamic.ResourceInterface {
	return t1787GatedNS{r.NamespaceableResourceInterface.Namespace(ns), r.gate}
}

type t1787GatedNS struct {
	k8sdynamic.ResourceInterface
	gate chan struct{}
}

func (r t1787GatedNS) List(ctx context.Context, o metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	if r.gate != nil {
		select {
		case <-r.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return r.ResourceInterface.List(ctx, o)
}

// wantRuns waits until the page has been computed n times and its stored answer holds
// fresh objects of the informer and the others of the apiserver, and that it stays so.
func (p *t1787Three) wantRuns(t *testing.T, n int64, fresh int, what string) {
	t.Helper()
	right := func() bool {
		return p.runs.Load() == n && strings.Count(p.body(t), t1787New) == fresh && strings.Count(p.body(t), `"k":"v"`) == 3-fresh
	}
	for end := time.Now().Add(20 * time.Second); !right() && p.runs.Load() <= n && time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
	}
	time.Sleep(300 * time.Millisecond) // one too many would have come
	if !right() {
		t.Fatalf("RED #1787: %s: the page was computed %d times and shows %d objects of the informer, want %d and %d: %s",
			what, p.runs.Load(), strings.Count(p.body(t), t1787New), n, fresh, s425Trunc([]byte(p.body(t))))
	}
}

// wantOneMore has the page computed again, and then another page that reads the same
// types. Each is computed once, from the informers.
func (p *t1787Three) wantOneMore(t *testing.T) {
	t.Helper()
	runs, dialled := p.runs.Load(), p.dialled.Load()
	cache.DirtyMarkForTest(p.key)
	p.wantRuns(t, runs+1, 3, "the page, computed again")

	other := p.inputs
	other.PerPage, other.Page = 5, 1
	first := p.key
	p.key = cache.ComputeKey(other)
	if p.key == first {
		t.Fatal("PRECONDITION: the other page is the same")
	}
	p.store.PutResolved(fixtureStoreVerdict, p.key, &cache.ResolvedEntry{RawJSON: []byte(`{"prior":true}`), Inputs: &other})
	cache.DirtyMarkForTest(p.key)
	p.wantRuns(t, runs+2, 3, "another page with the same types")
	if got := p.dialled.Load() - dialled; got != 0 {
		t.Errorf("CONTROL: %d reads went to the apiserver although every type is watched", got)
	}
}

func TestIssue1787_C_HowOftenAPageIsComputed(t *testing.T) {
	t.Run("the events come while it is computed", func(t *testing.T) {
		p := newT1787Three(t)
		third, goOn := make(chan struct{}), make(chan struct{})
		letGo := sync.OnceFunc(func() { close(goOn) })
		defer letGo()
		hold := func(path string) {
			if strings.HasSuffix(path, "/three") && p.dialled.Add(1) == 3 {
				close(third) // every type has been read, or is being read now
				<-goOn
			}
		}
		p.onDial.Store(&hold)
		cache.DirtyMarkForTest(p.key)
		select {
		case <-third:
		case <-time.After(20 * time.Second):
			t.Fatalf("PRECONDITION: the page did not read its three types: %d reads", p.dialled.Load())
		}
		for _, release := range p.release {
			release()
		}
		cache.Global().WaitTypesWatchedForTest(t, p.gvrs...)
		if n, b := p.runs.Load(), p.body(t); n != 1 || b != `{"prior":true}` {
			t.Fatalf("PRECONDITION: the events are over and the page is still being computed for the first time: %d, %s", n, b)
		}
		letGo()
		p.wantRuns(t, 2, 3, "three events while the page was computed")
		p.wantOneMore(t)
	})
	t.Run("the events come one by one after it was stored", func(t *testing.T) {
		p := newT1787Three(t)
		cache.DirtyMarkForTest(p.key)
		p.wantRuns(t, 1, 0, "before any event")
		for _, g := range p.gvrs {
			if cache.Global().IsServable(g) {
				t.Fatalf("PRECONDITION: %s is watched before its LIST was let go", g.Resource)
			}
		}
		for i, release := range p.release {
			release()
			cache.Global().WaitTypesWatchedForTest(t, p.gvrs[i])
			p.wantRuns(t, int64(2+i), 1+i, "after event "+p.gvrs[i].Resource)
		}
		p.wantOneMore(t)
	})
	t.Run("it begins after the events", func(t *testing.T) {
		p := newT1787Three(t)
		for i, g := range p.gvrs {
			cache.Global().EnsureResourceType(g)
			p.release[i]()
		}
		cache.Global().WaitTypesWatchedForTest(t, p.gvrs...)
		cache.DirtyMarkForTest(p.key)
		p.wantRuns(t, 1, 3, "every type was watched before")
		if n := p.dialled.Load(); n != 0 {
			t.Errorf("CONTROL: %d reads went to the apiserver although every type is watched", n)
		}
		p.wantOneMore(t)
	})
}
