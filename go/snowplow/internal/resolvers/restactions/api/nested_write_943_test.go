package api

// nested_write_943_test.go — #943: what the look ahead for nested writes reads and costs.
// What it is for is tested in handlers/dispatchers (issue943_nested_write_test.go).

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

const nw943RAs = "/apis/templates.krateo.io/v1/namespaces/ns/restactions/"

var (
	nw943Panels = schema.GroupVersionResource{Group: templates.WidgetsGroup, Version: "v1beta1", Resource: "panels"}
	nw943RAsV2  = schema.GroupVersionResource{Group: templates.Group, Version: "v2", Resource: "restactions"} // a second version of the RESTActions
)

func nw943RA(name string, stages ...any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "templates.krateo.io/v1", "kind": "RESTAction",
		"metadata": map[string]any{"namespace": "ns", "name": name}, "spec": map[string]any{"api": stages}}}
}

func nw943Panel(name string, apiRef any) *unstructured.Unstructured {
	spec := map[string]any{}
	if apiRef != nil {
		spec["apiRef"] = apiRef
	}
	return &unstructured.Unstructured{Object: map[string]any{"apiVersion": nw943Panels.GroupVersion().String(), "kind": "Panel",
		"metadata": map[string]any{"namespace": "ns", "name": name}, "spec": spec}}
}

func nw943Stage(verb, path string, resolve bool) map[string]any {
	return map[string]any{"name": "s", "verb": verb, "path": path, "resolve": resolve}
}

// nw943Watch makes snowplow hold objs.
func nw943Watch(tb testing.TB, objs ...*unstructured.Unstructured) {
	tb.Helper()
	tb.Setenv("CACHE_ENABLED", "true")
	tb.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	prev := nestedCallResolver
	nestedCallResolver = func(context.Context, templates.ObjectReference, int, int, map[string]any) ([]byte, error) {
		tb.Error("RED: the look ahead resolved something")
		return nil, nil
	}
	kinds := pdfeListKinds()
	kinds[restActionGVR], kinds[nw943RAsV2], kinds[nw943Panels] = "RESTActionList", "RESTActionList", "PanelList"
	scheme := runtime.NewScheme()
	_ = rbacv1.AddToScheme(scheme)
	seed := make([]runtime.Object, len(objs))
	for i, o := range objs {
		seed[i] = o
	}
	rw, err := cache.NewResourceWatcher(context.Background(), dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, kinds, seed...))
	if err != nil {
		tb.Fatalf("SETUP: %v", err)
	}
	cache.SetGlobal(rw)
	tb.Cleanup(func() {
		cache.SetGlobal(nil)
		rw.Stop()
		nestedCallResolver = prev
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
	})
	for _, gvr := range []schema.GroupVersionResource{restActionGVR, nw943RAsV2, nw943Panels} {
		rw.EnsureResourceType(gvr)
		for end := time.Now().Add(20 * time.Second); !rw.IsServable(gvr); time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				tb.Fatalf("SETUP: %s is not readable", gvr.Resource)
			}
		}
	}
}

func nw943Opts(stages ...*templates.API) ResolveOptions {
	return ResolveOptions{Items: stages, RESTActionNamespace: "ns", RESTActionName: "outer"}
}

func nw943Resolve(path string) *templates.API {
	return &templates.API{Name: "s", Path: path, Verb: ptr.To(http.MethodGet), Resolve: ptr.To(true)}
}

// Each answer, and the objects it depends on.
func TestIssue943_LookAhead(t *testing.T) {
	const panels = "/apis/widgets.templates.krateo.io/v1beta1/namespaces/ns/panels/"
	ref := func(name string) any { return map[string]any{"name": name, "namespace": "ns"} }
	get := nw943Stage("GET", "/api/v1/namespaces/ns/configmaps/c", false)
	nw943Watch(t,
		nw943RA("reads", get), nw943RA("empty"),
		nw943RA("writes", get, nw943Stage("POST", "/create", false)),
		nw943RA("to-writes", nw943Stage("GET", nw943RAs+"writes", true)),
		nw943RA("names-writes", nw943Stage("GET", nw943RAs+"writes", false)),
		nw943RA("to-outer", nw943Stage("GET", nw943RAs+"outer", true)),
		nw943RA("circle-a", nw943Stage("GET", nw943RAs+"circle-b", true)),
		nw943RA("circle-b", nw943Stage("GET", nw943RAs+"circle-a", true)),
		nw943RA("templated", nw943Stage("GET", `${ "`+nw943RAs+`" + .x }`, true)),
		nw943RA("unreadable", "not a stage"),
		nw943Panel("static", nil), nw943Panel("over-reads", ref("reads")), nw943Panel("over-writes", ref("writes")),
		nw943Panel("over-missing", ref("missing")), nw943Panel("bad-ref", "text"), nw943Panel("empty-ref", map[string]any{}),
		nw943Panel("over-panel", map[string]any{"name": "static", "namespace": "ns", "resource": "panels", "apiVersion": "widgets.templates.krateo.io/v1beta1"}))
	for _, c := range []struct {
		name  string
		path  string
		write bool
		reads []string // panels are "p/<name>"
	}{
		{"only reads", nw943RAs + "reads", false, []string{"reads"}},
		{"no stage", nw943RAs + "empty", false, []string{"empty"}},
		{"writes", nw943RAs + "writes", true, []string{"writes"}},
		{"through another", nw943RAs + "to-writes", true, []string{"to-writes", "writes"}},
		{"names one that writes, does not resolve it", nw943RAs + "names-writes", false, []string{"names-writes"}},
		{"back to itself", nw943RAs + "to-outer", false, []string{"to-outer"}},
		{"a circle", nw943RAs + "circle-a", false, []string{"circle-a", "circle-b"}},
		{"a template further down", nw943RAs + "templated", true, []string{"templated"}},
		{"not there", nw943RAs + "missing", true, []string{"missing"}},
		{"cannot be decoded", nw943RAs + "unreadable", true, []string{"unreadable"}},
		{"a template", `${ "` + nw943RAs + `" + .x }`, true, nil},
		{"a widget without apiRef", panels + "static", false, []string{"p/static"}},
		{"a widget, empty apiRef", panels + "empty-ref", false, []string{"p/empty-ref"}},
		{"a widget over one that reads", panels + "over-reads", false, []string{"p/over-reads", "reads"}},
		{"a widget over one that writes", panels + "over-writes", true, []string{"p/over-writes", "writes"}},
		{"a widget over one that is not there", panels + "over-missing", true, []string{"p/over-missing", "missing"}},
		{"a widget whose apiRef is no reference", panels + "bad-ref", true, []string{"p/bad-ref"}},
		{"a widget whose apiRef is no RESTAction", panels + "over-panel", true, []string{"p/over-panel"}},
		{"writes, with a query", nw943RAs + "writes?labelSelector=a%3Db&limit=1", true, []string{"writes"}},
		{"only reads, with a query", nw943RAs + "reads?labelSelector=a%3Db&limit=1", false, []string{"reads"}},
		{"a ConfigMap", "/api/v1/namespaces/ns/configmaps/c", false, nil},
		{"a list", "/apis/templates.krateo.io/v1/namespaces/ns/restactions", false, nil},
		{"a list that selects one that writes", "/apis/templates.krateo.io/v1/namespaces/ns/restactions?fieldSelector=metadata.name%3Dwrites", false, nil},
		{"another server's path", "/v2/items", false, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			key := "nw943/" + c.name
			if got := mayWriteNested(cache.WithL1KeyContext(context.Background(), key), nw943Opts(nw943Resolve(c.path))); got != c.write {
				t.Errorf("RED: may write: %v, want %v", got, c.write)
			}
			want := map[string]bool{}
			for _, n := range c.reads {
				want[n] = true
			}
			for _, n := range []string{"reads", "empty", "writes", "to-writes", "names-writes", "to-outer", "outer", "circle-a", "circle-b",
				"templated", "missing", "unreadable"} {
				if _, dep := cache.Deps().CollectMatchesForTest(restActionGVR, "ns", n)[key]; dep != want[n] {
					t.Errorf("RED: depends on the RESTAction %s: %v, want %v", n, dep, want[n])
				}
			}
			for _, n := range []string{"static", "empty-ref", "over-reads", "over-writes", "over-missing", "bad-ref", "over-panel"} {
				if _, dep := cache.Deps().CollectMatchesForTest(nw943Panels, "ns", n)[key]; dep != want["p/"+n] {
					t.Errorf("RED: depends on the widget %s: %v, want %v", n, dep, want["p/"+n])
				}
			}
		})
	}
}

// Two objects that name each other and themselves, and the outer one, in both versions: every
// version of each is looked at once, and the look ahead ends.
func TestIssue943_ACircleThroughVersions(t *testing.T) {
	const v2 = "/apis/templates.krateo.io/v2/namespaces/ns/restactions/"
	var objs []*unstructured.Unstructured
	for _, name := range []string{"outer", "ring-a", "ring-b"} {
		o := nw943RA(name, nw943Stage("GET", nw943RAs+"ring-a", true), nw943Stage("GET", v2+"ring-a", true), nw943Stage("GET", v2+"outer", true),
			nw943Stage("GET", nw943RAs+"ring-b", true), nw943Stage("GET", v2+"ring-b", true), nw943Stage("GET", nw943RAs+"outer", true))
		other := o.DeepCopy()
		other.SetAPIVersion("templates.krateo.io/v2")
		objs = append(objs, o, other)
	}
	nw943Watch(t, objs...)
	const key = "nw943/versions"
	done := make(chan bool, 1)
	go func() {
		done <- mayWriteNested(cache.WithL1KeyContext(context.Background(), key), nw943Opts(nw943Resolve(v2+"ring-a")))
	}()
	select {
	case write := <-done:
		if write {
			t.Error("RED: none of them writes, and the answer is: may write")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("RED: the look ahead goes round in a circle")
	}
	for _, gvr := range []schema.GroupVersionResource{restActionGVR, nw943RAsV2} {
		for _, name := range []string{"outer", "ring-a", "ring-b"} {
			want := gvr != restActionGVR || name != "outer" // that one is the resolve itself
			if _, dep := cache.Deps().CollectMatchesForTest(gvr, "ns", name)[key]; dep != want {
				t.Errorf("RED: looked at %s in %s: %v, want %v", name, gvr.Version, dep, want)
			}
		}
	}
}

// The two marks of a declared write are set before a stage runs: not stored, and no read
// of the request served from data known to be old. Without a user the resolve stops there.
func TestIssue943_BothMarksBeforeTheFirstStage(t *testing.T) {
	nw943Watch(t, nw943RA("reads"), nw943RA("writes", nw943Stage("POST", "/create", false)))
	for name, write := range map[string]bool{"reads": false, "writes": true} {
		ctx := cache.WithL1KeyContext(context.Background(), "nw943/marks")
		ctx, put := cache.WithExternalTouchedSink(ctx)
		ctx, stale := cache.WithStaleServeSink(ctx, "nw943/marks", "restactions", "somebody")
		opts := nw943Opts(nw943Resolve(nw943RAs + name))
		opts.RC = &rest.Config{}
		Resolve(ctx, opts)
		if put.DeclaredWrite() != write || stale.DeclaredWrite() != write {
			t.Errorf("RED: %s: marked as one that writes: for the store %v, for old data %v, want %v", name, put.DeclaredWrite(), stale.DeclaredWrite(), write)
		}
	}
}

// nw943Plain is a RESTAction of n stages that resolves nothing in-process, half of them
// with a template.
func nw943Plain(n int) ResolveOptions {
	var stages []*templates.API
	for i := range n {
		path := fmt.Sprintf("%sr%d", nw943RAs, i)
		if i%2 == 1 {
			path = `${ "` + nw943RAs + `" + .x }`
		}
		stages = append(stages, &templates.API{Name: fmt.Sprint("s", i), Path: path, Verb: ptr.To(http.MethodGet)})
	}
	return nw943Opts(stages...)
}

// A RESTAction without `resolve: true` starts no look ahead: with nothing to read from
// (no watcher) the look ahead would say "may write", and it would allocate.
func TestIssue943_NoLookAheadWithoutResolve(t *testing.T) {
	nw943Watch(t)
	cache.SetGlobal(nil)
	ctx := cache.WithL1KeyContext(context.Background(), "nw943/plain")
	opts := nw943Plain(20)
	if mayWriteNested(ctx, opts) {
		t.Error("RED: a RESTAction that resolves nothing in-process is taken for one that may write")
	}
	if n := testing.AllocsPerRun(100, func() { mayWriteNested(ctx, opts) }); n != 0 {
		t.Errorf("RED: %v allocations, want none", n)
	}
	if !mayWriteNested(ctx, nw943Opts(nw943Resolve(nw943RAs+"reads"))) {
		t.Error("RED: with nothing to read from, what a stage resolves is not known")
	}
}

func BenchmarkIssue943_NoResolve20Stages(b *testing.B) {
	nw943Watch(b)
	ctx, opts := cache.WithL1KeyContext(context.Background(), "nw943/bench"), nw943Plain(20)
	b.ReportAllocs()
	for b.Loop() {
		mayWriteNested(ctx, opts)
	}
}

// One nested RESTAction of five stages that only reads.
func BenchmarkIssue943_OneNested(b *testing.B) {
	stage := nw943Stage("GET", "/api/v1/namespaces/ns/configmaps/c", false)
	stage["filter"] = `[.s.items[] | {name: .metadata.name, ready: ([.status.conditions[]? | select(.type == "Ready")] | first | .status)}]`
	nw943Watch(b, nw943RA("reads", stage, stage, stage, stage, stage))
	ctx, opts := cache.WithL1KeyContext(context.Background(), "nw943/bench"), nw943Opts(nw943Resolve(nw943RAs+"reads"))
	if mayWriteNested(ctx, opts) {
		b.Fatal("SETUP: it only reads")
	}
	b.ReportAllocs()
	for b.Loop() {
		mayWriteNested(ctx, opts)
	}
}
