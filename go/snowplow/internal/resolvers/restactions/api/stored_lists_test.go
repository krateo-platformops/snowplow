package api

// stored_lists_test.go — a stage never writes into the list items it reads.
//
// The items of a cached LIST are shared by every resolve and read-only. A stage
// filter can return an array that sits inside one, and an iterator stage then
// accumulates its later values behind it: that must happen in new memory. A
// decoded array usually has room behind its last element, so an array is looked
// at here through its whole capacity (storedMemory), not only its length.
//
//	OneResolve     through the real resolver and the real store: the result is
//	               right and the stored items are unchanged, for an array and for
//	               a part of an array.
//	Interleaved    two accumulations that start from the same stored array, step
//	               by step: each keeps its own later values.
//	Concurrent     the same with real resolves in parallel (for -race).
//	ErrorEntry     an error recorded under a stage's own name.
//	OneValue       a single value is stored without a copy.
//	Constant       the filter's own constant, shared by the stage's items (#1915).
//
// TestStoredListWrites_Guard (stored_lists_guard_test.go) keeps the pattern out
// of the rest of the code.

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// storedMemory renders v with every array through its full capacity.
func storedMemory(v any) string {
	var b strings.Builder
	var walk func(any)
	walk = func(v any) {
		switch t := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(t))
			for k := range t {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			b.WriteByte('{')
			for _, k := range keys {
				fmt.Fprintf(&b, "%q:", k)
				walk(t[k])
				b.WriteByte(',')
			}
			b.WriteByte('}')
		case []any:
			fmt.Fprintf(&b, "[len %d:", len(t))
			for _, e := range t[:cap(t)] {
				walk(e)
				b.WriteByte(',')
			}
			b.WriteByte(']')
		default:
			fmt.Fprintf(&b, "%T(%v)", v, v)
		}
	}
	walk(v)
	return b.String()
}

// storedTags are the tags of kind's object in ns: three on a Widget, which leaves
// room for one more behind them once decoded, and one on a Gadget, which fits.
func storedTags(kind, ns string) []any {
	if kind == "Gadget" {
		return []any{kind + "-" + ns + "-1"}
	}
	return []any{kind + "-" + ns + "-1", kind + "-" + ns + "-2", kind + "-" + ns + "-3"}
}

// storedListsSetup is the two-kind watcher whose objects carry storedTags.
func storedListsSetup(t *testing.T) {
	t.Helper()
	dyn := newWatcher375(t)
	for _, k := range []struct {
		gvr  schema.GroupVersionResource
		kind string
	}{{f1WidgetsGVR, "Widget"}, {g375Gadgets, "Gadget"}} {
		for _, ns := range []string{"team-a", "team-b"} {
			o := obj375(k.gvr, k.kind, ns, strings.ToLower(k.kind)+"-"+ns)
			o.Object["spec"] = map[string]any{"tags": storedTags(k.kind, ns)}
			if _, err := dyn.Resource(k.gvr).Namespace(ns).Update(context.Background(), o, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("SETUP: update %s/%s: %v", ns, o.GetName(), err)
			}
			for end := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
				if got, ok := cache.Global().GetObject(context.Background(), k.gvr, ns, o.GetName()); ok {
					if tags, _, _ := unstructured.NestedSlice(got.Object, "spec", "tags"); len(tags) == len(storedTags(k.kind, ns)) {
						break
					}
				}
				if time.Now().After(end) {
					t.Fatalf("SETUP: the informer never saw the tags of %s/%s", ns, o.GetName())
				}
			}
		}
	}
}

// storedWidgetsStage lists team-a's widgets and hands the items on as they are.
func storedWidgetsStage() *templates.API {
	return &templates.API{Name: "src", Path: "/apis/widgets.krateo.io/v1/namespaces/team-a/widgets", Filter: ptr.To(".src.items")}
}

// storedItems is team-a's widget items as every resolve is handed them, and the
// tags array inside the first.
func storedItems(t *testing.T) (items, tags []any) {
	t.Helper()
	get := func() []any {
		l, _ := resolve375(context.Background(), storedWidgetsStage())["src"].([]any)
		if len(l) != 1 {
			t.Fatalf("SETUP: team-a's widgets = %v, want one", l)
		}
		return l
	}
	get() // fills the store
	items = get()
	first := items[0].(map[string]any)
	if again := get()[0].(map[string]any); reflect.ValueOf(first).Pointer() != reflect.ValueOf(again).Pointer() {
		t.Fatal("SETUP: two resolves are not handed the same stored item; the arms below would prove nothing")
	}
	tags, _ = first["spec"].(map[string]any)["tags"].([]any)
	if len(tags) != 3 || cap(tags) == len(tags) {
		t.Fatalf("SETUP: the stored array must have room behind its last element: len %d, cap %d", len(tags), cap(tags))
	}
	return items, tags
}

// storedTagsStage reads team-a's widgets and then second's gadgets (two kinds,
// so the calls stay two) and accumulates what filter takes from each.
func storedTagsStage(filter, second string) *templates.API {
	return &templates.API{
		Name:   "tags",
		Path:   `${ "/apis/" + .g + "/v1/namespaces/" + .ns + "/" + .r }`,
		Filter: ptr.To(filter),
		DependsOn: &templates.Dependency{Name: "src", Iterator: ptr.To(fmt.Sprintf(
			`[{"g":"widgets.krateo.io","r":"widgets","ns":"team-a"},{"g":"gadgets.krateo.io","r":"gadgets","ns":%q}]`, second))},
	}
}

var storedFilters = []struct {
	what, filter string
	n            int // elements the filter takes from the first item
}{
	{"an array inside an item", `.tags.items[0].spec.tags`, 3},
	{"a part of an array inside an item", `.tags.items[0].spec.tags[:1]`, 1},
}

func storedWant(second string, n int) []any {
	return append(append([]any{}, storedTags("Widget", "team-a")[:n]...), storedTags("Gadget", second)...)
}

func TestStoredLists_OneResolveLeavesThemUnchanged(t *testing.T) {
	for _, f := range storedFilters {
		t.Run(f.what, func(t *testing.T) {
			storedListsSetup(t)
			items, _ := storedItems(t)
			before := storedMemory(items)

			got := resolve375(context.Background(), storedWidgetsStage(), storedTagsStage(f.filter, "team-a"))["tags"]
			if want := storedWant("team-a", f.n); !reflect.DeepEqual(got, want) {
				t.Errorf("the stage's value = %v, want %v", got, want)
			}
			if after := storedMemory(items); after != before {
				t.Errorf("RED: the resolve wrote into the stored items:\nbefore %s\nafter  %s", before, after)
			}
		})
	}
}

func TestStoredLists_InterleavedAccumulationsKeepTheirOwnValues(t *testing.T) {
	var stored []any
	if err := json.Unmarshal([]byte(`["a", "b", "c"]`), &stored); err != nil {
		t.Fatal(err)
	}
	if cap(stored) == len(stored) {
		t.Fatalf("SETUP: the decoded array has no room behind its last element (cap %d)", cap(stored))
	}
	for name, first := range map[string][]any{"whole": stored, "part": stored[:1]} {
		for _, second := range []struct {
			what    string
			flatten bool
			x, y    any
			wx, wy  any
		}{
			{"a spliced array", true, []any{"x"}, []any{"y"}, "x", "y"},
			{"an array as one element", false, []any{"x"}, []any{"y"}, []any{"x"}, []any{"y"}},
			{"a scalar", true, "x", "y", "x", "y"},
		} {
			t.Run(name+", "+second.what, func(t *testing.T) {
				before := storedMemory(stored)
				a, b := map[string]any{}, map[string]any{}
				mergeStageValue(a, "s", first, second.flatten)
				mergeStageValue(b, "s", first, second.flatten)
				mergeStageValue(a, "s", second.x, second.flatten)
				mergeStageValue(b, "s", second.y, second.flatten)
				if want := append(append([]any{}, first...), second.wx); !reflect.DeepEqual(a["s"], want) {
					t.Errorf("RED: the first accumulation = %v, want %v", a["s"], want)
				}
				if want := append(append([]any{}, first...), second.wy); !reflect.DeepEqual(b["s"], want) {
					t.Errorf("RED: the second accumulation = %v, want %v", b["s"], want)
				}
				if after := storedMemory(stored); after != before {
					t.Errorf("RED: the stored array changed:\nbefore %s\nafter  %s", before, after)
				}
			})
		}
	}
}

func TestStoredLists_ConcurrentResolvesKeepTheirOwnValues(t *testing.T) {
	storedListsSetup(t)
	items, _ := storedItems(t)
	before := storedMemory(items)
	const workers, rounds = 16, 25
	start := make(chan struct{})
	var wg sync.WaitGroup
	for w := range workers {
		second := []string{"team-a", "team-b"}[w%2]
		f := storedFilters[w/2%len(storedFilters)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range rounds {
				got := resolve375(context.Background(), storedWidgetsStage(), storedTagsStage(f.filter, second))["tags"]
				if want := storedWant(second, f.n); !reflect.DeepEqual(got, want) {
					t.Errorf("RED: a resolve ending with %s's gadgets got %v, want %v", second, got, want)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if after := storedMemory(items); after != before {
		t.Errorf("RED: the resolves wrote into the stored items:\nbefore %s\nafter  %s", before, after)
	}
}

// An errorKey may be a stage's own name: the error is then accumulated behind
// the stage's value.
func TestStoredLists_AnErrorEntryGoesToNewMemory(t *testing.T) {
	var stored []any
	if err := json.Unmarshal([]byte(`["a", "b", "c"]`), &stored); err != nil {
		t.Fatal(err)
	}
	before := storedMemory(stored)
	dict := map[string]any{}
	mergeStageValue(dict, "s", stored, true)
	accumulateErrorKey(dict, "s", "failed")
	if want := []any{"a", "b", "c", "failed"}; !reflect.DeepEqual(dict["s"], want) {
		t.Errorf("dict = %v, want %v", dict["s"], want)
	}
	if after := storedMemory(stored); after != before {
		t.Errorf("RED: the stored array changed:\nbefore %s\nafter  %s", before, after)
	}
}

func TestStoredLists_OneValueIsNotCopied(t *testing.T) {
	in := []any{"a", "b", "c"}
	out := map[string]any{}
	mergeStageValue(out, "s", in, true)
	got, _ := out["s"].([]any)
	if len(got) != 3 || &got[0] != &in[0] {
		t.Errorf("a stage with one value must hand it on without copying its elements")
	}
	// nil and empty stay what they were.
	for _, v := range []any{nil, []any(nil), []any{}, map[string]any{"k": "v"}, "s"} {
		out := map[string]any{}
		mergeStageValue(out, "s", v, true)
		if !reflect.DeepEqual(out["s"], v) {
			t.Errorf("first value %#v stored as %#v", v, out["s"])
		}
	}
}

// A stage compiles its filter once (#1915), so a value may be a part of an array
// that belongs to the program and is handed to every other item of the stage.
func TestStoredLists_AFiltersConstantIsNotWrittenInto(t *testing.T) {
	const filter = `["a", "b", "c", "d"][: (.items.name | ltrimstr("v") | tonumber + 1)]`
	code, err := stageFilterCode(ptr.To(filter))()
	if err != nil {
		t.Fatal(err)
	}
	part := func() []any {
		v, _, err := EvalValueCompiled(context.Background(), code, map[string]any{"items": map[string]any{"name": "v0"}})
		s, _ := v.([]any)
		if err != nil || len(s) != 1 || cap(s) == len(s) {
			t.Fatalf("SETUP: want one element and room behind it, got %v (cap %d), %v", v, cap(s), err)
		}
		return s
	}
	if a, b := part(), part(); &a[0] != &b[0] {
		t.Fatal("SETUP: two items are not handed the same constant; the arm below would prove nothing")
	}

	dict, errs := resolve1915(jitterServer(t, nil).URL, filter, iterStageVals(4))
	want := []any{"a", "a", "b", "a", "b", "c", "a", "b", "c", "d"}
	if !reflect.DeepEqual(dict["items"], want) || errs != 0 {
		t.Errorf("RED: the stage's value = %v (%d stage errors), want %v", dict["items"], errs, want)
	}
}
