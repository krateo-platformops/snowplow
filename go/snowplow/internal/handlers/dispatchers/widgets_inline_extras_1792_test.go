// widgets_inline_extras_1792_test.go — #1792 work item 4: an inline child is
// resolved with its ref's extras laid over the parent request's extras, the
// ref winning on a shared key, so `rendered` equals what the child's own
// /call?extras= answers when it is sent that merge.
//
// Driven through the REAL embedInlineChildren and ResolveNestedCall over the
// #643 walk harness (informer-served widget CRs, real widgets.Resolve): the
// child widget shows the extras it was resolved with, so a body that ignored
// them, or took the wrong side of a shared key, is visible.
package dispatchers

import (
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func inlineParent1792(extrasPerItem ...map[string]any) *unstructured.Unstructured {
	items := make([]any, 0, len(extrasPerItem))
	for _, ex := range extrasPerItem {
		it := map[string]any{
			"id": "child",
			"path": e1792EchoPath,
			"verb": "GET", "allowed": true, "inline": true,
		}
		if ex != nil {
			it["extras"] = ex
		}
		items = append(items, it)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Panel",
		"metadata":   map[string]any{"namespace": h643NS, "name": "inline-parent"},
		"status":     map[string]any{"resourcesRefs": map[string]any{"items": items}},
	}}
}

func renderedOf1792(t *testing.T, res *unstructured.Unstructured, i int) map[string]any {
	t.Helper()
	items, _, _ := unstructured.NestedSlice(res.Object, "status", "resourcesRefs", "items")
	m, _ := items[i].(map[string]any)
	r, ok := m["rendered"].(map[string]any)
	if !ok {
		t.Fatalf("item %d has no rendered child: %v", i, m)
	}
	return r
}

// e1792EchoPath is the /call path of the echo RESTAction, as a ref emits it.
const e1792EchoPath = "/call?resource=restactions&apiVersion=templates.krateo.io/v1&namespace=" + h643NS + "&name=" + e1792Echo

func renderedTitle1792(t *testing.T, r map[string]any) string {
	t.Helper()
	c, _, _ := unstructured.NestedString(r, "status", "currency")
	g, _, _ := unstructured.NestedString(r, "status", "region")
	return "cur=" + c + "|reg=" + g
}

func TestInline1792_RenderedEqualsTheChildsOwnCallWithTheMergedExtras(t *testing.T) {
	f := e1792Setup(t)
	widgetsResolveFn = widgets.Resolve
	cohort := h643CohortCtx(f.env)
	ctx := inlineTestCtxFrom1792(cohort)

	// The parent request's extras: currency (a key the child declares) and
	// region (one it reads without declaring).
	parent := map[string]any{"currency": "USD", "region": "eu"}
	res := inlineParent1792(
		map[string]any{"currency": "EUR"}, // the ref wins the shared key; the parent's region stays
		nil,                               // no extras of its own: the parent's, as before
		map[string]any{"region": "us"},    // its own key; the parent's currency stays
	)
	if n := embedInlineChildren(ctx, slog.Default(), res, -1, -1, parent); n != 3 {
		t.Fatalf("embedded %d children, want 3", n)
	}

	ref, ok := objects.ParseCallPathToObjectRef(e1792EchoPath)
	if !ok {
		t.Fatal("setup: the child path does not parse")
	}
	merged := []map[string]any{
		{"currency": "EUR", "region": "eu"},
		{"currency": "USD", "region": "eu"},
		{"currency": "USD", "region": "us"},
	}
	wantTitle := []string{"cur=EUR|reg=eu", "cur=USD|reg=eu", "cur=USD|reg=us"}
	for i := range merged {
		// THE CHILD'S OWN /call?extras=<merged>: the same in-process resolve a
		// reader's request for that URL runs.
		own, err := ResolveNestedCall(ctx, ref, -1, -1, merged[i])
		if err != nil {
			t.Fatalf("item %d: the child's own call: %v", i, err)
		}
		var want map[string]any
		if err := json.Unmarshal(own, &want); err != nil {
			t.Fatal(err)
		}
		got := renderedOf1792(t, res, i)
		if !reflect.DeepEqual(got, want) {
			b1, _ := json.Marshal(got)
			t.Fatalf("item %d: rendered != the child's own call with extras %v\n rendered: %s\n own call: %s", i, merged[i], b1, own)
		}
		// Non-vacuity and precedence, read off the body itself.
		if title := renderedTitle1792(t, got); title != wantTitle[i] {
			t.Fatalf("item %d: rendered title = %q, want %q (the ref's extras win a shared key, the parent's other keys stay)\n body: %s",
				i, title, wantTitle[i], psTrunc(string(own), 700))
		}
	}
	if strings.Count(string(mustJSON1792(t, res.Object)), `"rendered"`) != 3 {
		t.Fatal("setup: three rendered children expected")
	}
}

// inlineTestCtxFrom1792 adds the nested-call resolver and the parent's L1 key to a
// cohort ctx, as widgets.go's inline arm has them.
func inlineTestCtxFrom1792(ctx context.Context) context.Context {
	restactionsapi.RegisterNestedCallResolver(ResolveNestedCall)
	return cache.WithL1KeyContext(ctx, "parent-L1-key")
}

func mustJSON1792(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// mergeRefExtras names its precedence and does not touch either input.
func TestInline1792_MergeRefExtrasPrecedenceAndPurity(t *testing.T) {
	parent := map[string]any{"a": "p", "b": "p"}
	ref := map[string]any{"b": "r", "c": "r"}
	got := mergeRefExtras(parent, ref)
	if !reflect.DeepEqual(got, map[string]any{"a": "p", "b": "r", "c": "r"}) {
		t.Fatalf("ref must win on a shared key and add its own: %v", got)
	}
	if !reflect.DeepEqual(parent, map[string]any{"a": "p", "b": "p"}) || !reflect.DeepEqual(ref, map[string]any{"b": "r", "c": "r"}) {
		t.Fatal("a merge must not mutate its inputs")
	}
	// No ref extras: the parent's map itself (byte-identical to before).
	if m := mergeRefExtras(parent, nil); !reflect.DeepEqual(m, parent) {
		t.Fatalf("no ref extras must give the parent's extras: %v", m)
	}
	if m := mergeRefExtras(nil, ref); !reflect.DeepEqual(m, ref) {
		t.Fatalf("no parent extras must give the ref's: %v", m)
	}
}
