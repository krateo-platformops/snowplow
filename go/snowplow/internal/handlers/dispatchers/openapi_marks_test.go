package dispatchers

// openapi_marks_test.go: arm B of openapi_answer_test.go.

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// B: one mark for a write that changes the document a page read, none for any other.
func TestOpenAPI_B_WhichWriteRefreshesWhichPage(t *testing.T) {
	e := openAPISetup(t)
	fields := map[string]string{"v1": "a", "v1alpha2": "a"}
	openAPICRD(e, n1882Agents, fields)
	e.api("kagent.dev", "v1alpha2", "true", 100)
	e.docs(map[string]string{"openapi": openAPIDoc})
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, c681CMs)
	openAPIVisit(e, n1882Nora)
	if _, ok := e.held(n1882Nora); !ok {
		t.Fatal("RED: the page is not stored, so nothing can refresh it")
	}
	c := &answer1882{n1882Env: e.n1882Env, page: e.key(n1882Nora), marks: map[string]int{}}
	ctx, d := context.Background(), cache.Deps()
	d.RecordOpenAPI(ctx, "arm-v1", schema.GroupVersion{Group: "kagent.dev", Version: "v1"})
	d.RecordList(ctx, answer1882Lists, n1882CRDs, "") // marked at every write
	d.RecordList(ctx, answer1882Lists, n1882APIs, "")
	d.Record(ctx, answer1882Barrier, c681CMs, "team", "barrier")
	d.SetRefreshHook(func(key string, _ schema.GroupVersionResource) {
		c.mu.Lock()
		c.marks[key]++
		c.mu.Unlock()
	})
	edit := func(f func(o map[string]any)) func() { return func() { c.change(n1882CRDs, answer1882CRD, f) } }
	version := func(o map[string]any, i int) map[string]any { // v1 is the first, v1alpha2 the second
		return o["spec"].(map[string]any)["versions"].([]any)[i].(map[string]any)
	}
	newField := func(i int, name string) func() {
		return edit(func(o map[string]any) {
			s := version(o, i)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)["properties"].(map[string]any)["spec"].(map[string]any)
			s["properties"].(map[string]any)[name] = map[string]any{"type": "string"}
		})
	}
	for _, s := range []struct {
		what     string
		page, v1 int
		do       func()
	}{
		{"the CRD gets a label", 0, 0, edit(func(o map[string]any) { o["metadata"].(map[string]any)["labels"] = map[string]any{"a": "b"} })},
		{"a short name", 0, 0, edit(func(o map[string]any) {
			o["status"].(map[string]any)["acceptedNames"].(map[string]any)["shortNames"] = []any{"ag"}
		})},
		{"a printer column", 0, 0, edit(func(o map[string]any) {
			version(o, 1)["additionalPrinterColumns"] = []any{map[string]any{"name": "A", "type": "string", "jsonPath": ".spec.a"}}
		})},
		{"a field in the schema the page shows", 1, 0, newField(1, "b")},
		{"a field in the other version's", 0, 1, newField(0, "b")},
		{"a status subresource", 1, 0, edit(func(o map[string]any) { version(o, 1)["subresources"] = map[string]any{"status": map[string]any{}} })},
		{"another type joins the version", 1, 0, func() { openAPICRD(e, n1882Servers, map[string]string{"v1alpha2": "a"}) }},
		{"a CRD of another group", 0, 0, func() { openAPICRD(e, n1882Proposals, map[string]string{"v1alpha1": "a"}) }},
		{"the APIService becomes available", 0, 0, c.available},
		{"the other version's APIService", 0, 0, func() { e.api("kagent.dev", "v1", "true", 90) }},
		{"the page's version is not served any more", 1, 0, edit(func(o map[string]any) { version(o, 1)["served"] = false })},
		{"the CRD is deleted", 1, 1, func() { e.remove(n1882CRDs, answer1882CRD) }},
	} {
		page, v1, lists := c.marked(c.page), c.marked("arm-v1"), c.marked(answer1882Lists)
		s.do()
		i1126WaitFor(t, 20*time.Second, "SETUP: the event of: "+s.what, func() bool { return c.marked(answer1882Lists) > lists })
		c.settle()
		if g := []int{c.marked(c.page) - page, c.marked("arm-v1") - v1}; !reflect.DeepEqual(g, []int{s.page, s.v1}) {
			t.Errorf("RED: %s: the page and the other version's page were marked %v times, want %v", s.what, g, []int{s.page, s.v1})
		}
	}
}
