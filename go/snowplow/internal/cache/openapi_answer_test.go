package cache

// openapi_answer_test.go: which write of a CRD changes which OpenAPI document, without a
// cluster. What a page sees is in handlers/dispatchers/openapi_answer_test.go; that the
// document is the API server's own in restactions/api/openapi_kind_test.go.

import (
	"reflect"
	"sort"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func openAPIReset(t *testing.T) (d *DepTracker, crd string) {
	t.Helper()
	d, crd = answer1882Reset(t)
	empty := func() {
		openAPIDocuments.Clear()
		openAPIVersionsMoved.Lock()
		openAPIVersionsMoved.of = nil
		openAPIVersionsMoved.Unlock()
	}
	empty()
	t.Cleanup(empty)
	return d, crd
}

func openAPIEdit(f func(o map[string]any)) *unstructured.Unstructured {
	u := crd1896("NamesAccepted", "Established").DeepCopy()
	f(u.Object)
	return u
}

func openAPIVersion(o map[string]any, i int) map[string]any {
	return o["spec"].(map[string]any)["versions"].([]any)[i].(map[string]any)
}

func openAPISchema(field string) map[string]any {
	return map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "properties": map[string]any{field: map[string]any{"type": "string"}}}}
}

func TestOpenAPIAnswer_WhichWriteChangesWhichDocument(t *testing.T) {
	d, crd := openAPIReset(t)
	base := openAPIEdit(func(map[string]any) {})
	gv := schema.GroupVersion{Group: "kagent.dev", Version: "v1"}
	d.RecordOpenAPI(WithInert(t.Context()), "arm-dry", gv)
	if edges := d.EdgesUnder("arm-dry"); len(edges) != 0 {
		t.Errorf("RED: a dry run recorded %v", edges)
	}
	d.RecordOpenAPI(t.Context(), "page", gv)
	for _, tc := range []struct {
		what          string
		before, after any
		want          []string
	}{
		{"a label", base, openAPIEdit(func(o map[string]any) { o["metadata"].(map[string]any)["labels"] = map[string]any{"a": "b"} }), nil},
		{"a printer column", base, openAPIEdit(func(o map[string]any) {
			openAPIVersion(o, 0)["additionalPrinterColumns"] = []any{map[string]any{"name": "A", "type": "string", "jsonPath": ".a"}}
		}), nil},
		{"the schema of v1", base, openAPIEdit(func(o map[string]any) { openAPIVersion(o, 0)["schema"] = openAPISchema("a") }), []string{"v1.kagent.dev"}},
		{"a selectable field of v2", base, openAPIEdit(func(o map[string]any) {
			openAPIVersion(o, 1)["selectableFields"] = []any{map[string]any{"jsonPath": ".spec.a"}}
		}), []string{"v2.kagent.dev"}},
		{"v1 loses its status", base, openAPIEdit(func(o map[string]any) { delete(openAPIVersion(o, 0)["subresources"].(map[string]any), "status") }), []string{"v1.kagent.dev"}},
		{"v3 is served", base, openAPIEdit(func(o map[string]any) { openAPIVersion(o, 2)["served"] = true }), []string{"v3.kagent.dev"}},
		{"another kind", base, openAPIEdit(func(o map[string]any) {
			o["spec"].(map[string]any)["names"].(map[string]any)["kind"] = "Robot"
		}), []string{"v1.kagent.dev", "v2.kagent.dev"}},
		{"it gets Established", crd1896("NamesAccepted"), base, []string{"v1.kagent.dev", "v2.kagent.dev"}},
		{"a new CRD, not Established", nil, crd1896("NamesAccepted"), nil},
		{"a new CRD", nil, base, []string{"v1.kagent.dev", "v2.kagent.dev"}},
		{"a delete", base, nil, []string{"kagent.dev"}},
		{"a state nobody can read", base, "?", []string{"kagent.dev"}},
	} {
		got := takeOpenAPICoordinates(crd, installAnswerMoved(crdGVR, crd, tc.before, tc.after))
		sort.Strings(got)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("RED: %s changed the documents %v, want %v", tc.what, got, tc.want)
		}
	}
	if got := unknownInstallChange(crdGVR); got&openAPIGroupMoved == 0 {
		t.Error("RED: an event that does not know what it changed leaves the OpenAPI documents out")
	}
}

// A page that is being computed when the schema changes is refreshed once it is stored.
func TestOpenAPIAnswer_AResolveUnderWay(t *testing.T) {
	d, crd := openAPIReset(t)
	base := openAPIEdit(func(map[string]any) {})
	d.RecordOpenAPI(t.Context(), "page", schema.GroupVersion{Group: "kagent.dev", Version: "v1"})
	dep := DepKey{GVR: crdGVR, Namespace: openAPIAnswerNS, Name: "v1.kagent.dev"}
	began := DepGenEpochNow()
	write := func(i int) {
		after := openAPIEdit(func(o map[string]any) { openAPIVersion(o, i)["schema"] = openAPISchema("a") })
		d.onObjectEventMasked(crdGVR, "", crd, objExists, nil, installAnswerMoved(crdGVR, crd, base, after))
	}
	write(1)
	if d.depMovedSince(dep, began) {
		t.Error("RED: a change of v2 moved the document of v1")
	}
	write(0)
	if !d.depMovedSince(dep, began) {
		t.Error("RED: the schema changed, and a page computed from the old one does not learn it")
	}
}

// The versions wait with the event, and are not lost if the worker fails at it.
func TestOpenAPIAnswer_TheVersionsStayWithTheEvent(t *testing.T) {
	d, crd := openAPIReset(t)
	d.RecordOpenAPI(t.Context(), "page", schema.GroupVersion{Group: "kagent.dev", Version: "v1"})
	w := &depWatch{}
	w.queue.Store(newDepQueue()) // and no worker: the arm takes its turns
	t.Cleanup(w.stopWorker)
	w.startOnce.Do(func() {})
	k := depEventKey{gvr: crdGVR, name: crd}
	submit := func() {
		w.submitDepEventMask(nil, k, dmSourceWatch, nil, installAnswerMoved(crdGVR, crd, openAPIEdit(func(map[string]any) {}),
			openAPIEdit(func(o map[string]any) { openAPIVersion(o, 0)["schema"] = openAPISchema("a") })))
	}
	submit()
	w.handleDepEvent(k) // no informer: tried again later
	if got := takeOpenAPICoordinates(crd, w.takeInstallMoved(k)); !reflect.DeepEqual(got, []string{"v1.kagent.dev"}) {
		t.Errorf("RED: the event is tried again, for the documents %v, want v1's", got)
	}
	submit()
	restore := SetDepWorkerTakenHookForTest(func(schema.GroupVersionResource, string, string) { panic("planted") })
	w.handleDepEvent(k)
	restore()
	if n := w.counters.workerPanics.Load(); n != 1 {
		t.Fatalf("SETUP: %d panics", n)
	}
	if got := w.takeInstallMoved(k); got&openAPIGroupMoved == 0 {
		t.Errorf("RED: the worker failed at the event, and the next one (%b) does not mark the group's documents", got)
	}
}

// What is kept goes when it is of no use.
func TestOpenAPIAnswer_TheMemoryComesBack(t *testing.T) {
	d, crd := openAPIReset(t)
	base := openAPIEdit(func(map[string]any) {})
	label := openAPIEdit(func(o map[string]any) { o["metadata"].(map[string]any)["labels"] = map[string]any{"a": "b"} })
	v1 := openAPIEdit(func(o map[string]any) { openAPIVersion(o, 0)["schema"] = openAPISchema("a") })
	kept := func() (out []string) {
		openAPIDocuments.Range(func(k, _ any) bool { out = append(out, k.(schema.GroupVersion).String()); return true })
		sort.Strings(out)
		return out
	}
	for _, tc := range []struct {
		what  string
		asked bool
		after any
		want  []string
	}{
		{"a label", true, label, []string{"kagent.dev/v1", "kagent.dev/v2", "other.dev/v1"}},
		{"the schema of v1", true, v1, []string{"kagent.dev/v2", "other.dev/v1"}},
		{"a delete", true, nil, []string{"other.dev/v1"}},
		{"any write, and no page reads them any more", false, label, []string{"other.dev/v1"}},
	} {
		for _, gv := range []schema.GroupVersion{{Group: "kagent.dev", Version: "v1"}, {Group: "kagent.dev", Version: "v2"}, {Group: "other.dev", Version: "v1"}} {
			openAPIDocuments.Store(gv, &openAPIDocument{})
		}
		if tc.asked {
			d.RecordOpenAPI(t.Context(), "page", schema.GroupVersion{Group: "kagent.dev", Version: "v1"})
		} else {
			d.RemoveL1Key("page")
		}
		installAnswerMoved(crdGVR, crd, base, tc.after)
		if got := kept(); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("RED: after %s the documents in memory are %v, want %v", tc.what, got, tc.want)
		}
	}
}

func TestOpenAPIAnswer_WhichPathIsADocument(t *testing.T) {
	for path, want := range map[string]string{
		"/openapi/v3/apis/kagent.dev/v1": "kagent.dev/v1", "/openapi/v3/apis/composition.krateo.io/v1-2-3": "composition.krateo.io/v1-2-3",
		"/openapi/v3/apis/kagent.dev/v1#x": "kagent.dev/v1", "/openapi/v3/apis/kagent.dev/v1?hash=1": "", "/openapi/v3/apis/kagent.dev/v1?": "",
		"/openapi/v3/apis/kagent.dev/v1/": "", "/openapi/v3/apis/kagent.dev": "", "/openapi/v3/apis/kagent.dev/v1/agents": "", "/openapi/v3": "",
		"/openapi/v3/api/v1": "", "/openapi/v2": "", "/apis/kagent.dev/v1": "", "/openapi/v3/apis/${.g}/v1": "", "/openapi/v3/apis/a%2Fb/v1": "",
		"/openapi/v3/apis/../v1": "", "https://example.com/openapi/v3/apis/kagent.dev/v1": "", "": "",
	} {
		gv, ok := ParseAPIServerOpenAPIPath(path)
		if got := gv.String(); ok != (want != "") || (ok && got != want) {
			t.Errorf("RED: %q is read as the document of %q (%v), want %q", path, got, ok, want)
		}
	}
}
