package apiref

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// #1889: an object that cannot be converted to a RESTAction is an error. Resolve
// checked the wrong error, so it resolved the part that did convert. Here the
// filter converts and the stages do not: it answered {"v": 1}, as if the
// RESTAction declared no stage.
func TestIssue1889_AnInvalidRESTActionIsAnErrorAndIsNotKept(t *testing.T) {
	cache.ResetResolvedCacheForTest()
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)

	restAction := func(name string, api any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "templates.krateo.io/v1",
			"kind":       "RESTAction",
			"metadata":   map[string]any{"name": name, "namespace": edge3BackingNS},
			"spec":       map[string]any{"filter": `{"v": 1}`, "api": api},
		}}
	}
	external := []any{map[string]any{
		"name": "s", "path": "/x", "endpointRef": map[string]any{"name": "e", "namespace": "ns"},
	}}
	edge3NewWatcher(t, append(f6BuildFixture(),
		restAction("valid-1889", []any{}),
		restAction("invalid-1889", "not a list"),
		restAction("external-1889", external),
		// One field of the wrong type, beside a stage that does convert.
		restAction("half-1889", append([]any{map[string]any{"name": int64(1)}}, external...)))...)
	if added, syncCh := cache.Global().EnsureResourceType(gvr()); added {
		select {
		case <-syncCh:
		case <-time.After(5 * time.Second):
			t.Fatal("restactions informer did not sync")
		}
	}
	if !edge3WaitServable(t, gvr(), 3*time.Second) {
		t.Fatal("restactions GVR never became servable")
	}

	ref := func(name string) templatesv1.ObjectReference {
		return templatesv1.ObjectReference{
			Reference:  templatesv1.Reference{Name: name, Namespace: edge3BackingNS},
			Resource:   "restactions",
			APIVersion: "templates.krateo.io/v1",
		}
	}
	base := f6CtxWithUser(t, "admin", nil)
	memo := cache.NewSeedResolveMemo()
	resolve := func(name string) (map[string]any, error) {
		return Resolve(cache.WithSeedResolveMemo(cache.WithL1KeyContext(base, "w-"+name), memo), ResolveOptions{ApiRef: ref(name)})
	}

	for _, name := range []string{"invalid-1889", "half-1889"} {
		out, err := resolve(name)
		var typeErr *json.UnmarshalTypeError
		if !errors.As(err, &typeErr) || len(out) != 0 {
			t.Errorf("%s: resolved to %v, %v; want a conversion error and no data", name, out, err)
		}
		if DeclaresExternalEndpoint(base, ref(name)) {
			t.Errorf("%s: said to declare an external endpoint", name)
		}
	}
	if n := memo.Entries(); n != 0 {
		t.Errorf("%d results of invalid RESTActions were kept for reuse", n)
	}

	// Controls: a valid one resolves and is kept, and a valid external one is seen.
	if out, err := resolve("valid-1889"); err != nil || len(out) != 1 || memo.Entries() != 1 {
		t.Fatalf("control: a valid RESTAction resolved to %v, %v (%d kept)", out, err, memo.Entries())
	}
	if !DeclaresExternalEndpoint(base, ref("external-1889")) {
		t.Fatal("control: a valid RESTAction with an endpointRef declares an external endpoint")
	}
}
