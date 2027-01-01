package dispatchers

// nested_type_missing_test.go: a stage with `resolve: true` that names an object of a type
// this cluster doesn't have. A plain read of such a type is answered "not installed" and
// stored (#1882). With `resolve: true` the answer was the same, but it was computed at every
// call, for two reasons: the look ahead for nested writes (#943) took the missing object for
// one that may write, and the in-process read's own error for a missing type did not start
// the watch of the CRDs and APIServices, without which nobody knows.
//
// The cluster is that of the #943 tests; the refresher runs only where a test says so.

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// nestedFlexes is a widget type that is not installed. Its group and version are: the
// panels are of the same.
var nestedFlexes = schema.GroupVersionResource{Group: h1WidgetGVR.Group, Version: h1WidgetGVR.Version, Resource: "flexes"}

const (
	nestedFlexName = "flex-one"
	nestedFlexPath = "/apis/widgets.templates.krateo.io/v1beta1/namespaces/" + h1NS + "/flexes/" + nestedFlexName
)

// nestedFlex is the object the page names; apiRef "" is one without.
func nestedFlex(apiRef string) *unstructured.Unstructured {
	o := w943Panel(nestedFlexName, apiRef)
	o.SetKind("Flex")
	return o
}

// nestedFlexPage is the page: one stage, which resolves the flex.
func nestedFlexPage() *unstructured.Unstructured {
	s := w943Resolve("flex", nestedFlexPath, "")
	s["continueOnError"], s["errorKey"] = true, "flexError"
	return ra1902(w943Outer, map[string]any{"api": []any{s},
		"filter": `{missing: ([.flexError[]? | objects | .code] | any(. == 404)), failed: ((.flexError // []) | length)}`})
}

type nestedFlexAnswer struct {
	Missing bool `json:"missing"` // the stage says that the type is not there
	Failed  int  `json:"failed"`  // how many errors it recorded
}

// nestedStored is what the store holds for the page.
func (e *w943Env) nestedStored() (a nestedFlexAnswer, ok bool) {
	e.t.Helper()
	key, _ := e.lookup(h1RAGVR, w943Outer)
	entry, ok := cache.ResolvedCache().GetNoTouch(key)
	if !ok {
		return a, false
	}
	var body struct {
		Status nestedFlexAnswer `json:"status"`
	}
	if err := json.Unmarshal(entry.RawJSON, &body); err != nil {
		e.t.Fatalf("SETUP: the stored answer is no JSON: %v", err)
	}
	return body.Status, true
}

// nestedGone waits until the store holds no answer that was computed without the type.
func (e *w943Env) nestedGone(stale func() bool, what string) {
	e.t.Helper()
	i1126WaitFor(e.t, w943Wait, "RED: "+what, func() bool { return !stale() })
}

// Red before: the look ahead said "may write", so every call computed the answer.
func TestNestedTypeMissing_TheAnswerIsStored(t *testing.T) {
	e := w943Setup(t, nestedFlexPage())
	e.storedAsBefore(h1RAGVR, w943Outer)
	if a, _ := e.nestedStored(); !a.Missing || a.Failed != 1 {
		t.Errorf("RED: the stored answer must say once that the type is not there: %+v", a)
	}
}

// Red before: nothing on this page ever started the watch, so nobody could know.
//
// The API server lists its groups here, as a real one does. Only then does the read find out
// that the type is missing, and its error is not a 404 but its own (#1414).
func TestNestedTypeMissing_SnowplowStartsToWatchByItself(t *testing.T) {
	e := w943SetupWatching(t, nil, nestedFlexPage())
	e.mu.Lock()
	e.groups = true
	e.mu.Unlock()
	if outcome, _ := e.call(h1RAGVR, w943Outer); outcome != "cold" || e.isStored(h1RAGVR, w943Outer) {
		t.Fatalf("SETUP: nothing is watched yet, so the first answer (%q) is not certain and not stored", outcome)
	}
	for _, gvr := range []schema.GroupVersionResource{n1882CRDs, n1882APIs} {
		i1126WaitFor(t, w943Wait, "RED: "+gvr.Resource+" to be watched after a missing type", func() bool { return e.isWatched(gvr) })
	}
	e.rw.WaitTypesWatchedForTest(t, n1882CRDs, n1882APIs)
	e.storedAsBefore(h1RAGVR, w943Outer)
	if a, _ := e.nestedStored(); !a.Missing {
		t.Errorf("RED: the stored answer must say that the type is not there: %+v", a)
	}
}

// The type is installed while the answer is stored: nobody asks, the old answer goes, an
// open tab is told, and the next calls show the object and are stored again.
func TestNestedTypeMissing_TheTypeArrives(t *testing.T) {
	e := w943Setup(t, nestedFlexPage())
	e.apply(nestedFlexes, nestedFlex(""))
	e.storedAsBefore(h1RAGVR, w943Outer)
	frames := e.refresh(n1882Alice)
	e.install(nestedFlexes)
	e.nestedGone(func() bool { a, ok := e.nestedStored(); return ok && a.Missing },
		"the type is installed and the stored answer still says that it is not")
	n1882Told(t, frames, "the install")
	i1126WaitFor(t, w943Wait, "RED: an answer with the object to be stored", func() bool {
		e.call(h1RAGVR, w943Outer)
		a, ok := e.nestedStored()
		return ok && !a.Missing && a.Failed == 0
	})
}

// The stage waits for an item, so only the look ahead saw the missing type. The type
// arrives with an object that writes: the stored answer has to go, or the call after the
// item arrives is answered from the store and sends nothing (#943).
func TestNestedTypeMissing_TheTypeArrivesWithAWrite(t *testing.T) {
	e := w943Setup(t, w943Waiting(w943Outer, nestedFlexPath, w943Items), w943Writer(w943Inner))
	e.apply(nestedFlexes, nestedFlex(w943Inner))
	e.storedAsBefore(h1RAGVR, w943Outer)
	e.refresh(n1882Alice)
	e.install(nestedFlexes)
	e.nestedGone(func() bool { return e.isStored(h1RAGVR, w943Outer) },
		"the type arrived with an object that writes, and the answer is still stored")
	i1126WaitFor(t, w943Wait, "SETUP: the installed type to be watched", func() bool { return e.isWatched(nestedFlexes) })
	e.todo(map[string]any{"items": `["one"]`})
	if outcome, writes := e.call(h1RAGVR, w943Outer); writes != 1 {
		t.Errorf("RED: the item is there and the call (%q) sent %d POSTs, want 1", outcome, writes)
	}
}

// The type is installed after the look ahead and before the answer is stored. The event
// finds no stored answer to mark; the Put has to see that what it read has moved.
//
// The page's stage waits, and it names a RESTAction that names the flex. So after the look
// ahead nothing in this call names the flex again: a stage that does would make snowplow
// watch the type, and that refreshes the answer too. The search for a new CRD's types does
// not help either: it runs at the CRD's creation, when the API server may not serve the type
// yet, and not again when it does. Here it finds nothing (n1882Setup).
func TestNestedTypeMissing_InstalledWhileTheAnswerIsComputed(t *testing.T) {
	gone := w943Get("gone", "/api/v1/namespaces/team/configmaps/not-there", "todo")
	gone["continueOnError"], gone["errorKey"] = true, "goneError"
	wait := w943Resolve("middle", w943RAs+w943Middle, "todo")
	wait["dependsOn"].(map[string]any)["iterator"] = w943Items
	e := w943Setup(t, w943RA(w943Outer, w943Get("todo", w943Todo, ""), gone, wait),
		w943RA(w943Middle, w943Resolve("flex", nestedFlexPath, "")))
	e.refresh(n1882Alice)

	var fired atomic.Bool
	t.Cleanup(restactionsapi.SetDefiniteNotFoundCheckHookForTest(func(string) {
		if !fired.CompareAndSwap(false, true) {
			return
		}
		e.crd(nestedFlexes, []string{nestedFlexes.Version})
		e.set(e.served, nestedFlexes, true)
		e.set(e.listed, nestedFlexes, true)
		seq := cache.DepGenEpochNow()
		e.crd(nestedFlexes, []string{nestedFlexes.Version}, "NamesAccepted", "Established")
		i1126WaitFor(t, w943Wait, "SETUP: the CRD to be seen", func() bool {
			return cache.InstallStateOf(nestedFlexes) == cache.Installed &&
				cache.ContentCoordinateMovedSince(n1882CRDs, "", nestedFlexes.Resource+"."+nestedFlexes.Group, seq)
		})
		e.rw.WaitToldForTest(t)
	}))
	e.call(h1RAGVR, w943Outer)
	if !fired.Load() {
		t.Fatal("SETUP: the type was not installed during the call")
	}
	e.nestedGone(func() bool { return e.isStored(h1RAGVR, w943Outer) },
		"the type was installed during the call, and the answer from before is still stored")
}

// Never wrong: when it is not certain that the type is not there, what the stage would run
// is not known, and the answer is not stored.
func TestNestedTypeMissing_NotStoredWhenItIsNotCertain(t *testing.T) {
	for _, c := range []struct {
		name   string
		before func(*w943Env)
	}{
		{"another API server serves the group and may be down", func(e *w943Env) { e.apiService(nestedFlexes, "", true) }},
		{"an APIService nobody labelled", func(e *w943Env) { e.apiService(nestedFlexes, "", false) }},
		{"a CRD serves the type and the object is missing", func(e *w943Env) { e.install(nestedFlexes) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := w943Setup(t, nestedFlexPage())
			c.before(e)
			e.rw.WaitToldForTest(t)
			i1126WaitFor(t, w943Wait, "SETUP: the change to be seen", func() bool { return cache.InstallStateOf(nestedFlexes) != cache.NotInstalled })
			e.notStored(h1RAGVR, w943Outer)
		})
	}
}

// A CRD that is there but whose names are not accepted serves nothing: the type stays not
// installed and the answer stored. When the names are accepted, the answer is refreshed.
func TestNestedTypeMissing_NotInstalledUntilTheNamesAreAccepted(t *testing.T) {
	e := w943Setup(t, nestedFlexPage())
	e.apply(nestedFlexes, nestedFlex(""))
	e.crd(nestedFlexes, []string{nestedFlexes.Version})
	i1126WaitFor(t, w943Wait, "SETUP: the CRD to be seen", func() bool {
		_, ok := e.rw.GetObject(context.Background(), n1882CRDs, "", nestedFlexes.Resource+"."+nestedFlexes.Group)
		return ok
	})
	e.rw.WaitToldForTest(t)
	if got := cache.NameStateOf(nestedFlexes); got != cache.NotInstalled {
		t.Errorf("RED: names not accepted: %v, want not installed", got)
	}
	e.storedAsBefore(h1RAGVR, w943Outer)
	if a, _ := e.nestedStored(); !a.Missing {
		t.Errorf("RED: the stored answer must say that the type is not there: %+v", a)
	}
	e.refresh(n1882Alice)
	e.set(e.served, nestedFlexes, true)
	e.set(e.listed, nestedFlexes, true)
	e.crd(nestedFlexes, []string{nestedFlexes.Version}, "NamesAccepted")
	e.nestedGone(func() bool { a, ok := e.nestedStored(); return ok && a.Missing },
		"the names are accepted and the stored answer still says that the type is not there")
}

// The served flag of the version: off, the type is not installed although its CRD is
// accepted and Established; on again, the stored answer is refreshed.
func TestNestedTypeMissing_AVersionThatIsNotServed(t *testing.T) {
	e := w943Setup(t, nestedFlexPage())
	e.apply(nestedFlexes, nestedFlex(""))
	served := func(version string, want cache.InstallState) {
		e.crd(nestedFlexes, []string{version}, "NamesAccepted", "Established")
		i1126WaitFor(t, w943Wait, "SETUP: the served flag to be seen", func() bool { return cache.InstallStateOf(nestedFlexes) == want })
		e.rw.WaitToldForTest(t)
	}
	served(nestedFlexes.Version, cache.Installed)
	served("-"+nestedFlexes.Version, cache.NotInstalled)
	e.storedAsBefore(h1RAGVR, w943Outer)
	if a, _ := e.nestedStored(); !a.Missing {
		t.Errorf("RED: the stored answer must say that the type is not there: %+v", a)
	}
	e.refresh(n1882Alice)
	e.set(e.served, nestedFlexes, true)
	e.set(e.listed, nestedFlexes, true)
	served(nestedFlexes.Version, cache.Installed)
	e.nestedGone(func() bool { a, ok := e.nestedStored(); return ok && a.Missing },
		"the version is served again and the stored answer still says that the type is not there")
}
