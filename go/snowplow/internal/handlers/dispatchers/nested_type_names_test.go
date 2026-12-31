package dispatchers

// nested_type_names_test.go: "its type is not installed" in the look ahead for nested writes
// (#943) is about one version and about one name. The same object may be there in another
// version, and an installed type is found by its singular too, in any case: the read of a
// `resolve: true` stage goes through client-go's mapper (objects.Get without an informer).
//
// In each test a stage waits for an item, so only the look ahead sees what it names. If that
// says "can't write", the answer is stored, and the call after the item sends no POST.

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	nestedFlexSingular  = schema.GroupVersionResource{Group: h1WidgetGVR.Group, Version: h1WidgetGVR.Version, Resource: "flex"}
	nestedFlexesV9      = schema.GroupVersionResource{Group: h1WidgetGVR.Group, Version: "v9", Resource: "flexes"}
	nestedRAsV9         = schema.GroupVersionResource{Group: h1RAGVR.Group, Version: "v9", Resource: h1RAGVR.Resource}
	nestedPanelSingular = schema.GroupVersionResource{Group: h1WidgetGVR.Group, Version: h1WidgetGVR.Version, Resource: "panel"}
	nestedPanelUpper    = schema.GroupVersionResource{Group: h1WidgetGVR.Group, Version: h1WidgetGVR.Version, Resource: "Panels"}

	// nestedOptional are the types of these tests that the API server doesn't serve unless a
	// test installs them.
	nestedOptional = map[schema.GroupVersionResource]bool{nestedFlexes: true, nestedFlexSingular: true, nestedFlexesV9: true,
		nestedRAsV9: true, nestedPanelSingular: true, nestedPanelUpper: true}
)

// nestedPath is the path of one object of gvr in the tests' namespace.
func nestedPath(gvr schema.GroupVersionResource, name string) string {
	return "/apis/" + gvr.Group + "/" + gvr.Version + "/namespaces/" + h1NS + "/" + gvr.Resource + "/" + name
}

// listGroups makes the API server list its groups, as a real one does: the mapper needs them.
func (e *w943Env) listGroups() {
	e.mu.Lock()
	e.groups = true
	e.mu.Unlock()
}

// Two stages name one object in two versions. One version is not installed, the other one is,
// and writes. Red before, if the missing version came first: the look ahead took the two for
// one object, said "not installed" and never looked at the other version.
func TestNestedTypeMissing_AnotherVersionOfTheSameObject(t *testing.T) {
	gone := w943Resolve("gone", nestedPath(nestedRAsV9, w943Inner), "")
	gone["continueOnError"], gone["errorKey"] = true, "goneError"
	waits := w943Resolve("nested", w943RAs+w943Inner, "todo")
	waits["dependsOn"].(map[string]any)["iterator"] = w943Items
	todo := w943Get("todo", w943Todo, "")
	for _, c := range []struct {
		name   string
		stages []any
	}{
		{"the missing version first", []any{todo, gone, waits}},
		{"the missing version last", []any{todo, waits, gone}},
	} {
		t.Run(c.name, func(t *testing.T) {
			w943ItemArrives(t, h1RAGVR, w943Outer, w943RA(w943Outer, c.stages...), w943Writer(w943Inner))
		})
	}
}

// The stage names an installed type by another spelling, and the caller's role names the
// type by its plural. So the request goes on to the in-process read, which finds the type.
// Red before: no CRD is called panel.widgets..., so the type counted as not installed.
func TestNestedTypeMissing_AnotherSpellingOfAnInstalledType(t *testing.T) {
	for _, spelt := range []schema.GroupVersionResource{nestedPanelSingular, nestedPanelUpper} {
		t.Run(spelt.Resource, func(t *testing.T) {
			e := w943Setup(t, w943Waiting(w943Outer, nestedPath(spelt, w943Page), w943Items), w943Panel(w943Page, w943Inner), w943Writer(w943Inner))
			e.listGroups()
			e.crd(h1WidgetGVR, []string{h1WidgetGVR.Version}, "NamesAccepted", "Established")
			i1126WaitFor(t, w943Wait, "SETUP: the CRD to be seen", func() bool { return cache.InstallStateOf(h1WidgetGVR) == cache.Installed })
			e.rw.WaitToldForTest(t)
			e.notStored(h1RAGVR, w943Outer)
			e.todo(map[string]any{"items": `["one"]`})
			if outcome, writes := e.call(h1RAGVR, w943Outer); writes != 1 {
				t.Errorf("RED: the item is there and the call (%q) sent %d POSTs, want 1", outcome, writes)
			}
		})
	}
}

// The type is not installed, and the stage names it by its singular: stored. Then its CRD
// arrives, under the plural, with an object that writes. Red before: the answer depended on
// a CRD called flex.widgets..., which never comes.
func TestNestedTypeMissing_TheTypeArrivesUnderItsOwnName(t *testing.T) {
	e := w943Setup(t, w943Waiting(w943Outer, nestedPath(nestedFlexSingular, nestedFlexName), w943Items), w943Writer(w943Inner))
	e.listGroups()
	e.apply(nestedFlexes, nestedFlex(w943Inner))
	e.storedAsBefore(h1RAGVR, w943Outer)
	e.refresh(n1882Alice)
	e.install(nestedFlexes)
	e.nestedGone(func() bool { return e.isStored(h1RAGVR, w943Outer) },
		"the type arrived under its plural with an object that writes, and the answer is still stored")
	e.todo(map[string]any{"items": `["one"]`})
	if outcome, writes := e.call(h1RAGVR, w943Outer); writes != 1 {
		t.Errorf("RED: the item is there and the call (%q) sent %d POSTs, want 1", outcome, writes)
	}
}

// Must stay stored: the type is missing, whatever else the cluster has of its group.
func TestNestedTypeMissing_StoredWhateverElseIsInstalled(t *testing.T) {
	for _, c := range []struct {
		name   string
		path   string
		panels bool // the CRD of the panels is there; else the group has no CRD at all
	}{
		{"no CRD of the group", nestedFlexPath, false},
		{"another type of the group", nestedFlexPath, true},
		{"a version nobody serves", nestedPath(nestedFlexesV9, nestedFlexName), true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := w943Resolve("flex", c.path, "")
			s["continueOnError"], s["errorKey"] = true, "flexError"
			e := w943Setup(t, w943RA(w943Outer, s))
			if c.panels {
				e.crd(h1WidgetGVR, []string{h1WidgetGVR.Version}, "NamesAccepted", "Established")
				e.apiService(h1WidgetGVR, "true", false)
				i1126WaitFor(t, w943Wait, "SETUP: the CRD and the APIService to be seen", func() bool {
					_, group := cache.DiscoveryGroup(h1WidgetGVR.Group)
					return group == cache.Installed && cache.InstallStateOf(h1WidgetGVR) == cache.Installed
				})
				e.rw.WaitToldForTest(t)
			}
			e.storedAsBefore(h1RAGVR, w943Outer)
		})
	}
}

// What a name stands for.
func TestNestedTypeMissing_WhatANameStandsFor(t *testing.T) {
	e := w943Setup(t)
	e.crd(h1WidgetGVR, []string{h1WidgetGVR.Version}, "NamesAccepted", "Established")
	e.apiService(n1882Proposals, "", true)
	i1126WaitFor(t, w943Wait, "SETUP: the CRD and the APIService to be seen", func() bool {
		return cache.InstallStateOf(h1WidgetGVR) == cache.Installed && cache.InstallStateOf(n1882Proposals) == cache.InstallUnknown
	})
	for _, c := range []struct {
		name string
		gvr  schema.GroupVersionResource
		want cache.InstallState
	}{
		{"the plural", h1WidgetGVR, cache.Installed},
		{"the singular", nestedPanelSingular, cache.Installed},
		{"upper case", nestedPanelUpper, cache.Installed},
		{"another type of the group", nestedFlexes, cache.NotInstalled},
		{"another version", nestedFlexesV9, cache.NotInstalled},
		{"a group that is not there at all", n1882Agents, cache.NotInstalled},
		{"a group of another API server", n1882Proposals, cache.InstallUnknown},
		{"a core type", c681CMs, cache.InstallUnknown},
		{"the version no API server serves", h1WidgetGVR.GroupResource().WithVersion(runtime.APIVersionInternal), cache.InstallUnknown},
	} {
		if got := cache.NameStateOf(c.gvr); got != c.want {
			t.Errorf("RED: %s (%s): %v, want %v", c.name, c.gvr, got, c.want)
		}
	}
}
