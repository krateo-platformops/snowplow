package api

// issue1845_access_narrow_test.go — #1845: the #603 narrowing analysis reads an
// access stage's fields.
//
// A cell that asks "may the caller create here?" about a namespace taken from a
// list depends on that value of the list: when it changes, the question
// changes. The analysis read every other stage's path, payload and headers but
// not the access fields, so a value only the question reads was missing from
// the list edge's read set: the shadow would have counted a needed refresh as
// avoidable. (Shadow only: no refresh is skipped today.)

import (
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1845_NarrowingReadsTheAccessFields(t *testing.T) {
	newWatcher375(t)
	ask := func(namespace string) *templates.API {
		return &templates.API{Name: "perm", DependsOn: &templates.Dependency{Name: "w"},
			Access: &templates.AccessSpec{Verb: "create", Group: f1WidgetsGVR.Group, Resource: f1WidgetsGVR.Resource, Namespace: namespace}}
	}
	// The RESTAction answers only the verdict, so nothing else reads the list's
	// spec.team.
	run := func(key, namespace string) string {
		resolve765(t, key, ptr.To(`{may: [.perm[].allowed], names: [.w[].name]}`),
			stage765(`[.w.items[] | {name: .metadata.name, team: .spec.team}]`), ask(namespace))
		return cache.ListInterestStateForTest(key, dk765())
	}

	control := run("n1845-literal", "team-a")
	if !strings.HasPrefix(control, "narrowed:") || strings.Contains(control, "team") {
		t.Fatalf("CONTROL: a literal question must leave the edge narrowed to metadata.name, got %q", control)
	}
	got := run("n1845-templated", `${ .w[0].team // "team-a" }`)
	if got != "all" && !strings.Contains(got, `"team"`) {
		t.Fatalf("#1845 RED: the access question reads spec.team of the list, but the edge's read set is %q: "+
			"a change of spec.team would count as unable to change the cell", got)
	}
}
