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

// readsTeam1845 reports whether an edge in this state is refreshed when the
// VALUE of spec.team changes: the edge is not narrowed, or a `whole` read covers
// the field. `kind ."spec"."team"` does not: it is there whenever a filter
// navigates to the field, and sees only its presence and JSON kind.
func readsTeam1845(state string) bool {
	reads, narrowed := strings.CutPrefix(state, "narrowed:")
	if !narrowed {
		return state == "all"
	}
	for _, r := range strings.Split(reads, ";") {
		if r == `whole ."spec"."team"` || r == `whole ."spec"` {
			return true
		}
	}
	return false
}

func TestIssue1845_NarrowingReadsTheAccessFields(t *testing.T) {
	newWatcher375(t)
	ask := func(namespace string) *templates.API {
		return &templates.API{Name: "perm", DependsOn: &templates.Dependency{Name: "w"},
			Access: &templates.AccessSpec{Verb: "create", Group: f1WidgetsGVR.Group, Resource: f1WidgetsGVR.Resource, Namespace: namespace}}
	}
	// The RESTAction answers only the verdict, so nothing else reads the value of
	// the list's spec.team.
	run := func(key, namespace string) string {
		resolve765(t, key, ptr.To(`{may: [.perm[].allowed], names: [.w[].name]}`),
			stage765(`[.w.items[] | {name: .metadata.name, team: .spec.team}]`), ask(namespace))
		return cache.ListInterestStateForTest(key, dk765())
	}

	control := run("n1845-literal", "team-a")
	if !strings.HasPrefix(control, "narrowed:") || readsTeam1845(control) {
		t.Fatalf("CONTROL: a literal question must leave the edge narrowed, without the value of spec.team, got %q", control)
	}
	got := run("n1845-templated", `${ .w[0].team // "team-a" }`)
	if !readsTeam1845(got) {
		t.Fatalf("#1845 RED: the access question reads spec.team of the list, but the edge's read set is %q: "+
			"a change of its value would count as unable to change the cell", got)
	}
}
