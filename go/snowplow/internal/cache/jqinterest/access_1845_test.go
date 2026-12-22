package jqinterest

// access_1845_test.go — #1845: an access stage's fields are reads.
//
// Judged by what the read set is for: two list items that differ only in the
// value the question takes from the list must have different projections, so the
// change is seen. (That spec.team's KIND is in the set proves nothing: the list
// stage's own filter navigates to it.)

import (
	"bytes"
	"testing"

	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

func TestIssue1845_AccessFieldsAreReads(t *testing.T) {
	str := func(s string) *string { return &s }
	item := func(team string) map[string]any {
		return map[string]any{"metadata": map[string]any{"name": "x"}, "spec": map[string]any{"team": team}}
	}
	// seen reports whether spec.team changing from a to b is seen by a cell that
	// answers only the verdict of a question about namespace.
	seen := func(t *testing.T, access []string, iterator string) bool {
		t.Helper()
		in := Analyze(Chain{Tracked: "w", RA: RESTAction{
			Filter: str(`{may: [.perm[].allowed]}`),
			Stages: []Stage{
				{Name: "w", Path: "/apis/g/v1/things", Filter: str(`[.w.items[] | {name: .metadata.name, team: .spec.team}]`)},
				{Name: "perm", DependsOn: "w", Iterator: iterator, Access: access},
			}}}, jqsupport.ModuleLoader())
		t.Logf("all=%v why=%q reads=%v", in.All, in.Why, in.Reads)
		return in.All || !bytes.Equal(Project(item("a"), in.Reads), Project(item("b"), in.Reads))
	}
	if seen(t, []string{"create", "g", "things", "team-a", ""}, "") {
		t.Fatal("CONTROL: a literal question does not depend on spec.team, yet its change is seen: the arms below prove nothing")
	}
	for i, field := range []string{"verb", "group", "resource", "namespace", "name"} {
		access := []string{"create", "g", "things", "team-a", ""}
		access[i] = `${ .w[0].team // "team-a" }`
		if !seen(t, access, "") {
			t.Errorf("#1845 RED: access.%s reads spec.team, but a change of its value is not seen", field)
		}
	}
	// Per list item the value was already covered: an iterator's whole output
	// decides what is asked. Pinned, not part of the fix.
	if !seen(t, []string{"create", "g", "things", "${ .team }", ""}, ".w") {
		t.Error("#1845 RED: a question asked per list item reads spec.team, but a change of its value is not seen")
	}
}
