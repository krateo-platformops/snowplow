package widgets

import (
	"reflect"
	"sort"
	"testing"
)

func TestRefExtrasFromIdentity(t *testing.T) {
	entry := func(iterator string, extras map[string]any) map[string]any {
		e := map[string]any{"template": map[string]any{"id": "x", "extras": extras}}
		if iterator != "" {
			e["iterator"] = iterator
		}
		return e
	}
	cases := []struct {
		name     string
		identity []any
		entries  []any
		want     []string
	}{
		{"no identity declared", nil, []any{entry("", map[string]any{"a": "${ .username }"})}, nil},
		{"read directly", []any{"username"}, []any{entry("", map[string]any{"a": "${ .username }", "b": "${ .rows }"})}, []string{"a"}},
		{"read inside an expression", []any{"groups"}, []any{entry("", map[string]any{"a": `${ (.groups // []) | join(",") }`})}, []string{"a"}},
		{"another identity key than the declared one", []any{"groups"}, []any{entry("", map[string]any{"a": "${ .username }"})}, nil},
		{"a literal", []any{"username"}, []any{entry("", map[string]any{"a": "username"})}, nil},
		{"the iterator reads it", []any{"username"}, []any{entry("${ [.username] }", map[string]any{"a": "${ . }", "b": "lit"})}, []string{"a"}},
		{"an element's own field of that name", []any{"username"}, []any{entry("${ .users }", map[string]any{"a": "${ .username }"})}, nil},
		{"a template that cannot be followed", []any{"username"}, []any{entry("", map[string]any{"a": "${ to_entries | tostring }"})}, []string{"a"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			spec := map[string]any{"resourcesRefsTemplate": c.entries}
			if c.identity != nil {
				spec["identityContext"] = c.identity
			}
			var got []string
			for k := range RefExtrasFromIdentity(map[string]any{"spec": spec}) {
				got = append(got, k)
			}
			sort.Strings(got)
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("got %v, want %v", got, c.want)
			}
		})
	}
}
