// construct.go — #1719: which construct made an analysis read everything, as one
// label of a CLOSED set. Interest.Why is for a person: it quotes names a
// RESTAction author chose. A counter needs a set that no template can grow.

package jqinterest

import (
	"sort"
	"strings"
)

// ConstructOther is a reason no row below knows. It stays at zero: the census
// test fails for a top() call that would land here.
const ConstructOther = "other"

// constructs maps what a top() reason starts with to its label. First match
// wins, so a longer prefix stands before a shorter one.
var constructs = []struct{ prefix, label string }{
	{"unknown function ", "unknown_function"},
	{"unresolved module function ", "unknown_function"},
	{"?// ", "destructuring_alternatives"},
	{"query operator ", "query_operator"},
	{"term suffix", "term"},
	{"term type ", "term"},
	{"label/break", "label_break"},
	{"object key form", "object_form"},
	{"object value", "object_form"},
	{"object pattern", "pattern"},
	{"pattern", "pattern"},
	{"unbound variable ", "unbound_variable"},
	{"$__prog_args", "$__prog_args"},
	{"call depth", "call_depth"},
	{"data import ", "module"},
	{"import ", "module"},
	{"module ", "module"},
	{"tracked stage ", "tracked_stage"},
}

// ConstructOf is the label of an Interest.Why. A builtin whose result does not
// depend on its input alone (the clock, other inputs) is its own label: now,
// input, …: the names of the unprovable table and nothing else.
func ConstructOf(why string) string {
	if rest, ok := strings.CutPrefix(why, "builtin "); ok {
		if name, _, _ := strings.Cut(rest, "/"); unprovable[name] {
			return name
		}
		return ConstructOther
	}
	for _, c := range constructs {
		if strings.HasPrefix(why, c.prefix) {
			return c.label
		}
	}
	return ConstructOther
}

// Constructs is every label ConstructOf can return, sorted.
func Constructs() []string {
	set := map[string]bool{ConstructOther: true}
	for name := range unprovable {
		set[name] = true
	}
	for _, c := range constructs {
		set[c.label] = true
	}
	out := make([]string, 0, len(set))
	for l := range set {
		out = append(out, l)
	}
	sort.Strings(out)
	return out
}
