package apicall

import (
	"net/url"
	"testing"
)

// TestExactName: which field selectors ask for one name.
func TestExactName(t *testing.T) {
	for _, c := range []struct {
		selector, name string
		ok             bool
	}{
		{"metadata.name=x", "x", true},
		{"metadata.name==x", "x", true},
		{"metadata.name=", "", true}, // the empty name: no object has it
		{`metadata.name=a\,b\=c`, "a,b=c", true},
		{"metadata.name=x,metadata.name!=y", "x", true},
		{"metadata.name!=y,metadata.name=x", "x", true},
		{"metadata.namespace=team,metadata.name=x", "x", true},
		{"metadata.name=y,metadata.name=x", "x", true}, // selects nothing: either name will do
		{"metadata.name!=x", "", false},
		{"metadata.namespace=team", "", false},
		{"", "", false},
	} {
		q := PlanQuery("/apis/g/v1/namespaces/team/things?fieldSelector="+url.QueryEscape(c.selector), true, true)
		if !q.Applicable {
			t.Errorf("PRECONDITION %q: not applicable (%s)", c.selector, q.Reason)
			continue
		}
		name, ok := q.ExactName()
		if name != c.name || ok != c.ok {
			t.Errorf("RED %q: ExactName = %q, %v; want %q, %v", c.selector, name, ok, c.name, c.ok)
		}
		if ok && c.selector != "metadata.name=y,metadata.name=x" && !q.Matches(name, "team", nil) {
			t.Errorf("%q: the query does not match its own name %q", c.selector, name)
		}
	}
	if _, ok := (Query{}).ExactName(); ok {
		t.Error("no query asks for a name")
	}
}
