package api

import (
	"testing"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"k8s.io/utils/ptr"
)

// #1793: the read set of a RESTAction resolve, template by template.
func TestRESTActionExtrasRead_1793(t *testing.T) {
	str := func(s string) *string { return &s }
	cases := []struct {
		name  string
		items []*templates.API
		raF   *string
		reads map[string]bool // key -> expected Reads
		all   bool
	}{
		{"literal path reads nothing", []*templates.API{{Name: "a", Path: "/api/v1/namespaces"}}, nil, map[string]bool{"x": false}, false},
		{"path template reads x", []*templates.API{{Name: "a", Path: `${ "/api/v1/namespaces/" + .x }`}}, nil, map[string]bool{"x": true, "y": false}, false},
		{"endpointRef name reads x", []*templates.API{{Name: "a", Path: "/p", EndpointRef: &templates.Reference{Name: `${ .x + "-ep" }`}}}, nil, map[string]bool{"x": true}, false},
		{"payload and header read x", []*templates.API{{Name: "a", Path: "/p", Payload: str(`${ .x }`), Headers: []string{`${ .y }`}}}, nil, map[string]bool{"x": true, "y": true, "z": false}, false},
		{"stage filter reads .extras.x", []*templates.API{{Name: "a", Path: "/p", Filter: str(`.extras.x`)}}, nil, map[string]bool{"x": true, "y": false}, false},
		{"stage filter reads .extras whole", []*templates.API{{Name: "a", Path: "/p", Filter: str(`.extras | tojson`)}}, nil, nil, true},
		{"spec.filter reads x", []*templates.API{{Name: "a", Path: "/p"}}, str(`{v: .x}`), map[string]bool{"x": true, "y": false}, false},
		{"spec.filter whole input", []*templates.API{{Name: "a", Path: "/p"}}, str(`to_entries`), nil, true},
		{"iterator reads x, path reads the element", []*templates.API{{Name: "a", Path: `${ .name }`, DependsOn: &templates.Dependency{Name: "b", Iterator: str(`${ .x }`)}}}, nil, map[string]bool{"x": true, "name": false}, false},
		{"resolve:true hands every extra to a nested resolve", []*templates.API{{Name: "a", Path: "/p", Resolve: ptr.To(true)}}, nil, nil, true},
		{"resolve:false is not nested", []*templates.API{{Name: "a", Path: "/p", Resolve: ptr.To(false)}}, nil, map[string]bool{"x": false}, false},
		{"unparsable template", []*templates.API{{Name: "a", Path: `${ .x | | }`}}, nil, nil, true},
		{"access fields read x", []*templates.API{{Name: "a", Access: &templates.AccessSpec{Verb: "get", Resource: "pods", Namespace: `${ .x }`}}}, nil, map[string]bool{"x": true}, false},
		{"resourcesFrom reads x", []*templates.API{{Name: "a", Path: "/p", UserAccessFilter: &templates.UserAccessFilterSpec{Verb: "get", Group: "g", ResourcesFrom: `.x`}}}, nil, map[string]bool{"x": true}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := RESTActionExtrasRead(c.items, c.raF)
			if got.All != c.all {
				t.Fatalf("All = %v, want %v (%+v)", got.All, c.all, got)
			}
			for k, want := range c.reads {
				if got.Reads(k) != want {
					t.Fatalf("Reads(%q) = %v, want %v (%+v)", k, got.Reads(k), want, got)
				}
			}
			if c.all && !got.Reads("anything") {
				t.Fatalf("an All read set must read every key")
			}
		})
	}
}
