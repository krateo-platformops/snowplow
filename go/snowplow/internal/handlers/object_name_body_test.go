package handlers

import "testing"

func TestMetadataName(t *testing.T) {
	for doc, want := range map[string]string{
		`{"metadata":{"name":"a"}}`:                "a",
		`{"metadata":{"name":"a","note":"x & y"}}`: "a",
		`{"metadata":{"Name":"decoy"}}`:            "",
		`{"Metadata":{"name":"decoy"}}`:            "",
		`{"metadata":{"name":7}}`:                  "",
		`{"metadata":[]}`:                          "",
		`{"metadata":null}`:                        "",
		`[]`:                                       "",
		`"text"`:                                   "",
		``:                                         "",
		"metadata:\n  name: a\n":                   "a",
		"metadata: {name: a}\nx: &x 1\n":           "a",
		"metadata: {name: a}\nx: \"a & b, *c*, d!\"\n": "a",
		"metadata: {name: a}\nx: R&D 2*x hi!\n":        "a",
		"metadata: {name: !!str 7}\n":                  "7",
		"metadata: {name: a}\nx: &x 1\ny: *x\n":        "", // not read: yamlbody.Readable
		"x: &x a\nmetadata: {name: *x}\n":              "",
		"metadata: {name: 7}\n":                        "",
		"metadata: {name: true}\n":                     "",
		"metadata: {name: ~}\n":                        "",
		"metadata: {name: \"7\"}\n":                    "7",
		"metadata: {name: [a]}\n":                      "",
		"metadata: {name: {a: b}}\n":                   "",
		"x: &x 7\nmetadata: {name: *x}\n":              "",
		"x: &x [a]\nmetadata: {name: *x}\n":            "",
		`{"metadata":{"name":["a"]}}`:                  "",
		`{"metadata":{"name":true}}`:                   "",
		"metadata: {Name: decoy}\n":                    "",
		"metadata: [a]\n":                              "",
		"metadata: {name: a":                           "",
	} {
		if got := metadataName([]byte(doc)); got != want {
			t.Errorf("RED: %q: %q, want %q", doc, got, want)
		}
	}
}
