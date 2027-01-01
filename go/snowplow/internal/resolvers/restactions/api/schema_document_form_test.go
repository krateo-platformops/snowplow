package api

// schema_document_form_test.go — which Accept headers the API server answers with the schema
// document in JSON, the one form that is compared and stored. What a page sees is in
// handlers/dispatchers/schema_document_read_test.go.

import "testing"

func TestSchemaRead_WhichFormIsJSON(t *testing.T) {
	const protobuf = "application/com.github.proto-openapi.spec.v3.v1.0+protobuf"
	for _, tc := range []struct {
		what    string
		headers []string
		want    bool
	}{
		{"the header of a stage that sets none", []string{headerAcceptJSON}, true},
		{"no header", nil, true},
		{"only another header", []string{"X-Form: " + protobuf}, true},
		{"JSON", []string{"accept:application/json"}, true},
		{"JSON with a parameter", []string{"Accept: application/json;q=0.9"}, true},
		{"any form", []string{"Accept: */*"}, true},
		{"protobuf", []string{"Accept: " + protobuf}, false},
		{"protobuf before JSON", []string{"Accept: " + protobuf + ", application/json"}, false},
		{"JSON before protobuf", []string{"Accept: application/json, " + protobuf}, false},
		{"only a form the API server does not have", []string{"Accept: text/yaml"}, false},
		{"an empty header", []string{"Accept:"}, false},
	} {
		if got := acceptsJSON(tc.headers); got != tc.want {
			t.Errorf("RED: %s: read as JSON: %v, want %v", tc.what, got, tc.want)
		}
	}
}
