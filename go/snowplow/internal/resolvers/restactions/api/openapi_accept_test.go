package api

import "testing"

// Which form the API server would send: snowplow answers only where that is JSON.
func TestOpenAPIAccept_TheFormTheAPIServerSends(t *testing.T) {
	const proto, old = "application/com.github.proto-openapi.spec.v3.v1.0+protobuf", "application/com.github.proto-openapi.spec.v3@v1.0+protobuf"
	for _, tc := range []struct {
		what    string
		headers []string
		json    bool
	}{
		{"a stage that names no form", []string{headerAcceptJSON, "Authorization: Bearer x"}, true},
		{"no Accept at all", []string{}, true},
		{"JSON", []string{"accept:application/json"}, true},
		{"any form", []string{"Accept: */*"}, true},
		{"protobuf", []string{"Accept: " + old}, false},
		{"protobuf by its new name", []string{"Accept: " + proto}, false},
		{"protobuf before JSON", []string{"Accept: " + proto + ", application/json"}, false},
		{"JSON before protobuf", []string{"Accept: application/json, " + proto}, true},
		{"protobuf rather than JSON", []string{"Accept: application/json;q=0.5, " + proto}, false},
		{"JSON rather than protobuf", []string{"Accept: " + proto + ";q=0.5, application/json"}, true},
		{"only YAML", []string{"Accept: application/x-yaml, text/yaml"}, false},
		{"two headers", []string{"Accept: application/json", "Accept: " + proto}, false},
	} {
		if got := getsJSON(tc.headers); got != tc.json {
			t.Errorf("RED: %s: JSON %v, want %v", tc.what, got, tc.json)
		}
	}
	if got := nonOKStatus(404, nil).Message; got != noOpenAPIText {
		t.Errorf("RED: the failure of the API server's 404 says %q, want %q", got, noOpenAPIText)
	}
}
