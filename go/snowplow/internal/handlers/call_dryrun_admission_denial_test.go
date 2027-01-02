package handlers

// call_dryrun_admission_denial_test.go — S10 service-onboarding wizard: an
// apiserver ADMISSION denial of a dryRun=All create reaches the /call/dry-run
// caller verbatim (status code, message, reason, details.causes). Driven
// through the REAL CallDryRun handler against a fake apiserver
// (call_443_test.go). The wizard shows the policy text to the user, so any
// wrapping, genericising or redaction of it is a regression.
//
// #1681: the apiserver's documented field causes (details.causes with a metav1.CauseType
// reason) and retryAfterSeconds reach the caller; its details.name/kind/uid never do.
//
// The denial messages are PLACEHOLDER fixtures in the Kyverno CEL
// ValidatingPolicy shape. TODO: replace with acmp's exact V7a denial text
// when it arrives.

import (
	"encoding/json"
	"net/http"
	"testing"
)

const (
	// 403: what a ValidatingAdmissionPolicy / admission webhook denial looks like.
	denyMsg403 = `admission webhook "validate.kyverno.svc-fail" denied the request: ` +
		`resource ConfigMap/default/cm-x was blocked due to the following policies: ` +
		`service-descriptor-v7a: require-owner-label: 'validation failure: metadata.labels.owner must be set'`
	deny403 = `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":` +
		`"admission webhook \"validate.kyverno.svc-fail\" denied the request: ` +
		`resource ConfigMap/default/cm-x was blocked due to the following policies: ` +
		`service-descriptor-v7a: require-owner-label: 'validation failure: metadata.labels.owner must be set'",` +
		`"reason":"Forbidden","code":403}`

	// 422: Invalid with details.causes.
	denyMsg422 = `ConfigMap "cm-x" is invalid: data.k: Invalid value: "v": ` +
		`validation failure: service-descriptor-v7a: k must match ^[a-z]+$`
	deny422 = `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":` +
		`"ConfigMap \"cm-x\" is invalid: data.k: Invalid value: \"v\": ` +
		`validation failure: service-descriptor-v7a: k must match ^[a-z]+$",` +
		`"reason":"Invalid","details":{"name":"cm-x","kind":"ConfigMap","causes":[` +
		`{"reason":"FieldValueInvalid","message":"Invalid value: \"v\": ` +
		`validation failure: service-descriptor-v7a: k must match ^[a-z]+$","field":"data.k"}]},"code":422}`
)

// okf-feature: writes
func TestCallDryRun_AdmissionDenialPassesThroughVerbatim(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantMsg    string
		wantReason string
		wantCauses []any // the details.causes that must arrive; nil = no details at all
	}{
		{"403 Forbidden", http.StatusForbidden, deny403, denyMsg403, "Forbidden", nil},
		{"422 Invalid with causes", http.StatusUnprocessableEntity, deny422, denyMsg422, "Invalid", []any{
			map[string]any{"reason": "FieldValueInvalid", "message": `Invalid value: "v": validation failure: service-descriptor-v7a: k must match ^[a-z]+$`, "field": "data.k"}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			api, ep := newFakeAPI443(t)
			api.respond(c.status, c.body)

			rec := serve443(CallDryRun(), ep, http.MethodPost, "/call/dry-run?"+cmQuery443, cmCreate443)

			reqs := api.requests()
			if len(reqs) != 1 {
				t.Fatalf("apiserver saw %d requests, want 1", len(reqs))
			}
			if reqs[0].method != http.MethodPost || reqs[0].query.Get("dryRun") != "All" {
				t.Fatalf("outbound %s ?%v, want POST with dryRun=All", reqs[0].method, reqs[0].query)
			}
			if rec.Code != c.status {
				t.Fatalf("caller got %d, want the apiserver's %d: %s", rec.Code, c.status, rec.Body.String())
			}
			// The body is JSON, so the policy text is compared after decoding
			// (byte-equal string), not as an escaped substring.
			var st map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
				t.Fatalf("caller body is not JSON: %v: %s", err, rec.Body.String())
			}
			if st["message"] != c.wantMsg {
				t.Errorf("message = %q, want the apiserver's %q", st["message"], c.wantMsg)
			}
			if st["reason"] != c.wantReason {
				t.Errorf("reason = %v, want %q", st["reason"], c.wantReason)
			}
			if st["code"] != float64(c.status) || st["status"] != "Failure" {
				t.Errorf("code/status = %v/%v, want %d/Failure", st["code"], st["status"], c.status)
			}
			if v := rec.Header().Get(HeaderDryRun); v != "All" {
				t.Errorf("%s=%q, want All", HeaderDryRun, v)
			}
			// #1681: the documented field causes are forwarded, byte-equal after
			// decoding; the object's name and kind (and uid) are not.
			if c.wantCauses == nil {
				if _, has := st["details"]; has {
					t.Errorf("details = %v, want none (the apiserver's carried no documented cause)", st["details"])
				}
			} else {
				want := map[string]any{"causes": c.wantCauses}
				got, _ := st["details"].(map[string]any)
				gb, _ := json.Marshal(got)
				wb, _ := json.Marshal(want)
				if string(gb) != string(wb) {
					t.Errorf("details = %s, want %s", gb, wb)
				}
			}
		})
	}
}
