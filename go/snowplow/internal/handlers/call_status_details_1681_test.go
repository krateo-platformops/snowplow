package handlers

// call_status_details_1681_test.go — #1681: through the REAL /call and /call/dry-run handlers
// (fake apiserver, call_443_test.go), an apiserver error Status reaches the caller with its
// DOCUMENTED field causes (details.causes whose reason is a metav1.CauseType) and
// details.retryAfterSeconds, byte-equal after decoding. Everything else of the apiserver's details
// (name, group, kind, uid, and a cause with any other reason) and its metadata stay dropped, and the
// HTTP status code is the apiserver's.
//
// Bodies that are NOT a Status keep today's behaviour (credhttp.nonOKEnvelope): plain text and JSON
// that is not a Status become a Failure envelope carrying the status line's code, with no details.

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestCallStatusDetails_1681_DocumentedCausesAndRetryAfterReachTheCaller(t *testing.T) {
	cause := func(reason, field, msg string) map[string]any {
		return map[string]any{"reason": reason, "message": msg, "field": field}
	}
	cases := []struct {
		name   string
		status int
		body   string
		// details is what the caller's details must equal after decoding; nil = no details member.
		details map[string]any
	}{
		{"403 no documented cause", http.StatusForbidden,
			`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"forbidden","reason":"Forbidden",` +
				`"details":{"name":"cm-x","kind":"configmaps","uid":"uid-403"},"code":403}`, nil},
		{"404 no documented cause", http.StatusNotFound,
			`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"not found","reason":"NotFound",` +
				`"details":{"name":"cm-x","kind":"configmaps","uid":"uid-404"},"code":404}`, nil},
		{"409 no documented cause", http.StatusConflict,
			`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"already exists","reason":"AlreadyExists",` +
				`"details":{"name":"cm-x","group":"g","kind":"configmaps","uid":"uid-409"},"code":409}`, nil},
		{"409 with a documented cause", http.StatusConflict,
			`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"conflict","reason":"Conflict",` +
				`"details":{"name":"cm-x","kind":"configmaps","causes":[{"reason":"FieldManagerConflict","message":"conflict with \"kubectl\"","field":".data.k"}]},"code":409}`,
			map[string]any{"causes": []any{cause("FieldManagerConflict", ".data.k", `conflict with "kubectl"`)}}},
		{"422 mixed documented and undocumented causes", http.StatusUnprocessableEntity,
			`{"kind":"Status","apiVersion":"v1","metadata":{"resourceVersion":"7"},"status":"Failure","message":"invalid","reason":"Invalid",` +
				`"details":{"name":"cm-x","kind":"ConfigMap","uid":"uid-422","causes":[` +
				`{"reason":"FieldValueRequired","message":"Required value","field":"spec.a"},` +
				`{"reason":"TypeNotInstalled","message":"g/v1","field":"apiVersion"},` +
				`{"reason":"SessionCredentialMissing","message":"forged","field":"x"},` +
				`{"reason":"FieldValueInvalid","message":"Invalid value: \"v\"","field":"data.k"},` +
				`{"reason":"SomethingElse","message":"zzz","field":"y"}]},"code":422}`,
			map[string]any{"causes": []any{
				cause("FieldValueRequired", "spec.a", "Required value"),
				cause("FieldValueInvalid", "data.k", `Invalid value: "v"`),
			}}},
		{"429 with retryAfterSeconds", http.StatusTooManyRequests,
			`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"too many","reason":"TooManyRequests",` +
				`"details":{"retryAfterSeconds":4},"code":429}`,
			map[string]any{"retryAfterSeconds": float64(4)}},
	}
	routes := []struct {
		name   string
		h      http.Handler
		target string
	}{
		{"/call", Call(), "/call?" + cmQuery443},
		{"/call/dry-run", CallDryRun(), "/call/dry-run?" + cmQuery443},
	}
	for _, rt := range routes {
		for _, c := range cases {
			t.Run(rt.name+"/"+c.name, func(t *testing.T) {
				api, ep := newFakeAPI443(t)
				api.respond(c.status, c.body)
				rec := serve443(rt.h, ep, http.MethodPost, rt.target, cmCreate443)
				if rec.Code != c.status {
					t.Fatalf("caller got %d, want the apiserver's %d: %s", rec.Code, c.status, rec.Body.String())
				}
				var got, sent map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
					t.Fatalf("caller body is not JSON: %v: %s", err, rec.Body.String())
				}
				_ = json.Unmarshal([]byte(c.body), &sent)
				for _, k := range []string{"kind", "apiVersion", "status", "message", "reason", "code"} {
					if gb, _ := json.Marshal(got[k]); string(gb) != mustMarshal1681(sent[k]) {
						t.Errorf("%s = %s, want the apiserver's %s", k, gb, mustMarshal1681(sent[k]))
					}
				}
				if c.details == nil {
					if _, has := got["details"]; has {
						t.Errorf("details = %v, want none", got["details"])
					}
				} else if gb, wb := mustMarshal1681(got["details"]), mustMarshal1681(c.details); gb != wb {
					t.Errorf("details = %s, want %s", gb, wb)
				}
				if _, has := got["metadata"]; has {
					t.Errorf("metadata forwarded: %v", got["metadata"])
				}
				for _, leak := range []string{"uid-4", "TypeNotInstalled", "SessionCredentialMissing", "SomethingElse", `"uid"`, `"name"`} {
					if strings.Contains(rec.Body.String(), leak) {
						t.Errorf("caller body carries %q: %s", leak, rec.Body.String())
					}
				}
			})
		}
	}
}

func mustMarshal1681(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(b)
}

// A body that is not a Status keeps today's behaviour, through both routes: a Failure envelope with
// the status line's code and no details.
func TestCallStatusDetails_1681_NonStatusBodiesKeepTodaysBehaviour(t *testing.T) {
	for _, c := range []struct {
		name, body string
		want       string // substring of the message
	}{
		{"plain text", "upstream broke", "upstream broke"},
		{"JSON that is not a Status", `{"error":"x"}`, ""},
		{"empty body", "", "empty body"},
	} {
		for _, rt := range []struct {
			name   string
			h      http.Handler
			target string
		}{{"/call", Call(), "/call?" + cmQuery443}, {"/call/dry-run", CallDryRun(), "/call/dry-run?" + cmQuery443}} {
			t.Run(rt.name+"/"+c.name, func(t *testing.T) {
				api, ep := newFakeAPI443(t)
				api.respond(http.StatusUnprocessableEntity, c.body)
				rec := serve443(rt.h, ep, http.MethodPost, rt.target, cmCreate443)
				if rec.Code != http.StatusUnprocessableEntity {
					t.Fatalf("caller got %d, want 422", rec.Code)
				}
				var got map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
					t.Fatalf("caller body is not JSON: %v: %s", err, rec.Body.String())
				}
				if got["status"] != "Failure" || got["code"] != float64(422) {
					t.Errorf("status/code = %v/%v, want Failure/422", got["status"], got["code"])
				}
				if m, _ := got["message"].(string); !strings.Contains(m, c.want) {
					t.Errorf("message %q lacks %q", m, c.want)
				}
				if _, has := got["details"]; has {
					t.Errorf("details = %v, want none for a body that is not a Status", got["details"])
				}
			})
		}
	}
}
