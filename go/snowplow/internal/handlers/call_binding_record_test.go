package handlers

// call_binding_record_test.go — a write of a role binding through /call: its
// record names the role and the recipients, from the API server's answer, from
// the body of a refused call, or from the copy held in memory. No request is
// added for it, and the caller's answer is what it is without a record.

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"github.com/krateo-platformops/snowplow/internal/testsupport/auditcheck"
	"go.opentelemetry.io/otel/log/logtest"
	rbacv1 "k8s.io/api/rbac/v1"
)

const (
	grantAnswer = `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"name":"grant","namespace":"team-a","uid":"u1","resourceVersion":"8"},` +
		`"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"` + bindingRole + `"},` +
		`"subjects":[{"kind":"User","name":"` + bindingPerson + `"},{"kind":"ServiceAccount","name":"sa-a"}]}`
	grantForbidden = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"no"}`
	grantGone      = `{"kind":"Status","apiVersion":"v1","status":"Success","details":{"name":"grant","kind":"rolebindings","uid":"u1"}}`
)

// bindingInMemory installs the copy the cache would hold: until written, the
// binding as it was, and then as a watch can already show it. Nothing written is
// nil.
func bindingInMemory(t *testing.T, written func() bool) {
	t.Helper()
	audit.SetBindingReader(func(_ context.Context, resource, namespace, name string) *audit.BindingCopy {
		if resource != "rolebindings" || namespace != "team-a" || name != "grant" {
			return nil
		}
		if written != nil && written() {
			return &audit.BindingCopy{UID: "u1", ResourceVersion: "8",
				RoleRef:  rbacv1.RoleRef{Kind: "ClusterRole", Name: "role-after"},
				Subjects: []rbacv1.Subject{{Kind: "Group", Name: "group-after"}}}
		}
		return &audit.BindingCopy{UID: "u1", ResourceVersion: "7",
			RoleRef:  rbacv1.RoleRef{Kind: "ClusterRole", Name: bindingRole},
			Subjects: []rbacv1.Subject{{Kind: "Group", Name: bindingGroup}}}
	})
	t.Cleanup(func() { audit.SetBindingReader(nil) })
}

// conform fails for a record today's schema refuses; what is missing and marked
// is compared by the test itself.
func conform(t *testing.T, rec *logtest.Recorder) {
	t.Helper()
	for _, recs := range rec.Result() {
		for _, r := range recs {
			if bad := auditcheck.Violations(r.Attributes); len(bad) > 0 {
				t.Errorf("RED: the record does not conform: %v", bad)
			}
		}
	}
}

func TestCall_ARoleBindingsRecordNamesRoleAndRecipients(t *testing.T) {
	const (
		stored    = `["ServiceAccount/team-a/sa-a","User/` + bindingPerson + `"]`
		asked     = `["Group/` + bindingGroup + `","User/` + bindingPerson + `"]`
		held      = `["Group/` + bindingGroup + `"]`
		applyType = "application/apply-patch+yaml"
	)
	for _, c := range []struct {
		name, method, contentType string
		dryRun                    bool
		code                      int
		answer                    string
		recipients, before        string
		basis                     string // "": role and recipients are marked
		markedBefore              bool
	}{
		{"create", http.MethodPost, "application/json", false, 201, grantAnswer, stored, "", "result", false},
		{"create, dry run", http.MethodPost, "application/json", true, 201, grantAnswer, stored, "", "result", false},
		{"update", http.MethodPut, "application/json", false, 200, grantAnswer, stored, held, "result", false},
		{"update, dry run", http.MethodPut, "application/json", true, 200, grantAnswer, stored, held, "result", false},
		{"update that created", http.MethodPut, "application/json", false, 201, grantAnswer, stored, "", "result", false},
		{"apply that changed", http.MethodPatch, applyType, false, 200, grantAnswer, stored, held, "result", false},
		{"apply that created", http.MethodPatch, applyType, false, 201, grantAnswer, stored, "", "result", false},
		{"update of another binding than the copy", http.MethodPut, "application/json", false, 200, strings.Replace(grantAnswer, `"u1"`, `"u2"`, 1), stored, "", "result", true},
		{"create, refused", http.MethodPost, "application/json", false, 403, grantForbidden, asked, "", "requested", false},
		{"update, refused", http.MethodPut, "application/json", false, 403, grantForbidden, asked, "", "requested", false},
		{"apply, refused", http.MethodPatch, applyType, false, 409, grantForbidden, asked, "", "requested", false},
		{"delete", http.MethodDelete, "", false, 200, grantGone, held, "", "cached", false},
		{"delete, refused", http.MethodDelete, "", false, 403, grantForbidden, held, "", "cached", false},
		{"delete, not there", http.MethodDelete, "", false, 404, grantForbidden, "", "", "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("CLIENT_MAX_RETRIES", "0")
			serve := func() (int, string, int) {
				api, ep := newFakeAPI443(t)
				bindingInMemory(t, func() bool { return len(api.requests()) > 0 })
				api.respond(c.code, c.answer)
				h, target := Call(), "/call?"
				if c.dryRun {
					h, target = CallDryRun(), "/call/dry-run?"
				}
				var body io.Reader = http.NoBody
				if c.method != http.MethodDelete {
					body = strings.NewReader(bindingBody)
				}
				req := withCaller443(httptest.NewRequest(c.method, target+bindingQuery, body), ep)
				req.Header.Set("Content-Type", c.contentType)
				w := httptest.NewRecorder()
				audit.Middleware()(h).ServeHTTP(w, req)
				return w.Code, w.Body.String(), len(api.requests())
			}
			audit.SetDefault(nil)
			code, answer, _ := serve() // no record is written
			rec := recorder957(t)
			gotCode, gotAnswer, sent := serve()
			if gotCode != code || gotAnswer != answer {
				t.Errorf("RED: the caller got %d %s, without a record %d %s", gotCode, gotAnswer, code, answer)
			}
			if sent != 1 {
				t.Errorf("RED: %d requests reached the API server, want the write alone", sent)
			}

			conform(t, rec)
			got := oneRecord1298(t, rec).attrs
			role := bindingRole
			if c.basis == "" {
				role = ""
			}
			outcome := "success"
			if c.code >= 300 {
				outcome = "failure"
			}
			for k, want := range map[string]string{
				"outcome":                               outcome,
				"krateo.audit.access.role_name":         role,
				"krateo.audit.access.recipients":        c.recipients,
				"krateo.audit.access.recipients_before": c.before,
				"krateo.audit.access.basis":             c.basis,
				"krateo.audit.approval.state":           "no_approval_step",
			} {
				if got[k] != want {
					t.Errorf("RED: %s = %q, want %q", k, got[k], want)
				}
			}
			marked := "," + got["krateo.audit.incomplete"] + ","
			if strings.Contains(marked, ",access_recipients_before,") != c.markedBefore || strings.Contains(marked, ",access_recipients,") != (c.basis == "") {
				t.Errorf("RED: krateo.audit.incomplete = %q", got["krateo.audit.incomplete"])
			}
		})
	}
}

// A write to a role says what it changed, against the copy from before.
func TestCall_ARolesRecordSaysWhatChanged(t *testing.T) {
	rules := func(verbs string) string {
		return `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"Role","metadata":{"name":"r","namespace":"team-a","uid":"u1"},` +
			`"rules":[{"verbs":[` + verbs + `],"apiGroups":[""],"resources":["pods"]}]}`
	}
	for _, c := range []struct {
		name, method          string
		code                  int
		answer                string
		added, removed, basis string
	}{
		{"create", http.MethodPost, 201, rules(`"list"`), `["list /pods"]`, `[]`, "result"},
		{"update", http.MethodPut, 200, rules(`"list"`), `["list /pods"]`, `["get /pods"]`, "result"},
		{"update, refused", http.MethodPut, 403, grantForbidden, `["list /pods"]`, `["get /pods"]`, "requested"},
		{"delete", http.MethodDelete, 200, grantGone, `[]`, `["get /pods"]`, "cached"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("CLIENT_MAX_RETRIES", "0")
			api, ep := newFakeAPI443(t)
			api.respond(c.code, c.answer)
			audit.SetRoleReader(func(_ context.Context, resource, namespace, name string) *audit.RoleCopy {
				if resource != "roles" || namespace != "team-a" || name != "r" {
					return nil
				}
				verb := "get"
				if len(api.requests()) > 0 {
					verb = "watch" // the write is in the copy already
				}
				return &audit.RoleCopy{UID: "u1", Rules: []rbacv1.PolicyRule{{Verbs: []string{verb}, APIGroups: []string{""}, Resources: []string{"pods"}}}}
			})
			t.Cleanup(func() { audit.SetRoleReader(nil) })
			rec := recorder957(t)
			var body io.Reader = http.NoBody
			if c.method != http.MethodDelete {
				body = strings.NewReader(rules(`"list"`))
			}
			req := withCaller443(httptest.NewRequest(c.method, "/call?apiVersion=rbac.authorization.k8s.io/v1&resource=roles&namespace=team-a&name=r", body), ep)
			req.Header.Set("Content-Type", "application/json")
			audit.Middleware()(Call()).ServeHTTP(httptest.NewRecorder(), req)
			if n := len(api.requests()); n != 1 {
				t.Errorf("RED: %d requests reached the API server, want the write alone", n)
			}
			conform(t, rec)
			got := oneRecord1298(t, rec).attrs
			for k, want := range map[string]string{"rules_added": c.added, "rules_removed": c.removed, "basis": c.basis} {
				if got["krateo.audit.access."+k] != want {
					t.Errorf("RED: %s = %q, want %q", k, got["krateo.audit.access."+k], want)
				}
			}
		})
	}
}

// withoutUserConfig is a request context without the caller's endpoint.
type withoutUserConfig struct{ context.Context }

func (c withoutUserConfig) Value(key any) any {
	v := c.Context.Value(key)
	if _, is := v.(endpoints.Endpoint); is {
		return nil
	}
	return v
}

// Refused by snowplow after the body was read: the record says what was asked
// for. Before it was read: that it is not known.
func TestCall_ARefusedRoleBindingWrite(t *testing.T) {
	bindingInMemory(t, nil)
	for _, c := range []struct{ name, method, query, basis string }{
		{"no credential in the context", http.MethodPost, bindingQuery, "requested"},
		{"no credential, delete", http.MethodDelete, bindingQuery, "cached"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				Call().ServeHTTP(w, r.WithContext(withoutUserConfig{r.Context()}))
			})
			body := bindingBody
			if c.method == http.MethodDelete {
				body = ""
			}
			code, recs := serveRoute(t, CallRoute(), h, true, c.method, "/call?"+c.query, body, http.StatusOK, grantAnswer)
			if code != http.StatusUnauthorized || len(recs) != 1 {
				t.Fatalf("SETUP: answered %d with %d records, want 401 and 1", code, len(recs))
			}
			if bad := auditcheck.Violations(audittest.Attributes(recs[0])); len(bad) > 0 {
				t.Errorf("RED: the record does not conform: %v", bad)
			}
			got := asStrings1291(recs[0])
			if got[krateoaudit.KeyOutcome] != "denied" || got["krateo.audit.access.basis"] != c.basis || got["krateo.audit.access.role_name"] != bindingRole {
				t.Errorf("RED: outcome %q, basis %q, role %q, want denied, %s, %s", got[krateoaudit.KeyOutcome], got["krateo.audit.access.basis"], got["krateo.audit.access.role_name"], c.basis, bindingRole)
			}
		})
	}
	// A body that breaks off is refused unread.
	brk := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = io.NopCloser(&brokenBody{bytes.NewReader([]byte(bindingBody))})
		Call().ServeHTTP(w, r)
	})
	code, recs := serveRoute(t, CallRoute(), brk, true, http.MethodPost, "/call?"+bindingQuery, bindingBody, http.StatusOK, grantAnswer)
	if code != http.StatusBadRequest || len(recs) != 1 {
		t.Fatalf("SETUP: answered %d with %d records, want 400 and 1", code, len(recs))
	}
	got := asStrings1291(recs[0])
	if _, ok := got["krateo.audit.access.basis"]; ok || !strings.Contains(got["krateo.audit.incomplete"], "access_role,access_recipients") {
		t.Errorf("RED: a body never read whole: basis %q, incomplete %q", got["krateo.audit.access.basis"], got["krateo.audit.incomplete"])
	}
}
