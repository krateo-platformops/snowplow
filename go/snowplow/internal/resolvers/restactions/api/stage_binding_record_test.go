package api

// stage_binding_record_test.go — RESTAction stages that write role bindings:
// one record per item, each with its own role and recipients, whether the API
// server took or refused it; one for all items that are not sent.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	"github.com/krateo-platformops/snowplow/internal/testsupport/auditcheck"
	"go.opentelemetry.io/otel/log/logtest"
	rbacv1 "k8s.io/api/rbac/v1"
)

const (
	grantsPath = "/apis/rbac.authorization.k8s.io/v1/namespaces/team-a/rolebindings"
	grantsBody = `${ {apiVersion:"rbac.authorization.k8s.io/v1",kind:"RoleBinding",metadata:{name:("grant-"+.),namespace:"team-a"},` +
		`roleRef:{apiGroup:"rbac.authorization.k8s.io",kind:"ClusterRole",name:"role-a"},subjects:[{kind:"User",name:("person-"+.)}]} | tojson }`
)

// grantsAPI stores what it is sent under team-a, refuses person-two, and counts
// what reached it beside the first read.
func grantsAPI(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var writes atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/configmaps/") {
			_, _ = io.WriteString(w, `{"metadata":{"name":"x"}}`)
			return
		}
		writes.Add(1)
		switch {
		case strings.Contains(string(body), "person-two"):
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403}`)
		case r.Method == http.MethodDelete:
			_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Success","details":{"uid":"u1"}}`)
		default:
			var o map[string]any
			_ = json.Unmarshal(body, &o)
			o["metadata"].(map[string]any)["uid"] = "u1"
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusCreated)
			}
			_ = json.NewEncoder(w).Encode(o)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &writes
}

func eachItem(s *templates.API, items string) []*templates.API {
	s.DependsOn = &templates.Dependency{Name: "first", Iterator: ptr.To(items)}
	return []*templates.API{stage410("first", http.MethodGet, "/api/v1/namespaces/team-a/configmaps/x"), s}
}

func grantStage(method, path, payload string, headers ...string) *templates.API {
	s := stage410("grant", method, path)
	if payload != "" {
		s.Payload = ptr.To(payload)
	}
	s.Headers = headers
	return s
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

func TestStage_ARoleBindingsRecordsNameRoleAndRecipients(t *testing.T) {
	const both = `["one","two"]`
	whole := func(person string) string {
		return `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"name":"grant","namespace":"team-a"},` +
			`"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"role-a"},"subjects":[{"kind":"User","name":"` + person + `"}]}`
	}
	named := grantsPath + "/grant"
	for _, c := range []struct {
		name   string
		mark   func(context.Context) context.Context
		stages []*templates.API
		writes int32
		want   []string // per record: outcome, code, dry run, basis, recipients, before
	}{
		{"create, one item each", nil, eachItem(grantStage(http.MethodPost, grantsPath, grantsBody), both), 2, []string{
			`failure 403 false requested ["User/person-two"] `,
			`success 201 false result ["User/person-one"] `}},
		{"a dry run is not sent: one record, and the recipients are not the same", cache.WithInert, eachItem(grantStage(http.MethodPost, grantsPath, grantsBody), both), 0, []string{
			`denied  false requested  `}},
		{"an export writes nothing", cache.WithExportRead, []*templates.API{grantStage(http.MethodPost, grantsPath, whole("person-one"))}, 0, []string{
			`denied  false requested ["User/person-one"] `}},
		{"a dry run the stage asks for is sent", nil, []*templates.API{grantStage(http.MethodPost, grantsPath+"?dryRun=All", whole("person-one"))}, 1, []string{
			`success 201 true result ["User/person-one"] `}},
		{"update", nil, []*templates.API{grantStage(http.MethodPut, named, whole("person-one"))}, 1, []string{
			`success 200 false result ["User/person-one"] ["Group/held"]`}},
		{"merge patch, refused", nil, []*templates.API{grantStage(http.MethodPatch, named, `{"subjects":[{"kind":"User","name":"person-two"}]}`, "Content-Type: application/merge-patch+json")}, 1, []string{
			`failure 403 false requested ["User/person-two"] `}},
		{"delete", nil, []*templates.API{grantStage(http.MethodDelete, named, "")}, 1, []string{
			`success 200 false cached ["Group/held"] `}},
		{"delete, dry run not sent", cache.WithInert, []*templates.API{grantStage(http.MethodDelete, named, "")}, 0, []string{
			`denied  false cached ["Group/held"] `}},
		{"delete, its body asks for a dry run", nil, []*templates.API{grantStage(http.MethodDelete, named, `{"dryRun":["All"]}`)}, 1, []string{
			`success 200 true cached ["Group/held"] `}},
		{"delete, its body does not, so the query does not count", nil, []*templates.API{grantStage(http.MethodDelete, named+"?dryRun=All", `{"propagationPolicy":"Background"}`)}, 1, []string{
			`success 200 false cached ["Group/held"] `}},
		{"delete, accepted with options not read here", nil, []*templates.API{grantStage(http.MethodDelete, named, "dryRun: [&a All, *a]", "Content-Type: application/yaml")}, 1, []string{
			`success 200  cached ["Group/held"] `}},
		{"delete, accepted with options too long to read", nil, []*templates.API{grantStage(http.MethodDelete, named, `{"x":"`+strings.Repeat("x", yamlbody.MaxBytes)+`"}`)}, 1, []string{
			`success 200  cached ["Group/held"] `}},
		{"delete, accepted with options that are no JSON", nil, []*templates.API{grantStage(http.MethodDelete, named, `{"dryRun":`)}, 1, []string{
			`success 200  cached ["Group/held"] `}},
		{"delete, not sent, its body asks for a dry run", cache.WithInert, []*templates.API{grantStage(http.MethodDelete, named, `{"dryRun":["All"]}`)}, 0, []string{
			`denied  true cached ["Group/held"] `}},
		{"delete, not sent, with options not read here", cache.WithInert, []*templates.API{grantStage(http.MethodDelete, named, "dryRun: [&a All, *a]", "Content-Type: application/yaml")}, 0, []string{
			`denied   cached ["Group/held"] `}},
		{"delete, not sent, the options of one item not read here", cache.WithInert, eachItem(grantStage(http.MethodDelete, named, `${ if . == "two" then "dryRun: [&a All, *a]" else "dryRun: [All]" end }`, "Content-Type: application/yaml"), both), 0, []string{
			`denied   cached ["Group/held"] `}},
		{"create, a dry run in its body is none", nil, []*templates.API{grantStage(http.MethodPost, grantsPath, `{"dryRun":["All"],`+whole("person-one")[1:])}, 1, []string{
			`success 201 false result ["User/person-one"] `}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api, writes := grantsAPI(t)
			env410(t, api.URL, api.URL)
			audit.SetBindingReader(func(_ context.Context, _, namespace, name string) *audit.BindingCopy {
				if namespace != "team-a" || name != "grant" {
					return nil
				}
				if writes.Load() > 0 { // the write is in the copy already
					return &audit.BindingCopy{UID: "u1", RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "role-after"},
						Subjects: []rbacv1.Subject{{Kind: "Group", Name: "after"}}}
				}
				return &audit.BindingCopy{UID: "u1", RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "role-a"},
					Subjects: []rbacv1.Subject{{Kind: "Group", Name: "held"}}}
			})
			t.Cleanup(func() { audit.SetBindingReader(nil) })
			rec := records410(t)
			ctx := requestCtx1251(t, httptest.NewRequest(http.MethodGet, "/call?name=demo", nil))
			if c.mark != nil {
				ctx = c.mark(ctx)
			}
			resolve410(ctx, api.URL, c.stages...)

			if n := writes.Load(); n != c.writes {
				t.Errorf("RED: %d writes reached the API server, want %d", n, c.writes)
			}
			conform(t, rec)
			var got []string
			for _, a := range attrs410(rec) {
				k := func(s string) string { return a["krateo.audit."+s] }
				got = append(got, fmt.Sprintf("%s %s %s %s %s %s", a["outcome"], a["http.response.status_code"], k("dry_run"), k("access.basis"), k("access.recipients"), k("access.recipients_before")))
			}
			slices.Sort(got)
			if !slices.Equal(got, c.want) {
				t.Errorf("RED: records\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(c.want, "\n"))
			}
		})
	}
}

func TestStage_ARolesRecordSaysWhatChanged(t *testing.T) {
	api, _ := grantsAPI(t)
	env410(t, api.URL, api.URL)
	audit.SetRoleReader(func(_ context.Context, _, _, name string) *audit.RoleCopy {
		return &audit.RoleCopy{UID: "u1", Rules: []rbacv1.PolicyRule{{Verbs: []string{"get"}, APIGroups: []string{""}, Resources: []string{name}}}}
	})
	t.Cleanup(func() { audit.SetRoleReader(nil) })
	rec := records410(t)
	resolve410(requestCtx1251(t, httptest.NewRequest(http.MethodGet, "/call?name=demo", nil)), api.URL, grantStage(http.MethodPut, "/apis/rbac.authorization.k8s.io/v1/clusterroles/things",
		`{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRole","metadata":{"name":"things"},"rules":[{"verbs":["list"],"apiGroups":[""],"resources":["things"]}]}`))
	conform(t, rec)
	got := attrs410(rec)
	if len(got) != 1 || got[0]["krateo.audit.access.rules_added"] != `["list /things"]` || got[0]["krateo.audit.access.rules_removed"] != `["get /things"]` || got[0]["krateo.audit.access.basis"] != "result" {
		t.Errorf("RED: records %v", got)
	}
}
