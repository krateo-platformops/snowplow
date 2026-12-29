package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	rbacv1 "k8s.io/api/rbac/v1"
)

// The items of a stage that is not sent are one record. It says of the role, the
// recipients and the permissions what is so for every item; the rest is marked as not
// known, and never the first item's.
func TestStage_OneRecordNamesOnlyWhatAllItemsShare(t *testing.T) {
	const (
		rbac   = "/apis/rbac.authorization.k8s.io/v1"
		sent   = "not sent: snowplow refused the request"
		differ = "; what they would give or take is not the same for all"
		perNS  = `${ "` + rbac + `/namespaces/" + .ns + "/rolebindings" }`
		grant  = `${ {apiVersion:"rbac.authorization.k8s.io/v1",kind:"RoleBinding",metadata:{name:.name,namespace:.ns},` +
			`roleRef:{apiGroup:"rbac.authorization.k8s.io",kind:.kind,name:.role},subjects:[{kind:"User",name:.who}]} | tojson }`
		role = `${ {apiVersion:"rbac.authorization.k8s.io/v1",kind:"ClusterRole",metadata:{name:.name},` +
			`rules:[{verbs:["get"],apiGroups:[""],resources:[.what]}]} | tojson }`
		named = `${ {apiVersion:"rbac.authorization.k8s.io/v1",kind:"ClusterRole",metadata:{name:.name},` +
			`rules:[{verbs:["get"],apiGroups:[""],resources:["secrets"],resourceNames:.names}]} | tojson }`
		roleByName = `${ "` + rbac + `/clusterroles/" + .name }`
		byName     = `${ "` + grantsPath + `/" + .name }`
	)
	item := func(name, ns, kind, role, who string) string {
		return fmt.Sprintf(`{name:%q,ns:%q,kind:%q,role:%q,who:%q}`, name, ns, kind, role, who)
	}
	a := item("a", "team-a", "ClusterRole", "role-a", "person-one")
	// Too long for the record: it can only count such an entry.
	long := func(end string) string { return strings.Repeat("x", 600) + end }
	rule := func(name, what string) string { return fmt.Sprintf(`{name:%q,what:%q}`, name, what) }
	list := func(items ...string) string { return "[" + strings.Join(items, ",") + "]" }
	audit.SetBindingReader(func(_ context.Context, _, _, name string) *audit.BindingCopy {
		who := map[string]string{"held-1": "held", "held-2": "held", "other": "other"}[name]
		if who == "" {
			return nil
		}
		return &audit.BindingCopy{UID: name, RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "role-a"}, Subjects: []rbacv1.Subject{{Kind: "Group", Name: who}}}
	})
	t.Cleanup(func() { audit.SetBindingReader(nil) })

	// A role that is there is limited to zz-old.
	audit.SetRoleReader(func(_ context.Context, _, _, name string) *audit.RoleCopy {
		return &audit.RoleCopy{UID: name, Rules: []rbacv1.PolicyRule{{Verbs: []string{"get"}, APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"zz-old"}}}}
	})
	t.Cleanup(func() { audit.SetRoleReader(nil) })
	limited := func(name, names string) string { return fmt.Sprintf(`{name:%q,names:[%s]}`, name, names) }

	for _, c := range []struct {
		name, method, path, payload, items string
		want                               string // role, recipients, permissions added, basis
		marked                             string
		body                               string
	}{
		{"one item", http.MethodPost, perNS, grant, list(a),
			`ClusterRole/role-a ["User/person-one"]  requested`, "", sent},
		{"the same for all", http.MethodPost, perNS, grant, list(a, item("b", "team-b", "ClusterRole", "role-a", "person-one"), a),
			`ClusterRole/role-a ["User/person-one"]  requested`, "", sent + " (3 items)"},
		{"the last one's recipient is another", http.MethodPost, perNS, grant, list(a, a, item("b", "team-a", "ClusterRole", "role-a", "person-two")),
			`ClusterRole/role-a   requested`, "access_recipients", sent + " (3 items)" + differ},
		{"the first one's recipient is another", http.MethodPost, perNS, grant, list(item("b", "team-a", "ClusterRole", "role-a", "person-two"), a, a),
			`ClusterRole/role-a   requested`, "access_recipients", sent + " (3 items)" + differ},
		{"the same recipient, too long for the record", http.MethodPost, perNS, grant, list(item("a", "team-a", "ClusterRole", "role-a", long("1")), item("b", "team-a", "ClusterRole", "role-a", long("1"))),
			`ClusterRole/role-a []  requested`, "access_list_entry", sent + " (2 items)"},
		{"two recipients, both too long for the record", http.MethodPost, perNS, grant, list(item("a", "team-a", "ClusterRole", "role-a", long("1")), item("b", "team-a", "ClusterRole", "role-a", long("2"))),
			`ClusterRole/role-a   requested`, "access_recipients", sent + " (2 items)" + differ},
		{"another role", http.MethodPost, perNS, grant, list(a, item("b", "team-a", "ClusterRole", "role-b", "person-one")),
			`/ ["User/person-one"]  requested`, "access_role", sent + " (2 items)" + differ},
		{"a Role of one name in one namespace", http.MethodPost, perNS, grant, list(item("a", "team-a", "Role", "role-a", "person-one"), item("b", "team-a", "Role", "role-a", "person-one")),
			`Role/role-a ["User/person-one"]  requested`, "", sent + " (2 items)"},
		{"a Role of one name in two namespaces", http.MethodPost, perNS, grant, list(item("a", "team-a", "Role", "role-a", "person-one"), item("b", "team-b", "Role", "role-a", "person-one")),
			`/ ["User/person-one"]  requested`, "access_role", sent + " (2 items)" + differ},
		{"nothing is the same", http.MethodPost, perNS, grant, list(a, item("b", "team-a", "ClusterRole", "role-b", "person-two"), a),
			`/   `, "access_role,access_recipients", sent + " (3 items)" + differ},
		{"deletes, the same recipients", http.MethodDelete, byName, "", list(`{name:"held-1"}`, `{name:"held-2"}`),
			`ClusterRole/role-a ["Group/held"]  cached`, "", sent + " (2 items)"},
		{"deletes, other recipients", http.MethodDelete, byName, "", list(`{name:"held-1"}`, `{name:"other"}`),
			`ClusterRole/role-a   cached`, "access_recipients", sent + " (2 items)" + differ},
		{"deletes, of one it is not known", http.MethodDelete, byName, "", list(`{name:"held-1"}`, `{name:"gone"}`),
			`/   `, "access_role,access_recipients", sent + " (2 items)" + differ},
		{"deletes, of the first it is not known", http.MethodDelete, byName, "", list(`{name:"gone"}`, `{name:"held-1"}`),
			`/   `, "access_role,access_recipients", sent + " (2 items)" + differ},
		{"deletes, of none it is known", http.MethodDelete, byName, "", list(`{name:"gone"}`, `{name:"gone-2"}`),
			`/   `, "access_role,access_recipients", sent + " (2 items)"},
		{"roles, the same permissions", http.MethodPost, rbac + "/clusterroles", role, list(`{name:"a",what:"pods"}`, `{name:"b",what:"pods"}`),
			`/  ["get /pods"] requested`, "", sent + " (2 items)"},
		{"roles, the same permission, too long for the record", http.MethodPost, rbac + "/clusterroles", role, list(rule("a", long("1")), rule("b", long("1"))),
			`/  [] requested`, "access_list_entry", sent + " (2 items)"},
		{"roles, two permissions, both too long for the record", http.MethodPost, rbac + "/clusterroles", role, list(rule("a", long("1")), rule("b", long("2"))),
			`/   requested`, "access_rules_added", sent + " (2 items)" + differ},
		{"roles, other permissions", http.MethodPost, rbac + "/clusterroles", role, list(`{name:"a",what:"pods"}`, `{name:"b",what:"secrets"}`),
			`/   requested`, "access_rules_added", sent + " (2 items)" + differ},
		{"roles, the same objects in another order", http.MethodPost, rbac + "/clusterroles", named, list(limited("a", `"zz-1","zz-2"`), limited("b", `"zz-2","zz-1","zz-2"`)),
			`/  ["get /secrets (2 named)"] requested`, "", sent + " (2 items)"},
		{"roles, as many other objects", http.MethodPost, rbac + "/clusterroles", named, list(limited("a", `"zz-1"`), limited("b", `"zz-2"`)),
			`/  ["get /secrets (1 named)"] requested`, "", sent + " (2 items)" + differ},
		{"roles changed to the same objects", http.MethodPut, roleByName, named, list(limited("a", `"zz-1"`), limited("b", `"zz-1"`)),
			`/  [] requested`, "", sent + " (2 items)"},
		{"roles changed to different objects", http.MethodPut, roleByName, named, list(limited("a", `"zz-1"`), limited("b", `"zz-2"`)),
			`/  [] requested`, "", sent + " (2 items)" + differ},
	} {
		t.Run(c.name, func(t *testing.T) {
			api, writes := grantsAPI(t)
			env410(t, api.URL, api.URL)
			rec := records410(t)
			log, logs := newLogger1708()
			prev := slog.Default()
			slog.SetDefault(log)
			t.Cleanup(func() { slog.SetDefault(prev) })
			log.Debug("the log is read")
			ctx := cache.WithInert(xcontext.BuildContext(requestCtx1251(t, httptest.NewRequest(http.MethodGet, "/call?name=demo", nil)), xcontext.WithLogger(log)))
			resolve410(ctx, api.URL, eachItem(grantStage(c.method, c.path, c.payload), c.items)...)
			if n := writes.Load(); n != 0 {
				t.Errorf("RED: %d writes reached the API server, want none", n)
			}
			conform(t, rec)
			got, body := attrs410(rec), ""
			if len(got) != 1 {
				t.Fatalf("RED: %d records, want 1", len(got))
			}
			for _, recs := range rec.Result() {
				for _, r := range recs {
					body = r.Body.AsString()
				}
			}
			k := func(s string) string { return got[0]["krateo.audit."+s] }
			if says := fmt.Sprintf("%s/%s %s %s %s", k("access.role_kind"), k("access.role_name"), k("access.recipients"), k("access.rules_added"), k("access.basis")); says != c.want {
				t.Errorf("RED: the record says %q, want %q", says, c.want)
			}
			marks := slices.DeleteFunc(strings.Split(k("incomplete"), ","), func(m string) bool { return !strings.HasPrefix(m, "access_") })
			if m := strings.Join(marks, ","); m != c.marked {
				t.Errorf("RED: marked %q, want %q", m, c.marked)
			}
			if body != c.body {
				t.Errorf("RED: the body is %q, want %q", body, c.body)
			}
			// The names a permission is limited to are compared, and said nowhere.
			logs.mu.Lock()
			lines := logs.b.String()
			logs.mu.Unlock()
			if !strings.Contains(lines, "the log is read") {
				t.Error("SETUP: the log is not kept")
			}
			if strings.Contains(lines, "zz-") {
				t.Errorf("RED: the log names an object: %s", lines)
			}
			if all := fmt.Sprint(got[0], body); strings.Contains(all, "zz-") {
				t.Errorf("RED: the record names an object: %s", all)
			}
			if who := k("affected_user.name"); (strings.Contains(c.marked, "access_recipients") || strings.Contains(c.marked, "access_list_entry")) && who != "" {
				t.Error("RED: the record names a person who is not among its recipients")
			}
		})
	}
}
