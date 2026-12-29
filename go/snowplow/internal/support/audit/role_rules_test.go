package audit

import (
	"context"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	rbacv1 "k8s.io/api/rbac/v1"
)

const roleHead = `"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRole"`

func roleObject(uid, rules string) []byte {
	return []byte(`{` + roleHead + `,"metadata":{"uid":"` + uid + `","resourceVersion":"8"},"rules":` + rules + `}`)
}

func rule(verbs, groups, resources, names []string) rbacv1.PolicyRule {
	return rbacv1.PolicyRule{Verbs: verbs, APIGroups: groups, Resources: resources, ResourceNames: names}
}

func of(s ...string) []string { return s }

func TestReadRoleWrite(t *testing.T) {
	const (
		getPods  = `[{"verbs":["get"],"apiGroups":[""],"resources":["pods"]}]`
		getBoth  = `[{"verbs":["get"],"apiGroups":[""],"resources":["pods","secrets"]}]`
		merge    = "application/merge-patch+json"
		strategy = "application/strategic-merge-patch+json"
	)
	body := func(rules string) []byte { return []byte(`{` + roleHead + `,"rules":` + rules + `}`) }
	held := &RoleCopy{UID: "u1", ResourceVersion: "7", Rules: []rbacv1.PolicyRule{rule(of("get", "list"), of(""), of("pods"), nil)}}
	unknown := RoleWrite{}
	known := func(from BindingSource, added, removed []string) RoleWrite {
		return RoleWrite{Known: true, Added: append([]string{}, added...), Removed: append([]string{}, removed...), Source: from}
	}
	for name, c := range map[string]struct {
		req  RoleRequest
		want RoleWrite
	}{
		"create, accepted: the answer, not the body": {RoleRequest{Method: "POST", Code: 201, Body: body(getPods), Answer: roleObject("u1", getBoth)},
			known(BindingFromAnswer, of("get /pods", "get /secrets"), nil)},
		"create, accepted, unreadable":          {RoleRequest{Method: "POST", Code: 201, Body: body(getPods), Answer: []byte(`{`)}, unknown},
		"create, accepted, answer of a Role":    {RoleRequest{Method: "POST", Code: 201, Answer: []byte(`{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"Role","rules":` + getPods + `}`)}, unknown},
		"create, refused: asked for":            {RoleRequest{Method: "POST", Code: 403, Body: body(getPods)}, known(BindingFromRequest, of("get /pods"), nil)},
		"create, no rules":                      {RoleRequest{Method: "POST", Code: 201, Answer: roleObject("u1", "null")}, known(BindingFromAnswer, nil, nil)},
		"update":                                {RoleRequest{Method: "PUT", Code: 200, Body: body(getBoth), Answer: roleObject("u1", getBoth), Before: held}, known(BindingFromAnswer, of("get /secrets"), of("list /pods"))},
		"update, only labels changed":           {RoleRequest{Method: "PUT", Code: 200, Body: []byte(`{}`), Answer: roleObject("u1", `[{"verbs":["list"],"apiGroups":[""],"resources":["pods"]},{"verbs":["get","list"],"apiGroups":[""],"resources":["pods"]}]`), Before: held}, known(BindingFromAnswer, nil, nil)},
		"update, no copy: not known":            {RoleRequest{Method: "PUT", Code: 200, Answer: roleObject("u1", getBoth)}, unknown},
		"update, another role than the copy":    {RoleRequest{Method: "PUT", Code: 200, Answer: roleObject("u2", getBoth), Before: held}, unknown},
		"update, another version than the copy": {RoleRequest{Method: "PUT", Code: 200, Body: []byte(`{"metadata":{"resourceVersion":"6"}}`), Answer: roleObject("u1", getBoth), Before: held}, unknown},
		"update that created":                   {RoleRequest{Method: "PUT", Code: 201, Answer: roleObject("u2", getPods), Before: held}, known(BindingFromAnswer, of("get /pods"), nil)},
		"update, refused: against the copy":     {RoleRequest{Method: "PUT", Code: 403, Body: body(getBoth), Before: held}, known(BindingFromRequest, of("get /secrets"), of("list /pods"))},
		"update, refused, no copy":              {RoleRequest{Method: "PUT", Code: 403, Body: body(getBoth)}, unknown},
		"patch, refused, the whole list":        {RoleRequest{Method: "PATCH", ContentType: merge, Code: 403, Body: []byte(`{"rules":` + getBoth + `}`), Before: held}, known(BindingFromRequest, of("get /secrets"), of("list /pods"))},
		"patch, refused, says nothing of them":  {RoleRequest{Method: "PATCH", ContentType: merge, Code: 403, Body: []byte(`{"metadata":{}}`), Before: held}, unknown},
		"patch, refused, a directive":           {RoleRequest{Method: "PATCH", ContentType: strategy, Code: 403, Body: []byte(`{"rules":[{"$patch":"replace"}]}`), Before: held}, unknown},
		"patch, refused, a list of operations":  {RoleRequest{Method: "PATCH", ContentType: "application/json-patch+json", Code: 403, Body: []byte(`[]`), Before: held}, unknown},
		"patch, accepted, a list of operations": {RoleRequest{Method: "PATCH", ContentType: "application/json-patch+json", Code: 200, Body: []byte(`[]`), Answer: roleObject("u1", getPods), Before: held}, unknown},
		"update, YAML too long to be read":      {RoleRequest{Method: "PUT", ContentType: "application/yaml", Code: 200, Body: []byte(strings.Repeat("#", yamlbody.MaxBytes+1)), Answer: roleObject("u1", getBoth), Before: held}, unknown},
		"delete":                                {RoleRequest{Method: "DELETE", Code: 200, Answer: []byte(fmt.Sprintf(rbStatus, "u1")), Before: held}, known(BindingFromCopy, nil, of("get /pods", "list /pods"))},
		"delete, another role than the copy":    {RoleRequest{Method: "DELETE", Code: 200, Answer: []byte(fmt.Sprintf(rbStatus, "u2")), Before: held}, unknown},
		"delete, waits for a finalizer":         {RoleRequest{Method: "DELETE", Code: 200, Answer: roleObject("u1", getPods), Before: held}, known(BindingFromAnswer, nil, of("get /pods"))},
		"delete, refused":                       {RoleRequest{Method: "DELETE", Code: 403, Before: held}, known(BindingFromCopy, nil, of("get /pods", "list /pods"))},
		"delete, not there":                     {RoleRequest{Method: "DELETE", Code: 404, Before: held}, unknown},
		"delete, no copy":                       {RoleRequest{Method: "DELETE", Code: 403}, unknown},
		"a read":                                {RoleRequest{Method: "GET", Code: 200, Answer: roleObject("u1", getPods), Before: held}, unknown},
	} {
		t.Run(name, func(t *testing.T) {
			c.req.Resource = "clusterroles"
			got := ReadRoleWrite(c.req)
			got.namesKey = nil // a function cannot be compared
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("RED: got  %+v\nwant %+v", got, c.want)
			}
		})
	}
}

// The compared unit is the single permission, with the number of names.
func TestReadRoleWrite_Permissions(t *testing.T) {
	secrets := func(names ...string) rbacv1.PolicyRule { return rule(of("get"), of(""), of("secrets"), names) }
	for name, c := range map[string]struct {
		before, after  []rbacv1.PolicyRule
		added, removed []string
		names          bool
	}{
		"group, subresource, wildcard, URL": {nil, []rbacv1.PolicyRule{rule(of("list"), of("apps"), of("deployments/scale"), nil), rule(of("*"), of("*"), of("*"), nil), {Verbs: of("get"), NonResourceURLs: of("/healthz")}},
			of("* */*", "get url:/healthz", "list apps/deployments/scale"), nil, false},
		"named becomes free":              {[]rbacv1.PolicyRule{secrets("a")}, []rbacv1.PolicyRule{secrets()}, of("get /secrets"), of("get /secrets (1 named)"), false},
		"one more name":                   {[]rbacv1.PolicyRule{secrets("a")}, []rbacv1.PolicyRule{secrets("a", "b")}, of("get /secrets (2 named)"), of("get /secrets (1 named)"), true},
		"another name, as many":           {[]rbacv1.PolicyRule{secrets("a")}, []rbacv1.PolicyRule{secrets("b")}, nil, nil, true},
		"the names of two rules together": {[]rbacv1.PolicyRule{secrets("a"), secrets("b", "a")}, []rbacv1.PolicyRule{secrets("b", "a")}, nil, nil, false},
		"the names of two rules counted together": {nil, []rbacv1.PolicyRule{secrets("a", "b"), rule(of("get", "list"), of(""), of("secrets"), of("b", "c"))},
			of("get /secrets (3 named)", "list /secrets (2 named)"), nil, false},
		"free beside named": {[]rbacv1.PolicyRule{secrets()}, []rbacv1.PolicyRule{secrets(), secrets("a")}, of("get /secrets (1 named)"), nil, false},
		"cannot read as another permission": {nil, []rbacv1.PolicyRule{rule(of("get"), of("url:"), of("x"), nil), rule(of("get"), of("a/b"), of("c"), nil), rule(of("get"), of(""), of("secrets (1 named)"), nil)},
			of(` ["get" "" "secrets (1 named)"]`, ` ["get" "a/b" "c"]`, ` ["get" "url:" "x"]`), nil, false},
	} {
		t.Run(name, func(t *testing.T) {
			got := difference(c.before, c.after, BindingFromAnswer)
			if !got.Known || !slices.Equal(got.Added, c.added) || !slices.Equal(got.Removed, c.removed) || got.NamesChanged != c.names {
				t.Errorf("RED: got %+v, want added %q removed %q names changed %v", got, c.added, c.removed, c.names)
			}
		})
	}
}

func TestReadRoleWrite_TheContractsLimit(t *testing.T) {
	many := func(n int) []rbacv1.PolicyRule {
		resources := make([]string, n)
		for i := range resources {
			resources[i] = "r" + strconv.Itoa(i)
		}
		return []rbacv1.PolicyRule{rule(of("get", "list"), of(""), resources, nil)}
	}
	if got := difference(nil, many(5000), BindingFromAnswer); !got.Known || len(got.Added) != 10_000 {
		t.Errorf("RED: 10,000 permissions: known %v, %d", got.Known, len(got.Added))
	}
	repeated := append(many(5000), rule(of("get"), of(""), of("r0"), nil))
	for name, got := range map[string]RoleWrite{"after": difference(nil, repeated, BindingFromAnswer), "before": difference(repeated, nil, BindingFromAnswer)} {
		if got.Known {
			t.Errorf("RED: 10,001 %s, a repeat among them: worked out", name)
		}
	}
}

func TestRoleRecord(t *testing.T) {
	SetRoleReader(func(context.Context, string, string, string) *RoleCopy {
		return &RoleCopy{UID: "u1", Rules: []rbacv1.PolicyRule{rule(of("get"), of(""), of("secrets"), of("zz-a"))}}
	})
	t.Cleanup(func() { SetRoleReader(nil) })
	var resources []string
	for i := range 250 {
		resources = append(resources, fmt.Sprintf(`"r%03d"`, i))
	}
	event := func(method, verb, outcome string, code int) Event {
		ev := bindingEvent(method, verb, outcome, code)
		ev.Resource = "roles"
		return ev
	}
	kind := strings.NewReplacer(`"ClusterRole"`, `"Role"`)
	object := func(rules string) []byte { return []byte(kind.Replace(string(roleObject("u1", rules)))) }
	for _, c := range []struct {
		name    string
		ev      Event
		write   *Write
		want    map[string]string
		markers []string
	}{
		{"names swapped", event("PUT", "update", OutcomeSuccess, 200), &Write{Body: []byte(`{}`), Answer: object(`[{"verbs":["get"],"apiGroups":[""],"resources":["secrets"],"resourceNames":["zz-b"]}]`)},
			map[string]string{"access.rules_added": "[]", "access.rules_added_count": "0", "access.rules_removed": "[]", "access.rules_removed_count": "0", "access.rule_names_changed": "true", "access.basis": "result"}, nil},
		{"withdrawn", event("DELETE", "delete", OutcomeSuccess, 200), &Write{Answer: []byte(fmt.Sprintf(rbStatus, "u1"))},
			map[string]string{"access.rules_added": "[]", "access.rules_added_count": "0", "access.rules_removed": `["get /secrets (1 named)"]`, "access.rules_removed_count": "1", "access.basis": "cached"}, nil},
		{"withdrawal refused before the handler", event("DELETE", "delete", OutcomeDenied, 0), nil,
			map[string]string{"access.rules_added": "[]", "access.rules_added_count": "0", "access.rules_removed": `["get /secrets (1 named)"]`, "access.rules_removed_count": "1", "access.basis": "cached"}, nil},
		{"not known", event("POST", "create", OutcomeDenied, 0), nil, map[string]string{}, []string{"access_rules_added", "access_rules_removed"}},
		{"JSON patch, accepted: the copy can be of another version, marked", event("PATCH", "patch", OutcomeSuccess, 200),
			&Write{ContentType: "application/json-patch+json", Body: []byte(`[]`), Answer: object(`[{"verbs":["get"],"apiGroups":[""],"resources":["pods"]}]`)},
			map[string]string{}, []string{"access_rules_added", "access_rules_removed"}},
		{"an odd one: the other is there", event("POST", "create", OutcomeFailure, 422), &Write{Body: []byte(`{"rules":[{"verbs":["get","GET"],"apiGroups":[""],"resources":["pods"]}]}`)},
			map[string]string{"access.rules_added": `["get /pods"]`, "access.rules_added_count": "2", "access.rules_removed": "[]", "access.rules_removed_count": "0", "access.basis": "requested"}, []string{"access_list_entry"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := served1291(userCtx(jwtutil.UserInfo{Username: "alice"}))
			if c.write != nil {
				ctx = WithWrite(ctx, c.write.WithBefore(ctx, c.ev))
			}
			r := record1291(t, ctx, c.ev)
			conforms(t, r)
			got, markers := accessKeys(r, t)
			if fmt.Sprint(got) != fmt.Sprint(c.want) || !slices.Equal(markers, c.markers) {
				t.Errorf("RED: got  %v %v\nwant %v %v", got, markers, c.want, c.markers)
			}
			if text := fmt.Sprint(got); strings.Contains(text, "zz-") {
				t.Errorf("RED: the record names an object the role is limited to: %s", text)
			}
		})
	}
	// Cut at the schema's 200, the wildcards first and the count real.
	ctx := WithWrite(userCtx(jwtutil.UserInfo{Username: "alice"}), Write{Answer: object(
		`[{"verbs":["get"],"apiGroups":[""],"resources":[` + strings.Join(resources, ",") + `]},{"verbs":["watch"],"apiGroups":["*"],"resources":["*"]}]`)})
	got, markers := accessKeys(record1291(t, ctx, event("POST", "create", OutcomeSuccess, http.StatusCreated)), t)
	if list := got["access.rules_added"]; strings.Count(list, `",`) != 199 || !strings.HasPrefix(list, `["watch */*","get /r000"`) || got["access.rules_added_count"] != "251" {
		t.Errorf("RED: %s of %s", list, got["access.rules_added_count"])
	}
	if !slices.Equal(markers, []string{markerValueLeftOut}) {
		t.Errorf("RED: markers %v, want %s alone: the list ends early", markers, markerValueLeftOut)
	}
}

// Every form snowplow writes a permission in is one the schema holds.
func TestPermissionsAreTheSchemas(t *testing.T) {
	all, ok := permissionsOf([]rbacv1.PolicyRule{
		rule(of("get", "*"), of("", "apps", "*", "templates.krateo.io"), of("pods", "pods/log", "*/scale", "*"), nil),
		rule(of("get"), of(""), of("secrets"), of("a", "b", "c")),
		{Verbs: of("get", "*"), NonResourceURLs: of("/healthz", "/api/*", "*")},
	}, map[string]int{})
	entries := all.entries()
	if !ok || len(entries) != 2*4*4+1+2*3 {
		t.Fatalf("SETUP: %d permissions", len(entries))
	}
	for p := range entries {
		if !krateoaudit.ValidAccessPermission(p) {
			t.Errorf("RED: the schema refuses %q", p)
		}
	}
}
