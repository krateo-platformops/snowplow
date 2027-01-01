package audit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
)

// A large request that somebody would really send has its full record: every entry
// is counted, and the lists are as long as they can be. What is known of it does not
// change with the way it is written.
func TestRequest_TheLargestOrdinaryOne(t *testing.T) {
	asJSON := func(v any) []byte {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	binding := func(subjects any) []byte {
		return asJSON(map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": map[string]string{"name": "grant", "namespace": "team-a"},
			"roleRef": map[string]string{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "role-a"}, "subjects": subjects})
	}
	var lines strings.Builder
	lines.WriteString("apiVersion: rbac.authorization.k8s.io/v1\nkind: RoleBinding\nroleRef:\n  kind: ClusterRole\n  name: role-a\nsubjects:\n")
	for i := range 2_000 {
		fmt.Fprintf(&lines, "- apiGroup: rbac.authorization.k8s.io\n  kind: User\n  name: person-%05d@example.org\n", i)
	}
	full := []byte(`{"kind":"RoleBinding",` + rbRole + `,"subjects":` + string(asJSON(numbered(50, func(i int) map[string]string {
		return map[string]string{"kind": "User", "name": fmt.Sprintf("%03d", i) + strings.Repeat("p", 504)}
	}))) + `}`)
	for name, c := range map[string]struct {
		resource, contentType string
		body                  []byte
		count, written        int
	}{
		"2,000 people": {"rolebindings", "", binding(numbered(2_000, func(i int) map[string]string {
			return map[string]string{"apiGroup": "rbac.authorization.k8s.io", "kind": "User", "name": fmt.Sprintf("person-%05d@example.org", i)}
		})), 2_000, 50},
		"2,000 people, YAML": {"rolebindings", "application/yaml", []byte(lines.String()), 2_000, 50},
		"2,000 service accounts": {"rolebindings", "", binding(numbered(2_000, func(i int) map[string]string {
			return map[string]string{"kind": "ServiceAccount", "name": fmt.Sprintf("robot-%05d", i), "namespace": "team-a"}
		})), 2_000, 50},
		"50 people with the longest names": {"rolebindings", "", full, 50, 50},
		"1,900 rules with three verbs each": {"roles", "", asJSON(map[string]any{"kind": "Role", "rules": numbered(1_900, func(i int) map[string]any {
			return map[string]any{"apiGroups": []string{"apps.example.org"}, "resources": []string{"things" + strings.Repeat("s", i%5) + fmt.Sprint(i)}, "verbs": []string{"get", "list", "watch"}}
		})}), 5_700, 200},
		"2,400 rules with one verb each": {"roles", "", asJSON(map[string]any{"kind": "Role", "rules": numbered(2_400, func(i int) map[string]any {
			return map[string]any{"apiGroups": []string{"apps.example.org"}, "resources": []string{fmt.Sprintf("things%d", i)}, "verbs": []string{"get"}}
		})}), 2_400, 200},
		"10,000 permissions of one rule": {"roles", "", asJSON(map[string]any{"rules": []map[string]any{{"apiGroups": []string{""}, "verbs": []string{"get", "list"},
			"resources": numbered(5_000, func(i int) string { return fmt.Sprintf("things%d", i) })}}}), 10_000, 200},
	} {
		t.Run(name, func(t *testing.T) {
			ev := bindingEvent(http.MethodPost, "create", OutcomeFailure, http.StatusForbidden)
			ev.Resource = c.resource
			r := record1291(t, WithWrite(userCtx(jwtutil.UserInfo{Username: "alice"}), Write{ContentType: c.contentType, Body: c.body}), ev)
			list := "krateo.audit.access.recipients"
			if c.resource == "roles" {
				list = "krateo.audit.access.rules_added"
			}
			got := attrMap1291(t, r)
			n, count := len(got[list].AsStringSlice()), got[list+"_count"].Emit()
			t.Logf("MEASURED request, %s: %d bytes, %d commas, %d lines, %d brackets", name, len(c.body), bytes.Count(c.body, []byte(",")), bytes.Count(c.body, []byte("\n")), bytes.Count(c.body, []byte("["))+bytes.Count(c.body, []byte("{")))
			if n != c.written || count != fmt.Sprint(c.count) {
				t.Errorf("RED: a request of %d bytes: %d entries of %s, want %d of %d", len(c.body), n, count, c.written, c.count)
			}
			if c.resource == "rolebindings" && got["krateo.audit.access.role_name"].AsString() != "role-a" {
				t.Error("RED: the record does not name the role")
			}
		})
	}
}

// A request that holds more than a record can take is not read, and the record says
// that nothing is known of its rights. An accepted write is read at any size.
func TestRequest_AboveTheRecordsLimit(t *testing.T) {
	pad := func(n int) string { return `"metadata":{"annotations":{"a":"` + strings.Repeat("x", n) + `"}},` }
	entries := func(one string, n int, between string) string { return strings.Repeat(one+between, n-1) + one }
	just := `{` + rbRole + `,` + rbOne + `}`
	// A body with n opening brackets in all. In a text they count too.
	brackets := func(one string, n int) string {
		b := `{"metadata":{"annotations":{"a":"TEXT"}},` + just[1:]
		return strings.Replace(b, "TEXT", strings.Repeat(one, n)[:n-strings.Count(b, "[")-strings.Count(b, "{")], 1)
	}
	for name, c := range map[string]struct {
		contentType, body string
		known             bool
	}{
		"as long as it may be":              {"", `{` + pad(yamlbody.MaxBytes-len(just)-len(pad(0))) + just[1:], true},
		"one byte longer":                   {"", `{` + pad(yamlbody.MaxBytes-len(just)-len(pad(0))+1) + just[1:], false},
		"10,001 entries":                    {"", `{` + rbRole + `,"subjects":[` + entries("{}", 10_001, ",") + `]}`, false},
		"10,001 entries that are null":      {"", `{` + rbRole + `,"subjects":[` + entries("null", 10_001, ",") + `]}`, false},
		"10,000 brackets":                   {"", brackets("[{", 10_000), true},
		"10,001 brackets":                   {"", brackets("[{", 10_001), false},
		"10,001 brackets, most of lists":    {"", brackets("[", 10_001), false},
		"10,001 brackets, most of objects":  {"", brackets("{", 10_001), false},
		"YAML with 12,000 brackets as JSON": {"application/yaml", "subjects:\n- {kind: User, name: person-a}\nx:\n" + strings.Repeat("- - - a\n", 6_000), false},
		"YAML with 8,000 brackets as JSON":  {"application/yaml", "subjects:\n- {kind: User, name: person-a}\nx:\n" + strings.Repeat("- - - a\n", 4_000), true},
		"YAML with another line end":        {"application/yaml", "subjects:\n- {kind: User, name: person-a}\n" + strings.Repeat("#\r", 10_001), false},
		"YAML with two kinds of line end":   {"application/yaml", "subjects:\n- {kind: User, name: person-a}\n" + strings.Repeat("#\n#\u0085", 5_001), false},
		"YAML with a prefix for its tags":   {"application/yaml", "%TAG !e! tag:x\n---\nsubjects:\n- {kind: User, name: person-a}\n", false},
		"YAML with an alias":                {"application/yaml", "subjects:\n- &a {kind: User, name: person-a}\n- *a\n", false},
		"YAML with & and ! in a name":       {"application/yaml", "subjects:\n- {kind: Group, name: R&D!}\n", true},
		"YAML with an anchor alone":         {"application/yaml", "subjects:\n- &a {kind: User, name: person-a}\n", true},
		"10,001 lines of YAML":              {"application/yaml", "subjects:\n- {kind: User, name: person-a}\n" + strings.Repeat("#\n", 10_000), false},
		"YAML, fewer lines":                 {"application/yaml", "subjects:\n- {kind: User, name: person-a}\n" + strings.Repeat("#\n", 9_000), true},
		"YAML with 12,000 commas as JSON":   {"application/yaml", "subjects:\n" + strings.Repeat("- {kind: User, name: p}\n", 6_000), false},
		"YAML with 8,000 commas as JSON":    {"application/yaml", "subjects:\n" + strings.Repeat("- {kind: User, name: p}\n", 4_000), true},
	} {
		w := ReadRoleBindingWrite(RoleBindingRequest{Resource: "rolebindings", Method: http.MethodPost, Code: http.StatusForbidden, ContentType: c.contentType, Body: []byte(c.body)})
		if w.Subjects.Known != c.known {
			t.Errorf("RED: %s, %d bytes: known %v, want %v", name, len(c.body), w.Subjects.Known, c.known)
		}
		if !c.known && (w.Role != BindingRole{} || w.Subjects.List != nil) {
			t.Errorf("RED: %s: not read, and yet it says %+v", name, w.Role)
		}
	}
	long := `[` + entries(`{"verbs":["get"],"apiGroups":[""],"resources":["pods"]}`, 5_000, ",") + `]`
	for _, c := range []struct {
		code  int
		known bool
	}{{http.StatusForbidden, false}, {0, false}, {http.StatusCreated, true}} {
		w := ReadRoleWrite(RoleRequest{Resource: "clusterroles", Method: http.MethodPost, Code: c.code, Body: []byte(`{"rules":` + long + `}`), Answer: roleObject("u1", long)})
		if w.Known != c.known {
			t.Errorf("RED: a role of %d bytes, answered %d: known %v, want %v", len(long), c.code, w.Known, c.known)
		}
	}

	ctx := WithWrite(userCtx(jwtutil.UserInfo{Username: "alice"}), Write{Body: []byte(`{` + pad(yamlbody.MaxBytes) + just[1:])})
	r := record1291(t, ctx, bindingEvent(http.MethodPost, "create", OutcomeFailure, http.StatusForbidden))
	if got, markers := accessKeys(r, t); fmt.Sprint(got) != fmt.Sprint(map[string]string{"approval.state": approval}) || !slices.Equal(markers, []string{"access_role", "access_recipients"}) {
		t.Errorf("RED: got %v %v, want both marked as not known", got, markers)
	}
}

// The one record of several items reads no more of them than it can take, and none
// once the client has left. What was not read is not known: neither the same for all
// nor different.
func TestRequest_ItemsOfOneRecord(t *testing.T) {
	body := func(size int) []byte {
		b := `{` + rbRole + `,` + rbOne + `,"metadata":{"annotations":{"a":"`
		return []byte(b + strings.Repeat("x", size-len(b)-4) + `"}}}`)
	}
	for _, c := range []struct {
		name            string
		n, size, leaves int // items, the bytes of each, the client leaves while this one is read (0: never; -1: before the first)
		read            int
		known           bool
	}{
		{"300 bindings of 650 bytes", 300, 650, 0, 300, true},
		{"as many as fit", 4, yamlbody.MaxBytes / 4, 0, 4, true},
		{"one more", 5, yamlbody.MaxBytes / 4, 0, 5, false},
		{"many more", 500, yamlbody.MaxBytes / 4, 0, 5, false},
		{"the first one alone is too long", 500, yamlbody.MaxBytes + 1, 0, 2, false},
		{"the client leaves at the third of 200", 200, 650, 3, 3, false},
		{"one item, the client leaves while it is read", 1, 650, 1, 1, true},
		{"one item, the client had left before", 1, 650, -1, 1, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, leave := context.WithCancel(userCtx(jwtutil.UserInfo{Username: "alice"}))
			defer leave()
			if c.leaves < 0 {
				leave()
			}
			read := 0
			ev := bindingEvent(http.MethodPost, "create", OutcomeDenied, 0)
			ev.Message = fmt.Sprintf("refused (%d items)", c.n)
			r := record1291(t, WithWrites(ctx, c.n, func(int) (Event, Write) {
				if read++; read == c.leaves {
					leave()
				}
				return ev, Write{Body: body(c.size)}
			}), ev)
			if read != c.read {
				t.Errorf("RED: %d items were read, want %d", read, c.read)
			}
			got, markers := accessKeys(r, t)
			if c.known != (got["access.recipients"] == `["User/person-a"]` && got["access.role_name"] == "role-a" && len(markers) == 0) {
				t.Errorf("RED: got %v %v, want the rights known: %v", got, markers, c.known)
			}
			if !c.known && !slices.Equal(markers, []string{"access_role", "access_recipients"}) {
				t.Errorf("RED: markers %v, want role and recipients", markers)
			}
			record := r.Only(t)
			if text := record.Body().AsString(); text != ev.Message {
				t.Errorf("RED: the text is %q, want %q", text, ev.Message)
			}
		})
	}
}

// A panic while the rights are read leaves the record there, with the rights marked
// as not known, and the process running. The log says it once, without its value.
func TestRights_APanicCostsNoRecord(t *testing.T) {
	var log bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	rightsPanicked = sync.Once{} // whatever ran before
	withBindings(t, func(context.Context, string, string, string) *BindingCopy { panic("zz-value") })
	for i := range 2 {
		ev := bindingEvent(http.MethodDelete, "delete", OutcomeDenied, 0)
		// As if some of it had been set before the panic.
		ev.AccessRoleKind, ev.AccessRoleName, ev.AccessRecipients, ev.AccessBasis, ev.AffectedUser = "ClusterRole", "role-b", []string{"User/person-b"}, basisCached, "person-b"
		claims := claimsOf(t, `{"username":"alice","principal":"human","authentication_methods":["otp"]}`)
		var r *audittest.Recorder
		func() {
			defer func() {
				if recover() != nil {
					t.Fatal("RED: the panic went on")
				}
			}()
			r = record1291(t, WithSignIn(served1291(userCtx(claims.UserInfo)), claims), ev)
		}()
		conforms(t, r)
		got, markers := accessKeys(r, t)
		if want := map[string]string{"approval.state": approval, "authentication.methods": `["otp"]`}; fmt.Sprint(got) != fmt.Sprint(want) || !slices.Equal(markers, []string{"access_role", "access_recipients"}) {
			t.Errorf("RED: record %d: got %v %v, want %v, role and recipients marked", i, got, markers, want)
		}
	}
	text := log.String()
	if n := strings.Count(text, messageRightsPanicked); n != 1 {
		t.Errorf("RED: %d lines, want 1", n)
	}
	if !strings.Contains(text, "readBinding") {
		t.Errorf("RED: the line does not say where it happened: %s", text)
	}
	if strings.Contains(text, "zz-") {
		t.Error("RED: the line has the value of the panic")
	}
}

// A panic while the copy from before the write is read leaves the write without one:
// it is sent, and its record is marked.
func TestRights_APanicInTheCopyStopsNoWrite(t *testing.T) {
	var log bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
	t.Cleanup(func() { slog.SetDefault(prev); SetRoleReader(nil); SetAccountReader(nil) })
	rightsPanicked = sync.Once{}
	withBindings(t, func(context.Context, string, string, string) *BindingCopy { panic("zz-value") })
	SetRoleReader(func(context.Context, string, string, string) *RoleCopy { panic("zz-value") })
	SetAccountReader(func(context.Context, string, string, string) *AccountCopy { panic("zz-value") })
	for _, resource := range []string{"rolebindings", "roles", "users"} {
		ev := bindingEvent(http.MethodDelete, "delete", OutcomeSuccess, http.StatusOK)
		ev.Resource = resource
		if resource == "users" {
			ev.Group = AccountAPIGroup
		}
		ctx := userCtx(jwtutil.UserInfo{Username: "alice"})
		var w Write
		func() {
			defer func() {
				if recover() != nil {
					t.Fatalf("RED: %s: the panic went on", resource)
				}
			}()
			w = Write{ContentType: "application/json", Body: []byte("{}")}.WithBefore(ctx, ev)
		}()
		if w.Before != nil || w.BeforeRole != nil || w.BeforeAccount != nil || w.ContentType != "application/json" || string(w.Body) != "{}" {
			t.Errorf("RED: %s: got %+v, want what is sent and no copy", resource, w)
		}
	}
	if text := log.String(); strings.Count(text, messageRightsPanicked) != 1 || strings.Contains(text, "zz-") {
		t.Errorf("RED: want one line without the value: %s", text)
	}
}
