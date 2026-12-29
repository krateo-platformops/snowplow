package audit

import (
	"context"
	"encoding/json"
	"expvar"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	"github.com/krateo-platformops/snowplow/internal/testsupport/auditcheck"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// accessKeys are the keys access.go writes, without the prefix, and the
// markers of those keys, which stand in krateo.audit.incomplete: value_left_out, a
// list that ends early, among them.
func accessKeys(r *audittest.Recorder, t *testing.T) (map[string]string, []string) {
	t.Helper()
	out := map[string]string{}
	var markers []string
	for _, kv := range audittest.Attributes(r.Only(t)) {
		k := strings.TrimPrefix(string(kv.Key), "krateo.audit.")
		if k == "incomplete" {
			for _, m := range strings.Split(kv.Value.AsString(), ",") {
				if strings.HasPrefix(m, "access_") || m == "authentication_methods" || m == markerValueLeftOut {
					markers = append(markers, m)
				}
			}
		}
		if strings.HasPrefix(k, "access.") || strings.HasPrefix(k, "approval.") || strings.HasPrefix(k, "authentication.") || k == "affected_user.name" {
			if _, twice := out[k]; twice {
				t.Errorf("RED: %s is written twice", k)
			}
			out[k] = kv.Value.Emit()
		}
	}
	return out, markers
}

// conforms fails for a record today's schema refuses. What is missing and marked
// is the test's own to compare.
func conforms(t *testing.T, r *audittest.Recorder) {
	t.Helper()
	if bad := auditcheck.Violations(audittest.Attributes(r.Only(t))); len(bad) > 0 {
		t.Errorf("RED: the record does not conform: %v", bad)
	}
}

func withBindings(t *testing.T, r BindingReader) {
	t.Helper()
	SetBindingReader(r)
	t.Cleanup(func() { SetBindingReader(nil) })
}

func bindingEvent(method, verb, outcome string, code int) Event {
	return Event{Action: "call", HTTPMethod: method, Verb: verb, Outcome: outcome, StatusCode: code,
		Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings", ObjectName: "grant", Namespace: "team-a"}
}

const approval = "no_approval_step"

func TestBindingRecord(t *testing.T) {
	const jsonPatch = "application/json-patch+json"
	body := []byte(`{` + rbHead + `,` + rbRole + `,` + rbNew + `}`)
	odd := []byte(`{` + rbHead + `,` + rbRole + `,"subjects":[{"kind":"User","name":"person-a"},{"kind":"User","name":"line\nbreak"},{"kind":"ServiceAccount","namespace":"Bad Ns","name":"x"}]}`)
	role := func(m map[string]string) map[string]string {
		m["access.role_kind"], m["access.role_name"], m["approval.state"] = "ClusterRole", "role-a", approval
		return m
	}
	const two = `["Group//org/team","ServiceAccount/ns-a/sa-a"]`
	for _, c := range []struct {
		name    string
		ev      Event
		write   *Write // nil: refused before the handler
		copy    *BindingCopy
		want    map[string]string
		markers []string
	}{
		{"create, accepted", bindingEvent("POST", "create", OutcomeSuccess, 201), &Write{Body: body, Answer: rbObject("u1", rbRole+","+rbOne)}, nil,
			role(map[string]string{"access.recipients": `["User/person-a"]`, "access.recipients_count": "1", "access.basis": "result", "affected_user.name": "person-a"}), nil},
		{"create, accepted, the answer cannot be read: not the body", bindingEvent("POST", "create", OutcomeSuccess, 201), &Write{Body: body}, nil,
			map[string]string{"approval.state": approval}, []string{"access_role", "access_recipients"}},
		{"create, refused by the API server", bindingEvent("POST", "create", OutcomeFailure, 403), &Write{Body: body}, nil,
			role(map[string]string{"access.recipients": two, "access.recipients_count": "2", "access.basis": "requested"}), nil},
		{"create, nothing answered", bindingEvent("POST", "create", OutcomeFailure, 0), &Write{Body: body}, nil,
			role(map[string]string{"access.recipients": two, "access.recipients_count": "2", "access.basis": "requested"}), nil},
		{"create, refused by snowplow before the body was read", bindingEvent("POST", "create", OutcomeDenied, 0), nil, nil,
			map[string]string{"approval.state": approval}, []string{"access_role", "access_recipients"}},
		{"create, no recipients: an empty list", bindingEvent("POST", "create", OutcomeSuccess, 201), &Write{Answer: rbObject("u1", rbRole)}, nil,
			role(map[string]string{"access.recipients": `[]`, "access.recipients_count": "0", "access.basis": "result"}), nil},
		{"odd entries: the others are there", bindingEvent("POST", "create", OutcomeFailure, 422), &Write{Body: odd}, nil,
			role(map[string]string{"access.recipients": `["User/person-a"]`, "access.recipients_count": "3", "access.basis": "requested"}), []string{"access_list_entry"}},
		{"a role name that cannot be written", bindingEvent("POST", "create", OutcomeSuccess, 201), &Write{Answer: rbObject("u1", `"roleRef":{"kind":"ClusterRole","name":"a role"},`+rbOne)}, nil,
			map[string]string{"approval.state": approval, "access.recipients": `["User/person-a"]`, "access.recipients_count": "1", "access.basis": "result", "affected_user.name": "person-a"}, []string{"access_role"}},
		{"update, the copy", bindingEvent("PUT", "update", OutcomeSuccess, 200), &Write{Body: body, Answer: rbObject("u1", rbRole+","+rbNew), Before: rbCopy()}, nil,
			role(map[string]string{"access.recipients": two, "access.recipients_count": "2", "access.basis": "result",
				"access.recipients_before": `["User/person-a"]`, "access.recipients_before_count": "1"}), nil},
		{"update, no copy: marked", bindingEvent("PUT", "update", OutcomeSuccess, 200), &Write{Body: body, Answer: rbObject("u1", rbRole+","+rbNew)}, nil,
			role(map[string]string{"access.recipients": two, "access.recipients_count": "2", "access.basis": "result"}), []string{"access_recipients_before"}},
		{"JSON patch, accepted: the copy can be of another version, marked", bindingEvent("PATCH", "patch", OutcomeSuccess, 200), &Write{ContentType: jsonPatch, Body: []byte(`[]`), Answer: rbObject("u1", rbRole+","+rbNew), Before: rbCopy()}, nil,
			role(map[string]string{"access.recipients": two, "access.recipients_count": "2", "access.basis": "result"}), []string{"access_recipients_before"}},
		{"update, a YAML body too long to be read: marked", bindingEvent("PUT", "update", OutcomeSuccess, 200), &Write{ContentType: "application/yaml", Body: []byte(strings.Repeat("#", yamlbody.MaxBytes+1)), Answer: rbObject("u1", rbRole+","+rbNew), Before: rbCopy()}, nil,
			role(map[string]string{"access.recipients": two, "access.recipients_count": "2", "access.basis": "result"}), []string{"access_recipients_before"}},
		{"update that created: there was none, no marker", bindingEvent("PUT", "update", OutcomeSuccess, 201), &Write{Body: body, Answer: rbObject("u1", rbRole+","+rbNew), Before: rbCopy()}, nil,
			role(map[string]string{"access.recipients": two, "access.recipients_count": "2", "access.basis": "result"}), nil},
		{"update, refused: no before, no marker", bindingEvent("PUT", "update", OutcomeFailure, 403), &Write{Body: body, Before: rbCopy()}, nil,
			role(map[string]string{"access.recipients": two, "access.recipients_count": "2", "access.basis": "requested"}), nil},
		{"update, the answer cannot be read: no before, no marker of it", bindingEvent("PUT", "update", OutcomeSuccess, 200), &Write{Body: body, Before: rbCopy()}, nil,
			map[string]string{"approval.state": approval}, []string{"access_role", "access_recipients"}},
		{"JSON patch, refused", bindingEvent("PATCH", "patch", OutcomeFailure, 403), &Write{ContentType: jsonPatch, Body: []byte(`[]`), Before: rbCopy()}, nil,
			map[string]string{"approval.state": approval}, []string{"access_role", "access_recipients"}},
		{"delete", bindingEvent("DELETE", "delete", OutcomeSuccess, 200), &Write{Answer: []byte(fmt.Sprintf(rbStatus, "u1")), Before: rbCopy()}, nil,
			role(map[string]string{"access.recipients": `["User/person-a"]`, "access.recipients_count": "1", "access.basis": "cached", "affected_user.name": "person-a"}), nil},
		{"delete, answered 404: the copy says nothing", bindingEvent("DELETE", "delete", OutcomeFailure, 404), &Write{Before: rbCopy()}, nil,
			map[string]string{"approval.state": approval}, []string{"access_role", "access_recipients"}},
		{"delete, sent without a copy: a later one is not used", bindingEvent("DELETE", "delete", OutcomeFailure, 403), &Write{}, rbCopy(),
			map[string]string{"approval.state": approval}, []string{"access_role", "access_recipients"}},
		{"delete, refused before the handler: the copy held now", bindingEvent("DELETE", "delete", OutcomeDenied, 0), nil, rbCopy(),
			role(map[string]string{"access.recipients": `["User/person-a"]`, "access.recipients_count": "1", "access.basis": "cached", "affected_user.name": "person-a"}), nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			withBindings(t, func(_ context.Context, resource, namespace, name string) *BindingCopy {
				if resource != "rolebindings" || namespace != "team-a" || name != "grant" {
					t.Errorf("RED: asked for %s %s/%s", resource, namespace, name)
				}
				return c.copy
			})
			ctx := served1291(userCtx(jwtutil.UserInfo{Username: "alice", Principal: jwtutil.PrincipalHuman}))
			if c.write != nil {
				ctx = WithWrite(ctx, *c.write)
			}
			r := record1291(t, ctx, c.ev)
			conforms(t, r)
			got, markers := accessKeys(r, t)
			if fmt.Sprint(got) != fmt.Sprint(c.want) {
				t.Errorf("RED: got  %v\nwant %v", got, c.want)
			}
			if !slices.Equal(markers, c.markers) {
				t.Errorf("RED: markers %v, want %v", markers, c.markers)
			}
		})
	}
}

// More than the schema's limit: each once, sorted, cut, and the real count.
func TestBindingRecord_ALongList(t *testing.T) {
	var subjects []map[string]string
	for i := 69; i >= 0; i-- {
		subjects = append(subjects, map[string]string{"kind": "User", "name": fmt.Sprintf("p%02d", i)})
	}
	subjects = append(subjects, subjects[0], map[string]string{"kind": "User", "name": "zz\n"})
	raw, _ := json.Marshal(subjects)
	ctx := WithWrite(userCtx(jwtutil.UserInfo{Username: "alice"}), Write{Answer: rbObject("u1", rbRole+`,"subjects":`+string(raw))})
	got, markers := accessKeys(record1291(t, ctx, bindingEvent("POST", "create", OutcomeSuccess, 201)), t)
	var list []string
	if err := json.Unmarshal([]byte(got["access.recipients"]), &list); err != nil {
		t.Fatal(err)
	}
	if len(list) != 50 || list[0] != "User/p00" || list[49] != "User/p49" || got["access.recipients_count"] != "71" {
		t.Errorf("RED: %d written, from %s to %s, count %s, want 50, p00 to p49, 71", len(list), list[0], list[len(list)-1], got["access.recipients_count"])
	}
	if !slices.Contains(markers, "access_list_entry") {
		t.Errorf("RED: markers %v: an entry that cannot be written was behind the cut, and nothing says so", markers)
	}
	if !slices.Contains(markers, markerValueLeftOut) {
		t.Errorf("RED: markers %v: the list ends early, and nothing says so", markers)
	}
}

// What cannot be recorded is counted, each different one, and marked: a list of
// nothing else is empty with its count, which is not "nobody" and not "not
// known".
func TestBindingRecord_OnlyUnrecordableEntries(t *testing.T) {
	for name, c := range map[string]struct{ subjects, count string }{
		"another kind":                        {`{"kind":"Robot","name":"r"}`, "1"},
		"the same one twice":                  {`{"kind":"Robot","name":"r"},{"kind":"Robot","name":"r"}`, "1"},
		"two namespaces":                      {`{"kind":"Robot","namespace":"a","name":"r"},{"kind":"Robot","namespace":"b","name":"r"}`, "2"},
		"a slash in another place":            {`{"kind":"Robot","namespace":"a","name":"b/r"},{"kind":"Robot","namespace":"a/b","name":"r"}`, "2"},
		"the same, of a service account":      {`{"kind":"ServiceAccount","namespace":"a","name":"b/r"},{"kind":"ServiceAccount","namespace":"a/b","name":"r"}`, "2"},
		"a kind that reads as a kind and one": {`{"kind":"User/x","name":"r"},{"kind":"User","name":"x\u0007"}`, "2"},
	} {
		ctx := WithWrite(userCtx(jwtutil.UserInfo{Username: "alice"}), Write{Body: []byte(`{` + rbRole + `,"subjects":[` + c.subjects + `]}`)})
		got, markers := accessKeys(record1291(t, ctx, bindingEvent("POST", "create", OutcomeFailure, 422)), t)
		if got["access.recipients"] != "[]" || got["access.recipients_count"] != c.count || !slices.Contains(markers, "access_list_entry") || slices.Contains(markers, "access_recipients") {
			t.Errorf("RED: %s: recipients %q, count %q, markers %v, want none written, %s counted, access_list_entry", name, got["access.recipients"], got["access.recipients_count"], markers, c.count)
		}
	}
}

func TestRoleRecord_OnlyUnrecordableEntries(t *testing.T) {
	for name, c := range map[string]struct{ rules, count string }{
		"a space in another place": {`{"verbs":["get x"],"apiGroups":["y"],"resources":["z"]},{"verbs":["get"],"apiGroups":["x y"],"resources":["z"]}`, "2"},
		"a group with a slash":     {`{"verbs":["get"],"apiGroups":["a/b"],"resources":["c"]},{"verbs":["get"],"apiGroups":["a"],"resources":["b/c d"]}`, "2"},
		"a URL and a group":        {`{"verbs":["get"],"nonResourceURLs":["/x y"]},{"verbs":["get"],"apiGroups":["url:"],"resources":["x y"]}`, "2"},
		"the same one twice":       {`{"verbs":["get x"],"apiGroups":["y"],"resources":["z"]},{"verbs":["get x"],"apiGroups":["y"],"resources":["z"]}`, "1"},
	} {
		ev := bindingEvent("POST", "create", OutcomeFailure, 422)
		ev.Resource = "roles"
		ctx := WithWrite(userCtx(jwtutil.UserInfo{Username: "alice"}), Write{Body: []byte(`{"rules":[` + c.rules + `]}`)})
		got, markers := accessKeys(record1291(t, ctx, ev), t)
		if got["access.rules_added"] != "[]" || got["access.rules_added_count"] != c.count || !slices.Contains(markers, "access_list_entry") || slices.Contains(markers, "access_rules_added") {
			t.Errorf("RED: %s: added %q, count %q, markers %v, want none written, %s counted, access_list_entry", name, got["access.rules_added"], got["access.rules_added_count"], markers, c.count)
		}
	}
}

// Another resource says nothing of a role. A collection's deletion says that
// neither role nor recipients are known: there can be many of both.
func TestBindingRecord_OnlyForAWriteOfOneBinding(t *testing.T) {
	other := bindingEvent("POST", "create", OutcomeSuccess, 201)
	other.Resource = "pods"
	group := bindingEvent("POST", "create", OutcomeSuccess, 201)
	group.Group = "example.org"
	collection := bindingEvent("DELETE", "deletecollection", OutcomeSuccess, 200)
	collection.ObjectName = ""
	for name, c := range map[string]struct {
		ev      Event
		want    map[string]string
		markers []string
	}{
		"pods":          {other, map[string]string{}, nil},
		"another group": {group, map[string]string{}, nil},
		"collection":    {collection, map[string]string{"approval.state": approval}, []string{"access_role", "access_recipients"}},
	} {
		ctx := WithWrite(served1291(userCtx(jwtutil.UserInfo{Username: "alice"})), Write{Answer: rbObject("u1", rbRole+","+rbOne), Before: rbCopy()})
		r := record1291(t, ctx, c.ev)
		conforms(t, r)
		if got, markers := accessKeys(r, t); fmt.Sprint(got) != fmt.Sprint(c.want) || !slices.Equal(markers, c.markers) {
			t.Errorf("RED: %s: got %v %v, want %v %v", name, got, markers, c.want, c.markers)
		}
	}
}

// The copy is read for a change of one named binding only.
func TestBindingBefore(t *testing.T) {
	asked := 0
	withBindings(t, func(context.Context, string, string, string) *BindingCopy { asked++; return rbCopy() })
	named := bindingEvent("PUT", "update", "", 0)
	nameless := named
	nameless.ObjectName = ""
	create := named
	create.HTTPMethod = http.MethodPost
	other := named
	other.Resource = "configmaps"
	if BindingBefore(context.Background(), named) == nil || BindingBefore(context.Background(), nameless) != nil || BindingBefore(context.Background(), create) != nil || BindingBefore(context.Background(), other) != nil || asked != 1 {
		t.Errorf("RED: read %d times, want once, for the named binding", asked)
	}
	SetBindingReader(nil)
	if BindingBefore(context.Background(), named) != nil {
		t.Error("RED: a copy without a reader")
	}
}

// What the handler would have sent stays with the record of a later exit.
func TestOpenRecord_KeepsWhatTheRequestWouldSend(t *testing.T) {
	rec := audittest.NewRecorder(t)
	SetDefault(New(rec.Logger(Scope)))
	t.Cleanup(func() { SetDefault(nil) })
	ev := bindingEvent("POST", "create", "", 0)
	h := OpenRecord(Route{Asked: func(*http.Request) Event { return ev }})(Middleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		SetCaller(r.Context(), claimsOf(t, `{"username":"alice","authentication_methods":["otp"]}`))
		SetAsked(WithWrite(r.Context(), Write{Body: []byte(`{` + rbRole + `,` + rbOne + `}`)}), ev)
		w.WriteHeader(http.StatusUnauthorized)
	})))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/call", nil))
	got, _ := accessKeys(rec, t)
	if got["access.basis"] != "requested" || got["access.recipients"] != `["User/person-a"]` || got["authentication.methods"] != `["otp"]` {
		t.Errorf("RED: got %v", got)
	}
}

func claimsOf(t *testing.T, claims string) jwtutil.KrateoClaims {
	t.Helper()
	var out jwtutil.KrateoClaims
	if err := json.Unmarshal([]byte(claims), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// How the caller signed in. Missing is never "no second factor": nothing is
// written, and only a value that is there and unusable is marked.
func TestSignInRecord(t *testing.T) {
	const at = `"auth_time":1798099200,` // 2026-12-24T08:00:00Z
	const act = `"act":{"sub":"agent-x","principal":"agent"},`
	const loa = `"groups":["devs","` + credsecret.StepUpGroup + `"],`
	all := map[string]string{"authentication.methods": `["password","otp"]`, "authentication.time": "2026-12-24T08:00:00Z", "authentication.step_up": "true"}
	for _, c := range []struct {
		name, claims string
		want         map[string]string
		marked       bool
	}{
		{"says all", loa + at + `"authentication_methods":["password","otp"],`, all, false},
		{"exchanged by the person: an aud, no act", `"aud":["agentiko"],` + loa + at + `"authentication_methods":["password","otp"],`, all, false},
		{"delegated: act, no aud", act + loa + at + `"authentication_methods":["password","otp"],`, nil, false},
		{"delegated: act and aud", act + `"aud":["agentiko"],` + loa + at + `"authentication_methods":["password","otp"],`, nil, false},
		{"delegated, an unreadable claim", act + `"authentication_methods":"otp",`, nil, false},
		{"says nothing", ``, nil, false},
		{"null", `"authentication_methods":null,`, nil, false},
		{"a wrong type", at + `"authentication_methods":"otp",`, map[string]string{"authentication.time": "2026-12-24T08:00:00Z"}, true},
		{"an empty list", `"authentication_methods":[],`, nil, true},
		{"an unknown value: never the known rest", `"authentication_methods":["password","palm"],`, nil, true},
		{"a repeated value", `"authentication_methods":["otp","otp"],`, nil, true},
		{"the group alone", loa, map[string]string{"authentication.step_up": "true"}, false},
	} {
		for _, action := range []string{"call", "restaction", "export", "debug.shadowParity"} {
			t.Run(c.name+", "+action, func(t *testing.T) {
				claims := claimsOf(t, `{`+c.claims+`"username":"alice","principal":"human"}`)
				ev := callEvent1291()
				ev.Action = action
				r := record1291(t, WithSignIn(served1291(userCtx(claims.UserInfo)), claims), ev)
				if action == "call" { // the event is a call's
					conforms(t, r)
				}
				got, markers := accessKeys(r, t)
				want, marked := c.want, c.marked
				if action != "call" && action != "restaction" {
					want, marked = nil, false
				}
				if len(got) != len(want) || (len(want) > 0 && fmt.Sprint(got) != fmt.Sprint(want)) {
					t.Errorf("RED: got %v, want %v", got, want)
				}
				if slices.Contains(markers, "authentication_methods") != marked {
					t.Errorf("RED: markers %v, want authentication_methods there: %v", markers, marked)
				}
			})
		}
	}
}

// The markers join the shared writer's own, once, and are counted.
func TestAccessMarkers_JoinTheOthers(t *testing.T) {
	before := IncompleteCount("access_role")
	r := record1291(t, context.Background(), bindingEvent("POST", "create", OutcomeDenied, 0))
	n := 0
	for _, kv := range audittest.Attributes(r.Only(t)) {
		if string(kv.Key) == krateoaudit.KeyIncomplete {
			n++
			if v := "," + kv.Value.AsString() + ","; !strings.Contains(v, ",actor,") || !strings.Contains(v, ",access_role,") {
				t.Errorf("RED: incomplete = %s", kv.Value.AsString())
			}
		}
	}
	if n != 1 || IncompleteCount("access_role") != before+1 {
		t.Errorf("RED: krateo.audit.incomplete %d times, access_role counted %d, want 1 and 1", n, IncompleteCount("access_role")-before)
	}
}

// Names of people and roles are on the record only: no metric and no debug
// variable gets one.
func TestBindingRecord_NoMetricNamesAnybody(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	rec := audittest.NewRecorder(t)
	e := New(rec.Logger(Scope), krateoaudit.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))))
	ctx := WithWrite(xcontext.BuildContext(context.Background()), Write{Body: []byte(`{"roleRef":{"kind":"ClusterRole","name":"zz-role"},"subjects":[{"kind":"User","name":"zz-person"},{"kind":"User","name":"zz-odd\n"}]}`)})
	e.Emit(ctx, bindingEvent("POST", "create", OutcomeFailure, 403)) // no caller: marked, so the counter moves
	if got, _ := accessKeys(rec, t); got["access.recipients"] != `["User/zz-person"]` {
		t.Fatalf("SETUP: the record does not name them: %v", got)
	}
	var out metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &out); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, "krateo.audit.records.incomplete") {
		t.Fatalf("SETUP: nothing was counted: %s", text)
	}
	expvar.Do(func(kv expvar.KeyValue) { text += kv.Key + kv.Value.String() })
	if strings.Contains(text, "zz-") {
		t.Errorf("RED: a metric or a debug variable names a person or a role")
	}
}
