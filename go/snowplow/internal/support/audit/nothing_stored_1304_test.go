package audit

// nothing_stored_1304_test.go — #1304: NothingStored holds for a review the
// apiserver only evaluated, and for nothing else. Each "record" case differs
// from a skipped one in the single condition its name states, so removing that
// condition from the rule fails that case.

import (
	"expvar"
	"testing"
)

const (
	authz1304 = "authorization.k8s.io"
	authn1304 = "authentication.k8s.io"
)

// create1304 is a successful create of resource, as a stage or /call records it.
func create1304(group, version, resource string) Event {
	return Event{Outcome: OutcomeSuccess, StatusCode: 201, HTTPMethod: "POST", Verb: "create",
		Group: group, Version: version, Resource: resource}
}

func object1304(apiVersion, kind, metadata string) string {
	return `{"kind":"` + kind + `","apiVersion":"` + apiVersion + `","metadata":{` + metadata + `},"status":{"allowed":true}}`
}

func TestNothingStored1304_EveryReviewKubernetesServes(t *testing.T) {
	for _, c := range []struct{ group, resource, kind string }{
		{authz1304, "selfsubjectaccessreviews", "SelfSubjectAccessReview"},
		{authz1304, "subjectaccessreviews", "SubjectAccessReview"},
		{authz1304, "localsubjectaccessreviews", "LocalSubjectAccessReview"},
		{authz1304, "selfsubjectrulesreviews", "SelfSubjectRulesReview"},
		{authn1304, "tokenreviews", "TokenReview"},
		{authn1304, "selfsubjectreviews", "SelfSubjectReview"},
	} {
		// A creationTimestamp alone is no sign of a stored object: the
		// apiserver sets one on a SelfSubjectReview.
		for _, metadata := range []string{``, `"creationTimestamp":null`, `"creationTimestamp":"2026-12-23T10:00:00Z","managedFields":[]`} {
			if !NothingStored(create1304(c.group, "v1", c.resource), []byte(object1304(c.group+"/v1", c.kind, metadata))) {
				t.Errorf("%s with metadata {%s}: NothingStored = false, want true", c.kind, metadata)
			}
		}
	}
}

func TestNothingStored1304_EverythingElseIsRecorded(t *testing.T) {
	ssar := create1304(authz1304, "v1", "selfsubjectaccessreviews")
	const kind = "SelfSubjectAccessReview"
	answer := object1304(authz1304+"/v1", kind, "")
	if !NothingStored(ssar, []byte(answer)) {
		t.Fatal("control: the review every case below varies is not skipped")
	}
	with := func(f func(*Event)) Event { ev := ssar; f(&ev); return ev }

	for _, c := range []struct {
		name string
		ev   Event
		body string
	}{
		{"a failure", with(func(ev *Event) { ev.Outcome, ev.StatusCode = OutcomeFailure, 403 }), answer},
		{"a refusal", with(func(ev *Event) { ev.Outcome, ev.StatusCode = OutcomeDenied, 0 }), answer},
		{"not a create", with(func(ev *Event) { ev.HTTPMethod, ev.Verb = "PUT", "update" }), answer},
		{"a dry run", with(func(ev *Event) { ev.DryRun = true }), answer},
		{"a subresource", with(func(ev *Event) { ev.Subresource = "status" }), answer},
		{"a named endpoint", Event{Outcome: OutcomeSuccess, StatusCode: 201, HTTPMethod: "POST", Verb: "post", ServerAddress: "api.example"}, answer},
		{"a uid", ssar, object1304(authz1304+"/v1", kind, `"uid":"u-1"`)},
		{"a resourceVersion", ssar, object1304(authz1304+"/v1", kind, `"resourceVersion":"7"`)},
		{"another kind", ssar, object1304(authz1304+"/v1", "SubjectAccessReview", "")},
		{"another version", ssar, object1304(authz1304+"/v1beta1", kind, "")},
		{"another group", ssar, object1304(authn1304+"/v1", kind, "")},
		{"another group's built-in kind of the same name", create1304("", "v1", "events"), object1304("events.k8s.io/v1", "Event", "")},
		{"a Status", ssar, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Success"}`},
		{"no kind", ssar, `{"metadata":{},"status":{"allowed":true}}`},
		{"a list", ssar, `{"kind":"SelfSubjectAccessReviewList","apiVersion":"authorization.k8s.io/v1","metadata":{},"items":[]}`},
		{"a JSON array", ssar, `[` + answer + `]`},
		{"JSON null", ssar, `null`},
		{"no body", ssar, ``},
		{"a cut body", ssar, answer[:len(answer)-3]},
		{"a uid that is no string", ssar, object1304(authz1304+"/v1", kind, `"uid":7`)},
		{"a kind Kubernetes does not define", create1304("ext.cattle.io", "v1", "passwordchangerequests"),
			object1304("ext.cattle.io/v1", "PasswordChangeRequest", "")},
		{"a built-in kind's name in another group", create1304("authorization.example.io", "v1", "selfsubjectaccessreviews"),
			object1304("authorization.example.io/v1", kind, "")},
		{"a pod assigned to a node", create1304("", "v1", "bindings"), `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Success","code":201}`},
		{"a stored object", create1304("", "v1", "configmaps"), object1304("v1", "ConfigMap", `"name":"a","uid":"u-1","resourceVersion":"7"`)},
	} {
		if NothingStored(c.ev, []byte(c.body)) {
			t.Errorf("%s: NothingStored = true, want false: the write would be missing from the trail", c.name)
		}
	}
	if NothingStored(ssar, nil) {
		t.Error("a nil body: NothingStored = true, want false")
	}
}

// The counter is on /debug/vars with every reason of its closed set, and the
// accessor and the published variable are the same count.
func TestNothingStored1304_CounterIsOnDebugVars(t *testing.T) {
	m, ok := expvar.Get(StageSkippedVar).(*expvar.Map)
	if !ok {
		t.Fatalf("%s is not published as a map", StageSkippedVar)
	}
	for _, r := range StageSkippedReasons {
		before := StageSkippedCount(r)
		CountStageSkipped(r)
		v, ok := m.Get(r).(*expvar.Int)
		if !ok {
			t.Fatalf("%s has no cell %q", StageSkippedVar, r)
		}
		if v.Value() != before+1 || StageSkippedCount(r) != before+1 {
			t.Errorf("%s{%s}: published %d, read %d, want %d", StageSkippedVar, r, v.Value(), StageSkippedCount(r), before+1)
		}
	}
}
