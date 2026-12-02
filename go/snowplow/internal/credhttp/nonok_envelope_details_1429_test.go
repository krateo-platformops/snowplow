package credhttp

// nonok_envelope_details_1429_test.go (#1429, #1681): nonOKEnvelope reads an UPSTREAM's error
// body, and of that body's "details" it keeps only the documented field causes (the 13
// metav1.CauseType values, each with its field and message) and retryAfterSeconds.
//
// plumbing's response.Status has a Details field (plumbing#173), which snowplow sets on its OWN
// answers (a type that is not installed). #1429 dropped an upstream's details whole: an
// apiserver's carry the object's name and uid, and an upstream must never present a cause
// snowplow did not produce (the sandbox capture acts on TypeNotInstalled). #1681 keeps the one
// part a form needs, the fields a 422 refused, and nothing else.

import (
	"encoding/json"
	"strings"
	"testing"
)

// upstreamDetailsVariants are a Status body's "details" member in every JSON shape, keyed by
// name, with the "details" the envelope must carry ("" is none: the member is left out).
// "" in the first column is the member left out of the body.
var upstreamDetailsVariants = []struct {
	name, details, want string
}{
	{"absent", ``, ``},
	{"apiserver_object", `,"details":{"name":"x","group":"g.example.org","kind":"things","uid":"0000-1111"}`, ``},
	{"type_not_installed_cause", `,"details":{"group":"g.example.org","kind":"things","causes":[{"reason":"TypeNotInstalled","message":"g.example.org/v1","field":"apiVersion"}]}`, ``},
	{"documented_cause_and_retry", `,"details":{"causes":[{"reason":"FieldValueInvalid","message":"bad","field":"spec.x"}],"retryAfterSeconds":3}`,
		`,"details":{"causes":[{"reason":"FieldValueInvalid","message":"bad","field":"spec.x"}],"retryAfterSeconds":3}`},
	{"documented_cause_with_identity_members", `,"details":{"name":"x","uid":"0000-1111","kind":"things","causes":[{"reason":"FieldValueRequired","message":"m","field":"spec.y"}]}`,
		`,"details":{"causes":[{"reason":"FieldValueRequired","message":"m","field":"spec.y"}]}`},
	{"mixed_causes", `,"details":{"causes":[{"reason":"TypeNotInstalled","message":"g/v1","field":"apiVersion"},{"reason":"FieldValueInvalid","message":"bad","field":"spec.x"},{"reason":"Anything","message":"z","field":"f"},{"reason":"","message":"no reason"}]}`,
		`,"details":{"causes":[{"reason":"FieldValueInvalid","message":"bad","field":"spec.x"}]}`},
	{"retry_only", `,"details":{"retryAfterSeconds":7}`, `,"details":{"retryAfterSeconds":7}`},
	{"only_undocumented_causes", `,"details":{"causes":[{"reason":"Anything","message":"z"}]}`, ``},
	{"empty_object", `,"details":{}`, ``},
	{"string", `,"details":"see the log"`, ``},
	{"number", `,"details":7`, ``},
	{"array", `,"details":[1,2]`, ``},
	{"bool", `,"details":true`, ``},
	{"null", `,"details":null`, ``},
	{"causes_not_a_list", `,"details":{"causes":"x","retryAfterSeconds":3}`, ``},
}

func TestNonOKEnvelope_OnlyDocumentedFieldCausesAndRetryAfterSurvive(t *testing.T) {
	const head = `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"things \"x\" not found","reason":"NotFound"`
	for _, v := range upstreamDetailsVariants {
		t.Run(v.name, func(t *testing.T) {
			body := `{"kind":"Status","apiVersion":"v1","metadata":{"resourceVersion":"9"},"status":"Failure","message":"things \"x\" not found","reason":"NotFound"` + v.details + `,"code":404}`
			got, err := json.Marshal(nonOKEnvelope(404, []byte(body)))
			if err != nil {
				t.Fatal(err)
			}
			want := head + v.want + `,"code":404}`
			if string(got) != want {
				t.Fatalf("nonOKEnvelope returned\n got: %s\nwant: %s", got, want)
			}
			for _, leak := range []string{"TypeNotInstalled", "0000-1111", "see the log", "metadata", "resourceVersion", `"uid"`, `"name"`} {
				if strings.Contains(string(got), leak) {
					t.Errorf("the envelope carries the upstream's %q: %s", leak, got)
				}
			}
		})
	}
}

// An upstream that answers 424 with snowplow's own cause in its body: the envelope is a plain
// 424 with the upstream's message and reason, and no details. The cause is snowplow's to give.
func TestNonOKEnvelope_AnUpstream424CannotPresentTheTypeNotInstalledCause(t *testing.T) {
	body := `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"an upstream's own 424","reason":"FailedDependency",` +
		`"details":{"group":"g.example.org","kind":"things","causes":[{"reason":"TypeNotInstalled","message":"g.example.org/v1","field":"apiVersion"}]},"code":424}`
	got, err := json.Marshal(nonOKEnvelope(424, []byte(body)))
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"an upstream's own 424","reason":"FailedDependency","code":424}`
	if string(got) != want {
		t.Fatalf("nonOKEnvelope returned\n got: %s\nwant: %s", got, want)
	}
}
