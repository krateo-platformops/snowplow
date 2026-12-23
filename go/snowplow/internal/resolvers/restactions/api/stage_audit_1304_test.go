package api

// stage_audit_1304_test.go — #1304 at the RESTAction stage emit site, driven
// through the REAL api.Resolve: a review the apiserver only evaluated gets no
// record and is counted; every other sent write keeps its record. The rule
// itself, condition by condition, is audit's (nothing_stored_1304_test.go).

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"k8s.io/client-go/rest"
)

const (
	ssarPath1304  = "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews"
	tokenPath1304 = "/apis/authentication.k8s.io/v1/tokenreviews"
	// The answers, in the shape the apiserver gives them.
	ssarAnswer1304 = `{"kind":"SelfSubjectAccessReview","apiVersion":"authorization.k8s.io/v1",` +
		`"metadata":{"creationTimestamp":null},"spec":{"resourceAttributes":{"verb":"get","resource":"pods"}},"status":{"allowed":true}}`
	tokenAnswer1304 = `{"kind":"TokenReview","apiVersion":"authentication.k8s.io/v1",` +
		`"metadata":{"creationTimestamp":null},"spec":{"token":"t"},"status":{"authenticated":false}}`
	statusOK1304 = `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Success","code":201}`
)

// answering1304 is an API that answers every request with code and body, and
// counts them.
func answering1304(t *testing.T, code int, body string) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		n.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

// post1304 resolves one POST stage against an API answering code and body, and
// returns the records it left, how far the skip counter moved, and the dict.
// named sends the stage through an endpointRef.
func post1304(t *testing.T, path string, named bool, code int, body string) ([]map[string]string, int64, map[string]any) {
	t.Helper()
	srv, sent := answering1304(t, code, body)
	env410(t, srv.URL, srv.URL)
	rec := records410(t)
	stage := stage410
	if named {
		stage = extStage410
	}
	s := stage("post", http.MethodPost, path)
	s.Payload = ptr.To(`{"spec":{}}`)

	before := audit.StageSkippedCount(audit.SkippedNothingStored)
	dict := Resolve(ctxWithUser(user410, group410), ResolveOptions{RC: &rest.Config{Host: srv.URL}, AuthnNS: raNS410,
		Items: []*templates.API{s}, RESTActionNamespace: raNS410, RESTActionName: raName410})
	if n := sent.Load(); n != 1 {
		t.Fatalf("precondition: the stage was sent %d times, want 1", n)
	}
	return attrs410(rec), audit.StageSkippedCount(audit.SkippedNothingStored) - before, dict
}

func TestStageAudit1304_AReviewGetsNoRecordAndIsCounted(t *testing.T) {
	for name, c := range map[string]struct{ path, body string }{
		"SelfSubjectAccessReview": {ssarPath1304, ssarAnswer1304},
		"TokenReview":             {tokenPath1304, tokenAnswer1304},
		"LocalSubjectAccessReview": {"/apis/authorization.k8s.io/v1/namespaces/team-a/localsubjectaccessreviews",
			strings.Replace(ssarAnswer1304, "SelfSubjectAccessReview", "LocalSubjectAccessReview", 1)},
	} {
		t.Run(name, func(t *testing.T) {
			got, skipped, dict := post1304(t, c.path, false, http.StatusCreated, c.body)
			if len(got) != 0 {
				t.Errorf("RED #1304: a review stored nothing, but left %d records: %v", len(got), got)
			}
			if skipped != 1 {
				t.Errorf("RED #1304: the skip counter moved by %d, want 1", skipped)
			}
			// The stage itself is unchanged: its answer reaches the RESTAction.
			if v, ok := dict["post"].(map[string]any); !ok || v["status"] == nil {
				t.Errorf("the stage's answer is missing from the result: %v", dict["post"])
			}
		})
	}
}

func TestStageAudit1304_EveryOtherWriteIsRecorded(t *testing.T) {
	const cm = "/api/v1/namespaces/team-a/configmaps"
	stamped := func(metadata string) string {
		return strings.Replace(ssarAnswer1304, `"creationTimestamp":null`, metadata, 1)
	}
	for _, c := range []struct {
		name, path string
		named      bool
		code       int
		body       string
		want       map[string]string
	}{
		{"a stored object", cm, false, 201,
			`{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"a","namespace":"team-a","uid":"u-1","resourceVersion":"7"}}`,
			map[string]string{"outcome": "success", "k8s.resource.resource": "configmaps", "k8s.object.uid": "u-1"}},
		{"a pod assigned to a node", "/api/v1/namespaces/team-a/bindings", false, 201, statusOK1304,
			map[string]string{"outcome": "success", "k8s.resource.resource": "bindings"}},
		{"an aggregated create that acts and echoes itself", "/apis/ext.cattle.io/v1/passwordchangerequests", false, 201,
			`{"kind":"PasswordChangeRequest","apiVersion":"ext.cattle.io/v1","metadata":{"creationTimestamp":null},"status":{"summary":"Completed"}}`,
			map[string]string{"outcome": "success", "k8s.resource.resource": "passwordchangerequests"}},
		{"a review with a uid", ssarPath1304, false, 201, stamped(`"uid":"u-1"`),
			map[string]string{"outcome": "success", "k8s.object.uid": "u-1"}},
		{"a review with a resourceVersion", ssarPath1304, false, 201, stamped(`"resourceVersion":"7"`),
			map[string]string{"outcome": "success", "k8s.object.resource_version": "7"}},
		{"a token issued through a subresource", "/api/v1/namespaces/team-a/serviceaccounts/sa/token", false, 201,
			`{"kind":"TokenRequest","apiVersion":"authentication.k8s.io/v1","metadata":{"name":"sa","creationTimestamp":null},"status":{}}`,
			map[string]string{"outcome": "success", "k8s.resource.subresource": "token"}},
		// No apiserver answers so today: the parent's own kind, bare. It isolates
		// the subresource condition.
		{"a subresource answered with its parent's kind", "/api/v1/namespaces/team-a/pods/p/binding", false, 201,
			`{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p"}}`,
			map[string]string{"outcome": "success", "k8s.resource.subresource": "binding"}},
		{"a named endpoint answering like an apiserver", ssarPath1304, true, 201, ssarAnswer1304,
			map[string]string{"outcome": "success", "krateo.audit.endpoint_ref.name": extRef410}},
		{"another kind came back", ssarPath1304, false, 201,
			strings.Replace(ssarAnswer1304, "SelfSubjectAccessReview", "SubjectAccessReview", 1), map[string]string{"outcome": "success"}},
		{"a body that is not JSON", ssarPath1304, false, 201, `{"kind":"SelfSubjectAccessReview"`, map[string]string{"outcome": "success"}},
		{"an empty body", ssarPath1304, false, 201, ``, map[string]string{"outcome": "success"}},
		{"a dry run", ssarPath1304 + "?dryRun=All", false, 201, ssarAnswer1304,
			map[string]string{"outcome": "success", "krateo.action": "restaction.dryRun"}},
		{"a refused review", ssarPath1304, false, 403,
			`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","reason":"Forbidden","code":403}`,
			map[string]string{"outcome": "failure", "http.response.status_code": "403"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, skipped, _ := post1304(t, c.path, c.named, c.code, c.body)
			if len(got) != 1 {
				t.Fatalf("the write left %d records, want 1: %v", len(got), got)
			}
			wantAttrs410(t, got[0], c.want)
			if skipped != 0 {
				t.Errorf("the skip counter moved by %d, want 0: the write was recorded", skipped)
			}
		})
	}
}

// The rule trusts the answer, so the path must name what the apiserver acts on.
// "services/s%2Fproxy" reads as a top-level service here; the apiserver would
// decode it and hand the request to that service, which can answer with a bare
// Service. validInterpolatedPath (setup.go) is what stops it: the stage is never
// sent, never counted as nothing_stored, and its refusal is recorded.
func TestStageAudit1304_APathReadDifferentlyIsNeverSent(t *testing.T) {
	const (
		path   = "/api/v1/namespaces/team-a/services/s%2Fproxy"
		forged = `{"kind":"Service","apiVersion":"v1","metadata":{"name":"s"}}`
	)
	// Precondition: only the guard stands in the way. Had the stage been sent,
	// the forged answer would have kept it out of the trail.
	rec := records410(t)
	before := audit.StageSkippedCount(audit.SkippedNothingStored)
	auditStageWrite(ctxWithUser(user410, group410), raNS410, raName410, stage410("post", http.MethodPost, path),
		httpcallOpts410(http.MethodPost, path, "https://api.example"), answer410(http.StatusCreated), []byte(forged))
	if n, d := len(attrs410(rec)), audit.StageSkippedCount(audit.SkippedNothingStored)-before; n != 0 || d != 1 {
		t.Fatalf("precondition: the forged answer left %d records and moved the counter by %d, want 0 and 1: this test no longer shows why the guard matters", n, d)
	}

	srv, sent := answering1304(t, http.StatusCreated, forged)
	env410(t, srv.URL, srv.URL)
	rec = records410(t)
	before = audit.StageSkippedCount(audit.SkippedNothingStored)
	resolve410(ctxWithUser(user410, group410), srv.URL, stage410("post", http.MethodPost, path))

	if n := sent.Load(); n != 0 {
		t.Errorf("the stage was sent %d times, want 0: the apiserver would proxy it to the service", n)
	}
	if d := audit.StageSkippedCount(audit.SkippedNothingStored) - before; d != 0 {
		t.Errorf("the skip counter moved by %d, want 0", d)
	}
	got := attrs410(rec)
	if len(got) != 1 {
		t.Fatalf("the refused stage left %d records, want 1: %v", len(got), got)
	}
	wantAttrs410(t, got[0], map[string]string{"outcome": "denied", "krateo.audit.denial_reason": audit.DenialInvalidPath})
}
