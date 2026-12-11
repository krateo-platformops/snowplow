package api

// errorkey_status_details_1811_test.go — #1811: a RESTAction stage item that
// fails with an apiserver Status keeps, under the stage's errorKey, the object
// the Status is about (details: name, group, kind), so a client can tell which
// child a 403 belongs to. Never the causes (free text), never an identity,
// never what an upstream's body claims (#1429/#1681 unchanged).
//
// The fixture apiserver answers a REAL Forbidden Status with every details
// field: name, group, kind, uid AND causes, plus a message naming the
// requester. Goldens are frozen literals.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	snt1811User = "u-alice-SNT1811"
	uid1811     = "uid-SNT1811-0000"
	cause1811   = "cause-SNT1811"
)

// api1811 is the requester's own apiserver: every object whose name starts
// with "deny-" is refused with a full apiserver Forbidden Status, details and
// causes included; the rest are served.
func api1811(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		seg := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		name, resource := seg[len(seg)-1], seg[len(seg)-2]
		group := ""
		if seg[0] == "apis" {
			group = seg[1]
		}
		if !strings.HasPrefix(name, "deny-") && !strings.HasSuffix(name, "-clientconfig") {
			_, _ = fmt.Fprintf(w, `{"apiVersion":"v1","kind":"Thing","metadata":{"name":%q}}`, name)
			return
		}
		qualified := resource
		if group != "" {
			qualified += "." + group
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",`+
			`"message":"%s \"%s\" is forbidden: User \"%s\" cannot get resource \"%s\"","reason":"Forbidden",`+
			`"details":{"name":%q,"group":%q,"kind":%q,"uid":%q,`+
			`"causes":[{"reason":"FieldValueForbidden","message":"%s","field":"metadata.name"}]},"code":403}`,
			qualified, name, snt1811User, resource, name, group, resource, uid1811, cause1811)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// resolveAsUser1811 is resolveAsUser681 with Extras: a cache-off /call shape,
// the requester's own clientconfig as the dialled endpoint (no SA dial, no
// endpointRef).
func resolveAsUser1811(t *testing.T, url string, extras map[string]any, stages ...*templates.API) map[string]any {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	t.Setenv("RESOLVER_ITER_PARALLELISM", "1")
	cache.SetGlobal(nil)
	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	secret := kubeutil.MakeDNS1123Compatible(snt1811User) + "-clientconfig"
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		secret: {ObjectMeta: authnMeta("krateo-system", secret, snt1811User),
			Data: map[string][]byte{"server-url": []byte(url), "token": []byte("tok")}},
	}})
	cache.ForceSecretsCacheReadyForTest("krateo-system")
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	return Resolve(ctxWithUser(snt1811User), ResolveOptions{RC: &rest.Config{Host: url}, AuthnNS: "krateo-system",
		Items: stages, Extras: extras, RESTActionNamespace: "krateo-system", RESTActionName: "ra1811"})
}

func json1811(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// assertNoLeak1811 fails when anything but the request's own coordinates
// reached the result: the apiserver's uid, its causes, the requester.
func assertNoLeak1811(t *testing.T, got string) {
	t.Helper()
	for _, leak := range []string{uid1811, cause1811, "causes", "FieldValueForbidden", snt1811User, "SNT1811"} {
		if strings.Contains(got, leak) {
			t.Errorf("RED #1811: %q reached the result: %s", leak, got)
		}
	}
}

// The dial path (branch E, F2): an iterator stage over three children of a
// grouped resource, the middle one refused. The errorKey entry names the child
// (details name/group/kind, rebuilt from the request's coordinates); the
// apiserver's uid, causes and message do not survive.
func TestIssue1811_DialPath_ErrorKeyEntryNamesTheRefusedChild(t *testing.T) {
	srv := api1811(t)
	stage := &templates.API{
		Name:            "children",
		Path:            `${ "/apis/composition.krateo.io/v1alpha1/namespaces/team-b/fireworksapps/" + .n }`,
		Verb:            ptr.To(http.MethodGet),
		DependsOn:       &templates.Dependency{Iterator: ptr.To(".vals")},
		ContinueOnError: ptr.To(true),
		ErrorKey:        ptr.To("errs"),
		Filter:          ptr.To(".children"),
	}
	extras := map[string]any{"vals": []any{map[string]any{"n": "child-1"}, map[string]any{"n": "deny-child-2"}, map[string]any{"n": "child-3"}}}
	dict := resolveAsUser1811(t, srv.URL, extras, stage)

	got := json1811(t, dict["errs"])
	const want = `[{"apiVersion":"v1","code":403,` +
		`"details":{"group":"composition.krateo.io","kind":"fireworksapps","name":"deny-child-2"},` +
		`"kind":"Status","message":"fireworksapps.composition.krateo.io \"deny-child-2\" is forbidden: user not authorized to get team-b/deny-child-2",` +
		`"reason":"Forbidden","status":"Failure"}]`
	if got != want {
		t.Fatalf("errorKey entry:\n got %s\nwant %s", got, want)
	}
	assertNoLeak1811(t, json1811(t, dict))
}

// The same on a core-group resource: the core group is no group.
func TestIssue1811_DialPath_CoreGroupHasNoGroup(t *testing.T) {
	srv := api1811(t)
	dict := resolveAsUser1811(t, srv.URL, nil, stage681("cm", "/api/v1/namespaces/team-b/configmaps/deny-catalog"))
	got := json1811(t, dict["cmErr"])
	const want = `[{"apiVersion":"v1","code":403,"details":{"kind":"configmaps","name":"deny-catalog"},"kind":"Status",` +
		`"message":"configmaps \"deny-catalog\" is forbidden: user not authorized to get team-b/deny-catalog","reason":"Forbidden","status":"Failure"}]`
	if got != want {
		t.Fatalf("errorKey entry:\n got %s\nwant %s", got, want)
	}
	assertNoLeak1811(t, json1811(t, dict))
}

// Identity coordinates are never kept: a refused per-user credential Secret
// (named after its user) and a refused ServiceAccount record today's body, no
// details, byte for byte.
func TestIssue1811_DialPath_IdentityCoordinatesCarryNoDetails(t *testing.T) {
	srv := api1811(t)
	perUser := kubeutil.MakeDNS1123Compatible(snt1811User) + "-clientconfig"
	dict := resolveAsUser1811(t, srv.URL, nil,
		stage681("sec", "/api/v1/namespaces/krateo-system/secrets/"+perUser),
		stage681("sa", "/api/v1/namespaces/team-b/serviceaccounts/deny-builder"))
	wantSec := `[{"apiVersion":"v1","code":403,"kind":"Status",` +
		`"message":"secrets \"` + perUser + `\" is forbidden: user not authorized to get krateo-system/` + perUser + `","reason":"Forbidden","status":"Failure"}]`
	if got := json1811(t, dict["secErr"]); got != wantSec {
		t.Fatalf("per-user Secret entry:\n got %s\nwant %s", got, wantSec)
	}
	const wantSA = `[{"apiVersion":"v1","code":403,"kind":"Status",` +
		`"message":"serviceaccounts \"deny-builder\" is forbidden: user not authorized to get team-b/deny-builder","reason":"Forbidden","status":"Failure"}]`
	if got := json1811(t, dict["saErr"]); got != wantSA {
		t.Fatalf("ServiceAccount entry:\n got %s\nwant %s", got, wantSA)
	}
}

// F1 (snowplow's re-gate deny: branch C, a served LIST) and F2 (the
// apiserver's own 403) for one coordinate stay ONE body (#681), and that body
// now names the object. TestIssue681_A1_A3 pins F1 == F2 end to end.
func TestIssue1811_F1AndF2CanonicalBodyNamesTheObject(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "composition.krateo.io", Version: "v1alpha1", Resource: "fireworksapps"}
	got := json1811(t, canonicalForbiddenBody(canonicalForbiddenAnswer(gvr, "team-b", "child-2", "get")))
	const want = `{"apiVersion":"v1","code":403,"details":{"group":"composition.krateo.io","kind":"fireworksapps","name":"child-2"},` +
		`"kind":"Status","message":"fireworksapps.composition.krateo.io \"child-2\" is forbidden: user not authorized to get team-b/child-2",` +
		`"reason":"Forbidden","status":"Failure"}`
	if got != want {
		t.Fatalf("canonical Forbidden:\n got %s\nwant %s", got, want)
	}
	// A LIST deny names the resource only.
	got = json1811(t, canonicalForbiddenBody(canonicalForbiddenAnswer(gvr, "team-b", "", "list")))
	if !strings.Contains(got, `"details":{"group":"composition.krateo.io","kind":"fireworksapps"}`) {
		t.Fatalf("canonical LIST Forbidden: %s", got)
	}
	// The definite NotFound (#1080) likewise.
	got = json1811(t, canonicalNotFoundBody(canonicalNotFoundAnswer(gvr, "ghost")))
	if !strings.Contains(got, `"details":{"group":"composition.krateo.io","kind":"fireworksapps","name":"ghost"}`) {
		t.Fatalf("canonical NotFound: %s", got)
	}
}

// An upstream body is NOT a typed Status: the #1429/#1681 rule for it is
// unchanged. A stage dialled through snowplow's own endpoint (an SA dial, as
// an endpointRef dial or a non-apiserver path is) records the upstream's
// Status with its object coordinates dropped (only documented field causes and
// retryAfterSeconds are ever kept from an upstream body, #1681).
func TestIssue1811_UpstreamBodyRuleUnchanged_SADialKeepsTodaysBody(t *testing.T) {
	srv := api1811(t)
	ctx := cache.WithInternalEndpoint(ctxWithUser("u1811-sa"), &endpoints.Endpoint{ServerURL: srv.URL})
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	dict := Resolve(ctx, ResolveOptions{RC: &rest.Config{}, Items: []*templates.API{
		stage681("cm", "/api/v1/namespaces/team-b/configmaps/deny-catalog"),
	}, RESTActionNamespace: "default", RESTActionName: "ra1811-sa"})
	got := json1811(t, dict["cmErr"])
	for _, kept := range []string{`"code":403`, `"reason":"Forbidden"`} {
		if !strings.Contains(got, kept) {
			t.Fatalf("SETUP: not the upstream's 403: %s", got)
		}
	}
	for _, dropped := range []string{uid1811, `"name":"deny-catalog"`, `"kind":"configmaps"`} {
		if strings.Contains(got, dropped) {
			t.Fatalf("#1681 changed: an upstream body's %q reached the errorKey entry: %s", dropped, got)
		}
	}
}
