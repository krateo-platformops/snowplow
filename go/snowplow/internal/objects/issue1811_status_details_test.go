package objects

// issue1811_status_details_test.go — #1811: objects.Get's failed read keeps,
// on its Status, the object client-go's typed apiserver Status names (name,
// group, kind, uid), never its causes and never identity coordinates. The
// fixture apiserver answers a real Status with every details field.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	uid1811   = "uid-SNT1811-0000"
	cause1811 = "cause-SNT1811"
	user1811  = "u-alice-SNT1811"
)

// apiserver1811 answers discovery for configmaps, secrets and serviceaccounts,
// and refuses (403) or misses (404) every object with a full Status: name,
// group, kind, uid and causes, the message naming the requester.
func apiserver1811(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
			return
		case "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[]}`))
			return
		case "/api/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"v1","resources":[` +
				`{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list"]},` +
				`{"name":"secrets","singularName":"secret","namespaced":true,"kind":"Secret","verbs":["get","list"]},` +
				`{"name":"serviceaccounts","singularName":"serviceaccount","namespaced":true,"kind":"ServiceAccount","verbs":["get","list"]}]}`))
			return
		}
		seg := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		name, resource := seg[len(seg)-1], seg[len(seg)-2]
		code, reason, verb := http.StatusForbidden, "Forbidden", "is forbidden: User \\\""+user1811+"\\\" cannot get"
		if strings.HasPrefix(name, "missing-") {
			code, reason, verb = http.StatusNotFound, "NotFound", "not found"
		}
		w.WriteHeader(code)
		_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure",`+
			`"message":"%s \"%s\" %s","reason":%q,`+
			`"details":{"name":%q,"kind":%q,"uid":%q,"causes":[{"reason":"FieldValueForbidden","message":%q,"field":"metadata.name"}]},"code":%d}`,
			resource, name, verb, reason, name, resource, uid1811, cause1811, code)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func get1811(t *testing.T, srv *httptest.Server, resource, namespace, name string) Result {
	t.Helper()
	ctx := xcontext.BuildContext(cache.WithInternalRESTConfig(t.Context(), &rest.Config{Host: srv.URL}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srv.URL, Token: "t"}))
	return getFromAPIServer(ctx, templatesv1.ObjectReference{
		Reference:  templatesv1.Reference{Name: name, Namespace: namespace},
		APIVersion: "v1", Resource: resource,
	})
}

func details1811(t *testing.T, res Result) string {
	t.Helper()
	if res.Err == nil {
		t.Fatal("SETUP: the read did not fail")
	}
	b, err := json.Marshal(res.Err.Details)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestIssue1811_ObjectsGet_ApiserverStatusKeepsTheObjectNotTheCauses(t *testing.T) {
	prev := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prev) })
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	srv := apiserver1811(t)

	for _, c := range []struct {
		name, obj string
		code      int
	}{
		{"forbidden", "catalog", http.StatusForbidden},
		{"not found", "missing-catalog", http.StatusNotFound},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := get1811(t, srv, "configmaps", "team-b", c.obj)
			if res.Err == nil || res.Err.Code != c.code {
				t.Fatalf("SETUP: want a %d, got %+v", c.code, res.Err)
			}
			want := `{"name":"` + c.obj + `","kind":"configmaps","uid":"` + uid1811 + `"}`
			if got := details1811(t, res); got != want {
				t.Fatalf("details:\n got %s\nwant %s", got, want)
			}
			whole, _ := json.Marshal(res.Err)
			for _, leak := range []string{cause1811, "causes", "FieldValueForbidden"} {
				if strings.Contains(string(whole), leak) {
					t.Fatalf("RED #1811: %q reached the Status: %s", leak, whole)
				}
			}
		})
	}
}

// A refused per-user credential Secret and a refused ServiceAccount: their
// coordinates are an identity, so the Status carries no details.
func TestIssue1811_ObjectsGet_IdentityCoordinatesCarryNoDetails(t *testing.T) {
	prev := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prev) })
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	srv := apiserver1811(t)
	for _, c := range []struct{ resource, name string }{
		{"secrets", "alice-sNT1811-clientconfig"},
		{"secrets", "alice-sNT1811-clientconfig-stepup"},
		{"serviceaccounts", "builder"},
	} {
		res := get1811(t, srv, c.resource, "krateo-system", c.name)
		if res.Err == nil || res.Err.Code != http.StatusForbidden {
			t.Fatalf("SETUP %s/%s: want a 403, got %+v", c.resource, c.name, res.Err)
		}
		if res.Err.Details != nil {
			t.Fatalf("%s/%s: identity coordinates kept: %+v", c.resource, c.name, res.Err.Details)
		}
	}
	// The control: an ordinary Secret keeps its details.
	if d := get1811(t, srv, "secrets", "team-b", "tls-cert").Err.Details; d == nil || d.Name != "tls-cert" {
		t.Fatalf("an ordinary Secret lost its details: %+v", d)
	}
}

// snowplow's own Statuses for an object, the re-gate Forbidden and the
// informer-only NotFound, name it as the apiserver's own Statuses do.
func TestIssue1811_ObjectsGet_SnowplowsOwnStatusesNameTheObject(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "composition.krateo.io", Version: "v1alpha1", Resource: "fireworksapps"}
	b, _ := json.Marshal(regateForbidden(gvr, "team-b", "child-2"))
	const want = `{"kind":"Status","apiVersion":"v1","status":"Failure",` +
		`"message":"fireworksapps.composition.krateo.io \"child-2\" is forbidden: user not authorized to get team-b/child-2",` +
		`"reason":"Forbidden","details":{"name":"child-2","group":"composition.krateo.io","kind":"fireworksapps"},"code":403}`
	if string(b) != want {
		t.Fatalf("regateForbidden:\n got %s\nwant %s", b, want)
	}
	res := informerOnlyMiss(t.Context(), templatesv1.ObjectReference{
		Reference: templatesv1.Reference{Name: "ghost", Namespace: "team-b"}, APIVersion: "composition.krateo.io/v1alpha1", Resource: "fireworksapps"})
	if d := res.Err.Details; d == nil || d.Name != "ghost" || d.Group != "composition.krateo.io" || d.Kind != "fireworksapps" || d.UID != "" {
		t.Fatalf("informerOnlyMiss details: %+v", d)
	}
}
