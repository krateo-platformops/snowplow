package widgets

// s7_sha256_identity_1664_test.go — #1664, the S7 pattern end to end: a widget
// declares identityContext:[username], its apiRef RESTAction builds the path of
// the caller's OWN ConfigMap from `\(.username | sha256 | .[0:16])`, and the
// GET stage is dialled AS THE CALLER (no endpointRef, no userAccessFilter).
//
// Driven through the real widgets.Resolve, apiref.Resolve, objects.Get and
// api.Resolve against a fake apiserver whose RBAC is the bearer token: a token
// reads only ITS user's ConfigMap name, so the apiserver's answer on that name
// is the authorization. The arms:
//
//   - the path carries the username injected from the JWT, never a
//     client-sent ?extras username (the apiserver sees only the caller's name);
//   - the same widget for two users reaches two different ConfigMap names;
//   - a caller reading a name RBAC does not grant gets the apiserver's 403, not
//     another user's data (the username is a lookup key, not an authorization).

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

const (
	s7NS      = "krateo-user-layouts"
	s7WNS     = "ns1664"
	s7AuthnNS = "krateo-system"
	s7CMBase  = "/api/v1/namespaces/" + s7NS + "/configmaps/"
)

func s7Name(user string) string {
	sum := sha256.Sum256([]byte(user))
	return "dashboard-" + hex.EncodeToString(sum[:])[:16]
}

// s7Server serves discovery, the RESTAction, and per-user ConfigMaps. RBAC is
// the bearer token "tok-<user>": it may read ONLY s7Name(user). Every ConfigMap
// GET is recorded as "<token> <name>".
type s7Server struct {
	*httptest.Server
	mu   sync.Mutex
	gets []string
}

func (s *s7Server) cmGets() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.gets...)
}

func newS7Server(t *testing.T) *s7Server {
	t.Helper()
	s := &s7Server{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		p := r.URL.Path
		switch {
		case p == "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case p == "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"templates.krateo.io",` +
				`"versions":[{"groupVersion":"templates.krateo.io/v1","version":"v1"}],` +
				`"preferredVersion":{"groupVersion":"templates.krateo.io/v1","version":"v1"}}]}`))
		case p == "/apis/templates.krateo.io/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"templates.krateo.io/v1","resources":[` +
				`{"name":"restactions","singularName":"restaction","namespaced":true,"kind":"RESTAction","verbs":["get","list"]}]}`))
		case p == "/apis/templates.krateo.io/v1/namespaces/"+s7WNS+"/restactions/layout":
			_, _ = w.Write([]byte(`{"apiVersion":"templates.krateo.io/v1","kind":"RESTAction",` +
				`"metadata":{"name":"layout","namespace":"` + s7WNS + `"},"spec":{"api":[{"name":"layout",` +
				`"path":"${ \"` + s7CMBase + `dashboard-\" + (.username | sha256 | .[0:16]) }",` +
				`"errorKey":"layoutError","continueOnError":true}]}}`))
		case strings.HasPrefix(p, s7CMBase):
			name := strings.TrimPrefix(p, s7CMBase)
			tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			s.mu.Lock()
			s.gets = append(s.gets, tok+" "+name)
			s.mu.Unlock()
			if tok == "tok-mallory" || !strings.HasPrefix(tok, "tok-") || s7Name(strings.TrimPrefix(tok, "tok-")) != name {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,` +
					`"message":"configmaps \"` + name + `\" is forbidden: User cannot get resource"}`))
				return
			}
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"` + name +
				`","namespace":"` + s7NS + `"},"data":{"owner":"` + strings.TrimPrefix(tok, "tok-") + `"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func s7Widget() *Widget {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Panel",
		"metadata":   map[string]any{"name": "dashboard", "namespace": s7WNS},
		"spec": map[string]any{
			"identityContext": []any{"username"},
			"apiRef":          map[string]any{"name": "layout", "namespace": s7WNS},
			"widgetData":      map[string]any{},
			"widgetDataTemplate": []any{
				map[string]any{"forPath": ".owner", "expression": "${ .layout.data.owner }"},
				map[string]any{"forPath": ".layoutName", "expression": "${ .layout.metadata.name }"},
			},
		},
	}}
}

// s7Resolve resolves the widget as `user` (token tok-<user>) with the given
// client-sent extras and returns status.widgetData.
func s7Resolve(t *testing.T, srv *s7Server, user string, extras map[string]any) map[string]any {
	t.Helper()
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: user, Groups: []string{"devs"}}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srv.URL, Token: "tok-" + user}))
	obj, _ := Resolve(ctx, ResolveOptions{
		In: s7Widget(), Extras: extras, RC: &rest.Config{Host: srv.URL}, AuthnNS: s7AuthnNS,
	})
	if obj == nil {
		t.Fatal("no widget object")
	}
	wd, _, _ := unstructured.NestedMap(obj.Object, "status", "widgetData")
	return wd
}

func s7Setup(t *testing.T) *s7Server {
	t.Helper()
	prev := xenv.TestMode()
	xenv.SetTestMode(true)
	t.Cleanup(func() { xenv.SetTestMode(prev) })
	t.Cleanup(api.SetFailureLogResidentForTest(func(string) bool { return true }))
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	srv := newS7Server(t)
	// The caller's own clientconfig secret is the credential the stage is
	// dialled with: one per user, token tok-<user>.
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	by := map[string]*corev1.Secret{}
	for _, u := range []string{"alice", "bob", "mallory"} {
		name := kubeutil.MakeDNS1123Compatible(u) + "-clientconfig"
		by[name] = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: s7AuthnNS, Name: name,
				Annotations: map[string]string{endpoints.UsernameAnnotation: u}},
			Data: map[string][]byte{"server-url": []byte(srv.URL), "token": []byte("tok-" + u)},
		}
	}
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: by})
	cache.ForceSecretsCacheReadyForTest(s7AuthnNS)
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	return srv
}

func TestS7_PathUsesInjectedUsername_NotClientExtras(t *testing.T) {
	srv := s7Setup(t)
	wd := s7Resolve(t, srv, "alice", map[string]any{"username": "bob"}) // a forged ?extras=username

	if wd["layoutName"] != s7Name("alice") || wd["owner"] != "alice" {
		t.Fatalf("widgetData = %#v, want alice's own ConfigMap %s", wd, s7Name("alice"))
	}
	got := srv.cmGets()
	if len(got) == 0 {
		t.Fatal("no ConfigMap GET reached the apiserver")
	}
	for _, g := range got {
		if g != "tok-alice "+s7Name("alice") {
			t.Fatalf("the apiserver saw %q; only the caller's token on the caller's own name is allowed (all: %v)", g, got)
		}
		if strings.Contains(g, s7Name("bob")) {
			t.Fatalf("the forged client username reached the path: %q", g)
		}
	}
}

func TestS7_TwoUsersReachTwoNames(t *testing.T) {
	srv := s7Setup(t)
	a := s7Resolve(t, srv, "alice", nil)
	b := s7Resolve(t, srv, "bob", nil)
	if a["layoutName"] == b["layoutName"] || a["layoutName"] != s7Name("alice") || b["layoutName"] != s7Name("bob") {
		t.Fatalf("alice=%v bob=%v: each user must reach only their own name", a, b)
	}
}

// The username is a lookup key, not an authorization: the GET is dialled as the
// caller, so a caller RBAC grants nothing gets the apiserver's 403 and no
// ConfigMap data, even while forging another user's name in ?extras.
func TestS7_CallerWithoutGrantGets403_NoOtherUsersData(t *testing.T) {
	srv := s7Setup(t)
	wd := s7Resolve(t, srv, "mallory", map[string]any{"username": "alice"})
	if wd["owner"] != nil || wd["layoutName"] != nil {
		t.Fatalf("a caller the apiserver refused was served data: %#v", wd)
	}
	got := srv.cmGets()
	if len(got) == 0 {
		t.Fatal("no ConfigMap GET reached the apiserver")
	}
	for _, g := range got {
		if g != "tok-mallory "+s7Name("mallory") {
			t.Fatalf("the GET must carry the caller's own token on the caller's own name, got %q", g)
		}
	}
}
