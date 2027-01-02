//go:build !(js && wasm)

package main

// main_call_no_store_test.go — every answer of /call, /list and /export
// carries `Cache-Control: no-store`, whatever its status and wherever it comes
// from.
//
// All requests go through the route table that main mounts
// (mountCallerIdentityRoutes) and the handler that the pod serves
// (newServerHandler), with a real token and the real sign-in check:
//
//   - EveryStatus: each route of /call, answered 200, 400, 401, 403, 404 and
//     500. The 400 and the 401 are snowplow's own, the others are what the
//     apiserver of the test said.
//   - AnswerFromTheStore: a RESTAction's answer that snowplow had stored, the
//     first answer that filled the store, the refusal (403) for somebody who
//     may not read that RESTAction, and the 404 for one that is not there.
//   - ListAndExport: the same for GET /list and for GET and POST /export, with
//     each status that they give in these cases.
//   - ExportCutOff: an export whose connection breaks in the middle.
//   - ExportTooLong: an export that ends at the bound of rows and says so.
//   - TheTableIsWhatMainMounts: the list of routes in these tests is main's, so
//     that a new route under /call, /list or /export cannot be left out unnoticed.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/server/use"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	idynamic "github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/rbac"
)

const (
	noStoreAuthnNS = "krateo-system"
	noStoreReader  = "nsreader" // may read the RESTAction
	noStoreOther   = "nsother"  // may not
	noStoreBroken  = "nsbroken" // gets a 500 from the apiserver, whatever is asked
	noStoreValue   = "a-value-of-the-reader"
)

// noStoreRoutes are the routes of /call, each with a body that it accepts.
var noStoreRoutes = []struct{ method, path, body string }{
	{http.MethodGet, "/call", ""},
	{http.MethodPost, "/call/read", `{"extras":{}}`},
	{http.MethodPost, "/call", noStoreObject},
	{http.MethodPut, "/call", noStoreObject},
	{http.MethodPatch, "/call", noStoreObject},
	{http.MethodDelete, "/call", ""},
	{http.MethodPost, "/call/dry-run", noStoreObject},
	{http.MethodPut, "/call/dry-run", noStoreObject},
	{http.MethodPatch, "/call/dry-run", noStoreObject},
}

// noStoreExports are the routes of /export, each with a body that it accepts.
var noStoreExports = []struct{ method, path, body string }{
	{http.MethodGet, "/export", ""},
	{http.MethodPost, "/export", `{"extras":{}}`},
}

const noStoreObject = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"cm"}}`

// noStoreServer builds what the pod serves for these routes and returns a
// function that sends one request to it, as user (nobody when empty).
func noStoreServer(t *testing.T) func(user, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	serve := noStoreServerTo(t)
	return func(user, method, target, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		serve(rec, user, method, target, body)
		return rec
	}
}

// noStoreServerTo is noStoreServer for an answer that goes to a writer of the
// test's own.
func noStoreServerTo(t *testing.T) func(w http.ResponseWriter, user, method, target, body string) {
	t.Helper()
	return noStoreServerOn(t, use.NewChain(), func(*http.Request) {})
}

// noStoreServerOn is noStoreServerTo with the middleware that every route starts
// from, and seen is told of each request that reaches the apiserver.
func noStoreServerOn(t *testing.T, chain use.Chain, seen func(*http.Request)) func(w http.ResponseWriter, user, method, target, body string) {
	t.Helper()
	for k, v := range map[string]string{
		"CACHE_ENABLED": "true", "RESOLVED_CACHE_ENABLED": "true", "TEST_MODE": "true",
		"AUTHN_NAMESPACE": noStoreAuthnNS, "CLIENT_MAX_RETRIES": "0",
		"KUBERNETES_SERVICE_HOST": "", "KUBERNETES_SERVICE_PORT": "",
	} {
		t.Setenv(k, v)
	}
	for _, reset := range []func(){
		cache.ResetRouteScopeRegistryForTest, cache.ResetSecretsSnapshotForTest, cache.ResetSecretsInformerForTest,
		cache.ResetResolvedCacheForTest, cache.ResetDepsForTest, cache.ResetBindingsByGVRIndexForTest,
		cache.ResetRBACSubGenForTest, idynamic.ResetServiceAccountRESTConfigForTest, rbac.ResetAuthzMemoForTest,
	} {
		reset()
		t.Cleanup(reset)
	}

	// The apiserver, as each person sees it. A namespace sNNN is answered with
	// status NNN. In pub it asks for the right first and looks for the object
	// after that, as a real one does: snowplow serves a stored object only to
	// who may read it and leaves everybody else's answer to the apiserver.
	// It says which kinds it knows. Anything else, the re-read of a person's
	// Secret included, is not there.
	apiserver := func(user string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			seen(r)
			noStoreAPIServer(user, w, r)
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	saURL := apiserver("")
	t.Cleanup(credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) {
		return &rest.Config{Host: saURL, BearerToken: "sa"}, nil
	}))

	noStoreWatch(t)

	var secrets []runtime.Object
	tokens := map[string]string{}
	for _, user := range []string{noStoreReader, noStoreOther, noStoreBroken} {
		secrets = append(secrets, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: noStoreAuthnNS, Name: user + "-clientconfig",
				Annotations: map[string]string{endpoints.UsernameAnnotation: user}},
			Data: map[string][]byte{"server-url": []byte(apiserver(user)), "token": []byte("tok-" + user)},
		})
		tok, err := jwtutil.CreateToken(jwtutil.CreateTokenOptions{
			Username: user, Groups: []string{"devs"}, Duration: time.Hour,
			KeyID: debugAuthTestKeyID, PrivateKey: debugAuthTestPrivateKey,
		})
		if err != nil {
			t.Fatal(err)
		}
		tokens[user] = tok
	}
	t.Cleanup(cache.SetSecretsClientForTest(fake.NewSimpleClientset(secrets...)))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := cache.StartSecretsInformer(ctx, nil, noStoreAuthnNS); err != nil {
		t.Fatalf("SETUP: StartSecretsInformer: %v", err)
	}

	mux := http.NewServeMux()
	mountCallerIdentityRoutes(newRouteTable(mux), chain, debugAuthTestKeys, noStoreAuthnNS, nil)
	served := newServerHandler(mux)
	return func(w http.ResponseWriter, user, method, target, body string) {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if user != "" {
			req.Header.Set("Authorization", "Bearer "+tokens[user])
		}
		served.ServeHTTP(w, req)
	}
}

// noStoreKinds is how the apiserver says which kinds it knows. snowplow asks
// this before it reads a RESTAction from the apiserver.
var noStoreKinds = map[string]string{
	"/api": `{"kind":"APIVersions","versions":["v1"]}`,
	"/api/v1": `{"kind":"APIResourceList","groupVersion":"v1","resources":[
		{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list"],"categories":["nostore"]}]}`,
	"/apis": `{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"templates.krateo.io",
		"versions":[{"groupVersion":"templates.krateo.io/v1","version":"v1"}],
		"preferredVersion":{"groupVersion":"templates.krateo.io/v1","version":"v1"}},{"name":"widgets.templates.krateo.io",
		"versions":[{"groupVersion":"widgets.templates.krateo.io/v1beta1","version":"v1beta1"}],
		"preferredVersion":{"groupVersion":"widgets.templates.krateo.io/v1beta1","version":"v1beta1"}}]}`,
	"/apis/templates.krateo.io/v1": `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"templates.krateo.io/v1","resources":[
		{"name":"restactions","singularName":"restaction","namespaced":true,"kind":"RESTAction","verbs":["get","list"]}]}`,
	"/apis/widgets.templates.krateo.io/v1beta1": `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"widgets.templates.krateo.io/v1beta1","resources":[
		{"name":"buttons","singularName":"button","namespaced":true,"kind":"Button","verbs":["get","list"]}]}`,
}

// noStoreAPIServer answers one request of user's.
func noStoreAPIServer(user string, w http.ResponseWriter, r *http.Request) {
	code, body := http.StatusNotFound, noStoreObject
	if seg := strings.Split(r.URL.Path, "/"); slices.Contains(seg, "namespaces") {
		ns := seg[slices.Index(seg, "namespaces")+1]
		if n, err := strconv.Atoi(strings.TrimPrefix(ns, "s")); err == nil {
			code = n
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/configmaps") {
				body = `{"apiVersion":"v1","kind":"ConfigMapList","metadata":{"resourceVersion":"1"},"items":[` + noStoreObject + `]}`
			}
		} else if ns == "long" { // every page is full, and no two are the same
			code, body = http.StatusOK, noStoreFullPage(r.URL.Query())
		} else if ns == "pub" && user != noStoreReader {
			code = http.StatusForbidden
		}
	} else if kinds, ok := noStoreKinds[r.URL.Path]; ok {
		code, body = http.StatusOK, kinds
	}
	if user == noStoreBroken {
		code = http.StatusInternalServerError
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if code == http.StatusOK {
		_, _ = w.Write([]byte(body))
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "code": code,
		"reason": strings.ReplaceAll(http.StatusText(code), " ", ""), "message": "test"})
}

// noStoreFullPage is a page with as many rows as were asked for.
func noStoreFullPage(q url.Values) string {
	n, _ := strconv.Atoi(q.Get("perPage"))
	rows := make([]string, n)
	for i := range rows {
		rows[i] = fmt.Sprintf(`{"row":"%s-%d"}`, q.Get("page"), i)
	}
	return `{"items":[` + strings.Join(rows, ",") + `]}`
}

// noStoreWatch puts a RESTAction with one stage, the ConfigMap which that
// stage reads, and the rights of the reader into snowplow's memory.
func noStoreWatch(t *testing.T) {
	t.Helper()
	const rbacGroup = "rbac.authorization.k8s.io"
	ras := schema.GroupVersionResource{Group: "templates.krateo.io", Version: "v1", Resource: "restactions"}
	cms := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	kinds := map[schema.GroupVersionResource]string{
		ras: "RESTActionList", cms: "ConfigMapList",
		{Group: rbacGroup, Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
		{Group: rbacGroup, Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
		{Group: rbacGroup, Version: "v1", Resource: "roles"}:               "RoleList",
		{Group: rbacGroup, Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
	}
	// The cluster has this kind too, but it isn't in memory until somebody asks for it.
	kinds[schema.GroupVersionResource{Group: "widgets.templates.krateo.io", Version: "v1beta1", Resource: "buttons"}] = "ButtonList"
	scheme := runtime.NewScheme()
	if err := rbacv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, kinds,
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "ns-reader"}, Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{"", ras.Group}, Resources: []string{cms.Resource, ras.Resource}, Verbs: []string{"get", "list"}}}},
		&rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: "ns-reader", UID: types.UID("uid-ns-reader")},
			Subjects:   []rbacv1.Subject{{Kind: "User", APIGroup: rbacGroup, Name: noStoreReader}},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacGroup, Kind: "ClusterRole", Name: "ns-reader"},
		},
		&unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"namespace": "pub", "name": "p"}, "data": map[string]any{"v": noStoreValue}}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "templates.krateo.io/v1",
			"kind":       "RESTAction",
			"metadata":   map[string]any{"namespace": "pub", "name": "ra"},
			"spec":       map[string]any{"api": []any{map[string]any{"name": "one", "path": "/api/v1/namespaces/pub/configmaps/p"}}},
		}},
	)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rw, err := cache.NewResourceWatcher(ctx, dyn)
	if err != nil {
		t.Fatalf("SETUP: NewResourceWatcher: %v", err)
	}
	prev := cache.Global()
	t.Cleanup(func() {
		rw.Stop()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
	})
	if err := rw.WaitForCacheSync(ctx, 30*time.Second); err != nil {
		t.Fatalf("SETUP: WaitForCacheSync: %v", err)
	}
	for _, gvr := range []schema.GroupVersionResource{ras, cms} {
		if _, synced := rw.EnsureResourceType(gvr); synced != nil {
			select {
			case <-synced:
			case <-time.After(30 * time.Second):
				t.Fatalf("SETUP: %s did not sync", gvr.Resource)
			}
		}
	}
	rw.WaitQuietForTest(t)
	cache.RebuildRBACSnapshotForTest(rw)
	cache.SetGlobal(rw)
}

// noStoreCheck fails unless the answer has the status that the case is about
// and exactly the one header.
func noStoreCheck(t *testing.T, what string, rec *httptest.ResponseRecorder, code int) {
	t.Helper()
	if rec.Code != code {
		t.Fatalf("SETUP: %s: answered %d, this case is about %d: %.300s", what, rec.Code, code, rec.Body.String())
	}
	// Result holds the headers as they were sent, not what was set too late.
	if got := rec.Result().Header.Values("Cache-Control"); !slices.Equal(got, []string{"no-store"}) {
		t.Errorf("RED: %s: a %d with Cache-Control %q, want no-store: a browser may keep this answer", what, code, got)
	}
}

func TestCallNoStore_EveryStatus(t *testing.T) {
	send := noStoreServer(t)
	for _, rt := range noStoreRoutes {
		name := rt.method + strings.ReplaceAll(rt.path, "/", "_")
		for _, code := range []int{200, 400, 401, 403, 404, 500} {
			t.Run(fmt.Sprintf("%s/%d", name, code), func(t *testing.T) {
				user := noStoreReader
				target := fmt.Sprintf("%s?apiVersion=v1&resource=configmaps&namespace=s%d&name=cm", rt.path, code)
				switch code {
				case http.StatusBadRequest: // it doesn't say which kind of object
					target = rt.path + "?namespace=s200&name=cm"
				case http.StatusUnauthorized:
					user = ""
				}
				noStoreCheck(t, rt.method+" "+rt.path, send(user, rt.method, target, rt.body), code)
			})
		}
	}
}

func TestCallNoStore_AnswerFromTheStore(t *testing.T) {
	send := noStoreServer(t)
	const target = "?apiVersion=templates.krateo.io/v1&resource=restactions&namespace=pub&name=ra"
	first := send(noStoreReader, http.MethodGet, "/call"+target, "")
	if out := first.Header().Get(dispatchers.ServeOutcomeHeader); out != "cold" || !strings.Contains(first.Body.String(), noStoreValue) {
		t.Fatalf("SETUP: the first answer is %q and must be a computed one with the reader's value: %d %.300s", out, first.Code, first.Body.String())
	}
	noStoreCheck(t, "the answer that fills the store", first, http.StatusOK)
	for _, rt := range noStoreRoutes[:2] { // the two reads share the stored answer
		rec := send(noStoreReader, rt.method, rt.path+target, rt.body)
		if out := rec.Header().Get(dispatchers.ServeOutcomeHeader); out != "fresh" || rec.Body.String() != first.Body.String() {
			t.Fatalf("SETUP: %s %s: the answer is %q and must be the stored one: %d %.300s", rt.method, rt.path, out, rec.Code, rec.Body.String())
		}
		noStoreCheck(t, "the stored answer, "+rt.method+" "+rt.path, rec, http.StatusOK)
		noStoreCheck(t, "the refusal, "+rt.method+" "+rt.path, send(noStoreOther, rt.method, rt.path+target, rt.body), http.StatusForbidden)
		noStoreCheck(t, "one that is not there, "+rt.method+" "+rt.path, send(noStoreReader, rt.method, rt.path+target+"-gone", rt.body), http.StatusNotFound)
	}
}

func TestCallNoStore_ListAndExport(t *testing.T) {
	send := noStoreServer(t)
	check := func(method, path, user, query, body string, code int) {
		t.Run(fmt.Sprintf("%s_%s/%d", method, strings.TrimPrefix(path, "/"), code), func(t *testing.T) {
			noStoreCheck(t, method+" "+path, send(user, method, path+query, body), code)
		})
	}
	check(http.MethodGet, "/list", noStoreReader, "?category=nostore&ns=s200", "", http.StatusOK)
	check(http.MethodGet, "/list", noStoreReader, "?ns=s200", "", http.StatusBadRequest) // no category
	check(http.MethodGet, "/list", "", "?category=nostore&ns=s200", "", http.StatusUnauthorized)
	check(http.MethodGet, "/list", noStoreReader, "?category=nostore&ns=s403", "", http.StatusForbidden)
	check(http.MethodGet, "/list", noStoreBroken, "?category=nostore&ns=s200", "", http.StatusInternalServerError)
	for _, rt := range noStoreExports {
		for _, code := range []int{200, 400, 401, 403, 404, 500} {
			user := noStoreReader
			query := fmt.Sprintf("?apiVersion=v1&resource=configmaps&namespace=s%d&name=cm&page=1&perPage=5&format=json", code)
			switch code {
			case http.StatusBadRequest: // a format that there is not
				query = "?apiVersion=v1&resource=configmaps&namespace=s200&name=cm&format=xml"
			case http.StatusUnauthorized:
				user = ""
			}
			check(rt.method, rt.path, user, query, rt.body, code)
		}
	}
}

// noStoreCut takes the first bytes of an answer and then breaks, as a
// connection that is lost in the middle does.
type noStoreCut struct{ rec *httptest.ResponseRecorder }

func (w noStoreCut) Header() http.Header  { return w.rec.Header() }
func (w noStoreCut) WriteHeader(code int) { w.rec.WriteHeader(code) }
func (w noStoreCut) Write(p []byte) (int, error) {
	if len(p) > 5 {
		p = p[:5]
	}
	n, _ := w.rec.Write(p)
	return n, errors.New("connection reset by peer")
}

func TestCallNoStore_ExportCutOff(t *testing.T) {
	serve := noStoreServerTo(t)
	for _, rt := range noStoreExports {
		for _, format := range []string{"csv", "json", "pdf"} {
			w := noStoreCut{httptest.NewRecorder()}
			serve(w, noStoreReader, rt.method, rt.path+"?apiVersion=v1&resource=configmaps&namespace=s200&name=cm&page=1&perPage=5&format="+format, rt.body)
			if w.rec.Body.Len() != 5 {
				t.Fatalf("SETUP: %s %s as %s: %d bytes arrived, this case is about an answer cut off after 5", rt.method, rt.path, format, w.rec.Body.Len())
			}
			noStoreCheck(t, rt.method+" "+rt.path+" as "+format+", cut off", w.rec, http.StatusOK)
		}
	}
}

func TestCallNoStore_ExportTooLong(t *testing.T) {
	send := noStoreServer(t)
	for _, rt := range noStoreExports {
		rec := send(noStoreReader, rt.method, rt.path+"?apiVersion=v1&resource=configmaps&namespace=long&name=cm&format=json", rt.body)
		if rec.Header().Get("X-Export-Truncated") != "true" {
			t.Fatalf("SETUP: %s %s: the export must end at the bound of rows: %d %.300s", rt.method, rt.path, rec.Code, rec.Body.String())
		}
		noStoreCheck(t, rt.method+" "+rt.path+", ended at the bound", rec, http.StatusOK)
	}
}

func TestCallNoStore_TheTableIsWhatMainMounts(t *testing.T) {
	cache.ResetRouteScopeRegistryForTest()
	t.Cleanup(cache.ResetRouteScopeRegistryForTest)
	r := newSpecRouteRecorder()
	mountAsMain(r, nil)
	var mounted []string
	listed := []string{"GET /list"}
	for _, p := range r.patterns {
		_, path, _ := strings.Cut(p, " ")
		for _, own := range []string{"/call", "/list", "/export"} {
			if path == own || strings.HasPrefix(path, own+"/") {
				mounted = append(mounted, p)
			}
		}
	}
	for _, rt := range slices.Concat(noStoreRoutes, noStoreExports) {
		listed = append(listed, rt.method+" "+rt.path)
	}
	slices.Sort(mounted)
	slices.Sort(listed)
	if !slices.Equal(mounted, listed) {
		t.Fatalf("RED: main mounts %v under /call, /list and /export, these tests cover %v", mounted, listed)
	}
}
