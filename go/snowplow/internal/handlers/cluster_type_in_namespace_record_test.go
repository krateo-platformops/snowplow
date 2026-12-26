package handlers_test

// cluster_type_in_namespace_record_test.go — a write that names a ClusterRole or
// a ClusterRoleBinding and a namespace. There is no such object, so its record,
// which names that namespace, says nothing of the cluster-wide object of the same
// name that the process holds in memory: only what the request itself asked for.

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"github.com/krateo-platformops/snowplow/internal/testsupport/auditcheck"
	"github.com/krateo-platformops/snowplow/internal/testsupport/fakewatch"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

const (
	misplacedAuthnNS = "krateo-system"
	misplacedUser    = "alice"
	// misplacedHeld is in every value of the objects in memory, and in nothing a
	// request says.
	misplacedHeld = "okapi"
)

var misplacedCaller = jwtutil.UserInfo{Username: misplacedUser, Groups: []string{"devs"}, Principal: jwtutil.PrincipalHuman}

// misplacedMemory fills the process's RBAC watch with a ClusterRole and a
// ClusterRoleBinding called "grant", and has the records read it as main does.
func misplacedMemory(t *testing.T) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	cache.ResetRBACSubGenForTest()
	t.Cleanup(cache.ResetRBACSubGenForTest)
	cache.ResetBindingsByGVRIndexForTest()
	t.Cleanup(cache.ResetBindingsByGVRIndexForTest)
	// A stage at an RBAC path puts the RBAC group in the process's set of groups that a
	// stage has reached. main builds its one watcher before any stage runs; a watcher
	// that is built when the group is in the set never starts its RBAC informers. So the
	// set is empty here, and again for the test that builds the next one.
	cache.ResetNavigationDiscoveredGroupsForTest()
	t.Cleanup(cache.ResetNavigationDiscoveredGroupsForTest)
	sch := runtime.NewScheme()
	if err := rbacv1.AddToScheme(sch); err != nil {
		t.Fatal(err)
	}
	kinds := map[schema.GroupVersionResource]string{}
	for resource, kind := range map[string]string{"roles": "Role", "rolebindings": "RoleBinding", "clusterroles": "ClusterRole", "clusterrolebindings": "ClusterRoleBinding"} {
		kinds[rbacv1.SchemeGroupVersion.WithResource(resource)] = kind + "List"
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(sch, kinds,
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "grant", UID: "uid-clusterroles"},
			Rules: []rbacv1.PolicyRule{{Verbs: []string{"get"}, APIGroups: []string{""}, Resources: []string{misplacedHeld}}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "grant", UID: "uid-clusterrolebindings"},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: misplacedHeld + "-role"},
			Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "Group", Name: misplacedHeld + "-group"}}})
	watches := fakewatch.Install(dyn)
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil || rw == nil {
		t.Fatalf("SETUP: NewResourceWatcher: %v, %v", rw, err)
	}
	t.Cleanup(rw.Stop)
	if err := rw.WaitForCacheSync(context.Background(), 10*time.Second); err != nil {
		t.Fatalf("SETUP: WaitForCacheSync: %v", err)
	}
	if err := watches.WaitFor(time.Minute, "roles", "rolebindings", "clusterroles", "clusterrolebindings"); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	if err := rw.WaitRBACQuiescentForTest(time.Minute); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	prev := cache.Global()
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(prev) })
	audit.SetBindingReader(handlers.CachedBinding)
	audit.SetRoleReader(handlers.CachedRole)
	audit.SetScopeReader(func(gvr schema.GroupVersionResource) (bool, bool) {
		return !strings.HasPrefix(gvr.Resource, "cluster"), true
	})
	t.Cleanup(func() { audit.SetBindingReader(nil); audit.SetRoleReader(nil); audit.SetScopeReader(nil) })
}

// misplacedAPI answers every write with code, and notes the paths of the writes. A
// 200 is of the object in memory, by its uid, whatever the path says.
type misplacedAPI struct {
	mu    sync.Mutex
	code  int
	paths []string
}

func (a *misplacedAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	a.mu.Lock()
	if r.Method != http.MethodGet {
		a.paths = append(a.paths, r.URL.Path)
	}
	code := a.code
	a.mu.Unlock()
	uid := "uid-clusterroles"
	if strings.Contains(r.URL.Path, "/clusterrolebindings") {
		uid = "uid-clusterrolebindings"
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	switch {
	case code != http.StatusOK:
		_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","code":%d}`, code)
	case r.Method == http.MethodDelete:
		_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Success","details":{"name":"grant","uid":%q}}`, uid)
	default:
		_, _ = io.WriteString(w, strings.Replace(string(body), `"metadata":{`, `"metadata":{"uid":"`+uid+`",`, 1))
	}
}

func (a *misplacedAPI) answer(code int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.code, a.paths = code, nil
}

func (a *misplacedAPI) sent() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.paths)
}

type misplacedWrite struct{ resource, namespace, method, contentType, body string }

func newMisplacedWrite(resource, method string) misplacedWrite {
	w := misplacedWrite{resource: resource, method: method, contentType: "application/json",
		body: `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRoleBinding","metadata":{"name":"grant"},` +
			`"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"asked-role"},` +
			`"subjects":[{"apiGroup":"rbac.authorization.k8s.io","kind":"User","name":"asked-person"}]}`}
	if resource == "clusterroles" {
		w.body = `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRole","metadata":{"name":"grant"},` +
			`"rules":[{"verbs":["list"],"apiGroups":[""],"resources":["asked"]}]}`
	}
	switch method {
	case http.MethodPatch:
		w.contentType = "application/merge-patch+json"
	case http.MethodDelete:
		w.contentType, w.body = "", ""
	}
	return w
}

func (w misplacedWrite) path() string {
	path := "/apis/rbac.authorization.k8s.io/v1/"
	if w.namespace != "" {
		path += "namespaces/" + w.namespace + "/"
	}
	path += w.resource
	if w.method != http.MethodPost {
		path += "/grant"
	}
	return path
}

// byCall serves w by h behind the route's record. withCredential false is a
// caller whose own credential is not in the context: h refuses the write after it
// has read the body.
func (w misplacedWrite) byCall(route audit.Route, h http.Handler, path, apiURL string, withCredential bool) {
	target := path + "?apiVersion=rbac.authorization.k8s.io/v1&resource=" + w.resource + "&name=grant"
	if w.namespace != "" {
		target += "&namespace=" + w.namespace
	}
	req := httptest.NewRequest(w.method, target, strings.NewReader(w.body))
	if w.contentType != "" {
		req.Header.Set("Content-Type", w.contentType)
	}
	caller := http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		ctx := xcontext.BuildContext(r.Context(), xcontext.WithAccessToken("test-token"), xcontext.WithUserInfo(misplacedCaller))
		if withCredential {
			ctx = xcontext.BuildContext(ctx, xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: apiURL}))
		}
		audit.SetCaller(ctx, jwtutil.KrateoClaims{UserInfo: misplacedCaller})
		h.ServeHTTP(rw, r.WithContext(ctx))
	})
	audit.OpenRecord(route)(audit.Middleware()(caller)).ServeHTTP(httptest.NewRecorder(), req)
}

// byStage makes w a stage of a RESTAction.
func (w misplacedWrite) byStage(apiURL, query string, mark func(context.Context) context.Context) {
	stage := &templates.API{Name: "write", Path: w.path() + query, Verb: ptr.To(w.method), ContinueOnError: ptr.To(true), ErrorKey: ptr.To("writeErr")}
	if w.body != "" {
		stage.Payload = ptr.To(w.body)
		stage.Headers = []string{"Content-Type: " + w.contentType}
	}
	audit.Middleware()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx := xcontext.BuildContext(r.Context(), xcontext.WithUserInfo(misplacedCaller))
		if mark != nil {
			ctx = mark(ctx)
		}
		_ = api.Resolve(ctx, api.ResolveOptions{RC: &rest.Config{Host: apiURL}, AuthnNS: misplacedAuthnNS, Items: []*templates.API{stage},
			RESTActionNamespace: misplacedAuthnNS, RESTActionName: "grants"})
	})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/call?resource=restactions", nil))
}

// misplacedWay is one of the ways a write gets its record.
type misplacedWay struct {
	name   string
	do     func(misplacedWrite)
	sent   bool // it reaches the API server
	dryRun bool
	unread bool // refused before the body was read
	noDel  bool // the route has no DELETE
}

// record is the one record of write, and the texts of all it holds.
func (way misplacedWay) record(t *testing.T, upstream *misplacedAPI, write misplacedWrite, code int) (map[string]string, string) {
	t.Helper()
	upstream.answer(code)
	rec := audittest.NewRecorder(t)
	audit.SetDefault(audit.New(rec.Logger(audit.Scope)))
	defer audit.SetDefault(nil)
	way.do(write)
	var paths []string
	if way.sent {
		paths = []string{write.path()}
	}
	if got := upstream.sent(); !slices.Equal(got, paths) {
		t.Fatalf("SETUP: the API server was sent %q, want %q", got, paths)
	}
	recs := rec.Records()
	if len(recs) != 1 {
		t.Fatalf("RED: %d records, want 1", len(recs))
	}
	attrs := audittest.Attributes(recs[0])
	if bad := auditcheck.Violations(attrs); len(bad) > 0 {
		t.Errorf("RED: the record does not conform: %v", bad)
	}
	a, all := map[string]string{}, recs[0].Body().AsString()
	for _, kv := range attrs {
		a[string(kv.Key)] = kv.Value.Emit()
		all += "\n" + string(kv.Key) + "=" + kv.Value.Emit()
	}
	if a["krateo.audit.dry_run"] != fmt.Sprint(way.dryRun) {
		t.Errorf("SETUP: dry_run is %q, want %t", a["krateo.audit.dry_run"], way.dryRun)
	}
	if a[krateoaudit.KeyNamespace] != write.namespace || a[krateoaudit.KeyObjectResource] != write.resource {
		t.Errorf("SETUP: the record names %q in %q, want %q in %q", a[krateoaudit.KeyObjectResource], a[krateoaudit.KeyNamespace], write.resource, write.namespace)
	}
	return a, all
}

func TestRecord_AClusterWideTypeInANamespace(t *testing.T) {
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	prev := xenv.TestMode()
	xenv.SetTestMode(true)
	t.Cleanup(func() { xenv.SetTestMode(prev) })
	misplacedMemory(t)
	upstream := &misplacedAPI{code: http.StatusForbidden}
	srv := httptest.NewServer(upstream)
	t.Cleanup(srv.Close)

	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	own := credsecret.SessionNames(misplacedUser)[0]
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		own: {ObjectMeta: metav1.ObjectMeta{Namespace: misplacedAuthnNS, Name: own, Annotations: map[string]string{endpoints.UsernameAnnotation: misplacedUser}},
			Data: map[string][]byte{"server-url": []byte(srv.URL), "token": []byte("tok")}},
	}})
	cache.ForceSecretsCacheReadyForTest(misplacedAuthnNS)

	scope := func(schema.GroupVersionResource) (bool, error) { return false, nil } // cluster-wide
	call, dryRun := handlers.CallWithScopeResolver(scope), handlers.CallDryRunWithScopeResolver(scope)
	refusedLogin := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		audit.DenyRoute(r.Context(), audit.DenialSessionCredentialMissing)
		w.WriteHeader(http.StatusUnauthorized)
	})

	for _, way := range []misplacedWay{
		{name: "call", sent: true, do: func(w misplacedWrite) { w.byCall(handlers.CallRoute(), call, "/call", srv.URL, true) }},
		{name: "call, a dry run", sent: true, dryRun: true, noDel: true, do: func(w misplacedWrite) {
			w.byCall(handlers.CallDryRunRoute(), dryRun, "/call/dry-run", srv.URL, true)
		}},
		{name: "call, refused by snowplow", do: func(w misplacedWrite) { w.byCall(handlers.CallRoute(), call, "/call", srv.URL, false) }},
		{name: "call, refused at the login", unread: true, do: func(w misplacedWrite) {
			w.byCall(handlers.CallRoute(), refusedLogin, "/call", srv.URL, false)
		}},
		{name: "stage", sent: true, do: func(w misplacedWrite) { w.byStage(srv.URL, "", nil) }},
		{name: "stage, a dry run", sent: true, dryRun: true, do: func(w misplacedWrite) { w.byStage(srv.URL, "?dryRun=All", nil) }},
		{name: "stage, not sent", do: func(w misplacedWrite) { w.byStage(srv.URL, "", cache.WithInert) }},
	} {
		for _, resource := range []string{"clusterrolebindings", "clusterroles"} {
			binding := resource == "clusterrolebindings"
			for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
				if way.noDel && method == http.MethodDelete {
					continue
				}
				// Kubernetes answers 403 or 404. The 200 is the control's own answer, so
				// that only the namespace differs between the two.
				codes := []int{http.StatusForbidden}
				if way.sent {
					codes = append(codes, http.StatusNotFound)
					if method != http.MethodPost {
						codes = append(codes, http.StatusOK)
					}
				}
				for _, code := range codes {
					accepted := code == http.StatusOK
					write := newMisplacedWrite(resource, method)

					t.Run(fmt.Sprintf("%s, %s %s, %d, in a namespace", way.name, method, resource, code), func(t *testing.T) {
						write := write
						write.namespace = "team-b"
						got, all := way.record(t, upstream, write, code)
						if strings.Contains(all, misplacedHeld) {
							t.Errorf("RED: the record in team-b has a value of the cluster-wide object:\n%s", all)
						}
						want, marked := map[string]string{}, []string{"access_role", "access_recipients"}
						if !binding {
							marked = []string{"access_rules_added", "access_rules_removed"}
						}
						switch {
						case way.unread || method == http.MethodDelete:
						case binding:
							want = map[string]string{"access.basis": "requested", "access.role_name": "asked-role",
								"access.recipients": `["User/asked-person"]`, "affected_user.name": "asked-person"}
							marked = nil
							if accepted {
								want["access.basis"], marked = "result", []string{"access_recipients_before"}
							}
						case method == http.MethodPost:
							want = map[string]string{"access.basis": "requested", "access.rules_added": `["list /asked"]`, "access.rules_removed": `[]`}
							marked = nil
						}
						have := map[string]string{}
						for _, k := range []string{"access.basis", "access.role_name", "access.recipients", "access.recipients_before",
							"access.rules_added", "access.rules_removed", "affected_user.name"} {
							if v, ok := got["krateo.audit."+k]; ok {
								have[k] = v
							}
						}
						if !maps.Equal(have, want) {
							t.Errorf("RED: the record says %v, want %v", have, want)
						}
						incomplete := strings.Split(got["krateo.audit.incomplete"], ",")
						for _, m := range marked {
							if !slices.Contains(incomplete, m) {
								t.Errorf("RED: %s is not marked: %q", m, incomplete)
							}
						}
					})

					// The control: the same write without the namespace shows what is in
					// memory. There is none where no record says what was before: a create, a
					// delete answered 404, an update of a binding that was not accepted. Nor
					// at the login, where the route has to ask the cluster for the scope.
					key, value := "access.rules_removed", `["get /`+misplacedHeld+`"]`
					if binding {
						key, value = "access.recipients_before", `["Group/`+misplacedHeld+`-group"]`
						if method == http.MethodDelete {
							key = "access.recipients"
						}
					}
					if way.unread || method == http.MethodPost || method == http.MethodDelete && code == http.StatusNotFound ||
						binding && method != http.MethodDelete && !accepted {
						continue
					}
					t.Run(fmt.Sprintf("%s, %s %s, %d, cluster-wide", way.name, method, resource, code), func(t *testing.T) {
						if got, _ := way.record(t, upstream, write, code); got["krateo.audit."+key] != value {
							t.Errorf("SETUP: %s = %q, want %q from memory", key, got["krateo.audit."+key], value)
						}
					})
				}
			}
		}
	}
}
