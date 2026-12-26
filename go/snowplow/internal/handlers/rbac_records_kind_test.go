//go:build integration
// +build integration

// rbac_records_kind_test.go — writes of roles and bindings against a REAL API
// server (this package's kind cluster), through /call, /call/dry-run and
// RESTAction stages, each made with the caller's own certificate. Every record is
// compared with what an administrator's client reads from the cluster itself
// before and after the write: which role, who had it, who has it now, and whether
// anything was stored at all.
package handlers_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/e2e"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"github.com/krateo-platformops/snowplow/internal/testsupport/auditcheck"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sdynamic "k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

const rbacAdmins, rbacReaders = "rbac-records-admins", "rbac-records-readers"

// storedBinding is a binding as the administrator's client reads it, its
// recipients as a record lists them.
type storedBinding struct{ uid, version, role, recipients string }

type rbacWorld struct {
	cfg   *envconf.Config
	cs    *kubernetes.Clientset
	calls map[bool]http.Handler // by dry run
}

func (w *rbacWorld) binding(ctx context.Context, t *testing.T, cluster bool, name string) *storedBinding {
	t.Helper()
	var meta metav1.ObjectMeta
	var ref rbacv1.RoleRef
	var subjects []rbacv1.Subject
	var err error
	if cluster {
		var b *rbacv1.ClusterRoleBinding
		if b, err = w.cs.RbacV1().ClusterRoleBindings().Get(ctx, name, metav1.GetOptions{}); err == nil {
			meta, ref, subjects = b.ObjectMeta, b.RoleRef, b.Subjects
		}
	} else {
		var b *rbacv1.RoleBinding
		if b, err = w.cs.RbacV1().RoleBindings(namespace).Get(ctx, name, metav1.GetOptions{}); err == nil {
			meta, ref, subjects = b.ObjectMeta, b.RoleRef, b.Subjects
		}
	}
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var list []string
	for _, s := range subjects {
		if s.Kind == "ServiceAccount" {
			s.Name = s.Namespace + "/" + s.Name
		}
		list = append(list, s.Kind+"/"+s.Name)
	}
	return &storedBinding{string(meta.UID), meta.ResourceVersion, ref.Kind + "/" + ref.Name, listOf(list...)}
}

func listOf(each ...string) string {
	slices.Sort(each)
	out, _ := json.Marshal(append([]string{}, slices.Compact(each)...))
	return string(out)
}

// recordsOf are the records of what do does, without the keys' prefix.
func recordsOf(t *testing.T, do func()) []map[string]string {
	t.Helper()
	rec := audittest.NewRecorder(t)
	audit.SetDefault(audit.New(rec.Logger(audit.Scope)))
	defer audit.SetDefault(nil)
	do()
	var out []map[string]string
	for _, r := range rec.Records() {
		if bad := auditcheck.Violations(audittest.Attributes(r)); len(bad) > 0 {
			t.Errorf("RED: REAL *** the record does not conform: %v", bad)
		}
		a := map[string]string{}
		for _, kv := range audittest.Attributes(r) {
			a[strings.TrimPrefix(string(kv.Key), "krateo.audit.")] = kv.Value.Emit()
		}
		out = append(out, a)
	}
	return out
}

// served is who as audit.Middleware leaves the context of a request that runs a
// RESTAction: every record names the request it was received with.
func served(who context.Context) context.Context {
	var ctx context.Context
	audit.Middleware()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { ctx = r.Context() })).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(who, http.MethodGet, "/call?resource=restactions", nil))
	return ctx
}

// copyIsCurrent waits until the process's copy is the cluster's: here the
// records are compared, not how far a watch can lag.
func copyIsCurrent(t *testing.T, name string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); !ok(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("SETUP: %s: the copy never became the cluster's", name)
		}
	}
}

// report prints one line per comparison.
func report(t *testing.T, name string, bad []string) {
	t.Helper()
	if len(bad) == 0 {
		t.Logf("REAL ok  %s", name)
		return
	}
	t.Errorf("RED: REAL *** %s: %s", name, strings.Join(bad, "; "))
}

func TestRBACRecords_Kind(t *testing.T) {
	os.Setenv("DEBUG", "0")
	t.Setenv("AUTHN_NAMESPACE", namespace)
	t.Setenv("CACHE_ENABLED", "true")
	var admin, dev context.Context
	save := func(dst *context.Context) features.Func {
		return func(ctx context.Context, _ *testing.T, _ *envconf.Config) context.Context {
			*dst = ctx
			return ctx
		}
	}
	w := &rbacWorld{}
	f := features.New("rbac-records").
		Setup(e2e.Logger("test")).
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			w.cfg = cfg
			rc := cfg.Client().RESTConfig()
			var err error
			if w.cs, err = kubernetes.NewForConfig(rc); err != nil {
				t.Fatal(err)
			}
			v, err := w.cs.Discovery().ServerVersion()
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("the API server is Kubernetes %s", v.GitVersion)
			for name, b := range map[string]struct{ role, group string }{rbacAdmins: {"cluster-admin", rbacAdmins}, rbacReaders: {"view", "devs"}} {
				if _, err := w.cs.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name},
					RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: b.role},
					Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "Group", Name: b.group}}}, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			dyn, err := k8sdynamic.NewForConfig(rc)
			if err != nil {
				t.Fatal(err)
			}
			rw, err := cache.NewResourceWatcher(context.Background(), dyn)
			if err != nil || rw == nil {
				t.Fatalf("NewResourceWatcher: %v", err)
			}
			t.Cleanup(rw.Stop)
			if err := rw.WaitForCacheSync(ctx, time.Minute); err != nil {
				t.Fatal(err)
			}
			cache.SetGlobal(rw)
			t.Cleanup(func() { cache.SetGlobal(nil) })
			audit.SetBindingReader(handlers.CachedBinding)
			audit.SetRoleReader(handlers.CachedRole)
			t.Cleanup(func() { audit.SetBindingReader(nil); audit.SetRoleReader(nil) })
			scope, err := dynamic.ScopeResolverForConfig(rc)
			if err != nil {
				t.Fatal(err)
			}
			// The scope comes from the discovery a first read leaves in memory.
			shared, err := dynamic.SharedSADiscoveryClient(rc)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := shared.Get(ctx, namespace, dynamic.Options{GVR: corev1.SchemeGroupVersion.WithResource("namespaces")}); err != nil {
				t.Fatal(err)
			}
			audit.SetScopeReader(dynamic.KnownScopeForGVR)
			t.Cleanup(func() { audit.SetScopeReader(nil) })
			w.calls = map[bool]http.Handler{false: handlers.CallWithScopeResolver(scope), true: handlers.CallDryRunWithScopeResolver(scope)}
			return ctx
		}).
		Setup(e2e.SignUp(e2e.SignUpOptions{Username: "rbacadmin", Groups: []string{rbacAdmins}, Namespace: namespace,
			JWTSignKey: signKeyPEM282(t), JWTKeyID: "test-kid-rbac-a"})).
		Setup(save(&admin)).
		Setup(e2e.SignUp(e2e.SignUpOptions{Username: "rbacdev", Groups: []string{"devs"}, Namespace: namespace,
			JWTSignKey: signKeyPEM282(t), JWTKeyID: "test-kid-rbac-d"})).
		Setup(save(&dev)).
		Assess("RoleBindings", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			w.bindings(ctx, t, admin, dev, false)
			return ctx
		}).
		Assess("ClusterRoleBindings", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			w.bindings(ctx, t, admin, dev, true)
			return ctx
		}).
		Assess("stages", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			w.stages(ctx, t, admin, dev)
			w.stageBodies(ctx, t, admin)
			return ctx
		}).
		Assess("Roles", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			w.roles(ctx, t, admin, dev, false)
			return ctx
		}).
		Assess("ClusterRoles", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			w.roles(ctx, t, admin, dev, true)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			for _, name := range []string{rbacReaders, rbacAdmins} {
				if err := w.cs.RbacV1().ClusterRoleBindings().Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
					t.Log(err)
				}
			}
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

// send makes one write as who and returns its records.
func (w *rbacWorld) send(t *testing.T, who context.Context, dryRun bool, method, contentType, query, body string) []map[string]string {
	t.Helper()
	path := "/call"
	if dryRun {
		path = "/call/dry-run"
	}
	return recordsOf(t, func() {
		var rd io.Reader
		if body != "" {
			rd = strings.NewReader(body)
		}
		req := httptest.NewRequestWithContext(who, method, path+query, rd)
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		audit.Middleware()(w.calls[dryRun]).ServeHTTP(httptest.NewRecorder(), req)
	})
}

func (w *rbacWorld) bindings(ctx context.Context, t *testing.T, admin, dev context.Context, cluster bool) {
	const (
		object = "application/json"
		merge  = "application/merge-patch+json"
		list   = "application/json-patch+json"
	)
	kind, resource, ns, scope := "RoleBinding", "rolebindings", namespace, "namespaced"
	query := "?apiVersion=rbac.authorization.k8s.io/v1&resource=rolebindings&namespace=" + ns + "&name="
	if cluster {
		kind, resource, ns, scope = "ClusterRoleBinding", "clusterrolebindings", "", "cluster"
		query = "?apiVersion=rbac.authorization.k8s.io/v1&resource=clusterrolebindings&name="
	}
	body := func(name, subjects string) string {
		return fmt.Sprintf(`{"apiVersion":"rbac.authorization.k8s.io/v1","kind":%q,"metadata":{"name":%q},"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"view"},"subjects":[%s]}`, kind, name, subjects)
	}
	const (
		person   = `{"apiGroup":"rbac.authorization.k8s.io","kind":"User","name":"person-a@example.org"}`
		nameless = `{"apiGroup":"rbac.authorization.k8s.io","kind":"User","name":""}`
		team     = `{"apiGroup":"rbac.authorization.k8s.io","kind":"Group","name":"/org/team"}`
		account  = `{"kind":"ServiceAccount","name":"default","namespace":"kube-system"}`
	)
	thePerson, theTeam := listOf("User/person-a@example.org"), listOf("Group//org/team")
	for _, c := range []struct {
		name, method, contentType string
		who                       context.Context
		dryRun                    bool
		object, body              string
		code                      int
		basis                     string // "": role and recipients are not known
		role                      string // "live" and "held": what the cluster holds after and before
		recipients                string // the same
		before                    string // the same; "" when there is none to tell
		changes                   bool   // the cluster holds something else afterwards
	}{
		{"dry run of a create", "POST", object, admin, true, "g1", body("g1", person), 201, "result", "ClusterRole/view", thePerson, "", false},
		{"create refused", "POST", object, dev, false, "g1", body("g1", person), 403, "requested", "ClusterRole/view", thePerson, "", false},
		{"create not valid", "POST", object, admin, false, "g1", body("g1", nameless+","+person), 422, "requested", "ClusterRole/view", thePerson, "", false},
		{"create", "POST", object, admin, false, "g1", body("g1", person), 201, "result", "live", "live", "", true},
		{"create of one that is there", "POST", object, admin, false, "g1", body("g1", team), 409, "requested", "ClusterRole/view", theTeam, "", false},
		{"dry run of an update", "PUT", object, admin, true, "g1", body("g1", team), 200, "result", "live", theTeam, "held", false},
		{"update refused", "PUT", object, dev, false, "g1", body("g1", team), 403, "requested", "ClusterRole/view", theTeam, "", false},
		{"update", "PUT", object, admin, false, "g1", body("g1", team+","+account), 200, "result", "live", "live", "held", true},
		{"update to another role, which cannot be", "PUT", object, admin, false, "g1", strings.Replace(body("g1", team), `"view"`, `"edit"`, 1), 422, "requested", "ClusterRole/edit", theTeam, "", false},
		{"merge patch", "PATCH", merge, admin, false, "g1", `{"subjects":[` + person + `]}`, 200, "result", "live", "live", "held", true},
		{"dry run of a merge patch", "PATCH", merge, admin, true, "g1", `{"subjects":[` + team + `]}`, 200, "result", "live", theTeam, "held", false},
		{"merge patch refused", "PATCH", merge, dev, false, "g1", `{"subjects":[` + team + `]}`, 403, "requested", "/", theTeam, "", false},
		{"dry run of a JSON patch", "PATCH", list, admin, true, "g1", `[{"op":"add","path":"/subjects/-","value":` + account + `}]`, 200, "result", "live", listOf("ServiceAccount/kube-system/default", "User/person-a@example.org"), "held", false}, // the answer has the copy's version
		{"JSON patch", "PATCH", list, admin, false, "g1", `[{"op":"add","path":"/subjects/-","value":` + account + `}]`, 200, "result", "live", "live", "", true},                                                                                     // it is not read, so it can name another version than the copy: marked
		{"JSON patch refused", "PATCH", list, dev, false, "g1", `[{"op":"remove","path":"/subjects"}]`, 403, "", "/", "", "", false},
		{"nobody left", "PATCH", merge, admin, false, "g1", `{"subjects":null}`, 200, "result", "live", "live", "held", true},
		{"update that creates", "PUT", object, admin, false, "g2", body("g2", account), 201, "result", "live", "live", "", true},
		{"delete refused", "DELETE", "", dev, false, "g2", "", 403, "cached", "held", "held", "", false},
		{"delete", "DELETE", "", admin, false, "g2", "", 200, "cached", "held", "held", "", true},
		{"delete of one that is gone", "DELETE", "", admin, false, "g2", "", 404, "", "/", "", "", false},
		{"delete of one with nobody", "DELETE", "", admin, false, "g1", "", 200, "cached", "held", "held", "", true},
	} {
		name := kind + ": " + c.name
		held := w.binding(ctx, t, cluster, c.object)
		copyIsCurrent(t, name, func() bool {
			b := handlers.CachedBinding(ctx, resource, ns, c.object)
			return held == nil && b == nil || held != nil && b != nil && b.ResourceVersion == held.version
		})
		recs := w.send(t, c.who, c.dryRun, c.method, c.contentType, query+c.object, c.body)
		live := w.binding(ctx, t, cluster, c.object)
		if len(recs) != 1 {
			report(t, name, []string{fmt.Sprintf("%d records, want 1", len(recs))})
			continue
		}
		stored := func(what string, of func(*storedBinding) string) string {
			b := map[string]*storedBinding{"live": live, "held": held}[what]
			if what != "live" && what != "held" {
				return what
			}
			if b == nil {
				return "(the cluster holds no such binding)"
			}
			return of(b)
		}
		role := func(b *storedBinding) string { return b.role }
		recipients := func(b *storedBinding) string { return b.recipients }
		outcome := "success"
		if c.code >= 300 {
			outcome = "failure"
		}
		a := recs[0]
		got := []string{a["outcome"], a["http.response.status_code"], a["dry_run"], a["access.basis"], a["access.role_kind"] + "/" + a["access.role_name"], a["access.recipients"], a["access.recipients_before"]}
		want := []string{outcome, fmt.Sprint(c.code), fmt.Sprint(c.dryRun), c.basis, stored(c.role, role), stored(c.recipients, recipients), stored(c.before, recipients)}
		var bad []string
		if !slices.Equal(got, want) {
			bad = append(bad, fmt.Sprintf("the record says %q, want %q", got, want))
		}
		if changed := fmt.Sprint(live) != fmt.Sprint(held); changed != c.changes {
			bad = append(bad, fmt.Sprintf("the cluster holds something else: %v, want %v", changed, c.changes))
		}
		if live != nil && outcome == "success" && !c.dryRun && a["object_ref.uid"] != live.uid {
			bad = append(bad, "the record's uid is not the binding's")
		}
		if a["object_ref.scope"] != scope {
			bad = append(bad, fmt.Sprintf("the type is %q, want %q", a["object_ref.scope"], scope))
		}
		if m := a["incomplete"]; strings.Contains(m, "access_recipients_before") != (c.name == "JSON patch") || strings.Contains(m, "access_list_entry") != (c.name == "create not valid") {
			bad = append(bad, "marked: "+m)
		}
		report(t, name, bad)
	}
}

// stages: one record per item that is sent, compared with what each item did.
func (w *rbacWorld) stages(ctx context.Context, t *testing.T, admin, dev context.Context) {
	const (
		bindings = "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings"
		items    = `["one","two","one"]`
		grant    = `${ {apiVersion:"rbac.authorization.k8s.io/v1",kind:"ClusterRoleBinding",metadata:{name:("stage-"+.)},` +
			`roleRef:{apiGroup:"rbac.authorization.k8s.io",kind:"ClusterRole",name:"view"},subjects:[{apiGroup:"rbac.authorization.k8s.io",kind:"User",name:("person-"+.)}]} | tojson }`
		one, two = `["User/person-one"]`, `["User/person-two"]`
	)
	for _, c := range []struct {
		name  string
		who   context.Context
		mark  func(context.Context) context.Context
		verb  string
		path  string
		ctype string
		want  []string
		there bool // both bindings are in the cluster afterwards
	}{
		{"refused by the API server", dev, nil, "POST", bindings, "application/json",
			[]string{"failure 403 false requested " + one, "failure 403 false requested " + one, "failure 403 false requested " + two}, false},
		{"a dry run that is not sent", admin, cache.WithInert, "POST", bindings, "application/json",
			[]string{"denied  false requested "}, false}, // one record; the recipients are not the same for all
		{"a dry run it asks for", admin, nil, "POST", bindings + "?dryRun=All", "application/json",
			[]string{"success 201 true result " + one, "success 201 true result " + one, "success 201 true result " + two}, false},
		{"created, and one that is there", admin, nil, "POST", bindings, "application/json",
			[]string{"failure 409 false requested " + one, "success 201 false result " + one, "success 201 false result " + two}, true},
		{"server-side apply that creates, and one that is there", admin, nil, "PATCH", `${ "` + bindings + `/stage-" + . + "?fieldManager=records" }`, "application/apply-patch+yaml",
			[]string{"success 200 false result " + one, "success 201 false result " + one, "success 201 false result " + two}, true},
	} {
		first := &templates.API{Name: "first", Path: "/api/v1/namespaces/" + namespace + "/configmaps/kube-root-ca.crt", ContinueOnError: ptr.To(true), ErrorKey: ptr.To("firstErr")}
		write := &templates.API{Name: "grant", Path: c.path, Verb: ptr.To(c.verb), Payload: ptr.To(grant), Headers: []string{"Content-Type: " + c.ctype},
			ContinueOnError: ptr.To(true), ErrorKey: ptr.To("grantErr"), DependsOn: &templates.Dependency{Name: "first", Iterator: ptr.To(items)}}
		who := c.who
		if c.mark != nil {
			who = c.mark(who)
		}
		var got, bad []string
		for _, a := range recordsOf(t, func() {
			_ = api.Resolve(served(who), api.ResolveOptions{RC: w.cfg.Client().RESTConfig(), AuthnNS: namespace, Items: []*templates.API{first, write},
				RESTActionNamespace: namespace, RESTActionName: "grants"})
		}) {
			if a["object_ref.scope"] != "cluster" {
				bad = append(bad, fmt.Sprintf("the type is %q, want cluster", a["object_ref.scope"]))
			}
			got = append(got, fmt.Sprintf("%s %s %s %s %s", a["outcome"], a["http.response.status_code"], a["dry_run"], a["access.basis"], a["access.recipients"]))
		}
		slices.Sort(got)
		if !slices.Equal(got, c.want) {
			bad = append(bad, fmt.Sprintf("the records say %q, want %q", got, c.want))
		}
		for _, name := range []string{"stage-one", "stage-two"} {
			live := w.binding(ctx, t, true, name)
			if (live != nil) != c.there {
				bad = append(bad, fmt.Sprintf("%s is in the cluster: %v, want %v", name, live != nil, c.there))
			}
			if live == nil {
				continue
			}
			if want := listOf("User/person-" + strings.TrimPrefix(name, "stage-")); live.recipients != want {
				bad = append(bad, fmt.Sprintf("%s gives the role to %s, want %s", name, live.recipients, want))
			}
			if err := w.cs.RbacV1().ClusterRoleBindings().Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
				t.Error(err)
			}
		}
		report(t, "stage: "+c.name, bad)
	}
}

// theServersCode stands in stageBodies for the code the API server itself gives, which is
// not the same in every version of Kubernetes: a delete whose body cannot be read is
// answered 500 up to 1.34 and 400 from 1.35.
const theServersCode = "(the server's code)"

// refusedDelete makes a delete of the binding name without snowplow, and returns the
// code of the refusal; bad says what is wrong when it is none or changed the binding.
func (w *rbacWorld) refusedDelete(ctx context.Context, t *testing.T, name, uri, ctype, payload string) (code int, bad []string) {
	t.Helper()
	held := w.binding(ctx, t, true, name)
	err := w.cs.RbacV1().RESTClient().Delete().RequestURI(uri).SetHeader("Content-Type", ctype).Body([]byte(payload)).Do(ctx).StatusCode(&code).Error()
	t.Logf("the API server itself answers %d: %v", code, err)
	if err == nil || code != http.StatusBadRequest && code != http.StatusInternalServerError {
		bad = append(bad, fmt.Sprintf("the API server itself answers %d (%v), want a refusal, 400 or 500", code, err))
	}
	if live := w.binding(ctx, t, true, name); held == nil || live == nil || *live != *held {
		bad = append(bad, fmt.Sprintf("the API server's own refusal left %v, want %v", live, held))
	}
	return code, bad
}

// stageBodies: where the API server looks for a dry run. In a delete with a body
// it is the body alone, in every other write the query alone; each is compared
// with whether the cluster still holds the binding, or the pod, as it was.
func (w *rbacWorld) stageBodies(ctx context.Context, t *testing.T, admin context.Context) {
	const (
		name     = "stage-body"
		bindings = "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings"
		one      = bindings + "/" + name
		object   = `{"dryRun":["All"],"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRoleBinding","metadata":{"name":"stage-body"},` +
			`"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"view"},"subjects":[{"apiGroup":"rbac.authorization.k8s.io","kind":"User","name":"person-two"}]}`
		same, was, now = "as it was", `["User/person-one"]`, `["User/person-two"]`
	)
	pods := "/api/v1/namespaces/" + namespace + "/pods/" + name + "/eviction"
	for _, c := range []struct {
		name, verb, path, ctype, payload string
		want                             string // outcome, code, dry run, basis, recipients
		after                            string // same, gone, or the recipients the cluster holds
	}{
		{"delete, the query asks for a dry run, the body does not", "DELETE", one + "?dryRun=All", "application/json", `{"propagationPolicy":"Background"}`, "success 200 false cached " + was, "gone"},
		{"delete, the query asks for a dry run, the body is empty options", "DELETE", one + "?dryRun=All", "", `{}`, "success 200 false cached " + was, "gone"},
		{"delete, the body asks for a dry run", "DELETE", one, "application/json", `{"dryRun":["All"]}`, "success 200 true cached " + was, same},
		{"delete, the body asks for a dry run, of the kind a client writes", "DELETE", one, "", `{"kind":"DeleteOptions","apiVersion":"v1","dryRun":["All"]}`, "success 200 true cached " + was, same},
		{"delete, the body asks for a dry run, in YAML", "DELETE", one, "application/yaml", "dryRun:\n- All\n", "success 200 true cached " + was, same},
		{"delete, YAML that is not plain", "DELETE", one, "application/yaml", "dryRun: [&a All, *a]\n", "success 200  cached " + was, same},
		{"delete, a body that cannot be read", "DELETE", one + "?dryRun=All", "application/json", `{"dryRun":`, "failure " + theServersCode + "  cached " + was, same},
		{"delete of a collection, the body asks for a dry run", "DELETE", bindings + "?labelSelector=stage%3Dbody", "application/json", `{"dryRun":["All"]}`, "success 200 true  ", same},
		{"delete of a collection, the query does", "DELETE", bindings + "?dryRun=All&labelSelector=stage%3Dbody", "application/json", `{}`, "success 200 false  ", "gone"},
		{"create, the body does not count", "POST", bindings, "application/json", strings.Replace(object, `"name":"stage-body"`, `"name":"stage-body-new"`, 1), "success 201 false result " + now, "created"},
		{"update, the body does not count", "PUT", one, "application/json", object, "success 200 false result " + now, now},
		{"patch, the body does not count", "PATCH", one, "application/merge-patch+json", `{"dryRun":["All"],"subjects":[{"apiGroup":"rbac.authorization.k8s.io","kind":"User","name":"person-two"}]}`, "success 200 false result " + now, now},
		{"eviction, the body asks for a dry run", "POST", pods, "application/json", `{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"stage-body"},"deleteOptions":{"dryRun":["All"]}}`, "success 201 true  ", same},
		{"eviction", "POST", pods, "application/json", `{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"stage-body"}}`, "success 201 false  ", "gone"},
	} {
		isPod := strings.HasPrefix(c.path, "/api/v1/")
		if isPod {
			// Never scheduled, so a deletion is done at once.
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.PodSpec{NodeSelector: map[string]string{"no-such": "node"},
				Containers: []corev1.Container{{Name: "c", Image: "registry.k8s.io/pause"}}}}
			var err error
			for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(200 * time.Millisecond) { // its ServiceAccount may not be there yet
				if _, err = w.cs.CoreV1().Pods(namespace).Create(ctx, pod, metav1.CreateOptions{}); err == nil || apierrors.IsAlreadyExists(err) {
					err = nil
					break
				}
			}
			if err != nil {
				t.Fatalf("SETUP: %v", err)
			}
		} else {
			if _, err := w.cs.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{"stage": "body"}},
				RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "view"},
				Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: "person-one"}}}, metav1.CreateOptions{}); err != nil {
				t.Fatalf("SETUP: %v", err)
			}
			held := w.binding(ctx, t, true, name)
			copyIsCurrent(t, c.name, func() bool {
				b := handlers.CachedBinding(ctx, "clusterrolebindings", "", name)
				return b != nil && b.UID == held.uid && b.ResourceVersion == held.version
			})
		}
		var bad []string
		if strings.Contains(c.want, theServersCode) {
			var code int
			code, bad = w.refusedDelete(ctx, t, name, c.path, c.ctype, c.payload)
			c.want = strings.Replace(c.want, theServersCode, fmt.Sprint(code), 1)
		}
		write := &templates.API{Name: "write", Path: c.path, Verb: ptr.To(c.verb), Payload: ptr.To(c.payload), ContinueOnError: ptr.To(true), ErrorKey: ptr.To("writeErr")}
		if c.ctype != "" {
			write.Headers = []string{"Content-Type: " + c.ctype}
		}
		recs := recordsOf(t, func() {
			_ = api.Resolve(served(admin), api.ResolveOptions{RC: w.cfg.Client().RESTConfig(), AuthnNS: namespace, Items: []*templates.API{write},
				RESTActionNamespace: namespace, RESTActionName: "bodies"})
		})
		var got []string
		for _, a := range recs {
			got = append(got, fmt.Sprintf("%s %s %s %s %s", a["outcome"], a["http.response.status_code"], a["dry_run"], a["access.basis"], a["access.recipients"]))
		}
		if !slices.Equal(got, []string{c.want}) {
			bad = append(bad, fmt.Sprintf("the records say %q, want %q", got, c.want))
		}
		after := "gone"
		switch {
		case isPod:
			p, err := w.cs.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
			if err != nil && !apierrors.IsNotFound(err) {
				t.Fatal(err)
			}
			if err == nil && p.DeletionTimestamp == nil {
				after = same
			}
		case c.after == "created":
			if w.binding(ctx, t, true, name+"-new") != nil {
				after = "created"
			}
		default:
			if live := w.binding(ctx, t, true, name); live != nil {
				if after = live.recipients; after == was {
					after = same
				}
			}
		}
		if after != c.after {
			bad = append(bad, fmt.Sprintf("the cluster says %s, want %s", after, c.after))
		}
		if !isPod {
			for _, left := range []string{name, name + "-new"} {
				if err := w.cs.RbacV1().ClusterRoleBindings().Delete(ctx, left, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
					t.Error(err)
				}
			}
		}
		report(t, "stage: "+c.name, bad)
	}
}

func (w *rbacWorld) roles(ctx context.Context, t *testing.T, admin, dev context.Context, cluster bool) {
	const object = "rbac-records-reader"
	kind, resource, ns, scope := "Role", "roles", namespace, "namespaced"
	query := "?apiVersion=rbac.authorization.k8s.io/v1&resource=roles&name=" + object + "&namespace=" + ns
	if cluster {
		kind, resource, ns, scope = "ClusterRole", "clusterroles", "", "cluster"
		query = "?apiVersion=rbac.authorization.k8s.io/v1&resource=clusterroles&name=" + object
	}
	body := func(rules ...string) string {
		return `{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"` + kind + `","metadata":{"name":"` + object + `"},"rules":[` + strings.Join(rules, ",") + `]}`
	}
	const (
		pods     = `{"verbs":["get","list"],"apiGroups":[""],"resources":["pods"]}`
		listPods = `{"verbs":["list"],"apiGroups":[""],"resources":["pods"]}`
		getPods  = `{"verbs":["get"],"apiGroups":[""],"resources":["pods"]}`
		secretA  = `{"verbs":["get"],"apiGroups":[""],"resources":["secrets"],"resourceNames":["a"]}`
		secretB  = `{"verbs":["get"],"apiGroups":[""],"resources":["secrets"],"resourceNames":["b"]}`
	)
	both, secret := listOf("get /pods", "list /pods"), listOf("get /secrets (1 named)")
	all := listOf("get /pods", "get /secrets (1 named)", "list /pods")
	for _, c := range []struct {
		name, method          string
		who                   context.Context
		dryRun                bool
		body                  string
		code                  string
		basis, added, removed string
		namesChanged          string
		changes               bool
	}{
		{"dry run of a create", "POST", admin, true, body(pods), "201", "result", both, "[]", "", false},
		{"create refused", "POST", dev, false, body(pods), "403", "requested", both, "[]", "", false},
		{"create", "POST", admin, false, body(pods), "201", "result", both, "[]", "", true},
		{"the same, written differently", "PUT", admin, false, body(listPods, getPods), "200", "result", "[]", "[]", "", true},
		{"update refused", "PUT", dev, false, body(secretA), "403", "requested", secret, both, "", false},
		{"dry run of an update", "PUT", admin, true, body(secretA), "200", "result", secret, both, "", false},
		{"update", "PUT", admin, false, body(pods, secretA), "200", "result", secret, "[]", "", true},
		{"another object named", "PUT", admin, false, body(pods, secretB), "200", "result", "[]", "[]", "true", true},
		{"delete refused", "DELETE", dev, false, "", "403", "cached", "[]", all, "", false},
		{"delete", "DELETE", admin, false, "", "200", "cached", "[]", all, "", true},
		{"delete of one that is gone", "DELETE", admin, false, "", "404", "", "", "", "", false},
	} {
		name := kind + ": " + c.name
		version := func() string {
			var r metav1.Object
			var err error
			if cluster {
				r, err = w.cs.RbacV1().ClusterRoles().Get(ctx, object, metav1.GetOptions{})
			} else {
				r, err = w.cs.RbacV1().Roles(ns).Get(ctx, object, metav1.GetOptions{})
			}
			if err != nil && !apierrors.IsNotFound(err) {
				t.Fatal(err)
			}
			if err != nil {
				return ""
			}
			return r.GetResourceVersion()
		}
		held := version()
		copyIsCurrent(t, name, func() bool {
			r := handlers.CachedRole(ctx, resource, ns, object)
			return held == "" && r == nil || r != nil && r.ResourceVersion == held
		})
		contentType := "application/json"
		if c.body == "" {
			contentType = ""
		}
		recs := w.send(t, c.who, c.dryRun, c.method, contentType, query, c.body)
		if len(recs) != 1 {
			report(t, name, []string{fmt.Sprintf("%d records, want 1", len(recs))})
			continue
		}
		a := recs[0]
		got := []string{a["http.response.status_code"], a["dry_run"], a["access.basis"], a["access.rules_added"], a["access.rules_removed"], a["access.rule_names_changed"]}
		want := []string{c.code, fmt.Sprint(c.dryRun), c.basis, c.added, c.removed, c.namesChanged}
		var bad []string
		if !slices.Equal(got, want) {
			bad = append(bad, fmt.Sprintf("the record says %q, want %q", got, want))
		}
		if a["object_ref.scope"] != scope {
			bad = append(bad, fmt.Sprintf("the type is %q, want %q", a["object_ref.scope"], scope))
		}
		// Whole wherever there is a copy; of one that is gone nothing is known.
		if marked := strings.Contains(a["incomplete"], "access_"); marked != (c.basis == "") {
			bad = append(bad, "marked: "+a["incomplete"])
		}
		if changed := version() != held; changed != c.changes {
			bad = append(bad, fmt.Sprintf("the cluster holds something else: %v, want %v", changed, c.changes))
		}
		report(t, name, bad)
	}
}
