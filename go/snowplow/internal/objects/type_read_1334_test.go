package objects

// type_read_1334_test.go: which type an object's read registers, when, and what
// it asks discovery for (internal/cache/type_read.go, readObject). The RBAC
// evaluator, the watcher and the client are the real ones; the apiserver is a
// server that answers discovery and object reads, and counts both.
//
//	N   1,000 names no apiserver serves, by a caller without rights and by one who
//	    may read everything: answered as before, no informer and no goroutine more
//	F   a reader's first read: registered before the request goes out
//	K   a caller only the apiserver knows: served, and registered after the answer
//	O   the object's own 404 is an answer about the type too
//	U   no RBAC rules published yet: registered before the request, for everybody
//	W   snowplow's own work: before the request, a type discovery lacks included
//	P   another spelling of a type: served, registered and counted under its own
//	D   a refused caller costs no discovery
//	Q   discovery doesn't answer: asked once, no informer before the answer
//	L   a type installed since the names were read: a refused caller's 403 stays 403
//	V   a caller who may read the object but not discovery is served
//	R   the type is removed while the read is under way: not registered again
//	G   the type is gone since the names were read: its plain 404 isn't the object's,
//	    also while discovery still lists the type
//	H   discovery hangs for snowplow's own registration: a refusal doesn't wait for it

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const u1334Everything = "u1334-reads-everything"

// lists1334 is what discovery says, by group/version.
var lists1334 = map[string][]metav1.APIResource{
	"v1":                     {{Name: "configmaps", SingularName: "configmap", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "watch"}}},
	"templates.krateo.io/v1": {{Name: "restactions", SingularName: "restaction", Namespaced: true, Kind: "RESTAction", Verbs: metav1.Verbs{"get", "list", "watch"}}},
}

// disco1334 is the discovery the registration asks.
type disco1334 struct {
	groups, lists atomic.Int64
	down          atomic.Bool // answers 503
}

func (d *disco1334) ServerGroups() (*metav1.APIGroupList, error) {
	d.groups.Add(1)
	if d.down.Load() {
		return nil, apierrors.NewServiceUnavailable("discovery is down")
	}
	return &metav1.APIGroupList{Groups: []metav1.APIGroup{{Name: "templates.krateo.io"}}}, nil
}

func (d *disco1334) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	d.lists.Add(1)
	if d.down.Load() {
		return nil, apierrors.NewServiceUnavailable("discovery is down")
	}
	if l, ok := lists1334[gv]; ok {
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: l}, nil
	}
	return nil, apierrors.NewNotFound(schema.GroupResource{}, gv)
}

// hung1334 doesn't answer for templates.krateo.io/v1 until it is released.
type hung1334 struct {
	*disco1334
	asked, release chan struct{}
}

func (d *hung1334) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	if gv == "templates.krateo.io/v1" {
		select {
		case d.asked <- struct{}{}:
		default:
		}
		<-d.release
	}
	return d.disco1334.ServerResourcesForGroupVersion(gv)
}

type reads1334 struct {
	rw        *cache.ResourceWatcher
	srv       *httptest.Server
	disco     *disco1334
	discovery atomic.Int64 // requests for discovery documents
	objects   atomic.Int64 // requests for objects
	status    atomic.Int64 // the answer to an object read
	atRequest atomic.Bool  // whether restactions was registered when an object read arrived
	refused   atomic.Bool  // the caller may not read the discovery documents
	late      atomic.Bool  // templates.krateo.io/v1 has one type more, latecomers
	gone      atomic.Bool  // templates.krateo.io/v1 has no type any more
	lags      atomic.Bool  // and its document still lists them
	onObject  func()       // runs while an object read is under way
}

// newReads1334: restactions is not registered. With memory, the process holds
// what discovery said, as after the start.
func newReads1334(t *testing.T, memory bool) *reads1334 {
	t.Helper()
	h := newAbsence1668(t, true,
		&rbacv1.ClusterRole{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
			ObjectMeta: metav1.ObjectMeta{Name: "c1334-everything"},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{"*"}, Resources: []string{"*"}, Verbs: []string{"*"}}},
		},
		&rbacv1.ClusterRoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "crb1334-everything"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: u1334Everything}},
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "c1334-everything"},
		})
	r := &reads1334{rw: h.rw, disco: &disco1334{}}
	r.status.Store(http.StatusOK)
	r.srv = httptest.NewServer(http.HandlerFunc(r.serve))
	t.Cleanup(r.srv.Close)
	cache.ResetServedGroupsMemoForTest()
	cache.ResetResourceVerbsMemoForTest()
	t.Cleanup(func() {
		cache.ResetServedGroupsMemoForTest()
		cache.ResetResourceVerbsMemoForTest()
	})
	r.rw.SetDiscoveryClient(r.disco)

	dynamic.InvalidateSADiscovery()
	t.Cleanup(dynamic.InvalidateSADiscovery)
	if memory {
		t.Cleanup(dynamic.SetServiceAccountRESTConfigForTest(&rest.Config{Host: r.srv.URL}))
		if namespaced, err := dynamic.SharedSAScopeForGVR(serveTestGVR); err != nil || !namespaced {
			t.Fatalf("SETUP: restactions namespaced = %v, %v", namespaced, err)
		}
	}
	if _, _, known := dynamic.ServedName(serveTestGVR); known != memory {
		t.Fatalf("SETUP: the process holds names: %v, want %v", known, memory)
	}
	if r.rw.IsRegistered(serveTestGVR) {
		t.Fatal("SETUP: restactions is registered already")
	}
	r.discovery.Store(0)
	return r
}

func (r *reads1334) serve(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	p := req.URL.Path
	if r.refused.Load() && !strings.Contains(p, "/namespaces/") {
		r.discovery.Add(1)
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"forbidden: cannot get path %s","reason":"Forbidden","details":{},"code":403}`, p)
		return
	}
	switch p {
	case "/api":
		r.discovery.Add(1)
		_, _ = fmt.Fprint(w, `{"kind":"APIVersions","versions":["v1"]}`)
		return
	case "/apis":
		r.discovery.Add(1)
		_, _ = fmt.Fprint(w, `{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"templates.krateo.io",`+
			`"versions":[{"groupVersion":"templates.krateo.io/v1","version":"v1"}],`+
			`"preferredVersion":{"groupVersion":"templates.krateo.io/v1","version":"v1"}}]}`)
		return
	}
	at := strings.Index(p, "/namespaces/")
	if at < 0 { // the document of a group/version
		r.discovery.Add(1)
		gv := strings.TrimPrefix(strings.TrimPrefix(p, "/apis/"), "/api/")
		list, ok := lists1334[gv]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"the server could not find the requested resource","reason":"NotFound","details":{},"code":404}`)
			return
		}
		if r.late.Load() && gv == "templates.krateo.io/v1" {
			list = append(list[:len(list):len(list)], metav1.APIResource{Name: "latecomers", SingularName: "latecomer", Kind: "Latecomer"})
		}
		if r.gone.Load() && !r.lags.Load() {
			list = nil
		}
		names := make([]string, 0, len(list))
		for _, x := range list {
			names = append(names, fmt.Sprintf(`{"name":%q,"singularName":%q,"namespaced":true,"kind":%q,"verbs":["get","list","watch"]}`, x.Name, x.SingularName, x.Kind))
		}
		_, _ = fmt.Fprintf(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":%q,"resources":[%s]}`, gv, strings.Join(names, ","))
		return
	}
	r.objects.Add(1)
	r.atRequest.Store(r.rw.IsRegistered(serveTestGVR))
	if r.onObject != nil {
		r.onObject()
	}
	if r.gone.Load() { // the apiserver's answer to a path it doesn't serve
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprintln(w, "404 page not found")
		return
	}
	group := ""
	if g, ok := strings.CutPrefix(p, "/apis/"); ok {
		group, _, _ = strings.Cut(g, "/")
	}
	tail := strings.Split(p[at+len("/namespaces/"):], "/") // namespace, resource, name
	if len(tail) != 3 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	code := int(r.status.Load())
	if code == http.StatusOK {
		_, _ = fmt.Fprintf(w, `{"apiVersion":"templates.krateo.io/v1","kind":"RESTAction","metadata":{"namespace":%q,"name":%q}}`, tail[0], tail[2])
		return
	}
	w.WriteHeader(code)
	_, _ = fmt.Fprint(w, apiserverBody1668(code, tail[1], tail[2], "someone", group, tail[1], tail[0]))
}

func (r *reads1334) as(user string) context.Context {
	return xcontext.BuildContext(ctxWithUser(user), xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: r.srv.URL, Token: "t"}))
}

// invented1334 is a name nothing serves: a resource in the core group, one in a
// group that is served, a version of that group, a group.
func invented1334(i int) templatesv1.ObjectReference {
	ref := templatesv1.ObjectReference{Reference: templatesv1.Reference{Namespace: ns1668, Name: "x"}}
	switch i % 4 {
	case 0:
		ref.APIVersion, ref.Resource = "v1", fmt.Sprintf("things%d", i)
	case 1:
		ref.APIVersion, ref.Resource = "templates.krateo.io/v1", fmt.Sprintf("things%d", i)
	case 2:
		ref.APIVersion, ref.Resource = fmt.Sprintf("templates.krateo.io/v%d", i), "restactions"
	default:
		ref.APIVersion, ref.Resource = fmt.Sprintf("g%d.example/v1", i), "things"
	}
	return ref
}

// goroutines1334 waits until no more than limit goroutines run, and returns how
// many do; connections are closed first.
func (r *reads1334) goroutines1334(limit int) int {
	n := 0
	for deadline := time.Now().Add(15 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		http.DefaultTransport.(*http.Transport).CloseIdleConnections()
		r.srv.CloseClientConnections()
		if n = runtime.NumGoroutine(); n <= limit || time.Now().After(deadline) {
			return n
		}
	}
}

func TestIssue1334_N_AThousandInventedNames(t *testing.T) {
	for _, user := range []string{u1668Denied, u1334Everything} {
		for _, memory := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/memory=%v", user, memory), func(t *testing.T) {
				r := newReads1334(t, memory)
				// The apiserver authorizes before it looks for the type.
				refused := user == u1668Denied
				r.status.Store(http.StatusNotFound)
				if refused {
					r.status.Store(http.StatusForbidden)
				}
				cache.ResetFallthroughCountersForTest()
				t.Cleanup(cache.ResetFallthroughCountersForTest)
				ctx := cache.WithFallthroughScope(r.as(user), cache.ScopeCallWidgets)
				for i := 2000; i < 2020; i++ { // what a first read builds stays out of the count
					Get(ctx, invented1334(i))
				}
				cells, _ := cache.FallthroughCellsSnapshot()
				total := cache.FallthroughCount(cache.ScopeCallWidgets, cache.UnlistedGVR, cache.ReasonClientBuild)
				if total != 20 {
					t.Errorf("RED: %d of 20 invented names are counted as unlisted: %v", total, cells)
				}
				time.Sleep(200 * time.Millisecond)
				informers := r.rw.RegisteredCount()
				running := r.goroutines1334(0x7fffffff)
				for settle := 0; settle < 50; settle++ {
					time.Sleep(20 * time.Millisecond)
					running = min(running, r.goroutines1334(0x7fffffff))
				}
				asked := r.disco.groups.Load() + r.disco.lists.Load()

				for i := 0; i < 1000; i++ {
					if res := Get(ctx, invented1334(i)); res.Err == nil || res.Err.Code != http.StatusFailedDependency {
						t.Fatalf("name %d: %+v, want the type's 424, as for every type nobody serves", i, res.Err)
					}
				}
				if n := r.rw.RegisteredCount(); n != informers {
					t.Errorf("RED: %d informers after 1,000 invented names, %d before", n, informers)
				}
				if n := r.goroutines1334(running); n > running {
					t.Errorf("RED: %d goroutines after 1,000 invented names, %d before", n, running)
				}
				if n := r.disco.groups.Load() + r.disco.lists.Load() - asked; refused && n != 0 {
					t.Errorf("RED: the registration asked discovery %d times for a caller who may read nothing", n)
				}
				if after, _ := cache.FallthroughCellsSnapshot(); len(after) != len(cells) {
					t.Errorf("RED: %d counter cells after 1,000 invented names, %d before", len(after), len(cells))
				}
				if n := cache.FallthroughCount(cache.ScopeCallWidgets, cache.UnlistedGVR, cache.ReasonClientBuild) - total; n != 1000 {
					t.Errorf("RED: %d of 1,000 invented names were counted", n)
				}
			})
		}
	}
}

func TestIssue1334_WhenAReadRegistersItsType(t *testing.T) {
	const denied = u1668Denied
	for _, c := range []struct {
		name      string
		user      string
		status    int
		setup     func(t *testing.T, r *reads1334)
		ctx       func(context.Context) context.Context
		atRequest bool
		after     bool
	}{
		{name: "F-a-reader", user: u1668Allowed, status: http.StatusOK, atRequest: true, after: true},
		{name: "F-a-reader-of-one-name", user: u1668Named, status: http.StatusOK, atRequest: true, after: true},
		{name: "K-only-the-apiserver-knows", user: denied, status: http.StatusOK, after: true},
		{name: "O-the-objects-own-404", user: denied, status: http.StatusNotFound, after: true},
		{name: "D-refused", user: denied, status: http.StatusForbidden},
		{name: "U-no-rules-published", user: denied, status: http.StatusForbidden, atRequest: true, after: true,
			setup: func(t *testing.T, r *reads1334) {
				cache.PublishRBACSnapshotForTest(nil)
				t.Cleanup(func() { cache.RebuildRBACSnapshotForTest(r.rw) })
			}},
		{name: "W-own-work", user: denied, status: http.StatusForbidden, atRequest: true, after: true,
			ctx: cache.WithBackgroundResolve},
	} {
		for _, memory := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/memory=%v", c.name, memory), func(t *testing.T) {
				r := newReads1334(t, memory)
				r.status.Store(int64(c.status))
				ctx := r.as(c.user)
				if c.ctx != nil {
					ctx = c.ctx(ctx)
				}
				if c.setup != nil {
					c.setup(t, r)
				}
				res := Get(ctx, serveTestRef(ns1668, "only-this"))
				if r.objects.Load() == 0 {
					t.Fatalf("PRE: the apiserver was not asked for the object: %+v", res.Err)
				}
				got := http.StatusOK
				if res.Err != nil {
					got = res.Err.Code
				}
				if got != c.status {
					t.Errorf("RED: answer %d (%+v), want the apiserver's %d", got, res.Err, c.status)
				}
				if at := r.atRequest.Load(); at != c.atRequest {
					t.Errorf("RED: when the read arrived the type was registered: %v, want %v", at, c.atRequest)
				}
				if after := r.rw.IsRegistered(serveTestGVR); after != c.after {
					t.Errorf("RED: after the answer the type is registered: %v, want %v", after, c.after)
				}
				wantGroups := int64(0) // a caller's request asks for the type's own list alone
				if c.ctx != nil {
					wantGroups = 1
				}
				if n := r.disco.groups.Load(); c.atRequest && n != wantGroups {
					t.Errorf("RED: a first read asks for the served groups %d times, want %d", n, wantGroups)
				}
				if n := r.objects.Load(); c.atRequest && n != 1 {
					t.Errorf("a first read sent %d object requests, want one, as before", n)
				}
				if n := r.discovery.Load(); c.status == http.StatusForbidden && !c.atRequest && memory && n != 0 {
					t.Errorf("RED: a refused read asked for %d discovery documents", n)
				}
			})
		}
	}
}

// Snowplow's own work registers a type that discovery doesn't list yet; a
// caller's request doesn't.
func TestIssue1334_W_AnUnlistedType(t *testing.T) {
	unlisted := serveTestGVR.GroupVersion().WithResource("notyetwatched")
	r := newReads1334(t, true)
	r.rw.EnsureResourceTypeFor(r.as(u1334Everything), unlisted)
	if r.rw.IsRegistered(unlisted) {
		t.Error("RED: a caller's request registered a type that discovery doesn't list")
	}
	r.rw.EnsureResourceTypeFor(cache.WithBackgroundResolve(r.as(u1334Everything)), unlisted)
	if !r.rw.IsRegistered(unlisted) {
		t.Error("RED: snowplow's own work no longer registers a type that discovery doesn't list")
	}
}

// A mapper finds restactions under its singular and in any case too. The read is
// served, and what it leaves goes by the type's own name.
func TestIssue1334_P_AnotherSpelling(t *testing.T) {
	for _, user := range []string{u1668Denied, u1334Everything} {
		t.Run(user, func(t *testing.T) {
			r := newReads1334(t, true)
			cache.ResetFallthroughCountersForTest()
			t.Cleanup(cache.ResetFallthroughCountersForTest)
			before := r.rw.RegisteredCount()
			for _, name := range []string{"restaction", "RestActions", "RESTACTION"} {
				ref := serveTestRef(ns1668, "x")
				ref.Resource = name
				res := Get(cache.WithFallthroughScope(r.as(user), cache.ScopeCallWidgets), ref)
				if res.Err != nil || res.Unstructured == nil {
					t.Fatalf("RED: %s: the read was not served: %+v", name, res.Err)
				}
				if res.GVR != serveTestGVR {
					t.Errorf("RED: %s: the read is recorded for %v, want %v", name, res.GVR, serveTestGVR)
				}
			}
			if n := r.rw.RegisteredCount(); n != before+1 || !r.rw.IsRegistered(serveTestGVR) {
				t.Errorf("RED: %d informers, want %d with %v", n, before+1, serveTestGVR)
			}
			if n := cache.FallthroughCount(cache.ScopeCallWidgets, serveTestGVR.String(), cache.ReasonClientBuild); n != 3 {
				cells, _ := cache.FallthroughCellsSnapshot()
				t.Errorf("RED: 3 reads of one type are counted as %v", cells)
			}
		})
	}
}

// Q: a caller who may read a type names versions of it nobody serves, while
// discovery doesn't answer. Then the type itself.
func TestIssue1334_Q_DiscoveryDoesNotAnswer(t *testing.T) {
	r := newReads1334(t, true)
	r.disco.down.Store(true)
	before := r.rw.RegisteredCount()
	for i := 2; i < 100; i++ {
		v := serveTestGVR
		v.Version = fmt.Sprintf("v%d", i)
		r.rw.EnsureResourceTypeFor(r.as(u1334Everything), v)
	}
	if n := r.rw.RegisteredCount(); n != before {
		t.Errorf("RED: %d informers for versions nobody confirmed", n-before)
	}
	if g, l := r.disco.groups.Load(), r.disco.lists.Load(); g != 0 || l != 98 {
		t.Errorf("RED: 98 registrations asked discovery for %d group lists and %d type lists, want 0 and 98", g, l)
	}
	res := Get(r.as(u1668Allowed), serveTestRef(ns1668, "only-this"))
	if res.Err != nil {
		t.Fatalf("RED: the read was not served: %+v", res.Err)
	}
	if r.atRequest.Load() {
		t.Error("RED: the type was registered before anything had said that it is served")
	}
	if !r.rw.IsRegistered(serveTestGVR) {
		t.Error("RED: the apiserver answered the read, and the type is not registered")
	}
}

// L: the process read the names before the type was installed.
func TestIssue1334_L_ATypeNewerThanTheNames(t *testing.T) {
	r := newReads1334(t, true)
	r.late.Store(true)
	r.status.Store(http.StatusForbidden)
	ref := serveTestRef(ns1668, "x")
	ref.Resource = "latecomers"
	if _, listed, known := dynamic.ServedName(serveTestGVR.GroupVersion().WithResource(ref.Resource)); listed || !known {
		t.Fatalf("PRE: the type is held already (listed %v, known %v)", listed, known)
	}
	res := Get(r.as(u1668Denied), ref)
	if res.Err == nil || res.Err.Code != http.StatusForbidden || res.TypeNotInstalled != nil {
		t.Errorf("RED: %+v, want the apiserver's 403", res.Err)
	}
}

// V: the type isn't watched, and the caller may not read /api and /apis.
func TestIssue1334_V_ACallerWithoutDiscovery(t *testing.T) {
	r := newReads1334(t, true)
	r.refused.Store(true)
	if res := Get(r.as(u1668Named), serveTestRef(ns1668, "only-this")); res.Err != nil || res.Unstructured == nil {
		t.Errorf("RED: %+v, want the object", res.Err)
	}
	r.status.Store(http.StatusNotFound)
	if res := Get(r.as(u1668Denied), serveTestRef(ns1668, "gone")); res.Err == nil || res.Err.Code != http.StatusNotFound {
		t.Errorf("RED: %+v, want the object's own 404", res.Err)
	}
	if n := r.discovery.Load(); n != 0 {
		t.Errorf("RED: the reads asked for %d discovery documents", n)
	}
}

// G: the process read the names before the type was removed.
func TestIssue1334_G_ATypeGoneSinceTheNamesWereRead(t *testing.T) {
	r := newReads1334(t, true)
	r.gone.Store(true)
	res := Get(r.as(u1668Denied), serveTestRef(ns1668, "x"))
	if r.objects.Load() == 0 {
		t.Fatalf("PRE: the read didn't go out under the name the process holds: %+v", res.Err)
	}
	if res.Err == nil || res.Err.Code != http.StatusFailedDependency || res.TypeNotInstalled == nil {
		t.Errorf("RED: %+v, want 424: the type is not installed", res.Err)
	}
	if r.rw.IsRegistered(serveTestGVR) {
		t.Error("RED: the 404 of a type that is gone started its informer")
	}
}

// G2: discovery lags behind the removal. Nothing says yet that the type isn't
// installed, so the answer is the apiserver's 404; it starts no informer.
func TestIssue1334_G2_DiscoveryStillListsATypeThatIsGone(t *testing.T) {
	for _, memory := range []bool{true, false} {
		t.Run(fmt.Sprintf("memory=%v", memory), func(t *testing.T) {
			r := newReads1334(t, memory)
			r.gone.Store(true)
			r.lags.Store(true)
			res := Get(r.as(u1668Denied), serveTestRef(ns1668, "x"))
			if r.objects.Load() == 0 || res.Err == nil || res.Err.Code != http.StatusNotFound {
				t.Fatalf("PRE: %d object requests, %+v, want the apiserver's 404", r.objects.Load(), res.Err)
			}
			if r.rw.IsRegistered(serveTestGVR) {
				t.Error("RED: the plain 404 of a type that is gone started its informer")
			}
		})
	}
}

// H: a counter only looks at what discovery has said, and doesn't wait for the lock that
// a registration holds while it asks.
func TestIssue1334_H_ARefusalDoesNotWaitForDiscovery(t *testing.T) {
	r := newReads1334(t, true)
	hung := &hung1334{disco1334: r.disco, asked: make(chan struct{}, 1), release: make(chan struct{})}
	r.rw.SetDiscoveryClient(hung)
	own, refused := make(chan struct{}), make(chan struct{})
	go func() { defer close(own); r.rw.EnsureResourceType(serveTestGVR) }()
	select {
	case <-hung.asked:
	case <-time.After(10 * time.Second):
		close(hung.release)
		t.Fatal("PRE: snowplow's own registration doesn't ask discovery")
	}

	r.late.Store(true) // a type the process doesn't know
	r.status.Store(http.StatusForbidden)
	ref := serveTestRef(ns1668, "x")
	ref.Resource = "latecomers"
	cache.ResetFallthroughCountersForTest()
	t.Cleanup(cache.ResetFallthroughCountersForTest)
	ctx := cache.WithFallthroughScope(r.as(u1668Denied), cache.ScopeCallWidgets)
	go func() {
		defer close(refused)
		for i := 0; i < 100; i++ {
			if res := Get(ctx, ref); res.Err == nil || res.Err.Code != http.StatusForbidden {
				t.Errorf("RED: request %d: %+v, want the apiserver's 403", i, res.Err)
				return
			}
		}
	}()
	select {
	case <-refused:
	case <-time.After(15 * time.Second):
		t.Error("RED: 100 refused requests wait for a discovery that hangs")
	}
	close(hung.release)
	<-refused
	<-own
	if n := cache.FallthroughCount(cache.ScopeCallWidgets, cache.UnlistedGVR, cache.ReasonClientBuild); n != 100 {
		t.Errorf("RED: %d of 100 refused requests are counted as unlisted", n)
	}
}

// R: an answer to a read sent before the type was removed starts nothing.
func TestIssue1334_R_TheTypeIsRemovedMeanwhile(t *testing.T) {
	r := newReads1334(t, true)
	_, synced := r.rw.EnsureResourceType(serveTestGVR)
	<-synced
	r.onObject = func() { r.rw.RemoveResourceType(serveTestGVR) }
	if res := Get(r.as(u1668Denied), serveTestRef(ns1668, "x")); res.Err != nil {
		t.Fatalf("PRE: the apiserver did not answer the read: %+v", res.Err)
	}
	if !r.atRequest.Load() {
		t.Fatal("PRE: the type was not registered when the read was sent")
	}
	if r.rw.IsRegistered(serveTestGVR) {
		t.Error("RED: the answer to a read from before the removal registered the type again")
	}
	r.onObject = nil
	Get(r.as(u1668Denied), serveTestRef(ns1668, "x"))
	if !r.rw.IsRegistered(serveTestGVR) {
		t.Error("RED: the next answered read did not register the type")
	}
}
