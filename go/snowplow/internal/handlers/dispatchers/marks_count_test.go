// marks_count_test.go — is the decision of cache/marks_by_rights.go right?
//
// In production every mark is made. Here the marks that are counted as "leave_out" are
// really left out (mcLeaveOut), and the answers must still be right: over random histories of objects, Roles, ClusterRoles and bindings, every
// RESTAction of every identity equals the truth once everything is at rest. The truth is
// this file's own model of the objects, not the evaluator and not a second resolve.
//
// REAL: the ResourceWatcher and its informers over a fake apiserver, the RBAC snapshot
// and its rebuild, the RESTAction handler, the resolve with its filters, the store, the
// refresher and the dependency tracker.
//
// THE RESTACTIONS, one per way to be wrong:
//
//	own     lists all things and filters by the thing's own namespace and name
//	in-a    the same, on the list of one namespace
//	twice   reads the list a second time without a filter
//	owner   filters by another field than the namespace
//	set     asks for any of two other resources in the thing's namespace
//
// and, where a test asks for them (mcEvery):
//
//	clock   like own, and its answer says what time it is
//	one     like own, and reads one thing by its name: refused, not there, or shown
//	refused like own, and reads a list that nobody may read
//	edited  like own, and its filter is edited: it asks for another resource
//
// The scripted tests below do by hand what each planted fault needs, so that a fault does
// not depend on a random history that happens to meet it.
package dispatchers

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/objects"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/testsupport/fakewatch"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
)

const (
	mcChecks = "checks.krateo.io"
	mcWait   = 20 * time.Second
	// mcStale bounds how long an answer may stay wrong with nothing left to come.
	mcStale = 10 * time.Second
)

var (
	mcNamespaces = []string{"ns-a", "ns-b", "ns-c"}
	mcNames      = []string{"t0", "t1", "t2"}
	mcResources  = []string{"things", "c1", "c2"}
	mcRAs        = []string{"own", "in-a", "twice", "owner", "set"}
	mcEvery      = []string{"own", "in-a", "twice", "owner", "set", "clock", "one", "refused", "edited"}
	mcNotes      = schema.GroupVersionResource{Group: "notes.krateo.io", Version: "v1", Resource: "notes"}
)

// mcLeaveOut: a world leaves out the marks that are counted as "leave_out".
var mcLeaveOut = true

// mcWith runs the test with these RESTActions.
func mcWith(t *testing.T, names ...string) {
	was := mcRAs
	mcRAs = names
	t.Cleanup(func() { mcRAs = was })
}

type mcThing struct {
	ns, name, owner string
	label           int
	note            int // in no answer
}

func (o *mcThing) row() string { return fmt.Sprintf("%s/%s=%d@%s", o.ns, o.name, o.label, o.owner) }

func (o *mcThing) object() *unstructured.Unstructured {
	u := uafwThing(uafwBacking, "Thing", o.ns, o.name, fmt.Sprint(o.label))
	_ = unstructured.SetNestedField(u.Object, o.owner, "spec", "owner")
	_ = unstructured.SetNestedField(u.Object, fmt.Sprint(o.note), "spec", "note")
	return u
}

// mcGrant is a Role or ClusterRole (ns "") with "get" on one resource, and its binding.
type mcGrant struct {
	ns, name, resource, only string // only: a resourceNames entry, or ""
	subjects                 []rbacv1.Subject
	role, binding            bool // exists
	uid                      int
}

func (g *mcGrant) roleObject() *unstructured.Unstructured {
	group := uafwBacking.Group
	if g.resource != "things" {
		group = mcChecks
	}
	rule := rbacv1.PolicyRule{Verbs: []string{"get"}, APIGroups: []string{group}, Resources: []string{g.resource}}
	if g.only != "" {
		rule.ResourceNames = []string{g.only}
	}
	meta := metav1.ObjectMeta{Namespace: g.ns, Name: g.name}
	if g.ns == "" {
		return i1883Unstructured(&rbacv1.ClusterRole{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "ClusterRole"}, ObjectMeta: meta, Rules: []rbacv1.PolicyRule{rule}})
	}
	return i1883Unstructured(&rbacv1.Role{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "Role"}, ObjectMeta: meta, Rules: []rbacv1.PolicyRule{rule}})
}

func (g *mcGrant) bindingObject() *unstructured.Unstructured {
	meta := metav1.ObjectMeta{Namespace: g.ns, Name: g.name, UID: types.UID(fmt.Sprintf("uid-%s-%d", g.name, g.uid))}
	if g.ns == "" {
		return i1883Unstructured(&rbacv1.ClusterRoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: meta, Subjects: g.subjects, RoleRef: rbacv1.RoleRef{APIGroup: icsRBACGroup, Kind: "ClusterRole", Name: g.name}})
	}
	return i1883Unstructured(&rbacv1.RoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "RoleBinding"},
		ObjectMeta: meta, Subjects: g.subjects, RoleRef: rbacv1.RoleRef{APIGroup: icsRBACGroup, Kind: "Role", Name: g.name}})
}

func (g *mcGrant) gvrs() (role, binding schema.GroupVersionResource) {
	if g.ns == "" {
		return i1883CRGVR, i1883CRBGVR
	}
	return icsRoleGVR, icsRBGVR
}

func mcRA(name string) *unstructured.Unstructured {
	stage := func(id, path string, uaf map[string]any) map[string]any {
		s := map[string]any{"name": id, "path": path, "verb": "GET",
			"filter": "[." + id + ".items[]? | {ns: .metadata.namespace, name: .metadata.name, label: .spec.label, owner: .spec.owner}] | sort_by(.ns, .name)"}
		if uaf != nil {
			s["userAccessFilter"] = uaf
		}
		return s
	}
	const all, inA = "/apis/things.krateo.io/v1/things", "/apis/things.krateo.io/v1/namespaces/ns-a/things"
	things := map[string]any{"verb": "get", "group": "things.krateo.io", "resource": "things", "namespaceFrom": ".metadata.namespace"}
	var stages []any
	filter := "{rows: .rows}"
	switch name {
	case "own":
		stages = []any{stage("rows", all, things)}
	case "in-a":
		stages = []any{stage("rows", inA, things)}
	case "clock":
		stages, filter = []any{stage("rows", all, things)}, "{rows: .rows, at: now}"
	case "edited":
		stages = []any{stage("rows", all, things)}
	case "edited-c1":
		name = "edited"
		stages = []any{stage("rows", all, map[string]any{"verb": "get", "group": mcChecks, "resource": "c1", "namespaceFrom": ".metadata.namespace"})}
	case "one":
		stages, filter = []any{stage("rows", all, things), map[string]any{"name": "one", "path": inA + "/t1", "verb": "GET",
			"continueOnError": true, "errorKey": "oneErr",
			"filter": "[.one | {ns: .metadata.namespace, name: .metadata.name, label: .spec.label, owner: .spec.owner}]"}}, "{rows: .rows, all: (.one // []), error: .oneErr}"
	case "refused":
		stages, filter = []any{stage("rows", all, things), map[string]any{"name": "notes", "path": "/apis/notes.krateo.io/v1/notes", "verb": "GET",
			"continueOnError": true, "errorKey": "notesErr"}}, "{rows: .rows, error: .notesErr}"
	case "twice":
		stages, filter = []any{stage("rows", all, things), stage("all", all, nil)}, "{rows: .rows, all: .all}"
	case "selected":
		stages = []any{stage("rows", all+"?fieldSelector=metadata.name%3Dt0", things)}
	case "owner":
		stages = []any{stage("rows", all, map[string]any{"verb": "get", "group": "things.krateo.io", "resource": "things", "namespaceFrom": ".spec.owner"})}
	case "set":
		stages = []any{stage("rows", all, map[string]any{"verb": "get", "group": mcChecks, "resourcesFrom": `["c1", "c2"]`, "namespaceFrom": ".metadata.namespace"})}
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "templates.krateo.io/v1", "kind": "RESTAction",
		"metadata": map[string]any{"name": name, "namespace": uafwRAns},
		"spec":     map[string]any{"api": stages, "filter": filter},
	}}
}

type mcWorld struct {
	t       *testing.T
	dyn     *dynamicfake.FakeDynamicClient
	ids     []icsIdentity
	rasMu   sync.Mutex
	ras     map[string]*unstructured.Unstructured
	handler http.Handler

	mu     sync.Mutex // guards the model, r, budget and log
	r      *rand.Rand
	things map[string]*mcThing
	grants []*mcGrant
	uids   int
	edited string // the resource that "edited" asks for: "" (things) or "c1"
	budget int    // changes the rebuild windows may still send
	log    []string

	dropped atomic.Uint64 // marks the test left out
}

func mcUser(name string) rbacv1.Subject {
	return rbacv1.Subject{Kind: "User", APIGroup: icsRBACGroup, Name: name}
}

// newMCWorld starts the whole read path over the objects.
func newMCWorld(t *testing.T, ids []icsIdentity, things []*mcThing, grants []*mcGrant) *mcWorld {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	i187RefresherEnv(t)
	t.Setenv("RESOLVED_CACHE_REFRESHER_PARALLELISM", "3")
	prevMode := xenv.TestMode()
	xenv.SetTestMode(true)
	t.Cleanup(func() { xenv.SetTestMode(prevMode) })
	reset := func() {
		cache.ResetRefresherForTest()
		cache.ResetResolvedCacheForTest()
		cache.ResetDepsForTest()
	}
	reset()
	t.Cleanup(reset)

	w := &mcWorld{t: t, ids: ids, ras: map[string]*unstructured.Unstructured{}, r: rand.New(rand.NewSource(1)), things: map[string]*mcThing{}, grants: grants}
	// Everybody may read the RESTActions, the public identity too: an answer of one who may
	// not is never stored.
	everybody := []rbacv1.Subject{
		{Kind: "Group", APIGroup: icsRBACGroup, Name: "system:authenticated"},
		{Kind: "Group", APIGroup: icsRBACGroup, Name: middleware.PublicGroup},
	}
	objs := []runtime.Object{
		i1883Unstructured(&rbacv1.ClusterRole{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "ClusterRole"}, ObjectMeta: metav1.ObjectMeta{Name: "everybody"},
			Rules: []rbacv1.PolicyRule{
				{Verbs: []string{"get", "list"}, APIGroups: []string{uafwRAGVR.Group}, Resources: []string{uafwRAGVR.Resource}},
				{Verbs: []string{"list"}, APIGroups: []string{uafwBacking.Group}, Resources: []string{uafwBacking.Resource}},
			}}),
		i1883Unstructured(&rbacv1.ClusterRoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "everybody", UID: "uid-everybody"}, Subjects: everybody,
			RoleRef: rbacv1.RoleRef{APIGroup: icsRBACGroup, Kind: "ClusterRole", Name: "everybody"}}),
	}
	for _, name := range mcRAs {
		w.ras[name] = mcRA(name)
		objs = append(objs, w.ras[name].DeepCopy())
	}
	for _, o := range things {
		w.things[o.ns+"/"+o.name] = o
		objs = append(objs, o.object())
	}
	for _, g := range grants {
		w.uids++
		g.uid = w.uids
		if g.role {
			objs = append(objs, g.roleObject())
		}
		if g.binding {
			objs = append(objs, g.bindingObject())
		}
	}
	w.dyn = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		i1883CRGVR: "ClusterRoleList", i1883CRBGVR: "ClusterRoleBindingList", icsRoleGVR: "RoleList", icsRBGVR: "RoleBindingList",
		uafwRAGVR: "RESTActionList", uafwBacking: "ThingList", mcNotes: "NoteList",
	}, objs...)
	watches := fakewatch.Install(w.dyn)
	ctx, cancel := context.WithCancel(context.Background())
	rw, err := cache.NewResourceWatcher(ctx, w.dyn)
	if err != nil {
		cancel()
		t.Fatalf("SETUP: NewResourceWatcher: %v", err)
	}
	prev := cache.Global()
	t.Cleanup(func() {
		rw.Stop()
		cancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
		cache.ResetPendingSubGenBumpsForTest()
		cache.ResetRBACSubGenForTest()
	})
	must := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("SETUP: %s: %v", what, err)
		}
	}
	for _, g := range []schema.GroupVersionResource{uafwBacking, uafwRAGVR, mcNotes} {
		_, synced := rw.EnsureResourceType(g)
		select {
		case <-synced:
		case <-time.After(mcWait):
			t.Fatalf("SETUP: %v did not sync", g)
		}
	}
	must("sync", rw.WaitForCacheSync(ctx, mcWait))
	must("watches", watches.WaitFor(mcWait, i1883CRGVR.Resource, i1883CRBGVR.Resource, icsRoleGVR.Resource, icsRBGVR.Resource, uafwRAGVR.Resource, uafwBacking.Resource))
	must("first publish", rw.WaitInitialRBACPublishForTest(mcWait))
	cache.RebuildRBACSnapshotForTest(rw)
	must("quiet", cache.WaitRBACRebuildQuiesceForTest(mcWait))
	cache.ResetBindingsByGVRIndexForTest()
	t.Cleanup(cache.ResetBindingsByGVRIndexForTest)
	cache.SeedBindingsIndexFromSnapshotForTest([]schema.GroupVersionResource{uafwRAGVR, uafwBacking})
	cache.ResetPendingSubGenBumpsForTest()
	cache.ResetRBACSubGenForTest()
	cache.SetGlobal(rw)
	rw.WaitToldForTest(t)
	for end := time.Now().Add(mcWait); !rw.IsServable(uafwRAGVR) || !rw.IsServable(uafwBacking) || !rw.IsServable(mcNotes); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("SETUP: the informers never became servable")
		}
	}

	t.Cleanup(restactionsapi.SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: "http://sa.invalid"}, nil
	}))
	t.Cleanup(setFetchObjectForTest(func(req *http.Request) objects.Result {
		w.rasMu.Lock()
		defer w.rasMu.Unlock()
		return objects.Result{GVR: uafwRAGVR, Unstructured: w.ras[req.URL.Query().Get("name")].DeepCopy()}
	}))
	t.Cleanup(setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true }))
	saRC := &rest.Config{Host: "http://sa.invalid"}
	saEP := &endpoints.Endpoint{ServerURL: "http://sa.invalid", Token: "tok-sa"}
	w.handler = &restActionHandler{authnNS: uafwRAns, saRC: saRC}

	refresh := func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		return resolveAndPopulateL1(ctx, in, saEP, saRC)
	}
	cache.RegisterRefreshFunc("restactions", refresh)
	cache.RegisterRefreshFunc(cache.CacheEntryClassApistage, refresh)
	rctx, rcancel := context.WithCancel(context.Background())
	t.Cleanup(rcancel)
	cache.StartRefresher(rctx)
	// The marks that are only counted are really left out here: the answers must stay right.
	if mcLeaveOut {
		t.Cleanup(cache.DropRightsMarksForTest(func(string) { w.dropped.Add(1) }))
	}
	// The last event may still be going through its marks when the resets run.
	t.Cleanup(func() { w.rest() })
	return w
}

// rest waits until no event is queued and the refresher has nothing in hand.
func (w *mcWorld) rest() {
	for end := time.Now().Add(mcWait); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		if cache.DepWatchStatsSnapshot().DeleteQueueDepth == 0 && cache.RefresherWorkSnapshot().Outstanding == 0 {
			time.Sleep(20 * time.Millisecond)
			if cache.DepWatchStatsSnapshot().DeleteQueueDepth == 0 && cache.RefresherWorkSnapshot().Outstanding == 0 {
				return
			}
		}
	}
}

// get is one request, through the real handler: the rows it answers, sorted.
func (w *mcWorld) get(id icsIdentity, ra string) (string, error) {
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://test.invalid"}))
	ctx = cache.WithInternalRESTConfig(ctx, &rest.Config{Host: "https://test.invalid"})
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: "http://test.invalid"})
	// As the middleware of the route does: with it the informer itself answers that a thing
	// is not there, and the answer is stored.
	ctx = cache.WithFallthroughScope(ctx, cache.ScopeCallRestactions)
	rec := httptest.NewRecorder()
	w.handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call?name="+ra, nil).WithContext(ctx))
	if rec.Code != http.StatusOK {
		return "", fmt.Errorf("%s asks for %s: %d %.300s", id, ra, rec.Code, rec.Body.String())
	}
	type row struct{ NS, Name, Label, Owner string }
	var body struct {
		Status struct{ Rows, All []row }
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		return "", fmt.Errorf("%s asks for %s: %v: %.300s", id, ra, err, rec.Body.String())
	}
	rows := func(rs []row) string {
		out := make([]string, len(rs))
		for i, r := range rs {
			out[i] = r.NS + "/" + r.Name + "=" + r.Label + "@" + r.Owner
		}
		sort.Strings(out)
		return strings.Join(out, " ")
	}
	return rows(body.Status.Rows) + " | " + rows(body.Status.All), nil
}

func mcMatches(s rbacv1.Subject, id icsIdentity) bool {
	switch s.Kind {
	case "User":
		return s.Name == id.user
	case "ServiceAccount":
		return "system:serviceaccount:"+s.Namespace+":"+s.Name == id.user
	}
	return s.Name == "system:authenticated" || slices.Contains(id.groups, s.Name)
}

func (w *mcWorld) allowed(id icsIdentity, resource, ns, name string) bool {
	for _, g := range w.grants {
		if g.role && g.binding && g.resource == resource && (g.ns == "" || g.ns == ns) && (g.only == "" || g.only == name) &&
			slices.ContainsFunc(g.subjects, func(s rbacv1.Subject) bool { return mcMatches(s, id) }) {
			return true
		}
	}
	return false
}

// truth is what the request must answer, from the model (the caller holds w.mu).
func (w *mcWorld) truth(id icsIdentity, ra string) string {
	var rows, all []string
	for _, o := range w.things {
		var see bool
		switch ra {
		case "own", "twice", "clock", "refused", "one":
			see = w.allowed(id, "things", o.ns, o.name)
		case "edited":
			see = w.allowed(id, map[string]string{"": "things", "c1": "c1"}[w.edited], o.ns, o.name)
		case "selected":
			see = o.name == "t0" && w.allowed(id, "things", o.ns, o.name)
		case "in-a":
			see = o.ns == "ns-a" && w.allowed(id, "things", o.ns, o.name)
		case "owner":
			see = w.allowed(id, "things", o.owner, o.name)
		case "set":
			see = w.allowed(id, "c1", o.ns, o.name) || w.allowed(id, "c2", o.ns, o.name)
		}
		if see {
			rows = append(rows, o.row())
		}
		if ra == "twice" || ra == "one" && o.ns == "ns-a" && o.name == "t1" && w.allowed(id, "things", o.ns, o.name) {
			all = append(all, o.row())
		}
	}
	sort.Strings(rows)
	sort.Strings(all)
	return strings.Join(rows, " ") + " | " + strings.Join(all, " ")
}

// settled waits until every answer is the truth, and fails when one stays wrong.
func (w *mcWorld) settled(what string) bool {
	w.t.Helper()
	if err := cache.WaitRBACRebuildQuiesceForTest(mcWait); err != nil {
		w.t.Fatalf("SETUP: %s: %v", what, err)
	}
	w.mu.Lock()
	w.budget = 0
	w.mu.Unlock()
	end := time.Now().Add(mcStale)
	for {
		wrong := ""
		for _, ra := range mcRAs {
			for _, id := range w.ids {
				got, err := w.get(id, ra)
				w.mu.Lock()
				want := w.truth(id, ra)
				w.mu.Unlock()
				if err != nil {
					wrong = err.Error()
				} else if got != want {
					wrong = fmt.Sprintf("%s asks for %s: answered [%s], the truth is [%s]", id, ra, got, want)
				}
			}
		}
		if wrong == "" {
			return true
		}
		if time.Now().After(end) {
			w.mu.Lock()
			defer w.mu.Unlock()
			w.t.Errorf("RED: %s: with nothing left to come, a stored answer stays wrong: %s\n  %d marks left out; history:\n  %s",
				what, wrong, w.dropped.Load(), strings.Join(w.log, "\n  "))
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (w *mcWorld) say(what string, err error) {
	if err != nil {
		w.t.Errorf("SETUP: %s: %v", what, err)
	}
	w.log = append(w.log, what)
}

// put creates or changes a thing; put(nil) of a key deletes it. The caller holds w.mu.
func (w *mcWorld) put(o *mcThing) {
	c := w.dyn.Resource(uafwBacking).Namespace(o.ns)
	var err error
	key, what := o.ns+"/"+o.name, "change "
	if w.things[key] == nil {
		what = "create "
		_, err = c.Create(context.Background(), o.object(), metav1.CreateOptions{})
	} else {
		_, err = c.Update(context.Background(), o.object(), metav1.UpdateOptions{})
	}
	w.things[key] = o
	w.say(what+o.row(), err)
}

// changeUnshown changes what no RESTAction shows of a thing, and waits until the marks of
// that are made: no answer says when it has arrived. The world is at rest before.
func (w *mcWorld) changeUnshown(o *mcThing) {
	w.t.Helper()
	marks := func() (n uint64) {
		for _, made := range cache.RightsMarksForTest() {
			n += made
		}
		return n
	}
	before, next := marks(), *o
	next.note++
	w.mu.Lock()
	w.put(&next)
	w.mu.Unlock()
	for end := time.Now().Add(mcWait); marks() == before; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			w.t.Fatalf("SETUP: the change of %s/%s made no mark", o.ns, o.name)
		}
	}
}

func (w *mcWorld) remove(o *mcThing) {
	delete(w.things, o.ns+"/"+o.name)
	w.say("delete "+o.ns+"/"+o.name, w.dyn.Resource(uafwBacking).Namespace(o.ns).Delete(context.Background(), o.name, metav1.DeleteOptions{}))
}

// changeThing is one random change of an object, sometimes several of the same one.
func (w *mcWorld) changeThing() {
	ns, name := mcNamespaces[w.r.Intn(len(mcNamespaces))], mcNames[w.r.Intn(len(mcNames))]
	for n := 1 + w.r.Intn(3); n > 0; n-- {
		o := w.things[ns+"/"+name]
		w.uids++
		next := &mcThing{ns: ns, name: name, label: w.uids, owner: mcNamespaces[w.r.Intn(len(mcNamespaces))]}
		if o != nil && w.r.Intn(3) > 0 {
			next.owner = o.owner
		}
		if o != nil && w.r.Intn(4) == 0 {
			w.remove(o)
			continue
		}
		w.put(next)
	}
}

// editRA is an edit of a RESTAction: another resource in its filter.
func (w *mcWorld) editRA() {
	name := "edited"
	if w.edited == "" {
		w.edited, name = "c1", "edited-c1"
	} else {
		w.edited = ""
	}
	ra := mcRA(name)
	w.rasMu.Lock()
	w.ras["edited"] = ra
	w.rasMu.Unlock()
	_, err := w.dyn.Resource(uafwRAGVR).Namespace(uafwRAns).Update(context.Background(), ra.DeepCopy(), metav1.UpdateOptions{})
	w.say("edit the RESTAction: it asks for "+name, err)
}

func mcSubjects(r *rand.Rand) []rbacv1.Subject {
	out := make([]rbacv1.Subject, 1+r.Intn(3))
	for i := range out {
		out[i] = i1883Subject(r)
	}
	return out
}

// changeRights is one random change of a role or a binding.
func (w *mcWorld) changeRights() {
	g := w.grants[w.r.Intn(len(w.grants))]
	roles, bindings := g.gvrs()
	ctx := context.Background()
	if w.r.Intn(2) == 0 {
		c := w.dyn.Resource(roles).Namespace(g.ns)
		if g.role && w.r.Intn(4) == 0 {
			g.role = false
			w.say("delete role "+g.name, c.Delete(ctx, g.name, metav1.DeleteOptions{}))
			return
		}
		g.resource, g.only = mcResources[w.r.Intn(len(mcResources))], ""
		if w.r.Intn(3) == 0 {
			g.only = mcNames[w.r.Intn(len(mcNames))]
		}
		var err error
		if g.role {
			_, err = c.Update(ctx, g.roleObject(), metav1.UpdateOptions{})
		} else {
			_, err = c.Create(ctx, g.roleObject(), metav1.CreateOptions{})
		}
		g.role = true
		w.say(fmt.Sprintf("role %s/%s: %s %s", g.ns, g.name, g.resource, g.only), err)
		return
	}
	c := w.dyn.Resource(bindings).Namespace(g.ns)
	if g.binding && w.r.Intn(3) == 0 {
		g.binding = false
		w.say("delete binding "+g.name, c.Delete(ctx, g.name, metav1.DeleteOptions{}))
		return
	}
	var err error
	if g.binding && len(g.subjects) > 1 && w.r.Intn(2) == 0 {
		g.subjects = g.subjects[1:] // one subject leaves, the others stay
	} else {
		g.subjects = mcSubjects(w.r)
	}
	if g.binding {
		_, err = c.Update(ctx, g.bindingObject(), metav1.UpdateOptions{})
	} else {
		w.uids++
		g.uid = w.uids
		_, err = c.Create(ctx, g.bindingObject(), metav1.CreateOptions{})
	}
	g.binding = true
	w.say(fmt.Sprintf("binding %s/%s: %d subjects", g.ns, g.name, len(g.subjects)), err)
}

func mcRandomWorld(t *testing.T, seed int64) *mcWorld {
	r := rand.New(rand.NewSource(seed))
	var things []*mcThing
	for i, ns := range mcNamespaces {
		for j, name := range mcNames {
			if r.Intn(3) > 0 {
				things = append(things, &mcThing{ns: ns, name: name, label: 10*i + j, owner: mcNamespaces[r.Intn(3)]})
			}
		}
	}
	var grants []*mcGrant
	for i, ns := range []string{"ns-a", "ns-a", "ns-b", "ns-b", "ns-c", ""} {
		g := &mcGrant{ns: ns, name: fmt.Sprintf("g%d", i), resource: mcResources[r.Intn(len(mcResources))], subjects: mcSubjects(r), role: r.Intn(4) > 0, binding: r.Intn(4) > 0}
		if r.Intn(4) == 0 {
			g.only = mcNames[r.Intn(len(mcNames))]
		}
		grants = append(grants, g)
	}
	w := newMCWorld(t, i1883Identities(), things, grants)
	w.r = r
	return w
}

func TestMarksCount_RandomHistoriesStayRightWithoutTheMarks(t *testing.T) {
	mcWith(t, mcEvery...)
	const worlds, steps = 6, 12
	counted, dropped, unknownStored := map[string]uint64{}, uint64(0), uint64(0)
	for seed := int64(1); seed <= worlds; seed++ {
		ok := t.Run(fmt.Sprintf("world-%d", seed), func(t *testing.T) {
			w := mcRandomWorld(t, 2026122600+seed)
			// Changes that land inside a rebuild of the RBAC snapshot.
			inside := func() {
				w.mu.Lock()
				defer w.mu.Unlock()
				if w.budget > 0 && w.r.Intn(2) == 0 {
					w.budget--
					w.changeThing()
				}
			}
			t.Cleanup(cache.SetRebuildWindowsForTest(cache.RebuildWindowsForTest{BeforeRead: inside, BeforeStore: inside, AfterStore: inside}))
			if !w.settled("at the start") {
				return
			}
			for step := 1; step <= steps; step++ {
				// Requests that compute while the changes arrive.
				stop, readers := make(chan struct{}), sync.WaitGroup{}
				for g := 0; g < 3; g++ {
					readers.Add(1)
					go func(i int) {
						defer readers.Done()
						for {
							select {
							case <-stop:
								return
							default:
							}
							if _, err := w.get(w.ids[i%len(w.ids)], mcRAs[i/len(w.ids)%len(mcRAs)]); err != nil {
								t.Errorf("SETUP: %v", err)
								return
							}
							i += 7
						}
					}(g)
				}
				w.mu.Lock()
				w.budget = 2
				for n := 2 + w.r.Intn(4); n > 0; n-- {
					switch w.r.Intn(12) {
					case 0, 1, 2:
						w.changeRights()
					case 3:
						w.editRA()
					default:
						w.changeThing()
					}
				}
				w.mu.Unlock()
				time.Sleep(time.Millisecond)
				close(stop)
				readers.Wait()
				if !w.settled(fmt.Sprintf("step %d", step)) {
					return
				}
			}
			for k, v := range cache.RightsMarksForTest() {
				counted[k] += v
			}
			dropped += w.dropped.Load()
			unknownStored += cache.RightsUnknownStoredForTest()
		})
		if !ok {
			return
		}
	}
	t.Logf("%d marks left out; counted: %v", dropped, counted)
	for _, k := range []string{"leave_out", "allowed", "unfiltered", "other_field", "identity_free", "clock", "exact"} {
		if counted[k] == 0 {
			t.Errorf("SETUP: no mark was counted as %s, so the histories say nothing about it: %v", k, counted)
		}
	}
	t.Logf("no_identity: %d marks, for %d of them nothing was stored under the key at that moment", counted["no_identity"], counted["no_identity"]-unknownStored)
	if unknownStored > 0 {
		t.Errorf("RED: for %d marks the counter did not know whose part it is, and the part was stored", unknownStored)
	}
	if dropped == 0 {
		t.Errorf("SETUP: nothing was left out")
	}
}

var mcOne = []icsIdentity{{"ics-u0", nil}}

// mcScript stores every answer, makes one change, and wants the truth again.
func mcScript(t *testing.T, things []*mcThing, grants []*mcGrant, want map[string]uint64, change func(w *mcWorld)) {
	t.Helper()
	w := newMCWorld(t, mcOne, things, grants)
	if !w.settled("at the start") {
		return
	}
	w.rest()
	before := cache.RightsMarksForTest()
	w.mu.Lock()
	change(w)
	w.mu.Unlock()
	if !w.settled("after the change") {
		return
	}
	w.rest()
	got := map[string]uint64{}
	for k, v := range cache.RightsMarksForTest() {
		if v > before[k] && k != "identity_free" {
			got[k] = v - before[k]
		}
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RED: the change was counted as %v, want %v", got, want)
	}
}

func mcGrantTo(ns, resource string) *mcGrant {
	return &mcGrant{ns: ns, name: "g-" + resource, resource: resource, subjects: []rbacv1.Subject{mcUser("ics-u0")}, role: true, binding: true}
}

// Nobody may see it: only the part that reads the list without a filter, and the one that
// looks at another field, are to be kept.
func TestMarksCount_APartThatAlsoReadsWithoutAFilterIsKept(t *testing.T) {
	mcScript(t, nil, []*mcGrant{mcGrantTo("ns-b", "things")}, map[string]uint64{"leave_out": 3, "unfiltered": 1, "other_field": 1}, func(w *mcWorld) {
		w.put(&mcThing{ns: "ns-a", name: "t0", label: 1, owner: "ns-c"})
	})
}

// The thing is in a namespace the person may not read, and its owner field names one they
// may: the RESTAction that filters by the owner shows it.
func TestMarksCount_AFilterOnAnotherFieldIsKept(t *testing.T) {
	mcScript(t, []*mcThing{{ns: "ns-b", name: "t0", label: 1, owner: "ns-c"}}, []*mcGrant{mcGrantTo("ns-c", "things")},
		map[string]uint64{"leave_out": 2, "unfiltered": 1, "other_field": 1}, func(w *mcWorld) {
			w.put(&mcThing{ns: "ns-b", name: "t0", label: 2, owner: "ns-c"})
		})
}

// The right to the second resource of the set alone shows the thing.
func TestMarksCount_EveryResourceOfTheSetIsAsked(t *testing.T) {
	mcScript(t, nil, []*mcGrant{mcGrantTo("ns-b", "c2")}, map[string]uint64{"leave_out": 1, "allowed": 1, "unfiltered": 1, "other_field": 1}, func(w *mcWorld) {
		w.put(&mcThing{ns: "ns-b", name: "t0", label: 1, owner: "ns-c"})
	})
}

// A right to one name shows that name and no other: the name is part of the question.
func TestMarksCount_TheNameIsPartOfTheQuestion(t *testing.T) {
	g := mcGrantTo("ns-b", "things")
	g.only = "t1"
	mcScript(t, nil, []*mcGrant{g}, map[string]uint64{"allowed": 1, "leave_out": 1, "unfiltered": 1, "other_field": 1}, func(w *mcWorld) {
		w.put(&mcThing{ns: "ns-b", name: "t1", label: 1, owner: "ns-c"})
	})
}

// A widget that gets the rows of a RESTAction, and a second one that gets them from the
// kept copy: both know that the list was filtered.
func TestMarksCount_AWidgetAndAKeptCopyCarryTheFilter(t *testing.T) {
	f := newUAFWidgetFixture(t)
	second := uafwWidget()
	second.SetName("uafw-panel-2")
	restore := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: uafwPanel, Unstructured: second.DeepCopy()}
	})
	defer restore()
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: uafwUser}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://test.invalid"}))
	ctx = cache.WithInternalRESTConfig(ctx, &rest.Config{Host: "https://test.invalid"})
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: "http://test.invalid"})
	rec := httptest.NewRecorder()
	(&widgetsHandler{authnNS: uafwRAns, saRC: &rest.Config{Host: "http://sa.invalid"}}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
	if rec.Code != http.StatusOK {
		t.Fatalf("SETUP: the second widget: %d %.300s", rec.Code, rec.Body.String())
	}
	parts := 0
	for _, k := range f.store.KeysForTest() {
		if e, ok := f.store.GetNoTouch(k); !ok || e == nil || e.Inputs == nil || e.Inputs.CacheEntryClass != "widgets" {
			continue
		}
		parts++
		got := cache.RightsEdgeForTest(k, cache.DepKey{GVR: uafwBacking, Name: "*"})
		if !strings.HasPrefix(got, "filtered:get|things.krateo.io|things") {
			t.Errorf("RED: widget %d: the list edge says %q, want the filter of the RESTAction", parts, got)
		}
		t.Logf("widget %d: %s", parts, got)
	}
	if parts != 2 {
		t.Fatalf("SETUP: %d widgets are stored, want 2", parts)
	}
	before := cache.RightsMarksForTest()
	uafwMutate(t, f.dyn, uafwThing(uafwBacking, "Thing", "team-b", "thing-b", "v2"), uafwBacking)
	var after map[string]uint64
	for end := time.Now().Add(mcStale); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		after = cache.RightsMarksForTest()
		if after["leave_out"]+after["untracked_stage"] >= before["leave_out"]+before["untracked_stage"]+2 {
			return
		}
	}
	t.Errorf("RED: a thing the person may not see changed, and the two widgets were counted as %v (before: %v)", after, before)
}

// A list with a selector: a thing the person may not see comes, changes and goes, and the
// answer stays right without those marks. One they may see, selected or not, is marked.
func TestMarksCount_ASelectionIsFilteredLikeAnyList(t *testing.T) {
	mcWith(t, "selected")
	things := []*mcThing{{ns: "ns-b", name: "t0", label: 1, owner: "ns-c"}, {ns: "ns-b", name: "t1", label: 1, owner: "ns-c"}}
	mcScript(t, things, []*mcGrant{mcGrantTo("ns-b", "things")}, map[string]uint64{"leave_out": 3, "allowed": 2}, func(w *mcWorld) {
		hidden := &mcThing{ns: "ns-a", name: "t0", label: 1, owner: "ns-c"}
		for _, step := range []func(){
			func() { w.put(hidden) },
			func() { w.put(&mcThing{ns: "ns-a", name: "t0", label: 2, owner: "ns-c"}) },
			func() { w.remove(w.things["ns-a/t0"]) },
			func() { w.put(&mcThing{ns: "ns-b", name: "t0", label: 2, owner: "ns-c"}) },
			func() { w.put(&mcThing{ns: "ns-b", name: "t1", label: 2, owner: "ns-c"}) },
		} {
			step()
			w.mu.Unlock()
			w.rest() // each one is an event of its own
			w.mu.Lock()
		}
	})
}

// A call that is refused, by its list or by its name, does not keep the mark: the refusal
// comes from the rights, and they are in the key. An answer that says the time does.
func TestRightsCount_ARefusedCallDoesNotKeepTheMark(t *testing.T) {
	mcWith(t, "one", "refused", "clock")
	mcScript(t, nil, []*mcGrant{mcGrantTo("ns-b", "things")}, map[string]uint64{"leave_out": 2, "clock": 1}, func(w *mcWorld) {
		w.put(&mcThing{ns: "ns-a", name: "t0", label: 1, owner: "ns-c"})
	})
}

// The person may read t1 by its name, and it is not there. A thing beside it that they may
// not see does not keep the mark; t1 itself always marks, and then it is in the answer.
func TestRightsCount_AMissingObjectMarksWhenItComes(t *testing.T) {
	mcWith(t, "one")
	g := mcGrantTo("ns-a", "things")
	g.only = "t1"
	mcScript(t, nil, []*mcGrant{g}, map[string]uint64{"leave_out": 1, "exact": 1}, func(w *mcWorld) {
		w.put(&mcThing{ns: "ns-a", name: "t0", label: 1, owner: "ns-c"})
		w.mu.Unlock()
		w.rest()
		w.mu.Lock()
		w.put(&mcThing{ns: "ns-a", name: "t1", label: 1, owner: "ns-c"})
	})
}

// A right comes, goes and comes back, and each time the thing had changed while the person
// could not see it, with no mark. The answer with the right must be the thing of now.
func TestRightsCount_ARightThatComesAndGoes(t *testing.T) {
	mcWith(t, mcEvery...)
	g := mcGrantTo("ns-a", "things")
	g.binding = false
	w := newMCWorld(t, mcOne, nil, []*mcGrant{mcGrantTo("ns-b", "c2"), g})
	step := func(what string, do func()) bool {
		w.mu.Lock()
		do()
		w.mu.Unlock()
		return w.settled(what)
	}
	bindings := w.dyn.Resource(icsRBGVR).Namespace("ns-a")
	for label := 1; label <= 3; label++ {
		if !step("the thing changes unseen", func() { w.put(&mcThing{ns: "ns-a", name: "t1", label: label, owner: "ns-c"}) }) ||
			!step("the right comes", func() {
				w.uids++
				g.binding, g.uid = true, w.uids
				_, err := bindings.Create(context.Background(), g.bindingObject(), metav1.CreateOptions{})
				w.say("the right comes", err)
			}) ||
			!step("the right goes", func() {
				g.binding = false
				w.say("the right goes", bindings.Delete(context.Background(), g.name, metav1.DeleteOptions{}))
			}) {
			return
		}
	}
	if w.dropped.Load() == 0 {
		t.Errorf("SETUP: no mark was left out")
	}
}

// A role that is bound to a group gets the right to the things in the same moment as a thing
// changes, and loses it again in the same moment as the next change; the order of the two
// alternates. A ClusterRole that is put together from others changes the same way: its rules
// are written anew. No answer may stay behind, whichever event is seen first.
func TestRightsLeaveOut_ARightThatComesTogetherWithAChange(t *testing.T) {
	g := &mcGrant{name: "team", resource: "c1", role: true, binding: true,
		subjects: []rbacv1.Subject{{Kind: "Group", APIGroup: icsRBACGroup, Name: "mc-team"}}}
	ids := []icsIdentity{{"ics-u0", []string{"mc-team"}}, {"ics-u1", nil}}
	w := newMCWorld(t, ids, nil, []*mcGrant{g})
	if !w.settled("at the start") {
		return
	}
	role := func(resource string) {
		g.resource = resource
		_, err := w.dyn.Resource(i1883CRGVR).Update(context.Background(), g.roleObject(), metav1.UpdateOptions{})
		w.say("the role is about "+resource, err)
	}
	for round := 1; round <= 40; round++ {
		resource := "things"
		if round%2 == 0 {
			resource = "c1"
		}
		w.mu.Lock()
		if round%4 < 2 {
			role(resource)
		}
		w.put(&mcThing{ns: "ns-a", name: "t1", label: round, owner: "ns-c"})
		if round%4 >= 2 {
			role(resource)
		}
		w.mu.Unlock()
		if !w.settled(fmt.Sprintf("round %d", round)) {
			return
		}
	}
	if w.dropped.Load() == 0 {
		t.Errorf("SETUP: no mark was left out")
	}
}

// The public identity is asked for with its own name and group: what one person may see
// makes no mark for it, and what it may see itself does. A mark of its answer is followed
// by a refresh as itself, or, where snowplow may not act for it, by the removal of the
// answer (resolve_populate.go): either way nobody reads the old one again.
func TestRightsLeaveOut_ThePublicIdentityHasItsOwnRights(t *testing.T) {
	mcWith(t, "own")
	for _, tc := range []struct {
		name      string
		permitted bool
	}{{"refreshed-as-itself", true}, {"removed", false}} {
		t.Run(tc.name, func(t *testing.T) { mcPublicIdentity(t, tc.permitted) })
	}
}

func mcPublicIdentity(t *testing.T, permitted bool) {
	i1334BGCapability(t, permitted)
	public := icsIdentity{middleware.PublicUsername, middleware.PublicGroups()}
	theirs := mcGrantTo("ns-b", "things")
	theirs.name, theirs.subjects = "g-public", []rbacv1.Subject{{Kind: "Group", APIGroup: icsRBACGroup, Name: middleware.PublicGroup}}
	w := newMCWorld(t, []icsIdentity{{"ics-u0", nil}, public}, nil, []*mcGrant{mcGrantTo("ns-a", "things"), theirs})
	if !w.settled("at the start") {
		return
	}
	for i, ns := range []string{"ns-a", "ns-b"} {
		w.rest()
		before, removed := cache.RightsMarksForTest(), UnauthenticatedRefreshRefused("evicted")
		w.mu.Lock()
		w.put(&mcThing{ns: ns, name: "t0", label: i, owner: "ns-c"})
		w.mu.Unlock()
		if !w.settled("a thing in " + ns) {
			return
		}
		w.rest()
		after := cache.RightsMarksForTest()
		if n := after["no_identity"] - before["no_identity"]; n != 0 {
			t.Errorf("SETUP: a thing in %s: %d answers were not stored, so this says nothing about their marks", ns, n)
		}
		if allowed, leftOut := after["allowed"]-before["allowed"], after["leave_out"]-before["leave_out"]; allowed != 1 || leftOut != 1 {
			t.Errorf("RED: a thing in %s: %d parts marked and %d left out, want one of each", ns, allowed, leftOut)
		}
		if got, want := UnauthenticatedRefreshRefused("evicted") > removed, ns == "ns-b" && !permitted; got != want {
			t.Errorf("RED: a thing in %s: the public answer was removed: %v, want %v", ns, got, want)
		}
	}
}

// Every mark is made here, as in production: the check compares each answer that only such
// marks renewed with the one before it, and finds none that is wrong. Every other change of a
// thing is one that no answer shows: the control must have both kinds, and tell them apart.
func TestMarksCount_TheCheckOfTheAnswersFindsNoneWrong(t *testing.T) {
	mcLeaveOut = false
	t.Cleanup(func() { mcLeaveOut = true })
	w := mcRandomWorld(t, 2026122699)
	if !w.settled("at the start") {
		return
	}
	w.rest()
	for step := 1; step <= 40; step++ {
		w.mu.Lock()
		w.uids++
		o := &mcThing{ns: mcNamespaces[w.r.Intn(3)], name: mcNames[w.r.Intn(3)], owner: mcNamespaces[w.r.Intn(3)], label: w.uids}
		if have := w.things[o.ns+"/"+o.name]; have != nil && w.r.Intn(3) == 0 {
			w.remove(have)
		} else {
			w.put(o)
		}
		now := w.things[o.ns+"/"+o.name]
		w.mu.Unlock()
		if !w.settled(fmt.Sprintf("step %d", step)) {
			return
		}
		w.rest()
		if now == nil {
			continue // it is gone
		}
		w.changeUnshown(now)
		w.rest()
		if !w.settled(fmt.Sprintf("step %d, and a change that no answer shows", step)) {
			return
		}
	}
	got := cache.MarksCheckForTest()
	sum := uint64(0)
	for name, n := range got {
		if name != "refreshes_total" {
			sum += n
		}
	}
	if got["wrong"] != 0 || got["wrong_after_failed"] != 0 || got["changed_by_time"] != 0 || got["changed_by_outside_data"] != 0 || sum != got["refreshes_total"] {
		t.Errorf("RED: %v: want none wrong and every refresh once", got)
	}
	if got["same"] == 0 {
		t.Errorf("SETUP: no answer was compared: %v", got)
	}
	control := cache.MarksControlForTest()
	if control["same"] == 0 || control["different"] == 0 {
		t.Errorf("RED: %v: the marks of people who may see the objects: want some that show and some that do not", control)
	}
	t.Logf("the check: %v; the control: %v; the marks: %v", got, control, cache.RightsMarksForTest())
}
