package api

// read_edges_1883_test.go — #1883: a cell depends on what its resolve READ.
//
// Every arm drives the REAL api.Resolve over a real ResourceWatcher (widgets and
// gadgets, both informed), with the requester's own clientconfig pointing at a
// fake apiserver whose answers the arm writes down. The assertions are the edges
// under the cell's key and what an event on the list then marks.
//
//	R1  a refused list leaves no edge, on the content and on the inline path; an
//	    event on it marks nothing; the body, the stage-outcome header, the
//	    per-identity sink and the log line are what a refused list has always had
//	    (the same values #961 pins for the apiserver's own 403).
//	R2  the edge stays wherever snowplow did not refuse the list itself: allowed,
//	    allowed and empty, an undecided check, no informer path (the apiserver's
//	    own 403), a type registered just now, userAccessFilter dropping all, a
//	    Table, a subresource, a query the informer cannot apply. For a requester
//	    without any RBAC grant, the apiserver answers 200 in the last three: a right
//	    from a webhook authorizer.
//	R3  a refused list does not make the key untracked (#603).
//	R4  a mixed fan-out: only the refused items leave no edge, with and without the
//	    cluster-list collapse.
//	R5  an event between the read and the record still refreshes the cell, for a
//	    coordinate somebody already depends on and for one nobody does.
//	R6  one stage is refused the list another stage of the resolve reads: the edge
//	    is there, and the cell does not call the list unread.
//	E1  an empty plan, once per kind of source, each with a real source stage, and
//	    the rule: any read of the resolve that nothing can refresh the cell for
//	    keeps the target's edge.
//	N1  the source's edge narrows (#603) with an empty plan behind it.
//	E2  the source's own event marks the cell, and the re-resolve has the items.
//
// Mutations (scripts in the PR's evidence), each RED on the named arm:
//	record-refused      noteRefusedList records the edge                      R1 R4
//	drop-undecided      a fall-through is taken for a refusal                 R2
//	taint-refused       noteRefusedList marks the coverage                    R3
//	predict-refusal     the check asked before the serving path               R2 (Table, subresource, query)
//	never-kept          a read gap is ignored                                 E1 (the kept rows)
//	always-kept         a gap without one                                     E1 (the dropped rows)
//	no-registry         the informer registry is not asked                    E1 deleted CRD
//	no-discovery-gap    a read with no coordinate is no gap                   E1 discovery, later stage
//	decide-at-the-plan  the edge is decided when the plan is empty            E1 later stage
//	no-nested-gap       an object resolved in process is no gap               E1 nested
//	no-403              the apiserver's unexplained 403 is no gap             E1
//	all-403             every apiserver 403 is a gap                          E1
//	no-register         emptyPlan does not register the target's informer     E1
//	record-lost         a new bucket does not inherit the type's last event   R5 cold

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	u1883None = "u1883-none" // no grant at all
	u1883Team = "u1883-team" // may list and get widgets in team-a and in the empty team-c
)

const (
	p1883Widgets  = "/apis/widgets.krateo.io/v1/widgets"
	p1883WidgetsA = "/apis/widgets.krateo.io/v1/namespaces/team-a/widgets"
	p1883WidgetsB = "/apis/widgets.krateo.io/v1/namespaces/team-b/widgets"
	p1883WidgetsC = "/apis/widgets.krateo.io/v1/namespaces/team-c/widgets"
	p1883Gadgets  = "/apis/gadgets.krateo.io/v1/gadgets"
)

var ra1883GVR = schema.GroupVersionResource{Group: "templates.krateo.io", Version: "v1", Resource: "restactions"}

type world1883 struct {
	t   *testing.T
	dyn dynamic.Interface
	// api answers the requester's own dials; the default refuses everything.
	api   http.HandlerFunc
	mu    sync.Mutex
	dials []string
	url   string
}

func newWorld1883(t *testing.T) *world1883 {
	t.Helper()
	iterFailFastRetries(t)
	var grants []runtime.Object
	for _, ns := range []string{"team-a", "team-c"} {
		grants = append(grants, &rbacv1.RoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "rb-1883"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: u1883Team}},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "c375-lister"},
		})
	}
	subj := []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: u375}}
	grants = append(grants, obj375(ra1883GVR, "RESTAction", "team-a", "nested"),
		&rbacv1.ClusterRole{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
			ObjectMeta: metav1.ObjectMeta{Name: "c1883-ra"},
			Rules:      []rbacv1.PolicyRule{{APIGroups: []string{ra1883GVR.Group}, Resources: []string{ra1883GVR.Resource}, Verbs: []string{"get"}}},
		},
		&rbacv1.ClusterRoleBinding{
			TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: "crb-1883-ra"}, Subjects: subj,
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "c1883-ra"},
		})
	w := &world1883{t: t, dyn: newWatcher375(t, grants...)}
	// Who may list what, written down here and checked against the evaluator, so
	// that no arm below runs on another premise than it names.
	for _, c := range []struct {
		user, ns string
		want     bool
	}{
		{u1883None, "team-a", false}, {u1883None, "", false},
		{u1883Team, "team-a", true}, {u1883Team, "team-c", true}, {u1883Team, "team-b", false}, {u1883Team, "", false},
		{u375, "", true}, {u375, "team-b", true},
	} {
		got, _, err := rbac.EvaluateRBAC(context.Background(), rbac.CollectionCheck(c.user, nil, f1WidgetsGVR, c.ns, ""))
		if err != nil || got != c.want {
			t.Fatalf("PRE: may %s list widgets in %q = %v (err %v), want %v", c.user, c.ns, got, err, c.want)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		w.mu.Lock()
		w.dials = append(w.dials, r.URL.RequestURI())
		w.mu.Unlock()
		rw.Header().Set("Content-Type", "application/json")
		if w.api != nil {
			w.api(rw, r)
			return
		}
		forbid1883(rw, r)
	}))
	t.Cleanup(srv.Close)
	w.url = srv.URL
	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	return w
}

func forbid1883(rw http.ResponseWriter, _ *http.Request) {
	rw.WriteHeader(http.StatusForbidden)
	_, _ = fmt.Fprint(rw, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"forbidden"}`)
}

func wait1883(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

type out1883 struct {
	ctx    context.Context
	dict   map[string]any
	header string
	forb   int64
	log    string
	edges  []string // "<resource>/<ns>/<name>"
	unread string
}

// resolve runs stages as user under key, as a customer's request does: the
// requester's own clientconfig, no internal credential.
func (w *world1883) resolve(user, key string, extras map[string]any, stages ...*templates.API) out1883 {
	w.t.Helper()
	w.mu.Lock()
	w.dials = nil
	w.mu.Unlock()
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	secret := kubeutil.MakeDNS1123Compatible(user) + "-clientconfig"
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		secret: {ObjectMeta: authnMeta("krateo-system", secret, user),
			Data: map[string][]byte{"server-url": []byte(w.url), "token": []byte("tok")}},
	}})
	cache.ForceSecretsCacheReadyForTest("krateo-system")
	defer func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() }()

	var buf bytes.Buffer
	ctx := cache.WithL1KeyContext(ctxWithUser(user), key)
	ctx, s := withSinks681(ctx)
	ctx = xcontext.BuildContext(ctx, xcontext.WithLogger(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))))
	ctx, outcomes := WithStageOutcomes(ctx)
	dict := Resolve(ctx, ResolveOptions{RC: &rest.Config{Host: w.url}, AuthnNS: "krateo-system", Items: stages, Extras: extras,
		RESTActionNamespace: "krateo-system", RESTActionName: "ra1883"})
	return out1883{ctx: ctx, dict: dict, header: outcomes.HeaderValue(), forb: s.forb.Stage(), log: buf.String(),
		edges: edges1883(key), unread: cache.UnreadLists(ctx, key)}
}

func edges1883(key string) []string {
	out := []string{}
	for _, e := range cache.Deps().EdgesUnder(key) {
		out = append(out, e.GVR.Resource+"/"+e.Namespace+"/"+e.Name)
	}
	sort.Strings(out)
	return out
}

func (w *world1883) dialed() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.dials...)
}

func has1883(edges []string, want string) bool {
	for _, e := range edges {
		if e == want {
			return true
		}
	}
	return false
}

func list1883(id, path string) *templates.API {
	return &templates.API{Name: id, Path: path, Verb: ptr.To(http.MethodGet), ContinueOnError: ptr.To(true), ErrorKey: ptr.To(id + "Err")}
}

func iter1883(id, path, iterator string, after string) *templates.API {
	s := list1883(id, path)
	s.DependsOn = &templates.Dependency{Name: after, Iterator: ptr.To(iterator)}
	return s
}

func counts1883() map[string]uint64 {
	m := map[string]uint64{}
	for _, c := range ListDependencySnapshot() {
		m[c.Outcome+"/"+c.Reason] = c.Count
	}
	return m
}

func TestIssue1883_R1_ARefusedListIsNoDependency(t *testing.T) {
	for _, path := range []string{"content", "inline"} {
		t.Run(path, func(t *testing.T) {
			w := newWorld1883(t)
			if path == "inline" {
				t.Setenv("RESOLVED_CACHE_ENABLED", "false")
				cache.ResetResolvedCacheForTest()
			}
			hook, marks := depRecordCapturedHook()
			cache.Deps().SetRefreshHook(hook)
			const key = "L1_1883_r1"
			before := counts1883()
			got := w.resolve(u1883None, key, nil, list1883("ra", p1883WidgetsA))

			if len(got.edges) != 0 {
				t.Errorf("RED: a list the requester was refused left the edges %v", got.edges)
			}
			if got.unread != "widgets.krateo.io|v1|widgets|team-a" {
				t.Errorf("the refused list was not noted: %q", got.unread)
			}
			if n := counts1883()["refused/none"] - before["refused/none"]; n != 1 {
				t.Errorf("snowplow_list_dependency_total refused moved by %d, want 1", n)
			}
			// As today.
			if d := w.dialed(); len(d) != 0 {
				t.Errorf("a refused list was dialed: %v", d)
			}
			if want := jsonOf(t, canonicalForbiddenBody(canonicalForbiddenAnswer(f1WidgetsGVR, "team-a", "", "list"))); jsonOf(t, accumulatedFirst(got.dict["raErr"])) != want {
				t.Errorf("errorKey\n got %s\nwant %s", jsonOf(t, got.dict["raErr"]), want)
			}
			if _, ok := got.dict["ra"]; ok || got.header != forbiddenHeader961 || got.forb != 1 {
				t.Errorf("stage value present=%v header=%s forbidden sink=%d", ok, got.header, got.forb)
			}
			lines := strings.Split(strings.TrimSpace(got.log), "\n")
			var line map[string]any
			if len(lines) != 1 || json.Unmarshal([]byte(lines[0]), &line) != nil {
				t.Fatalf("want one log line, got %q", got.log)
			}
			wantDispatch := map[string]string{"content": "apistage-content", "inline": "informer"}[path]
			if line["level"] != "WARN" || line["msg"] != "api call response failure" || line["dispatch"] != wantDispatch || line["name"] != "ra" {
				t.Errorf("log line %v", line)
			}
			// An event on the list marks nothing.
			cache.Deps().OnAdd(f1WidgetsGVR, "team-a", "new")
			if n := fc3CountKey(marks(), key); n != 0 {
				t.Errorf("RED: an event on the refused list marked the cell %d times", n)
			}
		})
	}
}

func TestIssue1883_R2_TheEdgeStaysWhereSnowplowDidNotRefuse(t *testing.T) {
	ok200 := func(body string) http.HandlerFunc {
		return func(rw http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprint(rw, body) }
	}
	var world *world1883
	widgetList := `{"apiVersion":"widgets.krateo.io/v1","kind":"WidgetList","items":[{"metadata":{"name":"from-the-apiserver"}}]}`
	for _, c := range []struct {
		name  string
		user  string
		stage *templates.API
		api   http.HandlerFunc
		prep  func(*testing.T)
		edge  string
		dials int
		body  string // must be in the stage value
	}{
		{name: "allowed", user: u1883Team, stage: list1883("ra", p1883WidgetsA), edge: "widgets/team-a/*", body: "widget-team-a"},
		{name: "allowed-empty", user: u1883Team, stage: list1883("ra", p1883WidgetsC), edge: "widgets/team-c/*", body: `"items":[]`},
		{name: "undecided", user: u1883None, stage: list1883("ra", p1883WidgetsA), edge: "widgets/team-a/*", dials: 1,
			prep: func(t *testing.T) { t.Cleanup(cache.DisableRBACSnapshotForTest()) }},
		{name: "no-informer-path/apiserver-403", user: u1883None, stage: list1883("ra", p1883WidgetsA), edge: "widgets/team-a/*", dials: 1,
			prep: func(t *testing.T) {
				prev := cache.Global()
				cache.SetGlobal(nil)
				t.Cleanup(func() { cache.SetGlobal(prev) })
			}},
		{name: "type-registered-just-now/apiserver-403", user: u1883None, stage: list1883("ra", p1883WidgetsA), edge: "widgets/team-a/*", dials: 1,
			prep: func(t *testing.T) {
				// The new informer's initial LIST does not return before the arm ends.
				release := make(chan struct{})
				world.dyn.(*dynamicfake.FakeDynamicClient).PrependReactor("list", f1WidgetsGVR.Resource,
					func(k8stesting.Action) (bool, runtime.Object, error) { <-release; return false, nil, nil })
				t.Cleanup(func() { close(release) })
				cache.Global().RemoveResourceType(f1WidgetsGVR)
			}},
		{name: "userAccessFilter-drops-all", user: u1883None, edge: "widgets//*", body: `"items":[]`,
			stage: func() *templates.API {
				s := list1883("ra", p1883Widgets)
				s.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "list", Group: f1WidgetsGVR.Group, Resource: "widgets", NamespaceFrom: ".metadata.namespace"}
				return s
			}(),
			prep: func(t *testing.T) {
				t.Cleanup(SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
					return &endpoints.Endpoint{ServerURL: "http://test.invalid", Token: "sa"}, nil
				}))
			}},
		{name: "table/webhook-right", user: u1883None, edge: "widgets/team-a/*", dials: 1, body: "from-the-apiserver", api: ok200(widgetList),
			stage: func() *templates.API {
				s := list1883("ra", p1883WidgetsA)
				s.Headers = []string{"Accept: application/json;as=Table;g=meta.k8s.io;v=v1"}
				return s
			}()},
		{name: "query-not-applicable/webhook-right", user: u1883None, edge: "widgets/team-a/*", dials: 1, body: "from-the-apiserver", api: ok200(widgetList),
			stage: list1883("ra", p1883WidgetsA+"?fieldSelector=spec.x%3Dy")},
		{name: "subresource/webhook-right", user: u1883None, edge: "", dials: 1, body: "from-the-apiserver",
			api:   ok200(`{"apiVersion":"widgets.krateo.io/v1","kind":"Widget","metadata":{"name":"from-the-apiserver"}}`),
			stage: list1883("ra", p1883WidgetsA+"/widget-team-a/status")},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld1883(t)
			world = w
			if c.prep != nil {
				c.prep(t)
			}
			w.api = c.api
			before := counts1883()
			got := w.resolve(c.user, "L1_1883_r2", nil, c.stage)
			want := c.edge
			if want == "" { // the subresource: whatever coordinate the path has today
				gvr, ns, name, ok := cache.ParseAPIServerPathToDep(c.stage.Path)
				if !ok {
					t.Fatalf("PRE: %s has no coordinate", c.stage.Path)
				}
				if name == "" {
					name = "*"
				}
				want = gvr.Resource + "/" + ns + "/" + name
			}
			if !has1883(got.edges, want) {
				t.Errorf("RED: the edge %s is gone: %v", want, got.edges)
			}
			if got.unread != "" || counts1883()["refused/none"] != before["refused/none"] {
				t.Errorf("counted as a refused list: %q", got.unread)
			}
			if d := w.dialed(); len(d) != c.dials {
				t.Errorf("dials %v, want %d", d, c.dials)
			}
			if c.body != "" && !strings.Contains(jsonOf(t, got.dict["ra"]), c.body) {
				t.Errorf("stage value %s does not carry %q (errors %s)", jsonOf(t, got.dict["ra"]), c.body, jsonOf(t, got.dict["raErr"]))
			}
		})
	}
}

func TestIssue1883_R3_ARefusedListLeavesTheKeyTracked(t *testing.T) {
	w := newWorld1883(t)
	const key = "L1_1883_r3"
	got := w.resolve(u1883Team, key, nil, list1883("no", p1883WidgetsB), list1883("yes", p1883WidgetsA))
	if got.header != `[{"name":"no","ok":false,"reason":"Forbidden"}]` {
		t.Fatalf("PRE: header %s", got.header)
	}
	if sc := cache.NarrowScopeFromContext(got.ctx, key); sc == nil || sc.Untracked() {
		t.Errorf("RED: a refused list marked the key as reading something no edge covers (scope=%v)", sc != nil)
	}
	// Control: a read with no coordinate does.
	w.api = func(rw http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprint(rw, `{"rows":[]}`) }
	got = w.resolve(u1883Team, "L1_1883_r3c", nil, list1883("ext", "/not/an/apiserver/path"))
	if sc := cache.NarrowScopeFromContext(got.ctx, "L1_1883_r3c"); sc == nil || !sc.Untracked() {
		t.Error("CONTROL: a read without a coordinate left the key tracked")
	}
}

func TestIssue1883_R4_AMixedFanOut(t *testing.T) {
	for _, collapse := range []bool{false, true} {
		t.Run(fmt.Sprintf("collapse=%v", collapse), func(t *testing.T) {
			w := newWorld1883(t)
			prev := clusterListCollapseEnabled // on in production: both arms set it
			clusterListCollapseEnabled = collapse
			t.Cleanup(func() { clusterListCollapseEnabled = prev })
			stage := func() *templates.API {
				return iter1883("ra", `${ "/apis/widgets.krateo.io/v1/namespaces/" + .ns + "/widgets" }`,
					`[{"ns":"team-a"},{"ns":"team-b"},{"ns":"team-c"}]`, "")
			}
			got := w.resolve(u1883Team, "L1_1883_r4", nil, stage())
			if want := []string{"widgets/team-a/*", "widgets/team-c/*"}; strings.Join(got.edges, " ") != strings.Join(want, " ") {
				t.Errorf("RED: edges %v, want %v: exactly the namespaces the requester may list", got.edges, want)
			}
			if got.unread != "widgets.krateo.io|v1|widgets|team-b" || got.forb != 1 {
				t.Errorf("refused items: noted %q, sink %d", got.unread, got.forb)
			}
			if v := jsonOf(t, got.dict["ra"]); !strings.Contains(v, "widget-team-a") || strings.Contains(v, "widget-team-b") {
				t.Errorf("stage value %s", v)
			}
			// The requester of the whole list: warm the cluster-wide cell, then fan out
			// again. Whatever the plan became, nothing it read is without an edge.
			w.resolve(u375, "L1_1883_r4w", nil, list1883("ra", p1883Widgets))
			got = w.resolve(u375, "L1_1883_r4all", nil, stage())
			want := []string{"widgets/team-a/*", "widgets/team-b/*", "widgets/team-c/*"}
			if collapse {
				want = []string{"widgets//*"}
			}
			if strings.Join(got.edges, " ") != strings.Join(want, " ") || got.unread != "" {
				t.Errorf("cluster-wide requester: edges %v (noted %q), want %v", got.edges, got.unread, want)
			}
		})
	}
}

// R5 — the edge is recorded after the read. The event is delivered by the
// dispatch seam right after the informer was read, before the worker records.
func TestIssue1883_R5_AnEventBetweenReadAndRecordStillRefreshes(t *testing.T) {
	for _, warm := range []bool{true, false} {
		t.Run(fmt.Sprintf("somebody-already-depends-on-the-list=%v", warm), func(t *testing.T) {
			w := newWorld1883(t)
			// Not warm: the list's bucket is created after the event, first by the
			// content cell's own record.
			const key = "L1_1883_r5"
			hook, marks := depRecordCapturedHook()
			cache.Deps().SetRefreshHook(hook)
			if warm {
				cache.Deps().RecordList(context.Background(), "L1_1883_other", f1WidgetsGVR, "team-a")
			}
			prev := dispatchViaInformerFn
			fired := 0
			dispatchViaInformerFn = func(ctx context.Context, call httpcall.RequestOptions) ([]byte, bool, context.Context) {
				raw, served, fctx := prev(ctx, call)
				if fired++; fired == 1 {
					if has1883(edges1883(key), "widgets/team-a/*") {
						t.Error("PRE: the edge is recorded before the read, so this arm does not look into the window")
					}
					cache.Deps().OnAdd(f1WidgetsGVR, "team-a", "landed-in-the-window")
				}
				return raw, served, fctx
			}
			defer func() { dispatchViaInformerFn = prev }()

			got := w.resolve(u1883Team, key, nil, list1883("ra", p1883WidgetsA))
			if fired == 0 || !has1883(got.edges, "widgets/team-a/*") {
				t.Fatalf("PRE: dispatches=%d edges=%v", fired, got.edges)
			}
			if n := fc3CountKey(marks(), key); n != 0 {
				t.Fatalf("PRE: the event itself marked the cell %d times: it had an edge already", n)
			}
			store := cache.ResolvedCache()
			if !store.PutResolvedIfGen(got.ctx, fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{}`)}, store.CaptureGen(key)) {
				t.Fatal("PRE: the Put was refused")
			}
			if n := fc3CountKey(marks(), key); n != 1 {
				t.Errorf("RED: the change that landed between the read and the record refreshes the cell %d times, want 1", n)
			}
		})
	}
}

// R6 — the same list twice in one resolve: refused as the requester's own read, and
// read by a userAccessFilter stage, whose items are filtered instead.
func TestIssue1883_R6_RefusedAndReadOnOneCoordinate(t *testing.T) {
	w := newWorld1883(t)
	t.Cleanup(SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: "http://test.invalid", Token: "sa"}, nil
	}))
	read := func() *templates.API {
		s := list1883("read", p1883Widgets)
		s.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "list", Group: f1WidgetsGVR.Group, Resource: "widgets", NamespaceFrom: ".metadata.namespace"}
		return s
	}
	for _, order := range [][]string{{"no", "read"}, {"read", "no"}} {
		t.Run(strings.Join(order, "-then-"), func(t *testing.T) {
			key := "L1_1883_r6_" + order[0]
			stages := map[string]*templates.API{"no": list1883("no", p1883Widgets), "read": read()}
			stages[order[1]].DependsOn = &templates.Dependency{Name: order[0]}
			got := w.resolve(u1883Team, key, nil, stages[order[0]], stages[order[1]])
			if v := jsonOf(t, got.dict["read"]); got.header != `[{"name":"no","ok":false,"reason":"Forbidden"}]` || !strings.Contains(v, "widget-team-a") || strings.Contains(v, "widget-team-b") {
				t.Fatalf("PRE: header %s, read %s", got.header, v)
			}
			if !has1883(got.edges, "widgets//*") {
				t.Errorf("RED: the list one stage reads left no edge: %v", got.edges)
			}
			store := cache.ResolvedCache()
			if !store.PutResolvedIfGen(got.ctx, fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{}`)}, store.CaptureGen(key)) {
				t.Fatal("PRE: the Put was refused")
			}
			if e, ok := store.GetNoTouch(key); !ok || e.UnreadLists() != 0 {
				t.Errorf("RED: the cell calls the list it reads unread (resident=%v)", ok)
			}
		})
	}
}

func TestIssue1883_E1_AnEmptyPlanDependsOnItsSources(t *testing.T) {
	const tgt = "gadgets//*"
	names := "[.src.items[]? | {name: .metadata.name}]"
	src := func(path string) *templates.API {
		s := list1883("src", path)
		s.Filter = ptr.To(names)
		return s
	}
	target := func(iterator string) *templates.API { return iter1883("tgt", p1883Gadgets, iterator, "src") }
	withFilter := func(s *templates.API, f string) *templates.API { s.Filter = ptr.To(f); return s }
	discovery := func(t *testing.T, w *world1883) {
		prev := w.api
		w.api = func(rw http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/apis/late.krateo.io/v1" {
				_, _ = fmt.Fprint(rw, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"late.krateo.io/v1","resources":[]}`)
				return
			}
			if prev != nil {
				prev(rw, r)
				return
			}
			forbid1883(rw, r)
		}
		withDiscoverySARESTConfig(t, &rest.Config{Host: w.url})
	}
	for _, c := range []struct {
		name   string
		user   string
		extras map[string]any
		stages []*templates.API
		prep   func(*testing.T, *world1883)
		keep   string   // the reason the target keeps its edge, "" = no edge
		edges  []string // must be there
	}{
		{name: "allowed-list-empty", user: u375, stages: []*templates.API{src(p1883WidgetsC), target(".src")}, edges: []string{"widgets/team-c/*"}},
		{name: "refused-list", user: u1883None, stages: []*templates.API{src(p1883WidgetsA), target(".src // []")}},
		{name: "refused-object/apiserver-403-explained-by-RBAC", user: u1883None,
			stages: []*templates.API{withFilter(list1883("src", p1883WidgetsA+"/widget-team-a"), `if .src.metadata.name then [true] else [] end`), target(".src // []")},
			edges:  []string{"widgets/team-a/widget-team-a"}},
		{name: "apiserver-403-not-explained-by-RBAC", user: u1883Team, keep: readGapApiserverRefused,
			stages: []*templates.API{func() *templates.API {
				s := list1883("src", p1883WidgetsA)
				s.Headers = []string{"Accept: application/json;as=Table;g=meta.k8s.io;v=v1"}
				return s
			}(), target(".src // []")}},
		{name: "absent-object", user: u1883Team,
			prep: func(_ *testing.T, w *world1883) {
				w.api = func(rw http.ResponseWriter, _ *http.Request) {
					rw.WriteHeader(http.StatusNotFound)
					_, _ = fmt.Fprint(rw, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
				}
			},
			stages: []*templates.API{list1883("src", p1883WidgetsA+"/ghost"), target(".src // []")},
			edges:  []string{"widgets/team-a/ghost"}},
		{name: "discovery-group-version", user: u375, prep: discovery, keep: readGapNoDependency,
			stages: []*templates.API{withFilter(list1883("src", "/apis/late.krateo.io/v1"), "[.src.resources[]?]"), target(".src")}},
		{name: "source-CRD-deleted-meanwhile", user: u375, keep: readGapNoInformer,
			// The source is read and empty. Then its CRD goes, and its informer with it,
			// while the next stage waits for the apiserver: no event of it can arrive.
			prep: func(_ *testing.T, w *world1883) {
				w.api = func(rw http.ResponseWriter, _ *http.Request) {
					cache.Global().RemoveResourceType(f1WidgetsGVR)
					_, _ = fmt.Fprint(rw, `{"apiVersion":"widgets.krateo.io/v1","kind":"WidgetList","items":[]}`)
				}
			},
			stages: func() []*templates.API {
				slow, tgt := list1883("slow", p1883WidgetsA), target(".src")
				slow.Headers = []string{"Accept: application/json;as=Table;g=meta.k8s.io;v=v1"}
				slow.DependsOn = &templates.Dependency{Name: "src"}
				tgt.DependsOn.Name = "slow"
				return []*templates.API{src(p1883WidgetsC), slow, tgt}
			}()},
		{name: "nested-RESTAction", user: u375, keep: readGapNested, edges: []string{"restactions/team-a/nested"},
			prep: func(t *testing.T, _ *world1883) {
				_, synced := cache.Global().EnsureResourceType(ra1883GVR)
				select {
				case <-synced:
				case <-time.After(10 * time.Second):
					t.Fatal("PRE: the restactions informer did not sync")
				}
				wait1883(t, "the restactions informer to serve", func() bool { return cache.Global().IsServable(ra1883GVR) })
				stub := &seamStub{ret: []byte(`{"kind":"RESTAction","status":{"rows":[]}}`)}
				stub.install(t)
				t.Cleanup(func() {
					if n := stub.calls.Load(); n != 1 || stub.lastRef.Name != "nested" {
						t.Errorf("PRE: the source was resolved in process %d times (%s)", n, stub.lastRef.Name)
					}
				})
			},
			stages: []*templates.API{func() *templates.API {
				s := withFilter(list1883("src", "/apis/templates.krateo.io/v1/namespaces/team-a/restactions/nested"), "[.src.status.rows[]?]")
				s.Resolve = ptr.To(true)
				return s
			}(), target(".src")}},
		{name: "extras", user: u375, extras: map[string]any{"vals": []any{}}, stages: []*templates.API{iter1883("tgt", p1883Gadgets, ".vals", "")}},
		{name: "access-stage", user: u1883None,
			stages: []*templates.API{{Name: "src", Access: &templates.AccessSpec{Verb: "list", Group: f1WidgetsGVR.Group, Resource: "widgets"}},
				target("[.src[] | select(.allowed)]")}},
		{name: "userAccessFilter-drops-all", user: u1883None, edges: []string{"widgets//*"},
			prep: func(t *testing.T, _ *world1883) {
				t.Cleanup(SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
					return &endpoints.Endpoint{ServerURL: "http://test.invalid", Token: "sa"}, nil
				}))
			},
			stages: []*templates.API{func() *templates.API {
				s := src(p1883Widgets)
				s.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "list", Group: f1WidgetsGVR.Group, Resource: "widgets", NamespaceFrom: ".metadata.namespace"}
				return s
			}(), target(".src")}},
		{name: "a-gap-in-a-later-stage-keeps-it", user: u375, prep: discovery, keep: readGapNoDependency, edges: []string{"widgets/team-c/*"},
			// The iterator does not read the discovery document, and could not: that stage
			// runs last. The rule does not look: an edge too many, never one too few.
			stages: func() []*templates.API {
				last := withFilter(list1883("last", "/apis/late.krateo.io/v1"), "[.last.resources[]?]")
				last.DependsOn = &templates.Dependency{Name: "tgt"}
				return []*templates.API{src(p1883WidgetsC), target(".src"), last}
			}()},
	} {
		t.Run(c.name, func(t *testing.T) {
			w := newWorld1883(t)
			if c.prep != nil {
				c.prep(t, w)
			}
			const key = "L1_1883_e1"
			cache.Global().RemoveResourceType(g375Gadgets) // the stage itself must register its target
			before := counts1883()
			got := w.resolve(c.user, key, c.extras, c.stages...)
			if _, ran := got.dict["tgt"]; ran {
				t.Fatalf("PRE: the target stage sent a request: %s", jsonOf(t, got.dict))
			}
			moved := func(k string) uint64 { return counts1883()[k] - before[k] }
			if c.keep == "" {
				if has1883(got.edges, tgt) {
					t.Errorf("RED: the target of a stage that sent no request is a dependency: %v", got.edges)
				}
				if !strings.Contains(got.unread, "gadgets.krateo.io|v1|gadgets|") || moved("empty_plan/none") != 1 {
					t.Errorf("not noted (%q) or not counted once (%d)", got.unread, moved("empty_plan/none"))
				}
			} else {
				if !has1883(got.edges, tgt) {
					t.Errorf("RED: %s: nothing refreshes the cell for its source, and the target's edge is gone: %v", c.keep, got.edges)
				}
				if moved("kept_for_gap/"+c.keep) != 1 {
					t.Errorf("kept_for_gap/%s moved by %d, want 1 (%v)", c.keep, moved("kept_for_gap/"+c.keep), counts1883())
				}
			}
			for _, e := range c.edges {
				if !has1883(got.edges, e) {
					t.Errorf("the source's own edge %s is missing: %v", e, got.edges)
				}
			}
			if !cache.Global().IsRegistered(g375Gadgets) {
				t.Error("the target's informer is not registered")
			}
		})
	}
}

// E2 — the cell of an empty plan follows its source: the source's own event marks
// it, through the real informer, and the re-resolve reads the target.
func TestIssue1883_E2_TheSourcesEventBringsTheTarget(t *testing.T) {
	w := newWorld1883(t)
	const key = "L1_1883_e2"
	stages := func() []*templates.API {
		s := list1883("src", p1883WidgetsC)
		s.Filter = ptr.To("[.src.items[]? | {name: .metadata.name}]")
		return []*templates.API{s, iter1883("tgt", p1883Gadgets, ".src", "src")}
	}
	got := w.resolve(u375, key, nil, stages()...)
	if _, ran := got.dict["tgt"]; ran || has1883(got.edges, "gadgets//*") {
		t.Fatalf("PRE: %v", got.edges)
	}
	hook, marks := depRecordCapturedHook()
	cache.Deps().SetRefreshHook(hook)
	cache.Deps().OnAdd(g375Gadgets, "team-a", "a-gadget-event")
	if n := fc3CountKey(marks(), key); n != 0 {
		t.Errorf("RED: an event on the target, which was never read, marked the cell %d times", n)
	}
	if _, err := w.dyn.Resource(f1WidgetsGVR).Namespace("team-c").Create(context.Background(),
		obj375(f1WidgetsGVR, "Widget", "team-c", "first"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	wait1883(t, "the source's event to mark the cell", func() bool { return fc3CountKey(marks(), key) > 0 })
	got = w.resolve(u375, key, nil, stages()...)
	if v := jsonOf(t, got.dict["tgt"]); !strings.Contains(v, "gadget-team-a") {
		t.Errorf("the re-resolve does not carry the target: %s", v)
	}
	if !has1883(got.edges, "gadgets//*") {
		t.Errorf("the target is read now and has no edge: %v", got.edges)
	}
}

// N1 — the empty plan's target used to be an edge no call serves, which widens
// only itself. The source's own edge narrows as it did, and the target no longer
// has a row at all.
func TestIssue1883_N1_TheSourcesEdgeStillNarrows(t *testing.T) {
	w := newWorld1883(t)
	src := func() *templates.API {
		s := list1883("src", p1883Widgets)
		s.Filter = ptr.To("[.src.items[]? | {name: .metadata.name}]")
		return s
	}
	state := func(key string, stages ...*templates.API) (string, []string) {
		got := w.resolve(u375, key, nil, stages...)
		cache.NarrowScopeFromContext(got.ctx, key).Commit() // the key's terminal Put
		return cache.ListInterestStateForTest(key, dk765()), got.edges
	}
	control, _ := state("L1_1883_n1c", src())
	if !strings.HasPrefix(control, "narrowed:") {
		t.Fatalf("PRE: the source alone does not narrow: %q", control)
	}
	got, edges := state("L1_1883_n1", src(), iter1883("tgt", p1883Gadgets, `[.src[] | select(.name == "nobody")]`, "src"))
	if !strings.HasPrefix(got, "narrowed:") {
		t.Errorf("RED: the source's edge is %q with an empty plan behind it, %q alone", got, control)
	}
	if has1883(edges, "gadgets//*") {
		t.Errorf("RED: the target is a dependency: %v", edges)
	}
}
