package api

// answer_shape_test.go: how the userAccessFilter reads an answer. A Kubernetes
// LIST is judged entry by entry, anything else as a whole.
//
// The expectations come from shpAllows, Kubernetes' RBAC decision over the table
// shpGrants. It never calls snowplow's evaluator, which reads RBAC objects built
// from the same table (or, with the cache off, reviews answered by shpAllows).

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	authv1 "k8s.io/api/authorization/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	shpGroup = "stock.example.test"
	shpNS    = "team-a"

	shpNone  = "none"
	shpOther = "another_namespace"
	shpOneNS = "one_namespace"
	shpOne   = "one_name"
	shpWhole = "whole_cluster"
)

var (
	shpShelves = schema.GroupVersionResource{Group: shpGroup, Version: "v1", Resource: "shelves"}
	shpRAs     = schema.GroupVersionResource{Group: templates.Group, Version: templates.Version, Resource: "restactions"}

	shpUsers = []string{shpNone, shpOther, shpOneNS, shpOne, shpWhole}
	shpArms  = []string{"own_copy", "apiserver"}
)

type shpGrant struct {
	gr       schema.GroupResource
	ns, name string // ns "": the whole cluster; name "": every name
	verbs    []string
}

var shpRead = []string{"get", "list"}

var shpGrants = map[string][]shpGrant{
	shpOther: {{shpShelves.GroupResource(), "team-b", "", shpRead}},
	shpOneNS: {{shpShelves.GroupResource(), shpNS, "", shpRead}, {shpRAs.GroupResource(), shpNS, "", shpRead}},
	shpOne:   {{shpShelves.GroupResource(), shpNS, "array", []string{"get"}}},
	shpWhole: {{shpShelves.GroupResource(), "", "", shpRead}, {shpRAs.GroupResource(), "", "", shpRead}},
}

// shpAllows is Kubernetes' decision. A rule with resourceNames needs the name.
func shpAllows(user, verb string, gr schema.GroupResource, ns, name string) bool {
	for _, g := range shpGrants[user] {
		if g.gr != gr || (g.ns != "" && g.ns != ns) || (g.name != "" && g.name != name) {
			continue
		}
		for _, v := range g.verbs {
			if v == verb {
				return true
			}
		}
	}
	return false
}

func shpRBAC() []runtime.Object {
	tm := func(k string) metav1.TypeMeta {
		return metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: k}
	}
	var out []runtime.Object
	for _, u := range shpUsers {
		for _, g := range shpGrants[u] {
			name := strings.ReplaceAll(u, "_", "-") + "-" + g.gr.Resource
			rule := rbacv1.PolicyRule{APIGroups: []string{g.gr.Group}, Resources: []string{g.gr.Resource}, Verbs: g.verbs}
			if g.name != "" {
				rule.ResourceNames = []string{g.name}
			}
			subjects := []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: u}}
			ref := rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name}
			out = append(out, &rbacv1.ClusterRole{TypeMeta: tm("ClusterRole"), ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: []rbacv1.PolicyRule{rule}})
			if g.ns == "" {
				out = append(out, &rbacv1.ClusterRoleBinding{TypeMeta: tm("ClusterRoleBinding"), ObjectMeta: metav1.ObjectMeta{Name: name}, Subjects: subjects, RoleRef: ref})
			} else {
				out = append(out, &rbacv1.RoleBinding{TypeMeta: tm("RoleBinding"), ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: g.ns}, Subjects: subjects, RoleRef: ref})
			}
		}
	}
	return out
}

func shpEntries() []any {
	return []any{
		map[string]any{"sku": "s1"},
		map[string]any{"sku": "s2", "metadata": map[string]any{"name": "s2", "namespace": "team-b"}},
	}
}

func shpObject(gvr schema.GroupVersionResource, kind, ns, name string) map[string]any {
	return map[string]any{
		"apiVersion": gvr.GroupVersion().String(),
		"kind":       kind,
		"metadata":   map[string]any{"name": name, "namespace": ns, "uid": "uid-" + name},
		"spec":       map[string]any{"note": "note of " + name},
	}
}

// shpObjects returns the objects of a type, made anew: nobody shares them.
func shpObjects(gvr schema.GroupVersionResource) []map[string]any {
	if gvr == shpRAs {
		return []map[string]any{shpObject(shpRAs, "RESTAction", shpNS, "inner")}
	}
	if gvr != shpShelves {
		return nil
	}
	var out []map[string]any
	for _, o := range []struct {
		ns, name string
		set      bool
		items    any
	}{
		{shpNS, "array", true, shpEntries()},
		{shpNS, "array-and-spec", true, shpEntries()},
		{shpNS, "map", true, map[string]any{"s1": map[string]any{"sku": "s1"}}},
		{shpNS, "null", true, nil},
		{shpNS, "text", true, "s1, s2"},
		{shpNS, "without", false, nil},
		{"team-b", "elsewhere", true, shpEntries()},
	} {
		m := shpObject(shpShelves, "Shelf", o.ns, o.name)
		if o.set {
			m["items"] = o.items
		}
		if o.name == "array" {
			delete(m, "spec") // the fields of a LIST, and a name
		}
		out = append(out, m)
	}
	return out
}

func shpMeta(o map[string]any, field string) string {
	s, _, _ := unstructured.NestedString(o, "metadata", field)
	return s
}

// shpServices are the answers of services, each below its own /proxy.
var shpServices = map[string]string{
	"entries": `{"items":[{"sku":"a","metadata":{"namespace":"team-a"}},{"sku":"b","metadata":{"namespace":"team-b"}}]}`,
	"null":    `{"items":null}`,
	"map":     `{"items":{"a":{"sku":"a"}}}`,
}

// shpOneValues are answers that are no LIST. Each is asked for below a service's
// /proxy and judged as one value, by the right in the namespace namespaceFrom
// reads from it: ns, "" for the whole cluster. nobody: it can't be read there.
var shpOneValues = []struct {
	name, body, namespaceFrom, ns string
	nobody                        bool
}{
	{"no-items", `{"kind":"Note","metadata":{"namespace":"team-a"}}`, ".metadata.namespace", shpNS, false},
	{"spec", `{"metadata":{"namespace":"team-a"},"spec":{"note":"n"},"items":[{"metadata":{"namespace":"team-a"}},{"metadata":{"namespace":"team-b"}}]}`, ".metadata.namespace", shpNS, false},
	{"total", `{"items":[{"metadata":{"namespace":"team-a"}}],"total":1}`, ".metadata.namespace", "", false},
	{"null-and-more", `{"items":null,"note":"n"}`, ".metadata.namespace", "", false},
	{"text", `"team-a"`, ".", shpNS, false},
	{"number", `42`, ".", "42", false},
	{"true", `true`, ".", "true", false},
	{"text-without-a-namespace", `"a text"`, `try .metadata.namespace catch ""`, "", false},
	{"text-and-a-field", `"a text"`, ".metadata.namespace", "", true},
}

// shpLists are LISTs of aggregated APIs, by path: the metrics APIs and the
// pending workloads of Kueue. Each has an entry of team-a and one of team-b.
var shpLists = []struct{ name, path, body, namespaceFrom string }{
	{"pod-metrics", "/apis/metrics.k8s.io/v1beta1/pods",
		`{"kind":"PodMetricsList","apiVersion":"metrics.k8s.io/v1beta1","metadata":{},"items":[` +
			`{"metadata":{"name":"a","namespace":"team-a"},"containers":[]},{"metadata":{"name":"b","namespace":"team-b"},"containers":[]}]}`,
		".metadata.namespace"},
	{"custom-metrics", "/apis/custom.metrics.k8s.io/v1beta2/namespaces/team-a/pods/a/memory",
		`{"kind":"MetricValueList","apiVersion":"custom.metrics.k8s.io/v1beta2","metadata":{},"items":[` +
			`{"describedObject":{"name":"a","namespace":"team-a"},"value":"1"},{"describedObject":{"name":"b","namespace":"team-b"},"value":"2"}]}`,
		".describedObject.namespace"},
	{"pending-workloads", "/apis/visibility.kueue.x-k8s.io/v1beta2/clusterqueues/q/pendingworkloads",
		`{"kind":"PendingWorkloadsSummary","apiVersion":"visibility.kueue.x-k8s.io/v1beta2","metadata":{"creationTimestamp":null},"items":[` +
			`{"metadata":{"name":"a","namespace":"team-a"},"priority":0},{"metadata":{"name":"b","namespace":"team-b"},"priority":0}]}`,
		".metadata.namespace"},
}

const shpTable = `{"apiVersion":"meta.k8s.io/v1","kind":"Table","metadata":{"resourceVersion":"1"},` +
	`"columnDefinitions":[{"name":"Name","type":"string"}],"rows":[{"cells":["array"]}]}`

type shpEnv struct {
	rw    *cache.ResourceWatcher
	sa    *httptest.Server
	dials atomic.Int64
	asked int64 // requests to the apiserver in the last resolve
}

func (e *shpEnv) serve(w http.ResponseWriter, r *http.Request) {
	e.dials.Add(1)
	w.Header().Set("Content-Type", "application/json")
	path := strings.TrimSuffix(r.URL.Path, "/status")
	if svc, ok := strings.CutPrefix(path, "/api/v1/namespaces/"+shpNS+"/services/"); ok {
		svc = strings.TrimSuffix(svc, "/proxy")
		if body, ok := shpServices[svc]; ok {
			_, _ = io.WriteString(w, body)
			return
		}
		for _, v := range shpOneValues {
			if v.name == svc {
				_, _ = io.WriteString(w, v.body)
				return
			}
		}
	}
	for _, l := range shpLists {
		if l.path == path {
			_, _ = io.WriteString(w, l.body)
			return
		}
	}
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(path)
	if ok && name == "" && strings.Contains(r.Header.Get("Accept"), "as=Table") {
		_, _ = io.WriteString(w, shpTable)
		return
	}
	items := []any{}
	for _, o := range shpObjects(gvr) {
		if ns != "" && shpMeta(o, "namespace") != ns {
			continue
		}
		if name != "" && shpMeta(o, "name") == name {
			_ = json.NewEncoder(w).Encode(o)
			return
		}
		items = append(items, o)
	}
	if !ok || name != "" || len(items) == 0 {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"apiVersion": gvr.GroupVersion().String(), "kind": "List",
		"metadata": map[string]any{"resourceVersion": "1"}, "items": items})
}

func newShpEnv(t *testing.T) *shpEnv {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	kinds := dispatchTestListKinds()
	kinds[shpShelves], kinds[shpRAs] = "ShelfList", "RESTActionList"
	kinds[schema.GroupVersionResource{Version: "v1", Resource: "services"}] = "ServiceList"
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(dispatchTestScheme(), kinds, shpRBAC()...)
	// The fake's own store takes an object with an array `items` for a list, so
	// the two types are listed from here.
	for _, gvr := range []schema.GroupVersionResource{shpShelves, shpRAs} {
		dyn.PrependReactor("list", gvr.Resource, func(k8stesting.Action) (bool, runtime.Object, error) {
			l := &unstructured.UnstructuredList{}
			l.SetAPIVersion(gvr.GroupVersion().String())
			l.SetKind(kinds[gvr])
			l.SetResourceVersion("1")
			for _, o := range shpObjects(gvr) {
				l.Items = append(l.Items, unstructured.Unstructured{Object: o})
			}
			return true, l, nil
		})
	}
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil || rw == nil {
		t.Fatalf("SETUP: NewResourceWatcher: %v", err)
	}
	t.Cleanup(func() { rw.Stop(); time.Sleep(50 * time.Millisecond) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(ctx, 10*time.Second); err != nil {
		t.Fatalf("SETUP: WaitForCacheSync: %v", err)
	}
	waitOwnRBACPublish(t, rw)
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	for _, gvr := range []schema.GroupVersionResource{shpShelves, shpRAs} {
		rw.EnsureResourceType(gvr)
		if !rw.WaitForGVRSync(ctx, gvr, 10*time.Second) {
			t.Fatalf("SETUP: the informer of %s has not synced", gvr)
		}
	}

	e := &shpEnv{rw: rw}
	e.sa = httptest.NewServer(http.HandlerFunc(e.serve))
	t.Cleanup(e.sa.Close)
	t.Cleanup(SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: e.sa.URL, Token: "made-up"}, nil
	}))
	t.Cleanup(SetInClusterConfigForTest(func() (*rest.Config, error) {
		return &rest.Config{Host: e.sa.URL, BearerToken: "made-up"}, nil
	}))
	t.Cleanup(rbac.SetSARClientsetForTest(func(_ context.Context, ep endpoints.Endpoint) (kubernetes.Interface, error) {
		user := strings.TrimPrefix(ep.Token, "of:")
		cs := k8sfake.NewSimpleClientset()
		cs.PrependReactor("create", "selfsubjectaccessreviews", func(a k8stesting.Action) (bool, runtime.Object, error) {
			review, ok := a.(k8stesting.CreateAction).GetObject().(*authv1.SelfSubjectAccessReview)
			if !ok || review.Spec.ResourceAttributes == nil {
				return true, nil, errors.New("not a review of a resource")
			}
			ra, out := review.Spec.ResourceAttributes, review.DeepCopy()
			out.Status.Allowed = shpAllows(user, ra.Verb, schema.GroupResource{Group: ra.Group, Resource: ra.Resource}, ra.Namespace, ra.Name)
			return true, out, nil
		})
		return cs, nil
	}))
	return e
}

// resolve runs the one stage for user and returns its value as JSON. The arm
// own_copy has the cache on, apiserver has it off.
func (e *shpEnv) resolve(t *testing.T, arm, user string, stage templates.API) string {
	t.Helper()
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	t.Setenv("CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	cache.SetGlobal(e.rw)
	if arm == "apiserver" {
		t.Setenv("CACHE_ENABLED", "false")
		cache.SetGlobal(nil)
	}
	defer cache.SetGlobal(e.rw)
	prev := env.TestMode()
	env.SetTestMode(true)
	defer env.SetTestMode(prev)

	ctx := xcontext.BuildContext(ctxWithUser(user, "a-group"),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.sa.URL, Token: "of:" + user}))
	ctx, _ = withSinks681(ctx)
	ctx, _ = WithStageOutcomes(ctx)
	before := e.dials.Load()
	stage.Name = "answer"
	dict, _ := ResolveWithFailure(ctx, ResolveOptions{
		RC:                  &rest.Config{Host: e.sa.URL, BearerToken: "made-up"},
		AuthnNS:             "krateo-system",
		Items:               []*templates.API{&stage},
		RESTActionNamespace: "krateo-system",
		RESTActionName:      "answer-shape",
		Provenance:          ProvenanceStored,
	})
	v, ok := dict["answer"]
	if !ok {
		t.Fatalf("SETUP: the stage has no value: %v", dict)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	e.asked = e.dials.Load() - before
	return string(b)
}

// served checks who answered the last resolve: own_copy without the apiserver,
// apiserver with it.
func (e *shpEnv) served(t *testing.T, arm string) {
	t.Helper()
	if (arm == "own_copy") != (e.asked == 0) {
		t.Errorf("%s: %d requests asked the apiserver", arm, e.asked)
	}
}

func shpFilter(verb string, gr schema.GroupResource) *templates.UserAccessFilterSpec {
	return &templates.UserAccessFilterSpec{Verb: verb, Group: gr.Group, Resource: gr.Resource,
		NamespaceFrom: ".metadata.namespace", NameFrom: ".metadata.name"}
}

func shpDecode(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatalf("not an object: %s", s)
	}
	return m
}

// shpExpect: the whole object if allowed, and {} if not.
func shpExpect(t *testing.T, got string, allowed bool, object map[string]any) {
	t.Helper()
	if !allowed {
		if got != `{}` {
			t.Errorf("got %s, want {}", got)
		}
		return
	}
	b, err := json.Marshal(object)
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	g, w := shpDecode(t, got), shpDecode(t, string(b))
	for k := range w {
		if _, there := g[k]; !there || !reflect.DeepEqual(g[k], w[k]) {
			t.Errorf("%s = %v, want %v (the whole: %s)", k, g[k], w[k], got)
		}
	}
}

// TestAnswerShape_OneObject: an object read by name comes whole or as {}.
func TestAnswerShape_OneObject(t *testing.T) {
	e := newShpEnv(t)
	for _, arm := range shpArms {
		for _, user := range shpUsers {
			for _, o := range shpObjects(shpShelves) {
				ns, name := shpMeta(o, "namespace"), shpMeta(o, "name")
				t.Run(arm+"/"+user+"/"+name, func(t *testing.T) {
					got := e.resolve(t, arm, user, templates.API{
						Path:             "/apis/" + shpGroup + "/v1/namespaces/" + ns + "/shelves/" + name,
						UserAccessFilter: shpFilter("get", shpShelves.GroupResource()),
					})
					e.served(t, arm)
					shpExpect(t, got, shpAllows(user, "get", shpShelves.GroupResource(), ns, name), o)
				})
			}
		}
	}
}

// TestAnswerShape_TheStagesFilter: the stage's own filter reads what the
// userAccessFilter left.
func TestAnswerShape_TheStagesFilter(t *testing.T) {
	e := newShpEnv(t)
	for _, user := range shpUsers {
		t.Run(user, func(t *testing.T) {
			got := e.resolve(t, "own_copy", user, templates.API{
				Path:             "/apis/" + shpGroup + "/v1/namespaces/" + shpNS + "/shelves/array",
				UserAccessFilter: shpFilter("get", shpShelves.GroupResource()),
				Filter:           ptr.To(`[.answer.metadata.uid, (.answer.items | length)]`),
			})
			e.served(t, "own_copy")
			want := `[null,0]`
			if shpAllows(user, "get", shpShelves.GroupResource(), shpNS, "array") {
				want = `["uid-array",2]`
			}
			if got != want {
				t.Errorf("got %s, want %s", got, want)
			}
		})
	}
}

// TestAnswerShape_ASubresourceOfOneObject: /status answers with the object.
func TestAnswerShape_ASubresourceOfOneObject(t *testing.T) {
	e := newShpEnv(t)
	array := shpObjects(shpShelves)[0]
	for _, arm := range shpArms {
		for _, user := range shpUsers {
			t.Run(arm+"/"+user, func(t *testing.T) {
				got := e.resolve(t, arm, user, templates.API{
					Path:             "/apis/" + shpGroup + "/v1/namespaces/" + shpNS + "/shelves/array/status",
					UserAccessFilter: shpFilter("get", shpShelves.GroupResource()),
				})
				shpExpect(t, got, shpAllows(user, "get", shpShelves.GroupResource(), shpNS, "array"), array)
			})
		}
	}
}

// TestAnswerShape_AList: a LIST keeps the entries the user may list, and each of
// them is whole.
func TestAnswerShape_AList(t *testing.T) {
	e := newShpEnv(t)
	for _, arm := range shpArms {
		for _, user := range shpUsers {
			for _, c := range []struct{ name, in, ns string }{{"everywhere", "", ""}, {"a_namespace", "namespaces/" + shpNS + "/", shpNS}} {
				t.Run(arm+"/"+user+"/"+c.name, func(t *testing.T) {
					got := e.resolve(t, arm, user, templates.API{
						Path:             "/apis/" + shpGroup + "/v1/" + c.in + "shelves",
						UserAccessFilter: shpFilter("list", shpShelves.GroupResource()),
					})
					e.served(t, arm)
					want := map[string]map[string]any{}
					for _, o := range shpObjects(shpShelves) {
						ns := shpMeta(o, "namespace")
						if (c.ns == "" || c.ns == ns) && shpAllows(user, "list", shpShelves.GroupResource(), ns, "") {
							want[shpMeta(o, "name")] = o
						}
					}
					entries, ok := shpDecode(t, got)["items"].([]any)
					if !ok {
						t.Fatalf("no list: %s", got)
					}
					names := []string{}
					for _, it := range entries {
						m, _ := it.(map[string]any)
						name := shpMeta(m, "name")
						names = append(names, name)
						if w, ok := want[name]; ok {
							b, _ := json.Marshal(m)
							shpExpect(t, string(b), true, w)
						}
					}
					wanted := []string{}
					for n := range want {
						wanted = append(wanted, n)
					}
					sort.Strings(names)
					sort.Strings(wanted)
					if !reflect.DeepEqual(names, wanted) {
						t.Errorf("entries %v, want %v", names, wanted)
					}
				})
			}
		}
	}
}

// TestAnswerShape_ATable: a Table has no entries with a namespace, so only the
// right to the whole type gives it.
func TestAnswerShape_ATable(t *testing.T) {
	e := newShpEnv(t)
	for _, arm := range shpArms {
		for _, user := range shpUsers {
			t.Run(arm+"/"+user, func(t *testing.T) {
				got := e.resolve(t, arm, user, templates.API{
					Path:             "/apis/" + shpGroup + "/v1/namespaces/" + shpNS + "/shelves",
					Headers:          []string{"Accept: application/json;as=Table;g=meta.k8s.io;v=v1"},
					UserAccessFilter: shpFilter("list", shpShelves.GroupResource()),
				})
				shpExpect(t, got, shpAllows(user, "list", shpShelves.GroupResource(), "", ""), shpDecode(t, shpTable))
			})
		}
	}
}

// TestAnswerShape_AServicesAnswer: what a service answers through the
// apiserver is a list if it has the shape of one.
func TestAnswerShape_AServicesAnswer(t *testing.T) {
	e := newShpEnv(t)
	for _, user := range shpUsers {
		ask := func(t *testing.T, svc string) string {
			return e.resolve(t, "own_copy", user, templates.API{
				Path:             "/api/v1/namespaces/" + shpNS + "/services/" + svc + "/proxy",
				UserAccessFilter: shpFilter("list", shpShelves.GroupResource()),
			})
		}
		t.Run(user+"/entries", func(t *testing.T) {
			want := []string{}
			for _, x := range []struct{ ns, sku string }{{"team-a", "a"}, {"team-b", "b"}} {
				if shpAllows(user, "list", shpShelves.GroupResource(), x.ns, "") {
					want = append(want, `{"metadata":{"namespace":"`+x.ns+`"},"sku":"`+x.sku+`"}`)
				}
			}
			if got := ask(t, "entries"); got != `{"items":[`+strings.Join(want, ",")+`]}` {
				t.Errorf("got %s, want the entries %v", got, want)
			}
		})
		t.Run(user+"/null", func(t *testing.T) {
			if got := ask(t, "null"); got != shpServices["null"] {
				t.Errorf("got %s, want %s", got, shpServices["null"])
			}
		})
		t.Run(user+"/map", func(t *testing.T) {
			shpExpect(t, ask(t, "map"), shpAllows(user, "list", shpShelves.GroupResource(), "", ""), shpDecode(t, shpServices["map"]))
		})
	}
}

// shpOneValue: the value is as the service sent it, or {} if not allowed.
func shpOneValue(t *testing.T, got, user string, i int) {
	t.Helper()
	v := shpOneValues[i]
	want := `{}`
	if !v.nobody && shpAllows(user, "list", shpShelves.GroupResource(), v.ns, "") {
		want = v.body
	}
	var g, w any
	if err := json.Unmarshal([]byte(got), &g); err != nil {
		t.Fatalf("no JSON: %s", got)
	}
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	if !reflect.DeepEqual(g, w) {
		t.Errorf("got %s, want %s", got, want)
	}
}

func shpOneValueFilter(i int) *templates.UserAccessFilterSpec {
	uaf := shpFilter("list", shpShelves.GroupResource())
	uaf.NamespaceFrom = shpOneValues[i].namespaceFrom
	return uaf
}

// TestAnswerShape_OneValue: an object with other fields than a LIST, a text, a
// number and true come whole or as {}.
func TestAnswerShape_OneValue(t *testing.T) {
	e := newShpEnv(t)
	for _, user := range shpUsers {
		for i, v := range shpOneValues {
			t.Run(user+"/"+v.name, func(t *testing.T) {
				shpOneValue(t, e.resolve(t, "own_copy", user, templates.API{
					Path:             "/api/v1/namespaces/" + shpNS + "/services/" + v.name + "/proxy",
					UserAccessFilter: shpOneValueFilter(i),
				}), user, i)
			})
		}
	}
}

// TestAnswerShape_OneValueBothEntryPoints: the same, asked of both functions.
func TestAnswerShape_OneValueBothEntryPoints(t *testing.T) {
	newRefilterTestWatcher(t, shpRBAC()...)
	for _, user := range shpUsers {
		for i, v := range shpOneValues {
			t.Run(user+"/"+v.name, func(t *testing.T) {
				var a, b any
				if json.Unmarshal([]byte(v.body), &a) != nil || json.Unmarshal([]byte(v.body), &b) != nil {
					t.Fatalf("SETUP: %s", v.body)
				}
				one, two := map[string]any{"answer": a}, map[string]any{"answer": b}
				applyUserAccessFilter(ctxWithUser(user), one, &templates.API{Name: "answer", UserAccessFilter: shpOneValueFilter(i),
					Path: "/api/v1/namespaces/" + shpNS + "/services/" + v.name + "/proxy"})
				applyUserAccessFilterOnPig(ctxWithUser(user), two, nil, "answer", shpOneValueFilter(i), schema.GroupResource{Resource: "services"}, true)
				for _, dict := range []map[string]any{one, two} {
					got, err := json.Marshal(dict["answer"])
					if err != nil {
						t.Fatalf("SETUP: %v", err)
					}
					shpOneValue(t, string(got), user, i)
				}
			})
		}
	}
}

// TestAnswerShape_ListsOfAggregatedAPIs: each keeps the entries the user may list.
func TestAnswerShape_ListsOfAggregatedAPIs(t *testing.T) {
	e := newShpEnv(t)
	for _, user := range shpUsers {
		for _, l := range shpLists {
			t.Run(user+"/"+l.name, func(t *testing.T) {
				uaf := shpFilter("list", shpShelves.GroupResource())
				uaf.NamespaceFrom = l.namespaceFrom
				got := e.resolve(t, "apiserver", user, templates.API{Path: l.path, UserAccessFilter: uaf})
				want := []any{}
				all, _ := shpDecode(t, l.body)["items"].([]any)
				for i, ns := range []string{"team-a", "team-b"} {
					if shpAllows(user, "list", shpShelves.GroupResource(), ns, "") {
						want = append(want, all[i])
					}
				}
				if entries, ok := shpDecode(t, got)["items"].([]any); !ok || !reflect.DeepEqual(entries, want) {
					t.Errorf("got %s, want the entries %v", got, want)
				}
			})
		}
	}
}

// TestAnswerShape_ANestedRESTAction: with `resolve: true` the answer is the
// resolved RESTAction, one object.
func TestAnswerShape_ANestedRESTAction(t *testing.T) {
	e := newShpEnv(t)
	resolved := shpObjects(shpRAs)[0]
	resolved["status"] = map[string]any{"items": shpEntries()}
	prev := nestedCallResolver
	t.Cleanup(func() { RegisterNestedCallResolver(prev) })
	RegisterNestedCallResolver(func(context.Context, templates.ObjectReference, int, int, map[string]any) ([]byte, error) {
		return json.Marshal(resolved)
	})
	for _, arm := range shpArms {
		for _, user := range shpUsers {
			t.Run(arm+"/"+user, func(t *testing.T) {
				got := e.resolve(t, arm, user, templates.API{
					Path:             "/apis/" + templates.Group + "/" + templates.Version + "/namespaces/" + shpNS + "/restactions/inner",
					Resolve:          ptr.To(true),
					UserAccessFilter: shpFilter("get", shpRAs.GroupResource()),
				})
				shpExpect(t, got, shpAllows(user, "get", shpRAs.GroupResource(), shpNS, "inner"), resolved)
			})
		}
	}
}

// TestAnswerShape_BothEntryPoints: applyUserAccessFilter and
// applyUserAccessFilterOnPig read every answer the same way.
func TestAnswerShape_BothEntryPoints(t *testing.T) {
	newRefilterTestWatcher(t, shpRBAC()...)
	uaf := shpFilter("get", shpShelves.GroupResource())
	for _, user := range shpUsers {
		for _, o := range shpObjects(shpShelves) {
			ns, name := shpMeta(o, "namespace"), shpMeta(o, "name")
			t.Run(user+"/"+name, func(t *testing.T) {
				b, err := json.Marshal(o)
				if err != nil {
					t.Fatalf("SETUP: %v", err)
				}
				one, two := map[string]any{"answer": shpDecode(t, string(b))}, map[string]any{"answer": shpDecode(t, string(b))}
				applyUserAccessFilter(ctxWithUser(user), one, &templates.API{Name: "answer", UserAccessFilter: uaf,
					Path: "/apis/" + shpGroup + "/v1/namespaces/" + ns + "/shelves/" + name})
				applyUserAccessFilterOnPig(ctxWithUser(user), two, nil, "answer", uaf, shpShelves.GroupResource(), true)
				for _, dict := range []map[string]any{one, two} {
					got, err := json.Marshal(dict["answer"])
					if err != nil {
						t.Fatalf("SETUP: %v", err)
					}
					shpExpect(t, string(got), shpAllows(user, "get", shpShelves.GroupResource(), ns, name), o)
				}
			})
		}
	}
}
