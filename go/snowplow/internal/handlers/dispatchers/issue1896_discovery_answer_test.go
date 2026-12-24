package dispatchers

// issue1896_discovery_answer_test.go — #1896: a page that reads a discovery document is
// stored, costs no request, and changes when the document does.
//
//	A   stored at the first visit, no request, the document as the API server writes it
//	B   which write refreshes a page of /apis, of a group, of a version's types
//	C   the background makes the stored page the new one: a version, a deletion, a return
//	D   who may know it: a visitor without the right is sent to the API server, as before
//	E   never a guess: every case in which snowplow does not know is asked
//	F   a group that does not exist is an answer too
//	G   a page stored before snowplow watches anything is refreshed once it does
//	H   a dry run leaves no trace
//	I   between a CRD and its APIService: a first visit, and a group that was removed and
//	    comes back; the open tab is told of the group, and of its next removal
//
// The cluster is the one of the #1882 arms. Its API server's own group documents say
// "from: the API server", so an answer shows where it came from.
//
// Mutations, each RED here: no dependency is recorded; the rights are not checked; the
// Accept header is not looked at; a CRD without its APIService is not known and asked (I).

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	d1896Group = "/apis/kagent.dev"
	d1896Types = "/apis/kagent.dev/v1alpha2"
)

type d1896Env struct {
	*n1882Env
	mu      sync.Mutex
	asked   []string // group documents the API server was asked for
	webhook bool     // another authorizer allows everybody
}

// d1896Setup is the #1882 cluster in which Alice may read discovery and Dora may not.
func d1896Setup(t *testing.T) *d1896Env {
	t.Helper()
	e := &d1896Env{n1882Env: n1882Setup(t)}
	inner := e.srv.Config.Handler
	e.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, isGroup := cache.ParseAPIServerDiscoveryGroup(r.URL.Path)
		if !isGroup {
			inner.ServeHTTP(w, r)
			return
		}
		e.mu.Lock()
		e.asked = append(e.asked, r.URL.Path)
		open := e.webhook
		e.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		for _, who := range []ident681{n1882Alice, n1882Dora} {
			if r.Header.Get("Authorization") == "Bearer "+who.token() && !open && !d1896May(who, r.URL.Path) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = fmt.Fprint(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"forbidden: cannot get path","reason":"Forbidden","details":{},"code":403}`)
				return
			}
		}
		_, _ = fmt.Fprintf(w, `{"kind":"APIGroup","apiVersion":"v1","name":%q,"from":"the API server"}`, strings.TrimPrefix(r.URL.Path, "/apis/"))
	})
	if !d1896May(n1882Alice, d1896Group) || d1896May(n1882Dora, d1896Group) {
		t.Fatal("SETUP: Alice may read discovery, Dora may not")
	}
	return e
}

func d1896May(id ident681, path string) bool {
	ok, _, err := rbac.EvaluateRBAC(context.Background(), rbac.NonResourceCheck(id.user, id.groups, http.MethodGet, path))
	return err == nil && ok
}

func (e *d1896Env) requests() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.asked)
}

// crd writes the CRD of the agents, Established, with these versions and short names.
func (e *d1896Env) crd(versions []string, short ...any) {
	e.t.Helper()
	var vs []any
	for i, v := range versions {
		vs = append(vs, map[string]any{"name": v, "served": true, "storage": i == 0})
	}
	names := map[string]any{"plural": "agents", "singular": "agent", "kind": "Agent", "listKind": "AgentList", "shortNames": short}
	e.apply(n1882CRDs, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": answer1882CRD},
		"spec":     map[string]any{"group": n1882Agents.Group, "scope": "Namespaced", "versions": vs, "names": names},
		"status": map[string]any{"acceptedNames": names, "conditions": []any{
			map[string]any{"type": "NamesAccepted", "status": "True"}, map[string]any{"type": "Established", "status": "True"}}}}})
}

// api writes an APIService of the group; managed as in n1882Env.apiService.
func (e *d1896Env) api(group, version, managed string, versionPriority int64) {
	e.t.Helper()
	o := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiregistration.k8s.io/v1", "kind": "APIService", "metadata": map[string]any{"name": version + "." + group},
		"spec": map[string]any{"group": group, "version": version, "groupPriorityMinimum": int64(1000), "versionPriority": versionPriority}}}
	if managed != "" {
		o.SetLabels(map[string]string{n1882Managed: managed})
	}
	e.apply(n1882APIs, o)
}

func (e *d1896Env) installed() {
	e.crd([]string{"v1alpha2"}, "ag")
	e.api("kagent.dev", "v1alpha2", "true", 100)
}

// docs is the page: one stage per path, and what each one got.
func (e *d1896Env) docs(paths map[string]string, headers ...any) {
	e.t.Helper()
	var api []any
	var out []string
	for id, path := range paths {
		s := n1882Stage(id, path)
		if len(headers) > 0 {
			s["headers"] = headers
		}
		api = append(api, s)
		out = append(out, fmt.Sprintf(`%[1]s: {doc: .%[1]s, error: .%[1]sError}`, id))
	}
	e.page() // the RESTAction and its fetch
	spec := e.ra.Object["spec"].(map[string]any)
	spec["api"], spec["filter"] = api, "{"+strings.Join(out, ", ")+"}"
	e.apply(h1RAGVR, e.ra)
}

type d1896Part struct {
	Doc   map[string]any `json:"doc"`
	Error any            `json:"error"`
}

func d1896Parse(t *testing.T, raw string) map[string]d1896Part {
	t.Helper()
	var body struct {
		Status map[string]d1896Part `json:"status"`
	}
	if err := json.Unmarshal([]byte(raw), &body); err != nil {
		t.Fatalf("the answer is no JSON: %v: %s", err, s425Trunc([]byte(raw)))
	}
	return body.Status
}

// held is what the store holds for id's page.
func (e *d1896Env) held(id ident681) (map[string]d1896Part, bool) {
	e.t.Helper()
	got, ok := cache.ResolvedCache().GetNoTouch(e.key(id))
	if !ok {
		return nil, false
	}
	return d1896Parse(e.t, string(got.RawJSON)), true
}

func d1896JSON(t *testing.T, s string) (out map[string]any) {
	t.Helper()
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	return out
}

func TestIssue1896_A_StoredAndNotAsked(t *testing.T) {
	e := d1896Setup(t)
	e.installed()
	e.api("kagent.dev", "v1alpha1", "true", 200) // the preferred one: priority, not age
	e.api("apps", "v1", "onstart", 15)
	e.watch(n1882CRDs, n1882APIs)
	e.docs(map[string]string{"one": d1896Group, "types": d1896Types, "all": "/apis"})
	first := e.visit(n1882Alice)
	got := d1896Parse(t, first.raw)
	kagent := `"name":"kagent.dev","versions":[{"groupVersion":"kagent.dev/v1alpha1","version":"v1alpha1"},{"groupVersion":"kagent.dev/v1alpha2","version":"v1alpha2"}],"preferredVersion":{"groupVersion":"kagent.dev/v1alpha1","version":"v1alpha1"}`
	if want := d1896JSON(t, `{"kind":"APIGroup","apiVersion":"v1",`+kagent+`}`); !reflect.DeepEqual(got["one"].Doc, want) {
		t.Errorf("RED #1896: the group is\n%v\nwant\n%v", got["one"], want)
	}
	if want := d1896JSON(t, `{"kind":"APIGroupList","apiVersion":"v1","groups":[
		{"name":"apiregistration.k8s.io","versions":[{"groupVersion":"apiregistration.k8s.io/v1","version":"v1"}],"preferredVersion":{"groupVersion":"apiregistration.k8s.io/v1","version":"v1"}},
		{"name":"apps","versions":[{"groupVersion":"apps/v1","version":"v1"}],"preferredVersion":{"groupVersion":"apps/v1","version":"v1"}},
		{`+kagent+`}]}`); !reflect.DeepEqual(got["all"].Doc, want) {
		// v1.apps before v1alpha1.kagent.dev: the same group priority, so the name decides.
		t.Errorf("RED #1896: the groups are\n%v\nwant\n%v", got["all"], want)
	}
	rows, _ := got["types"].Doc["resources"].([]any)
	if got["types"].Doc["kind"] != "APIResourceList" || got["types"].Doc["groupVersion"] != "kagent.dev/v1alpha2" || len(rows) != 1 ||
		!strings.Contains(fmt.Sprint(rows), "name:agents ") {
		t.Errorf("RED #1896: the types are %v", got["types"])
	}
	if n := e.requests(); n != 0 {
		t.Errorf("RED #1896: snowplow watches the APIServices and asked the API server %d times", n)
	}
	if _, ok := e.held(n1882Alice); !ok {
		t.Fatal("RED #1896: the page was not stored: every visit computes it again")
	}
	if second := e.visit(n1882Alice); second.raw != first.raw || e.requests() != 0 {
		t.Errorf("RED #1896: the second visit asked %d times, same body: %v", e.requests(), second.raw == first.raw)
	}
}

// B — one mark for a write that changes a document, none for one that does not.
func TestIssue1896_B_WhichWriteRefreshesWhichPage(t *testing.T) {
	e := d1896Setup(t)
	e.installed()
	e.docs(map[string]string{"one": d1896Group}) // before the watch: its own event is no mark of an arm
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, c681CMs)
	e.visit(n1882Alice)
	if _, ok := e.held(n1882Alice); !ok {
		t.Fatal("RED #1896: the page is not stored, so nothing can refresh it")
	}
	c := &answer1882{n1882Env: e.n1882Env, page: e.key(n1882Alice), marks: map[string]int{}}
	ctx, d := context.Background(), cache.Deps()
	d.RecordDiscovery(ctx, "arm-all", "", false)
	d.RecordDiscovery(ctx, "arm-types", "kagent.dev", true)
	d.RecordList(ctx, answer1882Lists, n1882CRDs, "") // marked at every write
	d.RecordList(ctx, answer1882Lists, n1882APIs, "")
	d.Record(ctx, answer1882Barrier, c681CMs, "team", "barrier")
	d.SetRefreshHook(func(key string, _ schema.GroupVersionResource) {
		c.mu.Lock()
		c.marks[key]++
		c.mu.Unlock()
	})
	for _, s := range []struct {
		what             string
		page, types, all int
		do               func()
	}{
		{"the APIService becomes available", 0, 0, 0, c.available},
		{"it is not available any more", 0, 0, 0, func() {
			c.change(n1882APIs, answer1882API, func(o map[string]any) {
				o["status"] = map[string]any{"conditions": []any{map[string]any{"type": "Available", "status": "False"}}}
			})
		}},
		{"the CRD gets a label", 0, 0, 0, func() {
			c.change(n1882CRDs, answer1882CRD, func(o map[string]any) { o["metadata"].(map[string]any)["labels"] = map[string]any{"a": "b"} })
		}},
		{"the CRD gets a short name", 0, 1, 0, func() { e.crd([]string{"v1alpha2"}, "ag", "agt") }},
		{"the CRD serves another version", 0, 1, 0, func() { e.crd([]string{"v1alpha2", "v1"}, "ag", "agt") }},
		{"that version's APIService", 1, 1, 1, func() { e.api("kagent.dev", "v1", "true", 90) }},
		{"it becomes the preferred one", 1, 1, 1, func() { e.api("kagent.dev", "v1", "true", 110) }},
		{"the same again", 0, 0, 0, func() { e.api("kagent.dev", "v1", "true", 110) }},
		{"a CRD of another group", 0, 0, 0, func() { e.n1882Env.crd(n1882Proposals, []string{"v1alpha1"}, "NamesAccepted", "Established") }},
		{"an APIService of another group", 0, 0, 1, func() { e.api(n1882Proposals.Group, "v1alpha1", "true", 100) }},
		{"that APIService is deleted", 0, 0, 1, func() { e.remove(n1882APIs, "v1alpha1."+n1882Proposals.Group) }},
		{"the CRD is deleted", 0, 1, 0, func() { e.remove(n1882CRDs, answer1882CRD) }},
	} {
		page, types, all := c.marked(c.page), c.marked("arm-types"), c.marked("arm-all")
		lists := c.marked(answer1882Lists)
		s.do()
		i1126WaitFor(t, 20*time.Second, "SETUP: the event of: "+s.what, func() bool { return c.marked(answer1882Lists) > lists })
		c.settle()
		if g := []int{c.marked(c.page) - page, c.marked("arm-types") - types, c.marked("arm-all") - all}; !reflect.DeepEqual(g, []int{s.page, s.types, s.all}) {
			t.Errorf("RED #1896: %s: the group's page, the types' page and the page of all groups were marked %v times, want %v",
				s.what, g, []int{s.page, s.types, s.all})
		}
	}
}

// C — nobody visits: only the background can have made the stored page the new one.
func TestIssue1896_C_TheStoredPageFollows(t *testing.T) {
	e := d1896Setup(t)
	e.installed()
	e.docs(map[string]string{"one": d1896Group, "types": d1896Types, "all": "/apis"})
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	e.visit(n1882Alice)
	if _, ok := e.held(n1882Alice); !ok {
		t.Fatal("RED #1896: the page is not stored")
	}
	frames := e.refresh(n1882Alice)
	becomes := func(what string, ok func(one, types, all string) bool) {
		t.Helper()
		var one, types, all string
		for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if got, has := e.held(n1882Alice); has {
				one, types, all = fmt.Sprint(got["one"]), fmt.Sprint(got["types"]), fmt.Sprint(got["all"])
				if ok(one, types, all) {
					return
				}
			}
		}
		t.Fatalf("RED #1896: 20 s after %s the stored page still says\n%s\n%s\n%s", what, one, types, all)
	}
	e.api("kagent.dev", "v2", "true", 300)
	becomes("a new version", func(one, _, all string) bool {
		return strings.Contains(one, "kagent.dev/v2") && strings.Contains(all, "kagent.dev/v2")
	})
	n1882Told(t, frames, "the new version")
	e.crd([]string{"v1alpha2"}, "ag", "robot")
	becomes("a new short name", func(_, types, _ string) bool { return strings.Contains(types, "robot") })
	e.remove(n1882CRDs, answer1882CRD)
	e.remove(n1882APIs, answer1882API)
	e.remove(n1882APIs, "v2.kagent.dev")
	becomes("the group is gone", func(one, types, all string) bool {
		return strings.Contains(one, "404 page not found") && strings.Contains(types, n1882Text) && !strings.Contains(all, "kagent.dev")
	})
	e.installed()
	becomes("it is back", func(one, types, all string) bool {
		return strings.Contains(one, "kagent.dev/v1alpha2") && strings.Contains(types, "agents") && strings.Contains(all, "kagent.dev")
	})
	if n := e.requests(); n != 0 {
		t.Errorf("RED #1896: the background asked the API server %d times", n)
	}
}

// D — the right is the requester's own, and RBAC is not the only authorizer.
func TestIssue1896_D_WhoMayKnowIt(t *testing.T) {
	e := d1896Setup(t)
	e.installed()
	e.watch(n1882CRDs, n1882APIs)
	e.docs(map[string]string{"one": d1896Group})
	e.visit(n1882Alice) // in the store, under her key
	refused := d1896Parse(t, e.visit(n1882Dora).raw)["one"]
	if refused.Doc != nil || !strings.Contains(fmt.Sprint(refused.Error), "Forbidden") || e.requests() != 1 {
		t.Errorf("RED #1896: a visitor whom the API server refuses got %v, with %d requests", refused, e.requests())
	}
	if _, ok := e.held(n1882Dora); ok {
		t.Error("RED #1896: the API server's refusal was stored: nothing would refresh it")
	}
	e.mu.Lock()
	e.webhook = true
	e.mu.Unlock()
	if p := d1896Parse(t, e.visit(n1882Dora).raw)["one"]; p.Doc["from"] != "the API server" || e.requests() != 2 {
		t.Errorf("RED #1896: another authorizer allows it, and the visitor got %v, with %d requests", p, e.requests())
	}
}

// E — asked, and not stored.
func TestIssue1896_E_AskWhenItIsNotKnown(t *testing.T) {
	aggregated := "Accept: application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList,application/json"
	for _, tc := range []struct {
		name    string
		path    string
		headers []any
		do      func(e *d1896Env)
	}{
		{"the aggregator's own group", "/apis/apiregistration.k8s.io", nil, func(e *d1896Env) { e.watch(n1882CRDs, n1882APIs) }},
		{"the aggregated form", d1896Group, []any{aggregated}, func(e *d1896Env) { e.installed(); e.watch(n1882CRDs, n1882APIs) }},
		{"nothing is watched yet", d1896Group, nil, func(e *d1896Env) { e.installed() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := d1896Setup(t)
			tc.do(e)
			watched := e.isWatched(n1882APIs)
			e.docs(map[string]string{"one": tc.path}, tc.headers...)
			p := d1896Parse(t, e.visit(n1882Alice).raw)["one"]
			if p.Doc["from"] != "the API server" || e.requests() != 1 {
				t.Errorf("RED #1896: %d requests, and the page got %v", e.requests(), p)
			}
			if _, ok := e.held(n1882Alice); ok {
				t.Error("RED #1896: what the API server said was stored, and nothing would refresh it")
			}
			if !watched {
				i1126WaitFor(t, 20*time.Second, "RED #1896: snowplow to watch both types from now on", func() bool { return e.isWatched(n1882CRDs) && e.isWatched(n1882APIs) })
				i1126WaitFor(t, 20*time.Second, "RED #1896: a later visit to be stored", func() bool {
					e.visit(n1882Alice)
					_, ok := e.held(n1882Alice)
					return ok
				})
			}
		})
	}
}

// E2 — the types of a version: known for a group of CRDs, and for no other.
func TestIssue1896_E2_TheTypesOfAVersion(t *testing.T) {
	e := d1896Setup(t)
	gv := n1882Agents.GroupVersion()
	state := func(what string, want cache.InstallState) {
		t.Helper()
		if _, got := cache.DiscoveryResources(gv); got != want {
			t.Errorf("RED #1896: %s: %v, want %v", what, got, want)
		}
	}
	e.installed()
	state("nothing is watched", cache.InstallUnknown)
	e.watch(n1882CRDs, n1882APIs)
	state("a CRD serves it", cache.Installed)
	becomes := func(what string, want cache.InstallState) {
		t.Helper()
		i1126WaitFor(t, 20*time.Second, "RED #1896: "+what, func() bool { _, got := cache.DiscoveryResources(gv); return got == want })
	}
	e.apiService(n1882Agents, "onstart", false)
	becomes("a built-in group", cache.InstallUnknown)
	e.apiService(n1882Agents, "true", false)
	becomes("a CRD's group again", cache.Installed)
	e.apiService(n1882Agents, "", true)
	becomes("an extension API server", cache.InstallUnknown)
	e.remove(n1882APIs, answer1882API)
	i1126WaitFor(t, 20*time.Second, "SETUP: the APIService to be gone", func() bool {
		_, there := e.rw.GetObject(context.Background(), n1882APIs, "", answer1882API)
		return !there
	})
	state("a CRD without its APIService", cache.Installed)
	e.remove(n1882CRDs, answer1882CRD)
	becomes("neither of them", cache.NotInstalled)
	if _, got := cache.DiscoveryResources(schema.GroupVersion{Version: "v1"}); got != cache.InstallUnknown {
		t.Errorf("RED #1896: the core group: %v", got)
	}
}

// F — the API server's 404 for a group nobody has, under errorKey as it was.
func TestIssue1896_F_NoSuchGroup(t *testing.T) {
	e := d1896Setup(t)
	e.watch(n1882CRDs, n1882APIs)
	e.docs(map[string]string{"one": d1896Group})
	first := e.visit(n1882Alice)
	p := d1896Parse(t, first.raw)["one"]
	errs, _ := p.Error.([]any)
	if len(errs) != 1 || p.Doc != nil {
		t.Fatalf("RED #1896: a group that does not exist reads as %v", p)
	}
	st, _ := errs[0].(map[string]any)
	if st["code"] != float64(404) || st["status"] != "Failure" || !strings.Contains(fmt.Sprint(st["message"]), "404 page not found") {
		t.Errorf("RED #1896: the errorKey entry is %v", st)
	}
	if _, ok := e.held(n1882Alice); !ok || e.requests() != 0 || len(first.log) != 0 {
		t.Errorf("RED #1896: stored: %v, requests: %d, log: %v", ok, e.requests(), first.log)
	}
	if a := e.visit(n1882Dora); strings.Contains(a.outcomes, "NotInstalled") || e.requests() != 1 {
		t.Errorf("RED #1896: a visitor without the right is told: %s, requests %d", a.outcomes, e.requests())
	}
}

// G — at a start the page is older than the informers: what the API server said is stored,
// and must not stay for ever.
func TestIssue1896_G_StoredBeforeAnythingIsWatched(t *testing.T) {
	e := d1896Setup(t)
	e.installed()
	t.Cleanup(dynamic.SetServiceAccountRESTConfigForTest(e.saRC)) // who asks for a version's types
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	e.docs(map[string]string{"types": d1896Types})
	e.watch(h1RAGVR) // before the visit: this type's own "watched" event refreshes the page too
	e.refresh(n1882Alice)
	if first := e.visit(n1882Alice).raw; !strings.Contains(first, "agents") || strings.Contains(first, "deletecollection") {
		t.Fatalf("SETUP: the first visit is answered by the API server, whose list is shorter: %s", first)
	}
	i1126WaitFor(t, 20*time.Second, "RED #1896: the stored page to be made again from what is watched", func() bool {
		got, ok := e.held(n1882Alice)
		return ok && strings.Contains(fmt.Sprint(got["types"]), "deletecollection")
	})
}

// H — #443: a dry run is answered, and starts, records and stores nothing.
func TestIssue1896_H_ADryRun(t *testing.T) {
	e := d1896Setup(t)
	e.docs(map[string]string{"one": d1896Group})
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: n1882Alice.user, Groups: n1882Alice.groups}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.srv.URL, Token: n1882Alice.token()}))
	serveInline(t, &in443API{srv: e.srv}, ctx, e.ra.DeepCopy().Object)
	time.Sleep(50 * time.Millisecond)
	if e.rw.IsRegistered(n1882CRDs) || e.rw.IsRegistered(n1882APIs) {
		t.Error("RED #1896: a dry run made snowplow watch something")
	}
	d := cache.Deps()
	d.RecordDiscovery(cache.WithInert(ctx), "arm-dry", "kagent.dev", true)
	d.RecordDiscovery(cache.WithInert(ctx), "arm-dry", "", false)
	if edges := d.EdgesUnder("arm-dry"); len(edges) != 0 {
		t.Errorf("RED #1896: a dry run recorded %v", edges)
	}
}

// I — the API server writes a CRD's APIService a moment after the CRD. A page read in that
// moment must be told of what follows. The tab of these arms reads the page when it is told
// to, and at no other time, so what it shows is what a person with an open tab sees.
//
// How the background refreshes matters: as the user (impersonation), it can ask for the
// group's document, and what it was told was not stored: the page was dropped. With
// snowplow's own account it could not ask, and the page stayed.
func TestIssue1896_I_BetweenTheCRDAndItsAPIService(t *testing.T) {
	gone := func(p map[string]d1896Part) bool {
		return strings.Contains(fmt.Sprint(p["one"].Error), "404 page not found") && strings.Contains(fmt.Sprint(p["types"].Error), n1882Text)
	}
	onlyTheCRD := func(p map[string]d1896Part) bool {
		return strings.Contains(fmt.Sprint(p["one"].Error), "404 page not found") && strings.Contains(fmt.Sprint(p["types"].Doc), "agents")
	}
	there := func(p map[string]d1896Part) bool {
		return strings.Contains(fmt.Sprint(p["one"].Doc), "kagent.dev/v1alpha2") && strings.Contains(fmt.Sprint(p["types"].Doc), "agents")
	}
	for _, as := range []string{"as_the_user", "own_account"} {
		for _, start := range []string{"first_visit", "installed_again"} {
			t.Run(start+"/"+as, func(t *testing.T) {
				e := d1896Setup(t)
				t.Cleanup(dynamic.SetServiceAccountRESTConfigForTest(e.saRC)) // for a source that asks for the types
				e.set(e.listed, n1882Agents, true)
				cache.ResetImpersonationCapabilityForTest()
				t.Cleanup(cache.ResetImpersonationCapabilityForTest)
				if as == "as_the_user" {
					t.Cleanup(cache.SetImpersonationAvailableForTest(true))
					cache.SetImpersonationReviewer(func(context.Context, string, string, string) (bool, error) { return true, nil })
				}
				e.docs(map[string]string{"one": d1896Group, "types": d1896Types})
				e.watch(n1882CRDs, n1882APIs, h1RAGVR)
				frames := e.refresh(n1882Alice)
				shows := func(what string, ok func(map[string]d1896Part) bool) {
					t.Helper()
					var last map[string]d1896Part
					for end := time.After(15 * time.Second); ; {
						select {
						case <-frames:
							if last = d1896Parse(t, e.visit(n1882Alice).raw); ok(last) {
								return
							}
						case <-end:
							t.Fatalf("RED #1896: %s: the open tab was not told; it still shows %v", what, last)
						}
					}
				}
				removed := func() {
					e.remove(n1882CRDs, answer1882CRD)
					e.remove(n1882APIs, answer1882API)
				}

				if start == "first_visit" {
					e.crd([]string{"v1alpha2"}, "ag")
					i1126WaitFor(t, 20*time.Second, "SETUP: snowplow to know the CRD", func() bool {
						_, ok := e.rw.GetObject(context.Background(), n1882CRDs, "", answer1882CRD)
						return ok
					})
					if p := d1896Parse(t, e.visit(n1882Alice).raw); !onlyTheCRD(p) {
						t.Errorf("RED #1896: before the APIService the page says %v", p)
					}
				} else {
					e.installed()
					i1126WaitFor(t, 20*time.Second, "SETUP: the page of the installed group", func() bool {
						return there(d1896Parse(t, e.visit(n1882Alice).raw))
					})
					removed()
					shows("the group is removed", gone)
					e.crd([]string{"v1alpha2"}, "ag")
					shows("its CRD is back, its APIService is not", func(p map[string]d1896Part) bool {
						return strings.Contains(fmt.Sprint(p["types"].Doc), "agents")
					})
				}
				if _, ok := e.held(n1882Alice); !ok {
					t.Error("RED #1896: before the APIService the page is not stored, so nothing can refresh it")
				}
				e.api("kagent.dev", "v1alpha2", "true", 100)
				shows("the APIService is written", there)
				removed()
				shows("the group is removed after that", gone)

				if n := e.requests(); n != 0 {
					t.Errorf("RED #1896: the API server was asked for the group %d times", n)
				}
				if n := cache.ImpersonationCapabilityStats()["impersonation_permitted"]; (n > 0) != (as == "as_the_user") {
					t.Errorf("SETUP: %d refreshes were impersonated", n)
				}
			})
		}
	}
}
