package dispatchers

// issue943_nested_write_test.go — #943: a RESTAction that resolves another one in-process
// (`resolve: true`) is stored only if nothing it reaches can write. Otherwise a call made
// while the write was not due stores the answer, and the call after it falls due is
// answered from the store and does not send it.
//
// Real handlers, real resolver, real informers and store; a counting server takes the
// writes. No refresher runs, except where a test says so: what is asked is what the next
// call does, not what the background repairs meanwhile.
//
//	  outer ──resolve: true, for each item of the ConfigMap todo──▶ inner: sends one POST per item

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	w943Outer  = n1882RA // n1882Env.key and refresh are about the RESTAction of this name
	w943Middle = "middle943"
	w943Inner  = "inner943"
	w943Page   = "page943"
	w943Remote = "remote943"
	w943Wait   = 20 * time.Second

	w943RAs     = "/apis/templates.krateo.io/v1/namespaces/" + h1NS + "/restactions/"
	w943Widgets = "/apis/widgets.templates.krateo.io/v1beta1/namespaces/" + h1NS + "/panels/"
	w943Todo    = "/api/v1/namespaces/team/configmaps/todo"
	w943Items   = `(.todo.data.items // "[]") | fromjson`
)

type w943Env struct {
	*n1882Env
	up *b903Counter
}

// w943Setup is the cluster with the objects given and an empty todo list; snowplow watches
// what installs a type.
func w943Setup(t *testing.T, objs ...*unstructured.Unstructured) *w943Env {
	t.Helper()
	return w943SetupWatching(t, []schema.GroupVersionResource{n1882CRDs, n1882APIs}, objs...)
}

// w943SetupWatching is w943Setup with installs watched instead of the CRDs and APIServices.
func w943SetupWatching(t *testing.T, installs []schema.GroupVersionResource, objs ...*unstructured.Unstructured) *w943Env {
	t.Helper()
	t.Setenv("AUTHN_NAMESPACE", n1882AuthnNS)
	e := &w943Env{n1882Env: n1882Setup(t), up: newB903Counter(t)}
	e.secret(w943Remote, e.up.srv.URL)
	restactionsapi.RegisterNestedCallResolver(ResolveNestedCall)
	t.Cleanup(func() { restactionsapi.RegisterNestedCallResolver(nil) })
	// The nested resolve of a customer's call has no config on its ctx: in a cluster it is
	// the in-cluster one.
	t.Cleanup(restactionsapi.SetInClusterConfigForTest(func() (*rest.Config, error) { return &rest.Config{Host: e.srv.URL}, nil }))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))

	rights := &c681Env{dyn: e.dyn}
	rights.create(t, c681CRGVR, c681CR("widgets-943",
		rbacv1.PolicyRule{APIGroups: []string{h1WidgetGVR.Group}, Resources: []string{h1WidgetGVR.Resource, nestedFlexes.Resource}, Verbs: []string{"get", "list"}}))
	rights.create(t, c681CRBGVR, a1845CRB("widgets-943", "widgets-943", c681Group(n1882Alice.groups[0])))
	e.apply(c681CMs, w943CM(map[string]any{"items": "[]", "target": w943Inner}))
	for _, o := range objs {
		gvr := h1RAGVR
		if o.GetKind() != "RESTAction" {
			gvr = h1WidgetGVR
		}
		e.apply(gvr, o)
	}
	e.watch(append(installs, h1RAGVR, h1WidgetGVR, c681CMs)...)
	i1126WaitFor(t, w943Wait, "SETUP: the rights", func() bool {
		_, in := e.lookup(h1WidgetGVR, w943Page)
		return in != nil && in.BindingUID != ""
	})
	if err := cache.WaitRBACRebuildQuiesceForTest(w943Wait); err != nil {
		t.Fatalf("SETUP: the RBAC snapshot: %v", err)
	}
	e.rw.WaitToldForTest(t)
	return e
}

func w943CM(data map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"namespace": "team", "name": "todo"}, "data": data}}
}

func w943RA(name string, stages ...any) *unstructured.Unstructured {
	return ra1902(name, map[string]any{"api": stages, "filter": `{done: true}`})
}

// w943Panel is a widget; apiRef "" is one without.
func w943Panel(name, apiRef string) *unstructured.Unstructured {
	spec := map[string]any{"widgetData": map[string]any{"title": "static"}}
	if apiRef != "" {
		spec["apiRef"] = map[string]any{"name": apiRef, "namespace": h1NS}
	}
	o := h1WidgetUnstructured(spec)
	o.SetName(name)
	return o
}

// w943Get is a GET stage; w943Resolve one with `resolve: true`. after "" is no dependency.
func w943Get(id, path, after string) map[string]any {
	return stage1902(id, after, map[string]any{"path": path, "verb": "GET"})
}

func w943Resolve(id, path, after string) map[string]any {
	return stage1902(id, after, map[string]any{"path": path, "verb": "GET", "resolve": true})
}

// w943Write sends one POST per element of iterator, computed from the ConfigMap.
func w943Write(iterator string) []any {
	return []any{w943Get("todo", w943Todo, ""), map[string]any{"name": "create", "verb": "POST", "path": "/create", "payload": `{"n":1}`,
		"endpointRef": map[string]any{"name": w943Remote, "namespace": n1882AuthnNS},
		"dependsOn":   map[string]any{"name": "todo", "iterator": iterator}}}
}

func w943Writer(name string) *unstructured.Unstructured { return w943RA(name, w943Write(w943Items)...) }

func w943Reader(name string) *unstructured.Unstructured {
	return w943RA(name, w943Get("todo", w943Todo, ""))
}

func w943Class(gvr schema.GroupVersionResource) string {
	if gvr == h1RAGVR {
		return "restactions"
	}
	return "widgets"
}

func (e *w943Env) ctx() context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: n1882Alice.user, Groups: n1882Alice.groups}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: e.srv.URL, Token: n1882Alice.token()}))
}

func (e *w943Env) lookup(gvr schema.GroupVersionResource, name string) (string, *cache.ResolvedKeyInputs) {
	ctx := e.ctx()
	var extras map[string]any
	if gvr != h1RAGVR {
		extras = effectiveKeyExtras(ctx, w943Panel(name, "").Object, nil)
	}
	key, _, in := dispatchCacheLookupKey(ctx, w943Class(gvr), gvr.Group, gvr.Version, gvr.Resource, h1NS, name, -1, -1, extras)
	return key, in
}

// call is one request for the object: how it was answered, and the writes it sent.
func (e *w943Env) call(gvr schema.GroupVersionResource, name string) (outcome string, writes int) {
	e.t.Helper()
	before := e.up.writes()
	saRC := &rest.Config{Host: e.srv.URL}
	var h http.Handler = &restActionHandler{authnNS: n1882AuthnNS, saRC: saRC}
	if gvr != h1RAGVR {
		h = &widgetsHandler{authnNS: n1882AuthnNS, saRC: saRC}
	}
	q := url.Values{"apiVersion": {gvr.GroupVersion().String()}, "resource": {gvr.Resource}, "namespace": {h1NS}, "name": {name}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call?"+q.Encode(), nil).WithContext(e.ctx()))
	if rec.Code != http.StatusOK {
		e.t.Fatalf("SETUP: the call got %d: %s", rec.Code, s425Trunc(rec.Body.Bytes()))
	}
	return rec.Header().Get(ServeOutcomeHeader), e.up.writes() - before
}

func (e *w943Env) isStored(gvr schema.GroupVersionResource, name string) bool {
	key, _ := e.lookup(gvr, name)
	_, ok := cache.ResolvedCache().GetNoTouch(key)
	return ok
}

// todo changes the ConfigMap and waits until snowplow holds the change and has marked what
// depends on it. The kept copies of single reads (apistage) are dropped: in production the
// refresher renews them, and here it does not run.
func (e *w943Env) todo(data map[string]any) {
	e.t.Helper()
	data["target"] = w943Inner
	e.apply(c681CMs, w943CM(data))
	want, _ := json.Marshal(data)
	i1126WaitFor(e.t, w943Wait, "SETUP: the change of the ConfigMap", func() bool {
		o, ok := e.rw.GetObject(context.Background(), c681CMs, "team", "todo")
		if !ok {
			return false
		}
		got, _ := json.Marshal(o.Object["data"])
		return string(got) == string(want)
	})
	e.rw.WaitToldForTest(e.t)
	e.dropContent()
}

func (e *w943Env) dropContent() {
	var keys []string
	cache.ResolvedCache().RangeMetadata(func(m cache.ResolvedEntryMeta) bool {
		if m.CacheEntryClass == cache.CacheEntryClassApistage {
			keys = append(keys, m.KeyHash)
		}
		return true
	})
	for _, k := range keys {
		cache.ResolvedCache().DeleteForTest(k)
	}
}

// notStored is a call that sends no write and whose answer is not kept, because of a write.
func (e *w943Env) notStored(gvr schema.GroupVersionResource, name string) {
	e.t.Helper()
	outcome, writes := e.call(gvr, name)
	if outcome != "cold" || writes != 0 {
		e.t.Fatalf("SETUP: the first call is %q and sent %d writes, want a cold one with none", outcome, writes)
	}
	if e.isStored(gvr, name) {
		e.t.Error("RED: the answer is stored, although what it resolves may write")
		return
	}
	key, _ := e.lookup(gvr, name)
	if _, why := cache.ResolvedCache().GetReportingMiss(key); why.Miss != cache.LookupDeclined || why.Decline != cache.DeclineDeclaredWrite {
		e.t.Errorf("RED: the store says %+v, want declined for a declared write", why)
	}
}

// w943Waiting is a RESTAction whose `resolve: true` stage waits for iterator to give it
// something, and names path. While it gives nothing, the target is not resolved at all.
//
// This is what makes the lost write visible. A target that runs says itself that it
// declares a write, and then nothing is stored, with or without the look ahead. One that
// is not reached says nothing.
func w943Waiting(name, path, iterator string) *unstructured.Unstructured {
	s := w943Resolve("nested", path, "todo")
	s["dependsOn"].(map[string]any)["iterator"] = iterator
	return w943RA(name, w943Get("todo", w943Todo, ""), s)
}

// w943ItemArrives: a call while there is no item, then the item, then a call. Without the
// look ahead (on main before #943) both checks fail: at the first call the waiting stage's
// iterator is empty, so planStage gives it no request (emptyPlan), what it names is not
// resolved, and nobody marks a declared write; the answer is stored, and the call after the
// item is a hit of the store, which resolves nothing and so sends no POST. Each test says
// where the waiting stage is.
func w943ItemArrives(t *testing.T, gvr schema.GroupVersionResource, name string, objs ...*unstructured.Unstructured) {
	t.Helper()
	e := w943Setup(t, objs...)
	e.notStored(gvr, name)
	e.todo(map[string]any{"items": `["` + w943Inner + `"]`})
	if outcome, writes := e.call(gvr, name); writes != 1 {
		t.Errorf("RED: the item is there and the call (%q) sent %d POSTs, want 1", outcome, writes)
	}
	if e.isStored(gvr, name) {
		t.Error("RED: the answer of the call that wrote is stored")
	}
}

// Red without the repair: outer's stage waits, and inner, which writes, is not reached.
func TestIssue943_TheWriteIsSentWhenItsItemArrives(t *testing.T) {
	w943ItemArrives(t, h1RAGVR, w943Outer, w943Waiting(w943Outer, w943RAs+w943Inner, w943Items), w943Writer(w943Inner))
}

// Red without the repair: middle runs at the first call, and declares no write; its stage
// waits, and inner is not reached. Middle runs, so its own look ahead finds the write.
func TestIssue943_ThroughAThirdRESTAction(t *testing.T) {
	w943ItemArrives(t, h1RAGVR, w943Outer, w943RA(w943Outer, w943Resolve("middle", w943RAs+w943Middle, "")),
		w943Waiting(w943Middle, w943RAs+w943Inner, w943Items), w943Writer(w943Inner))
}

// Here middle does not run at the first call, so outer has to look past it. Red without the
// repair: outer's stage waits, and neither middle nor inner is reached.
func TestIssue943_PastAThirdRESTActionThatIsNotReached(t *testing.T) {
	w943ItemArrives(t, h1RAGVR, w943Outer, w943Waiting(w943Outer, w943RAs+w943Middle, w943Items),
		w943RA(w943Middle, w943Resolve("inner", w943RAs+w943Inner, "")), w943Writer(w943Inner))
}

// Red without the repair: outer's stage waits, and the widget is not reached, nor the
// RESTAction of its apiRef, which writes.
func TestIssue943_ThroughAWidgetsApiRef(t *testing.T) {
	w943ItemArrives(t, h1RAGVR, w943Outer, w943Waiting(w943Outer, w943Widgets+w943Page, w943Items),
		w943Panel(w943Page, w943Inner), w943Writer(w943Inner))
}

// The widget is the one that is asked for; its RESTAction resolves the one that writes.
// Red without the repair: the widget's RESTAction runs, its stage waits, and inner is not
// reached; what is stored is the widget's answer.
func TestIssue943_AWidgetOverSuchARESTAction(t *testing.T) {
	w943ItemArrives(t, h1WidgetGVR, w943Page, w943Panel(w943Page, w943Outer),
		w943Waiting(w943Outer, w943RAs+w943Inner, w943Items), w943Writer(w943Inner))
}

// The item is the name of the target. Red without the repair: with no item the stage has no
// path, and nothing is reached.
func TestIssue943_ATemplatedTarget(t *testing.T) {
	w943ItemArrives(t, h1RAGVR, w943Outer, w943Waiting(w943Outer, `${ "`+w943RAs+`" + . }`, w943Items), w943Writer(w943Inner))
}

// A query on the target: the API server ignores a selector or a limit on a single object, and
// the stage resolves that object all the same. Red without the repair: outer's stage waits,
// and inner is not reached.
func TestIssue943_AQueryOnTheTarget(t *testing.T) {
	w943ItemArrives(t, h1RAGVR, w943Outer, w943Waiting(w943Outer, w943RAs+w943Inner+"?labelSelector=a%3Db&limit=1", w943Items),
		w943Writer(w943Inner))
}

// Red without the repair: outer's stage waits, and inner, which writes and names outer, is
// not reached.
func TestIssue943_ACircleWithAWrite(t *testing.T) {
	inner := w943RA(w943Inner, append(w943Write(w943Items), w943Resolve("back", w943RAs+w943Outer, "create"))...)
	w943ItemArrives(t, h1RAGVR, w943Outer, w943Waiting(w943Outer, w943RAs+w943Inner, w943Items), inner)
}

// Nothing changes in the cluster: the write falls due by the clock. Red without the repair:
// before that time outer's stage has no item and inner is not reached; the answer is stored,
// no change ever marks it, and the call after that time is a hit of the store.
//
// The clock is the real one: jq's `now` reads time.Now, and nothing can be put in its place.
// The room is for the change of the ConfigMap and the first call, which under -race on a
// busy machine take seconds.
func TestIssue943_AWriteThatFallsDueByTheClock(t *testing.T) {
	e := w943Setup(t, w943Waiting(w943Outer, w943RAs+w943Inner, `if now >= (.todo.data.due | tonumber) then ["due"] else [] end`),
		w943RA(w943Inner, w943Write(`["due"]`)...))
	due := time.Now().Add(30 * time.Second).Truncate(time.Second)
	e.todo(map[string]any{"due": fmt.Sprint(due.Unix())})
	e.notStored(h1RAGVR, w943Outer)
	if !time.Now().Before(due) {
		t.Fatal("SETUP: the first call took longer than the time it had")
	}
	time.Sleep(time.Until(due))
	if outcome, writes := e.call(h1RAGVR, w943Outer); writes != 1 {
		t.Errorf("RED: the write is due and the call (%q) sent %d POSTs, want 1", outcome, writes)
	}
}

// The target is not there: what it would be is not known. It appears, with a write. Red
// without the repair: outer's stage waits, so nobody notices that the target is missing; the
// answer is stored.
func TestIssue943_ATargetThatIsNotThereYet(t *testing.T) {
	e := w943Setup(t, w943Waiting(w943Outer, w943RAs+w943Inner, w943Items))
	e.notStored(h1RAGVR, w943Outer)
	e.apply(h1RAGVR, w943Writer(w943Inner))
	i1126WaitFor(t, w943Wait, "SETUP: the RESTAction", func() bool {
		_, ok := e.rw.GetObject(context.Background(), h1RAGVR, h1NS, w943Inner)
		return ok
	})
	e.todo(map[string]any{"items": `["one"]`})
	if outcome, writes := e.call(h1RAGVR, w943Outer); writes != 1 {
		t.Errorf("RED: the RESTAction and its item are there and the call (%q) sent %d POSTs, want 1", outcome, writes)
	}
}

// A stage that waits for an item names a RESTAction that only reads: the answer is stored,
// and the call has never read that RESTAction. It gains a write: the stored answer has to
// go. The refresher runs here; it is what acts on a change. Red without the repair: the
// answer does not depend on a RESTAction that was not reached, so its change removes nothing.
func TestIssue943_AWriteAddedToARESTActionThatWasNotReached(t *testing.T) {
	e := w943Setup(t, w943Waiting(w943Outer, w943RAs+w943Inner, w943Items), w943Reader(w943Inner))
	e.refresh(n1882Alice)
	if outcome, _ := e.call(h1RAGVR, w943Outer); outcome != "cold" || !e.isStored(h1RAGVR, w943Outer) {
		t.Fatalf("RED: all it names only reads, and the answer (%q) is not stored", outcome)
	}
	e.apply(h1RAGVR, w943Writer(w943Inner))
	for end := time.Now().Add(w943Wait); e.isStored(h1RAGVR, w943Outer); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("RED: %s after the RESTAction gained a write the answer is still stored", w943Wait)
		}
	}
	e.todo(map[string]any{"items": `["one"]`})
	if outcome, writes := e.call(h1RAGVR, w943Outer); writes != 1 {
		t.Errorf("RED: the item is there and the call (%q) sent %d POSTs, want 1", outcome, writes)
	}
	if n := e.up.writes(); n != 1 {
		t.Errorf("RED: %d POSTs in all, want the call's one", n)
	}
}

// storedAsBefore: two calls, the second is answered from the store.
func (e *w943Env) storedAsBefore(gvr schema.GroupVersionResource, name string) {
	e.t.Helper()
	first, _ := e.call(gvr, name)
	if first != "cold" || !e.isStored(gvr, name) {
		key, _ := e.lookup(gvr, name)
		_, why := cache.ResolvedCache().GetReportingMiss(key)
		e.t.Fatalf("RED: the answer (%q) is not stored: %+v", first, why)
	}
	if second, writes := e.call(gvr, name); second != "fresh" || writes != 0 {
		e.t.Errorf("RED: the second call is %q with %d writes, want one from the store", second, writes)
	}
}

// Must stay as it was: a literal target that only reads.
func TestIssue943_WhatOnlyReadsIsStillStored(t *testing.T) {
	outer := func(path string) *unstructured.Unstructured { return w943RA(w943Outer, w943Resolve("inner", path, "")) }
	for _, c := range []struct {
		name string
		gvr  schema.GroupVersionResource
		ask  string
		objs []*unstructured.Unstructured
	}{
		{"a RESTAction", h1RAGVR, w943Outer, []*unstructured.Unstructured{outer(w943RAs + w943Inner), w943Reader(w943Inner)}},
		{"a widget", h1RAGVR, w943Outer, []*unstructured.Unstructured{outer(w943Widgets + w943Page), w943Panel(w943Page, "")}},
		{"a widget with an apiRef", h1RAGVR, w943Outer,
			[]*unstructured.Unstructured{outer(w943Widgets + w943Page), w943Panel(w943Page, w943Inner), w943Reader(w943Inner)}},
		{"a widget over the RESTAction", h1WidgetGVR, w943Page,
			[]*unstructured.Unstructured{w943Panel(w943Page, w943Outer), outer(w943RAs + w943Inner), w943Reader(w943Inner)}},
		{"a circle", h1RAGVR, w943Outer, []*unstructured.Unstructured{outer(w943RAs + w943Inner),
			w943RA(w943Inner, w943Get("todo", w943Todo, ""), w943Resolve("back", w943RAs+w943Outer, "todo"))}},
		{"a ConfigMap", h1RAGVR, w943Outer, []*unstructured.Unstructured{outer(w943Todo)}},
	} {
		t.Run(c.name, func(t *testing.T) { w943Setup(t, c.objs...).storedAsBefore(c.gvr, c.ask) })
	}
}

// Must stay as it was: without `resolve: true` the target is read and not run, so its
// writes do not matter and its path may have a template.
func TestIssue943_ATemplatedPathWithoutResolveIsStillStored(t *testing.T) {
	e := w943Setup(t, w943RA(w943Outer, w943Get("todo", w943Todo, ""), w943Get("badge", `${ "`+w943RAs+`" + .todo.data.target }`, "todo")),
		w943Writer(w943Inner))
	e.storedAsBefore(h1RAGVR, w943Outer)
	if n := e.up.writes(); n != 0 {
		t.Errorf("RED: a RESTAction that is only read sent %d POSTs", n)
	}
}
