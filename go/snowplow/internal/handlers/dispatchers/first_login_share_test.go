//go:build unit

package dispatchers

// first_login_share_test.go: who takes part in the answers that the first-login lane computes
// for a person (first_login_share.go, cache/first_login_share.go).
//
//	W1 a person's plain read of a widget does; nobody else's, and no other kind of read
//	W2 the lane's parts do, from the first to the last; a sign-out ends it, also after a call
//	W3 a resolve inside another one doesn't
//	W4 an answer read with the person's own token is made anew for every read
//	W5 a page with many parts and few sources: how much is computed
//	W6 a RESTAction that leads back to the widget that asks: each widget gets the answer that
//	   it would have computed alone, whoever comes first
//	W7 the answers that a job keeps count in what the lane reserves for it
//	W8 what a sign-in costs before its job begins: no copy of a widget, and nothing at all for
//	   a person whom the lane works on already

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// wsJob is a lane job under way for the person.
func wsJob(t *testing.T, user string, groups []string) *cache.FirstLoginShare {
	t.Helper()
	cache.ObserveLiveIdentity(user, groups, time.Now().Add(time.Hour))
	cache.SetFirstLoginLaneOwned(cache.LearnedClassKey(user, groups), true)
	t.Cleanup(cache.ResetLearnedIdentitiesForTest)
	share := cache.OpenFirstLoginShare(user, groups)
	t.Cleanup(share.Close)
	return share
}

func TestFirstLoginShare_W1_WhoTakesPart(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	share := wsJob(t, "newbie", []string{"devs"})
	type call struct {
		method  string
		ui      jwtutil.UserInfo
		header  http.Header
		renewal bool
		ctx     func(context.Context) context.Context
	}
	for name, c := range map[string]struct {
		change func(*call)
		takes  bool
	}{
		"the person's own read":                {func(*call) {}, true},
		"an older answer will do":              {func(c *call) { c.header.Set("Cache-Control", "max-stale") }, true},
		"or an older one if a service fails":   {func(c *call) { c.header.Set("Cache-Control", "max-stale=60, Stale-If-Error=3600") }, true},
		"the renewal of an old answer":         {func(c *call) { c.renewal = true }, false},
		"no-cache":                             {func(c *call) { c.header.Set("Cache-Control", "no-cache") }, false},
		"no-store beside a word that takes":    {func(c *call) { c.header.Set("Cache-Control", "max-stale, no-store") }, false},
		"no-store in a header line of its own": {func(c *call) { c.header.Add("Cache-Control", "max-stale"); c.header.Add("Cache-Control", "No-Store") }, false},
		"max-age=0, a reload":                  {func(c *call) { c.header.Set("Cache-Control", "max-age=0") }, false},
		"Pragma":                               {func(c *call) { c.header.Set("Pragma", "no-cache") }, false},
		"a read with a body":                   {func(c *call) { c.method = http.MethodPost }, false},
		"an export":                            {func(c *call) { c.ctx = cache.WithExportRead }, false},
		"a dry run":                            {func(c *call) { c.ctx = cache.WithInert }, false},
		"a resolve that comes back":            {func(c *call) { c.header.Set(cache.NestedDepthHeader, "1") }, false},
		"somebody acts for the person":         {func(c *call) { c.ui.Act = &jwtutil.Actor{} }, false},
		"another person":                       {func(c *call) { c.ui.Username = "other" }, false},
		"the same name with other groups":      {func(c *call) { c.ui.Groups = []string{"devs", "ops"} }, false},
	} {
		t.Run(name, func(t *testing.T) {
			in := call{method: http.MethodGet, ui: jwtutil.UserInfo{Username: "newbie", Groups: []string{"devs"}}, header: http.Header{}}
			c.change(&in)
			ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(in.ui))
			if in.ctx != nil {
				ctx = in.ctx(ctx)
			}
			req := httptest.NewRequest(in.method, "/call", nil).WithContext(ctx)
			req.Header = in.header
			got := cache.FirstLoginShareFromContext(withShareOfPerson(ctx, req, in.renewal))
			if c.takes && got != share {
				t.Error("RED: this read doesn't take part")
			}
			if !c.takes && got != nil {
				t.Error("RED: this read takes part")
			}
		})
	}
}

func TestFirstLoginShare_W2_TheLanesPartsTakePartUntilTheJobOrTheSignInEnds(t *testing.T) {
	env := l1646Setup(t, "newbie")
	groups := []string{l262Group}
	key := cache.LearnedClassKey("newbie", groups)
	var seen sync.Map // widget -> the memory on its context
	entered, free := make(chan struct{}), make(chan struct{})
	arrived, freed := sync.OnceFunc(func() { close(entered) }), sync.OnceFunc(func() { close(free) })
	t.Cleanup(freed)
	t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		seen.Store(o.In.GetName(), cache.FirstLoginShareFromContext(ctx))
		if o.In.GetName() == "pb2" {
			arrived()
			<-free
		}
		return h1WidgetUnstructured(map[string]any{}), nil
	}))
	l1646Login(t, env, "newbie")
	select {
	case <-entered:
	case <-time.After(20 * time.Second):
		t.Fatal("SETUP: the last part was never built")
	}
	job := cache.FirstLoginShareOf("newbie", groups)
	if job == nil {
		t.Fatal("RED: the person's own requests don't find the memory while the job runs")
	}
	seen.Range(func(part, got any) bool {
		if got != job {
			t.Errorf("RED: the lane builds %v without the job's memory", part)
		}
		return true
	})
	if r, first := job.Begin(context.Background(), "before"); !first {
		t.Error("SETUP: open")
	} else {
		r.Leave()
	}
	// They have made a call of their own: the class lives on through its JWT.
	cache.ObserveLiveIdentity("newbie", groups, time.Now().Add(time.Hour))
	if err := env.kube.CoreV1().Secrets(l262AuthnNS).Delete(context.Background(), "newbie-clientconfig", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	l1646WaitFor(t, "the sign-out to end the lane's ownership (RED if it doesn't)", func() bool { return !cache.FirstLoginLaneOwns(key) })
	if r, _ := job.Begin(context.Background(), "after"); r != nil {
		t.Error("RED: something is computed for others after the sign-out")
	}
	freed()
	l1646WaitFor(t, "the job to end", func() bool { return laneRunning.Load() == 0 })
	if cache.FirstLoginShareOf("newbie", groups) != nil {
		t.Error("RED: the memory outlives the job")
	}
}

func TestFirstLoginShare_W3_AResolveInsideAnotherOneStaysOut(t *testing.T) {
	w1795Setup(t)
	share := wsJob(t, w1795User, nil)
	var asked, with atomic.Int64
	t.Cleanup(widgets.SetResolveApiRefForTest(func(ctx context.Context, _ widgets.ResolveOptions) (map[string]any, error) {
		asked.Add(1)
		if cache.FirstLoginShareFromContext(ctx) != nil {
			with.Add(1)
		}
		return map[string]any{"sourceTitle": w1795ResolvedTitle}, nil
	}))
	ctx := cache.WithFirstLoginShare(w1795Ctx(t, ""), share)
	if _, err := ResolveNestedCall(ctx, w1795Ref(w1795PanelGVR, w1795Panel), -1, -1, nil); err != nil {
		t.Fatal(err)
	}
	if asked.Load() == 0 {
		t.Fatal("SETUP: the nested widget must read its source")
	}
	if with.Load() != 0 {
		t.Error("RED: a resolve inside another one could wait for the one it is part of")
	}
}

func TestFirstLoginShare_W4_AnAnswerToThePersonsOwnTokenIsMadeAnew(t *testing.T) {
	e := nsSetup(t, "widget", "", nsSignedIn)
	who := nsPeople[0]
	wsJob(t, who, psGroups(e.a))
	before := cache.FirstLoginLaneStatsSnapshot()
	e.begin()
	first := e.open(e.user(who)) // the service holds its answer back
	nsSoon(t, "the first read has asked the service", func() bool { return e.src.asked.Load() == 1 })
	second := e.open(xcontext.BuildContext(e.user(who), xcontext.WithAccessToken("jwt-second")))
	nsSoon(t, "the second read asks for itself while the first one waits for the service", func() bool { return e.src.asked.Load() == 2 })
	e.free()
	if got := nsAnswer(t, "the first read", first); !strings.Contains(got, "for-Bearer jwt-"+who) {
		t.Errorf("RED: the first read has no answer to its own token: %s", psTrunc(got, 400))
	}
	if got := nsAnswer(t, "the second read", second); !strings.Contains(got, "for-Bearer jwt-second") {
		t.Errorf("RED: the second read has no answer to its own token: %s", psTrunc(got, 400))
	}
	third := e.open(xcontext.BuildContext(e.user(who), xcontext.WithAccessToken("jwt-third")))
	if got := nsAnswer(t, "a third read", third); !strings.Contains(got, "for-Bearer jwt-third") || e.src.asked.Load() != 3 {
		t.Errorf("RED: a later read got an answer to another token (asked %d times, want 3): %s", e.src.asked.Load(), psTrunc(got, 400))
	}
	now := cache.FirstLoginLaneStatsSnapshot()
	if now.SharedTakenOver != before.SharedTakenOver || now.SharedRefusedOwnToken == before.SharedRefusedOwnToken {
		t.Errorf("RED: want nothing taken over and the refusal counted: %+v", now)
	}
}

// wsSources is a made-up first page: many parts, few RESTActions, with the number of parts
// that read each.
var wsSources = map[string]int{"source-1": 12, "source-2": 5, "source-3": 3, "source-4": 2,
	"source-5": 2, "source-6": 1, "source-7": 1, "source-8": 1}

const wsHidden = 113 // parts that the page declares and doesn't show

// While the lane works on the person, their browser asks for every part, six at a time. Each
// source is computed once, whoever comes first, and only what the page shows is built.
func TestFirstLoginShare_W5_EachSourceOfAFirstPageIsComputedOnce(t *testing.T) {
	var ras []runtime.Object
	for name := range wsSources {
		ras = append(ras, s1850RAObjSpec(name, map[string]any{"filter": `{v: .first.v}`, "api": []any{map[string]any{
			"name": "first", "verb": "GET", "resolve": true,
			"path": "/apis/" + h1RAGVR.Group + "/" + h1RAGVR.Version + "/namespaces/" + h1NS + "/" + h1RAGVR.Resource + "/" + name,
		}}}))
	}
	env := s1850Setup(t, nil, ras...)
	env.rw.WaitQuietForTest(t)

	// The home page's parts: the ones that it shows, and the ones that it only declares.
	addPart := func(name, source string) {
		w := l1646Widget(name)
		if source != "" {
			w.Object["spec"] = map[string]any{"apiRef": map[string]any{"name": source, "namespace": h1NS}}
		}
		harvestLive(env.nav, w, h1WidgetGVR, unpaginatedPrewarm)
		env.nav.noteEdge(h1WidgetGVR, h1NS, s1850PageName, navChildKey{Resource: h1WidgetGVR.Resource, Namespace: h1NS, Name: name})
	}
	var parts []string
	for source, uses := range wsSources {
		for i := range uses {
			parts = append(parts, fmt.Sprintf("part-%s-%d", source, i))
			addPart(parts[len(parts)-1], source)
		}
	}
	for i := range wsHidden {
		addPart(fmt.Sprintf("hidden-%d", i), "source-1")
	}
	prevAnswer := laneAnswerFn
	laneAnswerFn = func(ctx context.Context, d rePrewarmDeps, id cache.LearnedIdentity, u navWidgetEntry) (map[string]any, error) {
		// As in production: a part that the browser builds is waited for.
		if target, ok := laneTargetFor(id, u.GVR); ok {
			laneReadCell(ctx, d, reseedRequest{identity: target, isWidget: true, widget: u}, true)
		}
		obj, err := prevAnswer(ctx, d, id, u)
		if err == nil && u.Name == s1850PageName {
			data := obj["status"].(map[string]any)["widgetData"].(map[string]any)
			shown := []any{}
			for _, it := range data["items"].([]any) {
				if !strings.Contains(it.(map[string]any)["resourceRefId"].(string), "-hidden-") {
					shown = append(shown, it)
				}
			}
			data["items"] = shown
		}
		return obj, err
	}
	t.Cleanup(func() { laneAnswerFn = prevAnswer })

	// Every part that names a source reads it with the real resolve.
	var uses atomic.Int64
	t.Cleanup(setWidgetsResolveForTest(func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		env.countResolve(o.In.GetName())
		if source, _, _ := unstructured.NestedString(o.In.Object, "spec", "apiRef", "name"); source != "" {
			uses.Add(1)
			out, err := apiref.Resolve(ctx, apiref.ResolveOptions{RC: o.RC, AuthnNS: o.AuthnNS, ApiRef: templatesv1.ObjectReference{
				Reference: templatesv1.Reference{Name: source, Namespace: h1NS}, Resource: h1RAGVR.Resource, APIVersion: h1RAGVR.GroupVersion().String()}})
			if err != nil || out["v"] != source {
				t.Errorf("RED: %s got %v (%v), want what its source says", o.In.GetName(), out, err)
			}
		}
		return h1WidgetUnstructured(map[string]any{}), nil
	}))
	computed := map[string]int{}
	var mu sync.Mutex
	t.Cleanup(setNestedCallResolverForTest(func(_ context.Context, ref templatesv1.ObjectReference, _, _ int, _ map[string]any) ([]byte, error) {
		mu.Lock()
		computed[ref.Name]++
		mu.Unlock()
		return []byte(`{"v":"` + ref.Name + `"}`), nil
	}))

	t.Cleanup(setFetchObjectForTest(func(r *http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: liveObj(navWidgetEntry{GVR: h1WidgetGVR, Namespace: h1NS, Name: r.URL.Query().Get("name")})}
	}))
	t.Cleanup(setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true }))
	before := cache.FirstLoginLaneStatsSnapshot()
	l1646Login(t, env.l1646Env, s1850NewcomerA)
	l1646WaitFor(t, "the lane to work on the person", func() bool {
		return cache.FirstLoginShareOf(s1850NewcomerA, []string{l262Group}) != nil || laneCompleted.Load() == 1
	})
	person := cache.WithInternalEndpoint(l262CustomerCtx(s1850NewcomerA, []string{l262Group}), &endpoints.Endpoint{ServerURL: "http://127.0.0.1:1"})
	ask := make(chan string)
	var browser sync.WaitGroup
	for range 6 {
		browser.Go(func() {
			for name := range ask {
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, "/call?name="+url.QueryEscape(name), nil).WithContext(person)
				(&widgetsHandler{authnNS: l262AuthnNS, saRC: &rest.Config{Host: "http://127.0.0.1:1"}}).ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Errorf("RED: %s: %d %s", name, rec.Code, psTrunc(rec.Body.String(), 300))
				}
			}
		})
	}
	for _, name := range parts {
		ask <- name
	}
	close(ask)
	browser.Wait()
	l1646WaitFor(t, "the lane to end", func() bool {
		return laneCompleted.Load()+laneHandedBack.Load() == 1 && laneRunning.Load() == 0
	})

	mu.Lock()
	defer mu.Unlock()
	total := 0
	for name := range wsSources {
		total += computed[name]
		if computed[name] != 1 {
			t.Errorf("RED: %s was computed %d times, want once for its %d parts", name, computed[name], wsSources[name])
		}
	}
	now := cache.FirstLoginLaneStatsSnapshot()
	if total != len(wsSources) || now.SharedComputed-before.SharedComputed != uint64(total) ||
		now.SharedTakenOver-before.SharedTakenOver != uint64(uses.Load())-uint64(total) {
		t.Errorf("RED: %d computations for %d reads, want %d, and the counters to say so: %+v", total, uses.Load(), len(wsSources), now)
	}
	reserved, _ := landingReserve(env.nav.declaredSnapshot(), env.nav.roots())
	declared := len(reserved)
	built := env.resolve.Load()
	t.Logf("parts built %d of %d declared; computations %d for %d reads", built, declared, total, uses.Load())
	if declared < 145 {
		t.Fatalf("SETUP: only %d parts are declared", declared)
	}
	if built > 45 {
		t.Errorf("RED: %d parts were built for one first page, want at most 45", built)
	}
	for i := range wsHidden {
		if n := env.resolvesOf(fmt.Sprintf("hidden-%d", i)); n != 0 {
			t.Fatalf("RED: a part that the page doesn't show was built %d time(s)", n)
		}
	}
}

// A RESTAction can lead back to a widget that reads it: circle-source resolves circle-1 inside
// it, and circle-1 reads circle-source. For circle-1 that nested resolve stops at once, for the
// others it doesn't, so what circle-source answers depends on who asks. Each must get what it
// computes alone, whoever comes first, and those outside the circle still share.
func TestFirstLoginShare_W6_EachWidgetGetsTheAnswerItWouldComputeAlone(t *testing.T) {
	want := map[string]string{"circle-1": "1(as stored)", "circle-2": "2(1(as stored))", "circle-3": "3(1(as stored))"}
	for _, c := range []struct {
		name  string
		order []string
		job   bool
	}{
		{"alone, the one in the circle", []string{"circle-1"}, false},
		{"alone, one outside it", []string{"circle-2"}, false},
		{"the one in the circle first", []string{"circle-1", "circle-2", "circle-3"}, true},
		{"the one in the circle last", []string{"circle-2", "circle-3", "circle-1"}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("AUTHN_NAMESPACE", h1NS)
			a1ExtraSeed = []runtime.Object{s1850RAObjSpec("circle-source", map[string]any{
				"filter": `{title: (.first.status.widgetData.title // "as stored")}`,
				"api": []any{map[string]any{"name": "first", "verb": "GET", "resolve": true,
					"path": "/apis/" + h1WidgetGVR.Group + "/" + h1WidgetGVR.Version + "/namespaces/" + h1NS + "/" + h1WidgetGVR.Resource + "/circle-1"}},
			})}
			for name := range want {
				w := l1646Widget(name)
				w.Object["spec"] = map[string]any{
					"apiRef":     map[string]any{"name": "circle-source", "namespace": h1NS},
					"widgetData": map[string]any{"title": "static"},
					"widgetDataTemplate": []any{map[string]any{"forPath": "title",
						"expression": `${ "` + strings.TrimPrefix(name, "circle-") + `(" + .title + ")" }`}},
				}
				a1ExtraSeed = append(a1ExtraSeed, w)
			}
			t.Cleanup(func() { a1ExtraSeed = nil })
			a1BuildTwoTenantWatcher(t)
			for _, gvr := range []schema.GroupVersionResource{h1RAGVR, h1WidgetGVR} {
				if _, ch := cache.Global().EnsureResourceType(gvr); ch != nil {
					select {
					case <-ch:
					case <-time.After(20 * time.Second):
						t.Fatalf("SETUP: no %s after 20 seconds", gvr.Resource)
					}
				}
			}
			cache.Global().WaitQuietForTest(t)
			t.Cleanup(setNestedCallResolverForTest(ResolveNestedCall))
			// In a cluster, a resolve inside another one has the in-cluster config.
			t.Cleanup(restactionsapi.SetInClusterConfigForTest(func() (*rest.Config, error) { return &rest.Config{}, nil }))
			t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))
			if c.job {
				wsJob(t, "carol", []string{a1Group})
			}
			before := cache.FirstLoginLaneStatsSnapshot()
			for _, name := range c.order {
				rec := httptest.NewRecorder()
				req := httptest.NewRequest(http.MethodGet, w1795CallPath(h1WidgetGVR, name), nil).WithContext(w1795MemberCtx("carol"))
				(&widgetsHandler{authnNS: h1NS, saRC: &rest.Config{}}).ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("SETUP: %s: %d %s", name, rec.Code, psTrunc(rec.Body.String(), 400))
				}
				if got, _, _ := unstructured.NestedString(w1795Decode(t, rec.Body.Bytes()), "status", "widgetData", "title"); got != want[name] {
					t.Errorf("RED: %s says %q, want %q as when it computes alone", name, got, want[name])
				}
			}
			if !c.job {
				return
			}
			now := cache.FirstLoginLaneStatsSnapshot()
			if n := now.SharedRefusedCircle - before.SharedRefusedCircle; n != 1 {
				t.Errorf("RED: %d counted as a circle, want 1", n)
			}
			if n := now.SharedTakenOver - before.SharedTakenOver; n != 1 {
				t.Errorf("RED: %d answers taken over, want 1: the two outside the circle share", n)
			}
		})
	}
}

func TestFirstLoginShare_W7_TheKeptAnswersCountInTheReservation(t *testing.T) {
	env := l1646Setup(t, "newbie", "second")
	reads := func(widget string, apiRef map[string]any) {
		w := l1646Widget(widget)
		w.Object["spec"] = map[string]any{"apiRef": apiRef}
		putLive(h1WidgetGVR, w)
		t.Cleanup(func() { putLive(h1WidgetGVR, l1646Widget(widget)) })
	}
	reads("pb", map[string]any{"name": "source-1", "namespace": h1NS})
	reads("pb1", map[string]any{"name": "source-1", "namespace": h1NS})
	reads("pb2", map[string]any{"name": "source-1", "namespace": h1NS, "extras": map[string]any{"of": "pb2"}})
	parts, _ := landingReserve(env.nav.declaredSnapshot(), env.nav.roots())
	if n := laneSources(parts); n != 2 {
		t.Fatalf("RED: %d answers for three parts that read one RESTAction with two sets of values, want 2", n)
	}

	free := make(chan struct{})
	freed := sync.OnceFunc(func() { close(free) })
	prevBuild := laneBuildFn
	laneBuildFn = func(context.Context, rePrewarmDeps, reseedRequest) error { <-free; return nil }
	t.Cleanup(func() { laneBuildFn = prevBuild })
	t.Cleanup(freed)
	// Room for the parts of two people and three answers; the two need four.
	room := int64(2*len(parts) + 3)
	env.lane.admit = func() (int64, int64, int64) { return room * 100, 1 << 30, 100 }
	cache.SyncLearnedFromSecretsForTest([]*corev1.Secret{l1646Cfg(t, "newbie", "1"), l1646Cfg(t, "second", "1")})
	if in, out := laneEnqueued.Load(), laneRejected.Load(); in != 1 || out != 1 {
		t.Errorf("RED: %d sign-ins admitted and %d refused, want 1 and 1: the answers that a job keeps need room too", in, out)
	}
	freed()
	l1646WaitFor(t, "the lane to give everything back", func() bool {
		env.lane.mu.Lock()
		defer env.lane.mu.Unlock()
		return env.lane.workers == 0 && env.lane.reserved == 0 && env.lane.sources == 0
	})
}

func TestFirstLoginShare_W8_ASignInCopiesNoWidget(t *testing.T) {
	env := l1646Setup(t, "newbie")
	parts, _ := landingReserve(env.nav.declaredSnapshot(), env.nav.roots())
	var copies, looks atomic.Int64
	read, look := liveWidgetReadFn, liveWidgetLookFn
	liveWidgetReadFn = func(gvr schema.GroupVersionResource, ns, name string) (*unstructured.Unstructured, cache.ObjectPresence) {
		copies.Add(1)
		return read(gvr, ns, name)
	}
	liveWidgetLookFn = func(gvr schema.GroupVersionResource, ns, name string) (*unstructured.Unstructured, cache.ObjectPresence) {
		looks.Add(1)
		return look(gvr, ns, name)
	}
	t.Cleanup(func() { liveWidgetReadFn, liveWidgetLookFn = read, look })
	laneSources(parts)
	each := looks.Load()
	if copies.Load() != 0 || each == 0 {
		t.Errorf("RED: %d widgets copied and %d looked at for one sign-in, want none and some", copies.Load(), each)
	}

	free := make(chan struct{})
	freed := sync.OnceFunc(func() { close(free) })
	prevBuild := laneBuildFn
	laneBuildFn = func(context.Context, rePrewarmDeps, reseedRequest) error { <-free; return nil }
	t.Cleanup(func() { laneBuildFn = prevBuild })
	t.Cleanup(freed)
	before := cache.FirstLoginLaneStatsSnapshot().RejectedDuplicate
	id := cache.LearnedIdentity{Username: "newbie", Groups: []string{l262Group}}
	env.lane.onFirstLogin(id)
	if n := looks.Load(); laneEnqueued.Load() != 1 || n != 2*each {
		t.Errorf("SETUP: %d jobs, %d looks in all, want 1 and %d", laneEnqueued.Load(), n, 2*each)
	}
	env.lane.onFirstLogin(id)
	if n := looks.Load() - 2*each; n != 0 {
		t.Errorf("RED: %d widgets looked at for a person whom the lane works on already, want none", n)
	}
	if n := cache.FirstLoginLaneStatsSnapshot().RejectedDuplicate - before; n != 1 || laneEnqueued.Load() != 1 {
		t.Errorf("RED: %d refused as a duplicate, %d jobs, want 1 and 1", n, laneEnqueued.Load())
	}
	freed()
	l1646WaitFor(t, "the lane to give everything back", func() bool {
		env.lane.mu.Lock()
		defer env.lane.mu.Unlock()
		return env.lane.workers == 0
	})
}
