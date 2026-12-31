package dispatchers

// used_pagination_1334_test.go — #1334: page and perPage make a stored answer of their
// own only where the result can depend on them. Real handlers, resolvers, jq, keys and
// store (the #2024 harness).
//
//   P  a widget that pages (its RESTAction does, or its own template) is served each
//      page as that page, from the resolve and from the store.
//   S  one that doesn't has one stored answer, whatever numbers a request carries.
//   R  the same two for a RESTAction called directly.
//   C  a RESTAction that starts to page: the next page asked for is that page.
//   K  /refreshes derives the key the answer is stored under.
//   L  what is prepared for a widget that doesn't page is found by a request with
//      page and perPage (the #1718 harness).

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

const paged1334 = `{cm: .cm.data.v, rows: ([range(0;9)] as $all
| if .slice then $all[.slice.offset:(.slice.offset + .slice.perPage)] else $all end)}`

// title1334 gives the widget one template, whose text is easy to find in the answer.
func (e *w2024Env) title1334(jq string) {
	spec := e.widget.Object["spec"].(map[string]any)
	spec["widgetDataTemplate"] = []any{map[string]any{"forPath": "title", "expression": "${ " + jq + " }"}}
}

// cells1334 is how many answers of class are stored, and all is how many of any.
func cells1334(class string) (n, all int) {
	for _, k := range cache.ResolvedCache().KeysForTest() {
		e, ok := cache.ResolvedCache().GetNoTouch(k)
		if !ok || e == nil {
			continue
		}
		all++
		if e.Inputs != nil && e.Inputs.CacheEntryClass == class {
			n++
		}
	}
	return n, all
}

func q1334(perPage, page int) string { return fmt.Sprintf("?perPage=%d&page=%d", perPage, page) }

func TestIssue1334_Paging_P_EachPageIsServedAsItself(t *testing.T) {
	for _, c := range []struct {
		name, filter, title string
		want                func(page int) string
	}{
		{"its RESTAction pages", paged1334, `"rows " + (.rows | tostring)`,
			func(p int) string { return fmt.Sprintf(`"rows [%d,%d]"`, 2*p-2, 2*p-1) }},
		{"its own template pages", w2024Filter, `"page " + (.slice.page | tostring)`,
			func(p int) string { return fmt.Sprintf(`"page %d"`, p) }},
		{"its own template takes all the data", w2024Filter, `"all " + (. | tostring)`,
			func(p int) string { return fmt.Sprintf(`\"page\":%d`, p) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := w2024Setup(t, c.filter, cmStage1902(""))
			e.title1334(c.title)
			for _, from := range []string{"the resolve", "the store"} {
				for p := 1; p <= 3; p++ {
					w, _ := e.stay(t, c681A, q1334(2, p))
					if !strings.Contains(w.Body.String(), c.want(p)) {
						t.Fatalf("RED: page %d from %s is not page %d (want %s): %s", p, from, p, c.want(p), s425Trunc(w.Body.Bytes()))
					}
					if _, ok := cache.ResolvedCache().GetNoTouch(e.key(c681A, 2, p)); !ok {
						t.Fatalf("RED: page %d is not stored under its own key", p)
					}
				}
			}
			if n, _ := cells1334("widgets"); n != 3 {
				t.Fatalf("RED: %d stored answers for 3 pages", n)
			}
		})
	}
}

func TestIssue1334_Paging_S_OneAnswerForAWidgetThatDoesNotPage(t *testing.T) {
	e := w2024Setup(t, w2024Filter, cmStage1902(""))
	e.title1334(`"cm " + .cm`)
	plain, _ := e.stay(t, c681A, "")
	if !strings.Contains(plain.Body.String(), `"cm `+data1902) {
		t.Fatalf("PRE: the widget doesn't show its data: %s", s425Trunc(plain.Body.Bytes()))
	}
	_, all := cells1334("widgets")
	edges := cache.Deps().Stats().TotalRecords
	for i := 1; i <= 300; i++ {
		for _, q := range []string{q1334(i, 1), q1334(2, i), fmt.Sprintf("?page=%d", i), fmt.Sprintf("?perPage=%d", i)} {
			w, _ := e.stay(t, c681A, q)
			if w.Body.String() != plain.Body.String() {
				t.Fatalf("RED: %s is answered differently, though nothing reads it:\n%s\n%s", q, s425Trunc(w.Body.Bytes()), s425Trunc(plain.Body.Bytes()))
			}
		}
	}
	if n, now := cells1334("widgets"); n != 1 || now != all {
		t.Fatalf("RED: 1200 pages of a widget that doesn't page: %d stored answers of it (want 1), %d in all (want %d)", n, now, all)
	}
	if now := cache.Deps().Stats().TotalRecords; now != edges {
		t.Fatalf("RED: %d dependency records, before %d", now, edges)
	}
}

// serveRA1334 is one GET /call of the RESTAction as it is held in memory.
func (e *w2024Env) serveRA1334(t *testing.T, query string) string {
	t.Helper()
	ra, ok := e.rw.GetObject(context.Background(), h1RAGVR, h1NS, c681RA)
	if !ok {
		t.Fatal("PRE: the RESTAction isn't in memory")
	}
	defer setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: ra.DeepCopy()}
	})()
	rec := httptest.NewRecorder()
	(&restActionHandler{authnNS: c681AuthnNS, saRC: &rest.Config{Host: e.user.URL}}).
		ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call"+query, nil).WithContext(e.ctx()))
	if rec.Code != http.StatusOK {
		t.Fatalf("/call%s: %d %s", query, rec.Code, s425Trunc(rec.Body.Bytes()))
	}
	return rec.Body.String()
}

func TestIssue1334_Paging_R_ARESTActionCalledDirectly(t *testing.T) {
	t.Run("pages", func(t *testing.T) {
		e := w2024Setup(t, paged1334, cmStage1902(""))
		for range 2 {
			for p := 1; p <= 3; p++ {
				if b, want := e.serveRA1334(t, q1334(2, p)), fmt.Sprintf(`"rows":[%d,%d]`, 2*p-2, 2*p-1); !strings.Contains(b, want) {
					t.Fatalf("RED: page %d is not page %d (want %s): %s", p, p, want, b)
				}
			}
		}
		if n, _ := cells1334("restactions"); n != 3 {
			t.Fatalf("RED: %d stored answers for 3 pages", n)
		}
		plain := e.serveRA1334(t, "")
		for p := 1; p <= 20; p++ { // a page without a size cuts nothing out
			if b := e.serveRA1334(t, fmt.Sprintf("?page=%d", p)); b != plain {
				t.Fatalf("RED: page %d without a size: %s, want %s", p, b, plain)
			}
		}
		if n, _ := cells1334("restactions"); n != 4 {
			t.Fatalf("RED: %d stored answers for 3 pages and the whole", n)
		}
	})
	t.Run("doesn't page", func(t *testing.T) {
		e := w2024Setup(t, w2024Filter, cmStage1902(""))
		plain := e.serveRA1334(t, "")
		for i := 1; i <= 300; i++ {
			if b := e.serveRA1334(t, q1334(i, 301-i)); b != plain {
				t.Fatalf("RED: answered differently, though nothing reads it: %s, want %s", b, plain)
			}
		}
		if n, _ := cells1334("restactions"); n != 1 {
			t.Fatalf("RED: %d stored answers of a RESTAction that doesn't page", n)
		}
	})
}

func TestIssue1334_Paging_C_ARESTActionThatStartsToPage(t *testing.T) {
	e := w2024Setup(t, `{cm: .cm.data.v, rows: [0,1,2,3]}`, cmStage1902(""))
	e.title1334(`"rows " + (.rows | tostring)`)
	if w, _ := e.stay(t, c681A, q1334(2, 2)); !strings.Contains(w.Body.String(), `"rows [0,1,2,3]"`) {
		t.Fatalf("PRE: %s", s425Trunc(w.Body.Bytes()))
	}
	e.update(t, h1RAGVR, ra1902(c681RA, map[string]any{"filter": paged1334, "api": []any{cmStage1902("")}}))
	deadline := time.Now().Add(10 * time.Second)
	for {
		if ra, ok := e.rw.GetObject(context.Background(), h1RAGVR, h1NS, c681RA); ok {
			if f, _, _ := unstructured.NestedString(ra.Object, "spec", "filter"); f == paged1334 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("SETUP: the informer never saw the edit")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, p := range []int{2, 1} {
		w, _ := e.stay(t, c681A, q1334(2, p))
		if want := fmt.Sprintf(`"rows [%d,%d]"`, 2*p-2, 2*p-1); !strings.Contains(w.Body.String(), want) {
			t.Fatalf("RED: after the edit page %d is not page %d (want %s): %s", p, p, want, s425Trunc(w.Body.Bytes()))
		}
	}
}

func TestIssue1334_Paging_K_RefreshesDerivesTheStoredKey(t *testing.T) {
	for _, c := range []struct {
		name, filter string
		pp, p        int // the pagination in the key of a request with 2 and 3
	}{{"pages", paged1334, 2, 3}, {"doesn't page", w2024Filter, -1, -1}} {
		t.Run(c.name, func(t *testing.T) {
			e := w2024Setup(t, c.filter, cmStage1902(""))
			e.title1334(`"cm " + .cm`)
			e.create(t, h1WidgetGVR, e.widget)
			at := func(class, resource, name string) SubscriptionCoordinates {
				return SubscriptionCoordinates{Class: class, Group: h1RAGVR.Group, Version: h1RAGVR.Version,
					Resource: resource, Namespace: h1NS, Name: name, PerPage: 2, Page: 3}
			}
			w := at("widgets", h1WidgetGVR.Resource, e.widget.GetName())
			w.Group, w.Version = h1WidgetGVR.Group, h1WidgetGVR.Version
			deadline := time.Now().Add(10 * time.Second)
			var got string
			for ok := false; !ok; time.Sleep(10 * time.Millisecond) {
				if got, ok = DeriveSubscriptionKey(e.ctx(), w); !ok && time.Now().After(deadline) {
					t.Fatal("SETUP: the widget can't be subscribed to")
				}
			}
			e.stay(t, c681A, q1334(2, 3))
			if got != e.key(c681A, c.pp, c.p) || !cache.ResolvedCache().Has(got) {
				t.Fatal("RED: /refreshes waits on a key the widget isn't stored under")
			}
			e.serveRA1334(t, q1334(2, 3))
			if got, ok := DeriveSubscriptionKey(e.ctx(), at("restactions", h1RAGVR.Resource, c681RA)); !ok || !cache.ResolvedCache().Has(got) {
				t.Fatal("RED: /refreshes waits on a key the RESTAction isn't stored under")
			}
		})
	}
}

func TestIssue1334_Paging_L_WhatIsPreparedIsFound(t *testing.T) {
	env, _ := l1718Setup(t)
	base := l1718Unit(t, env, "pb1")
	w := liveObj(base)
	w.Object["spec"] = map[string]any{"widgetDataTemplate": []any{map[string]any{"forPath": "title", "expression": "${ .title }"}}}
	paged := liveEntry(w, base.GVR, prewarmPagination{PerPage: 5, Page: 2})

	env.lane.ready = func() bool { return false } // the hook leaves the class to this test
	l1646Login(t, env, "newbie")
	id, _ := learnedIdentityFor(t, env)
	claims := newLaneClaims(time.Now())
	t.Cleanup(claims.releaseAll)
	if err := claims.claim(context.Background(), env.deps, id, []navWidgetEntry{paged}); err != nil {
		t.Fatal(err)
	}
	ctx := l1718Ctx()
	key, handle := l1646Key(t, ctx, paged) // of a request without paging
	if !buildInFlight(key) {
		t.Fatal("RED: the claim is on another key than the request's")
	}
	if err := laneBuildUnit(withLaneClaims(context.Background(), claims), env.deps,
		reseedRequest{identity: mustTarget(t, id, paged), isWidget: true, widget: paged}); err != nil {
		t.Fatal(err)
	}
	if _, ok := handle.GetNoTouch(key); !ok {
		t.Fatal("RED: what was prepared is stored under another key than the request's")
	}
	built := env.resolvesOf("pb1")
	for _, q := range []string{"perPage=5&page=2", "perPage=7&page=9", ""} {
		if rec := l1718Serve(env, ctx, paged, q); rec.Code != http.StatusOK {
			t.Fatalf("%q: %d %s", q, rec.Code, s425Trunc(rec.Body.Bytes()))
		}
	}
	if n := env.resolvesOf("pb1"); n != built {
		t.Fatalf("RED: %d resolves more for requests that differ in page and perPage only", n-built)
	}
}

func TestIssue1334_Paging_M_AStartSkipsWhatIsStored(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	buildFixCWatcher(t)
	unpaged := fixCWidgetEntry()
	ctx := fixCCohortCtx("userGranted")
	key, handle, inputs := f4WidgetKey(ctx, unpaged) // of a request without paging
	if handle == nil || inputs == nil || inputs.BindingUID == "" {
		t.Fatal("SETUP: no key")
	}
	putFixture(handle, key, &cache.ResolvedEntry{RawJSON: []byte(`{"warm":true}`), Inputs: inputs})
	paged := unpaged // as a page that names the widget with page and perPage
	paged.Pagination = prewarmPagination{PerPage: 5, Page: 1}
	for _, e := range []navWidgetEntry{unpaged, paged} {
		before := pipSeedFreshSkipTotal.Load()
		if err := seedOneWidget(ctx, e, "authn-ns", seedModeBoot); err != nil || pipSeedFreshSkipTotal.Load() != before+1 {
			t.Errorf("RED: %+v: a start computes a stored answer again (%d skipped, err %v)", e.Pagination, pipSeedFreshSkipTotal.Load()-before, err)
		}
	}
}
