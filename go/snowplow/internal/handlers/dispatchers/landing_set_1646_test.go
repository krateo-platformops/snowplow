package dispatchers

// landing_set_1646_test.go — #1646: the declared landing set (shell + home
// page). Spec: frontend#839.
//
//	H1 the home rule (landingOf), one table: home marked / home denied / no home
//	   (old portal) / link-only and alias items / failedRefs / nothing checked /
//	   no resourceRefId / missing order / two homes / stability.
//	H2 reading a resolved Menu (navRefsOf, navItemsOf).
//	S1 the shell: INIT's declared subtree incl. the header-context subtree; the
//	   nav widget is a leaf; other roots and strays are not shell.
//	S2 the landing set per class: shell + that class's home page's subtree, in
//	   the new shape and the old one, and every degraded shape.
//	S3 no names: the same structure under other names derives the same set.

import (
	"context"
	"errors"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// ── fixtures ─────────────────────────────────────────────────────────────────

func l1646Name(e navWidgetEntry) string { return e.W.GetName() }

// l1646Unit reads the harvest back by widget name.
func l1646Unit(t *testing.T, h *navWidgetHarvester, name string) navWidgetEntry {
	t.Helper()
	for _, e := range h.snapshot() {
		if e.W.GetName() == name {
			return e
		}
	}
	t.Fatalf("no harvested widget %q", name)
	return navWidgetEntry{}
}

func l1646Names(es []navWidgetEntry) []string {
	out := make([]string, 0, len(es))
	for _, e := range es {
		out = append(out, l1646Name(e))
	}
	return out
}

func l1646Same(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

// l1646Declared is a harvest shaped like one walk of the declared tree:
//
//	INIT root (headerContext declared)
//	  sider
//	    nav            declares nav items: a LEAF of the shell
//	      pa -> pa1
//	      pb -> pb1, pb2
//	      pc
//	  ctx              the header-context widget
//	    chip
//	    switcher
//	a second root; a stray (reached outside any descent)
//
// name maps the fixture's names, so a test can prove the derivation reads none.
func l1646Declared(name func(string) string) *navWidgetHarvester {
	return l1646DeclaredOpt(name, l1646Opt{})
}

type l1646Opt struct {
	unknownNav bool // the walk never resolved the nav (a failed resolve, or a replay): its fact is unknown
	shared     bool // a widget "shared" is a child of BOTH page pa and page pb
}

func l1646DeclaredOpt(name func(string) string, o l1646Opt) *navWidgetHarvester {
	h := newNavWidgetHarvester()
	add := func(n, parent string, spec map[string]any, known bool) {
		w := l1646Widget(name(n))
		if spec != nil {
			w.Object["spec"] = spec
		}
		h.harvestNavWidget(w, h1WidgetGVR, unpaginatedPrewarm)
		if known {
			h.noteNavDeclared(h1WidgetGVR, h1NS, name(n), map[string]any{}) // resolved: no nav items
		}
		_ = parent
	}
	edge := func(parent, child string) {
		h.noteEdge(h1WidgetGVR, h1NS, name(parent), navChildKey{Resource: h1WidgetGVR.Resource, Namespace: h1NS, Name: name(child)})
	}
	h.BeginRoot()
	h.noteRoot(h1WidgetGVR, h1NS, name("ishell"))
	add("ishell", "", map[string]any{"widgetData": map[string]any{"headerContext": "hc"}}, true)
	add("sider", "ishell", nil, true)
	edge("ishell", "sider")
	// The nav stores no items (the portal's stores `items: []` and fills it by
	// widgetDataTemplate): the walk learns it declares them from the RESOLVED output.
	add("nav", "sider", map[string]any{"widgetData": map[string]any{"items": []any{}}}, false)
	edge("sider", "nav")
	if !o.unknownNav {
		h.noteNavDeclared(h1WidgetGVR, h1NS, name("nav"), l1646ResolvedMenu([]any{l1646Item("/a", "ra", nil, nil)}, nil))
	}
	add("pa", "nav", nil, true)
	edge("nav", "pa")
	add("pa1", "pa", nil, true)
	edge("pa", "pa1")
	add("pb", "nav", nil, true)
	edge("nav", "pb")
	add("pb1", "pb", nil, true)
	edge("pb", "pb1")
	add("pb2", "pb", nil, true)
	edge("pb", "pb2")
	add("pc", "nav", nil, true)
	edge("nav", "pc")
	if o.shared {
		// First reached under pa; pb declares it too (the walk had visited it).
		add("shared", "pa", nil, true)
		edge("pa", "shared")
		edge("pb", "shared")
	}
	add("ctx", "ishell", nil, true)
	edge("ishell", "ctx")
	add("chip", "ctx", nil, true)
	edge("ctx", "chip")
	add("switcher", "ctx", nil, true)
	edge("ctx", "switcher")
	h.BeginRoot()
	h.noteRoot(h1WidgetGVR, h1NS, name("other-root"))
	add("other-root", "", nil, true)
	add("stray", "", nil, true)
	return h
}

func l1646Id(n string) string { return n }

const l1646Menu = "nav"

// l1646RefPath is the /call path a resolved ref carries for a page.
func l1646RefPath(name string) string {
	return "/call?resource=panels&apiVersion=widgets.templates.krateo.io%2Fv1beta1&name=" + name + "&namespace=" + h1NS
}

func l1646Item(path, ref string, order any, extra map[string]any) map[string]any {
	m := map[string]any{"path": path}
	if ref != "" {
		m["resourceRefId"] = ref
	}
	if order != nil {
		m["order"] = order
	}
	for k, v := range extra {
		m[k] = v
	}
	return m
}

func l1646Ref(id, page string, allowed bool) map[string]any {
	m := map[string]any{"id": id, "verb": "GET", "allowed": allowed}
	if allowed {
		m["path"] = l1646RefPath(page)
	}
	return m
}

func l1646FailedRef(id string) map[string]any {
	return map[string]any{"id": id, "verb": "GET", "allowed": false,
		"error": map[string]any{"code": int64(404), "reason": "NotFound"}}
}

// l1646ResolvedMenu is a resolved nav widget as the resolver returns it.
func l1646ResolvedMenu(items []any, refs []any) map[string]any {
	return map[string]any{"status": map[string]any{
		"widgetData":    map[string]any{"items": items},
		"resourcesRefs": map[string]any{"items": refs},
	}}
}

func l1646StubMenu(t *testing.T, f func(id cache.LearnedIdentity) (map[string]any, error)) {
	t.Helper()
	prev := laneResolveMenuFn
	laneResolveMenuFn = func(_ context.Context, _ rePrewarmDeps, id cache.LearnedIdentity, _ navWidgetEntry) (map[string]any, error) {
		return f(id)
	}
	prevObj := laneMenuObjectFn
	laneMenuObjectFn = laneResolveMenuFn
	t.Cleanup(func() { laneResolveMenuFn = prev; laneMenuObjectFn = prevObj })
}

// l1646StdMenu: pages a, b (home), c; every ref allowed.
func l1646StdMenu() map[string]any {
	return l1646ResolvedMenu(
		[]any{
			l1646Item("/a", "ra", int64(10), nil),
			l1646Item("/b", "rb", int64(20), map[string]any{"home": true}),
			l1646Item("/c", "rc", int64(30), nil),
		},
		[]any{l1646Ref("ra", "pa", true), l1646Ref("rb", "pb", true), l1646Ref("rc", "pc", true)})
}

func l1646Landing(t *testing.T, h *navWidgetHarvester, menu map[string]any, menuErr error) ([]string, bool) {
	t.Helper()
	l1646StubMenu(t, func(cache.LearnedIdentity) (map[string]any, error) { return menu, menuErr })
	units, home, unknown := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "u"})
	if unknown {
		t.Fatal("PRECONDITION: every widget in this fixture was resolved by the walk")
	}
	return l1646Names(units), home
}

var l1646Shell = []string{"ishell", "sider", "nav", "ctx", "chip", "switcher"}

// ── H1: the home rule ────────────────────────────────────────────────────────

func TestH1_1646_HomeRule_Table(t *testing.T) {
	refsAll := navRefs{Present: map[string]bool{"ra": true, "rb": true, "rc": true}, Denied: map[string]bool{}, Failed: map[string]bool{}}
	only := func(ids ...string) navRefs {
		r := navRefs{Present: map[string]bool{}, Denied: map[string]bool{}, Failed: map[string]bool{}}
		for _, id := range ids {
			r.Present[id] = true
		}
		return r
	}
	a := navItem{Path: "/a", ResourceRefID: "ra", Order: 10, HasOrder: true}
	b := navItem{Path: "/b", ResourceRefID: "rb", Order: 20, HasOrder: true, Home: true}
	c := navItem{Path: "/c", ResourceRefID: "rc", Order: 30, HasOrder: true}
	cases := []struct {
		name  string
		items []navItem
		refs  navRefs
		want  string // path; "" = no home page
	}{
		{"home marked and allowed", []navItem{a, b, c}, refsAll, "/b"},
		{"home denied: the first allowed route", []navItem{a, b, c}, only("ra", "rc"), "/a"},
		{"home denied and first denied too: the next allowed", []navItem{a, b, c}, only("rc"), "/c"},
		{"no home marked (a portal without the field): the first allowed route", []navItem{a, {Path: "/b", ResourceRefID: "rb", Order: 20, HasOrder: true}, c}, refsAll, "/a"},
		{"no allowed candidate: the first route item (the browser keeps routes[0])", []navItem{a, b, c}, only("zz"), "/a"},
		{"no allowed candidate: link-only and path-less items are not route items", []navItem{{Path: "/l", ResourceRefID: "rl", LinkOnly: true, Order: 1, HasOrder: true}, {ResourceRefID: "rn", Order: 2, HasOrder: true}, c}, only("zz"), "/c"},
		{"no route item at all: no home page", []navItem{{ResourceRefID: "ra"}, {Path: "/l", LinkOnly: true}}, refsAll, ""},
		{"link-only home is never a candidate", []navItem{a, {Path: "/b", ResourceRefID: "rb", Order: 20, HasOrder: true, Home: true, LinkOnly: true}, c}, refsAll, "/a"},
		{"an alias item without a path is not a candidate", []navItem{{ResourceRefID: "ra", Order: 1, HasOrder: true, Home: true}, b}, refsAll, "/b"},
		{"a failed ref counts as allowed", []navItem{a, b}, navRefs{Present: map[string]bool{"ra": true}, Denied: map[string]bool{}, Failed: map[string]bool{"rb": true}}, "/b"},
		{"nothing checked and nothing denied: every item is allowed", []navItem{a, b, c}, navRefs{Present: map[string]bool{}, Denied: map[string]bool{}, Failed: map[string]bool{}}, "/b"},
		{"something denied and nothing present: every ref is denied, so the first route item", []navItem{a, b, c}, navRefs{Present: map[string]bool{}, Denied: map[string]bool{"ra": true, "rb": true, "rc": true}, Failed: map[string]bool{}}, "/a"},
		{"an item with no resourceRefId is allowed", []navItem{{Path: "/x", Order: 5, HasOrder: true}, b}, only("ra"), "/x"},
		{"a home item with no resourceRefId is allowed", []navItem{a, {Path: "/h", Order: 50, HasOrder: true, Home: true}}, only("ra"), "/h"},
		{"a missing order counts 100", []navItem{{Path: "/late", ResourceRefID: "ra", Order: 150, HasOrder: true}, {Path: "/none", ResourceRefID: "ra"}}, only("ra"), "/none"},
		{"a missing order counts 100, after an order of 50", []navItem{{Path: "/none", ResourceRefID: "ra"}, {Path: "/fifty", ResourceRefID: "ra", Order: 50, HasOrder: true}}, only("ra"), "/fifty"},
		{"two homes: the first in order wins", []navItem{{Path: "/h2", ResourceRefID: "ra", Order: 20, HasOrder: true, Home: true}, {Path: "/h1", ResourceRefID: "ra", Order: 10, HasOrder: true, Home: true}}, only("ra"), "/h1"},
		{"equal orders keep the declared order (stable)", []navItem{{Path: "/first", ResourceRefID: "ra", Order: 10, HasOrder: true}, {Path: "/second", ResourceRefID: "ra", Order: 10, HasOrder: true}}, only("ra"), "/first"},
		{"no items", nil, refsAll, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			it, ok := landingOf(c.items, c.refs)
			if c.want == "" {
				if ok {
					t.Fatalf("want no home page, got %q", it.Path)
				}
				return
			}
			if !ok || it.Path != c.want {
				t.Fatalf("home = %q (ok=%v), want %q", it.Path, ok, c.want)
			}
		})
	}
}

// ── H2: reading a resolved Menu ──────────────────────────────────────────────

func TestH2_1646_ReadingAResolvedMenu(t *testing.T) {
	obj := l1646ResolvedMenu(
		[]any{l1646Item("/a", "ra", float64(2.5), map[string]any{"home": true, "linkOnly": true})},
		[]any{l1646Ref("ra", "pa", true), l1646Ref("rd", "pd", false), l1646FailedRef("rf")})
	items := navItemsOf(obj, "status")
	if len(items) != 1 || items[0].Path != "/a" || !items[0].Home || !items[0].LinkOnly || !items[0].HasOrder || items[0].Order != 2.5 || items[0].ResourceRefID != "ra" {
		t.Fatalf("items = %+v", items)
	}
	refs, paths := navRefsOf(obj)
	if !refs.Present["ra"] || !refs.Denied["rd"] || !refs.Failed["rf"] || refs.Present["rd"] || refs.Present["rf"] {
		t.Fatalf("refs = %+v", refs)
	}
	if paths["ra"] != l1646RefPath("pa") {
		t.Fatalf("paths = %v", paths)
	}
	if got := navItemsOf(map[string]any{}, "status"); got != nil {
		t.Fatalf("an empty object has no items: %v", got)
	}
	if resolvedDeclaresNavItems(nil) || resolvedDeclaresNavItems(l1646Widget("x").Object) {
		t.Fatal("a widget without resolved items declares none")
	}
	noPath := map[string]any{"status": map[string]any{"widgetData": map[string]any{"items": []any{map[string]any{"label": "no path"}}}}}
	if resolvedDeclaresNavItems(noPath) {
		t.Fatal("an item without a path declares no route")
	}
	// The STORED spec never decides: items in the spec and none resolved is not a nav.
	specOnly := map[string]any{"spec": map[string]any{"widgetData": map[string]any{"items": []any{map[string]any{"path": "/a"}}}}}
	if resolvedDeclaresNavItems(specOnly) {
		t.Fatal("the stored spec must not decide")
	}
	if !resolvedDeclaresNavItems(l1646ResolvedMenu([]any{l1646Item("/a", "ra", nil, nil)}, nil)) {
		t.Fatal("resolved items with a path declare nav items")
	}
}

// ── S1: the shell ────────────────────────────────────────────────────────────

func TestS1_1646_TheShellIsINITsDeclaredSubtree_HeaderContextIncluded_NavIsALeaf(t *testing.T) {
	h := l1646Declared(l1646Id)
	shell, menus, _, _ := shellOf(h.snapshot(), h.roots())
	l1646Same(t, l1646Names(shell), l1646Shell)
	if len(menus) != 1 || l1646Name(menus[0]) != "nav" {
		t.Fatalf("nav widgets = %v", l1646Names(menus))
	}
	// The header-context subtree is in; no page below the nav is; neither the
	// second root nor the stray.
	in := map[string]bool{}
	for _, n := range l1646Names(shell) {
		in[n] = true
	}
	for _, want := range []string{"ctx", "chip", "switcher", "sider", "nav"} {
		if !in[want] {
			t.Fatalf("%s missing from the shell", want)
		}
	}
	for _, not := range []string{"pa", "pa1", "pb", "pc", "other-root", "stray"} {
		if in[not] {
			t.Fatalf("%s must not be in the shell", not)
		}
	}
}

func TestS1_1646_NoRootsNoShell(t *testing.T) {
	h := newNavWidgetHarvester()
	h.harvestNavWidget(l1646Widget("x"), h1WidgetGVR, unpaginatedPrewarm)
	if shell, _, _, _ := shellOf(h.snapshot(), h.roots()); len(shell) != 0 {
		t.Fatalf("a harvest with no entered root has no shell: %v", l1646Names(shell))
	}
	if landingUpperBound(h.snapshot(), h.roots()) != 0 {
		t.Fatal("no shell: no reservation")
	}
}

func TestS1_1646_UpperBoundIsTheShellPlusTheLargestPage(t *testing.T) {
	h := l1646Declared(l1646Id)
	if got, want := landingUpperBound(h.snapshot(), h.roots()), len(l1646Shell)+3; got != want { // pb, pb1, pb2
		t.Fatalf("upper bound = %d, want %d", got, want)
	}
}

// ── S2: the landing set per class ────────────────────────────────────────────

func TestS2_1646_ShellPlusTheHomePagesSubtree(t *testing.T) {
	got, home := l1646Landing(t, l1646Declared(l1646Id), l1646StdMenu(), nil)
	if !home {
		t.Fatal("home page found")
	}
	l1646Same(t, got, append(append([]string{}, l1646Shell...), "pb", "pb1", "pb2"))
}

func TestS2_1646_HomeDenied_FirstAllowedRoute(t *testing.T) {
	menu := l1646ResolvedMenu(
		[]any{l1646Item("/a", "ra", int64(10), nil), l1646Item("/b", "rb", int64(20), map[string]any{"home": true})},
		[]any{l1646Ref("ra", "pa", true), l1646Ref("rb", "pb", false)})
	got, home := l1646Landing(t, l1646Declared(l1646Id), menu, nil)
	if !home {
		t.Fatal("a fallback home page")
	}
	l1646Same(t, got, append(append([]string{}, l1646Shell...), "pa", "pa1"))
}

// No route item is allowed: the browser keeps routes[0], so the lane builds that
// page too, under the class's own identity (frontend#839 schema: "if no route
// item is allowed, the first route item"). A denied ref still names its page.
func TestS2_1646_NoAllowedRoute_TheFirstRouteItemsPageIsBuilt(t *testing.T) {
	denied := func(id, page string) map[string]any {
		m := l1646Ref(id, page, false)
		m["path"] = l1646RefPath(page)
		return m
	}
	menu := l1646ResolvedMenu(
		[]any{l1646Item("/b", "rb", int64(20), map[string]any{"home": true}), l1646Item("/a", "ra", int64(10), nil)},
		[]any{denied("ra", "pa"), denied("rb", "pb")})
	got, home := l1646Landing(t, l1646Declared(l1646Id), menu, nil)
	if !home {
		t.Fatal("the first route item is the home page")
	}
	l1646Same(t, got, append(append([]string{}, l1646Shell...), "pa", "pa1"))
}

func TestS2_1646_OldShape_NoHomeField_FirstAllowedCandidate(t *testing.T) {
	menu := l1646ResolvedMenu(
		[]any{l1646Item("/c", "rc", int64(30), nil), l1646Item("/a", "ra", int64(10), nil)},
		[]any{l1646Ref("ra", "pa", true), l1646Ref("rc", "pc", true)})
	got, home := l1646Landing(t, l1646Declared(l1646Id), menu, nil)
	if !home {
		t.Fatal("the rule's own fallback applies")
	}
	l1646Same(t, got, append(append([]string{}, l1646Shell...), "pa", "pa1"))
}

func TestS2_1646_LinkOnlyAndAliasItemsAreNotHomes(t *testing.T) {
	menu := l1646ResolvedMenu(
		[]any{
			map[string]any{"label": "alias", "resourceRefId": "rb", "home": true}, // no path
			l1646Item("/b", "rb", int64(5), map[string]any{"home": true, "linkOnly": true}),
			l1646Item("/c", "rc", int64(30), nil),
		},
		[]any{l1646Ref("rb", "pb", true), l1646Ref("rc", "pc", true)})
	got, home := l1646Landing(t, l1646Declared(l1646Id), menu, nil)
	if !home {
		t.Fatal("home page")
	}
	l1646Same(t, got, append(append([]string{}, l1646Shell...), "pc"))
}

func TestS2_1646_FailedRefsCountAsAllowed(t *testing.T) {
	menu := l1646ResolvedMenu(
		[]any{l1646Item("/a", "ra", int64(10), nil), l1646Item("/b", "rb", int64(20), map[string]any{"home": true})},
		[]any{l1646Ref("ra", "pa", true), l1646FailedRef("rb")})
	// The home item's ref failed: allowed by the rule, but there is no resolved
	// path to build: the shell only, and it is said (home=false).
	got, home := l1646Landing(t, l1646Declared(l1646Id), menu, nil)
	if home {
		t.Fatal("a failed ref has no path to build")
	}
	l1646Same(t, got, l1646Shell)
}

func TestS2_1646_NoHome_ShellOnly(t *testing.T) {
	for name, tc := range map[string]struct {
		menu map[string]any
		err  error
	}{
		"no allowed route": {l1646ResolvedMenu([]any{l1646Item("/a", "ra", nil, nil)}, []any{l1646Ref("zz", "pa", true)}), nil},
		"no items":         {l1646ResolvedMenu(nil, nil), nil},
		"item without a resourceRefId (a convention page: no declared ref to build)": {
			l1646ResolvedMenu([]any{l1646Item("/h", "", nil, map[string]any{"home": true})}, []any{l1646Ref("ra", "pa", true)}), nil},
		"the nav widget cannot be resolved": {nil, errors.New("boom")},
		"the class is not authorised":       {nil, errHomeNotAuthorised},
		"the ref names a page never harvested": {
			l1646ResolvedMenu([]any{l1646Item("/a", "ra", nil, nil)}, []any{l1646Ref("ra", "no-such-page", true)}), nil},
	} {
		t.Run(name, func(t *testing.T) {
			got, home := l1646Landing(t, l1646Declared(l1646Id), tc.menu, tc.err)
			if home {
				t.Fatal("no home page")
			}
			l1646Same(t, got, l1646Shell)
		})
	}
}

func TestS2_1646_EachClassGetsItsOwnHomePage(t *testing.T) {
	h := l1646Declared(l1646Id)
	l1646StubMenu(t, func(id cache.LearnedIdentity) (map[string]any, error) {
		if id.Username == "alice" {
			return l1646StdMenu(), nil // b is home
		}
		// bob is denied b: his home is the first allowed route
		return l1646ResolvedMenu(
			[]any{l1646Item("/a", "ra", int64(10), nil), l1646Item("/b", "rb", int64(20), map[string]any{"home": true})},
			[]any{l1646Ref("ra", "pa", true), l1646Ref("rb", "pb", false)}), nil
	})
	alice, _, _ := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "alice"})
	bob, _, _ := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "bob"})
	l1646Same(t, l1646Names(alice), append(append([]string{}, l1646Shell...), "pb", "pb1", "pb2"))
	l1646Same(t, l1646Names(bob), append(append([]string{}, l1646Shell...), "pa", "pa1"))
}

// ── S3: no names ─────────────────────────────────────────────────────────────

func TestS3_1646_TheSameStructureUnderOtherNamesDerivesTheSameSet(t *testing.T) {
	rename := func(s string) string { return "zz-" + s + "-x" }
	h := l1646Declared(rename)
	l1646StubMenu(t, func(cache.LearnedIdentity) (map[string]any, error) {
		return l1646ResolvedMenu(
			[]any{l1646Item("/a", "ra", int64(10), nil), l1646Item("/b", "rb", int64(20), map[string]any{"home": true})},
			[]any{l1646Ref("ra", rename("pa"), true), l1646Ref("rb", rename("pb"), true)}), nil
	})
	units, home, _ := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "u"})
	if !home {
		t.Fatal("home page")
	}
	want := []string{}
	for _, n := range append(append([]string{}, l1646Shell...), "pb", "pb1", "pb2") {
		want = append(want, rename(n))
	}
	l1646Same(t, l1646Names(units), want)
}

// ── an unknown boundary is not "no" ──────────────────────────────────────────

// The walk never resolved the nav (a failed resolve, or a declined-external
// replay that descended without one): whether it declares nav items is UNKNOWN.
// It must not read as "no" and expand into the whole tree of pages: the landing
// set is what is known, flagged unknown.
func TestU1_1646_AnUnknownNavBoundary_IsNotExpandedIntoTheWholeTree(t *testing.T) {
	h := l1646DeclaredOpt(l1646Id, l1646Opt{unknownNav: true})
	l1646StubMenu(t, func(cache.LearnedIdentity) (map[string]any, error) { return l1646StdMenu(), nil })
	units, home, unknown := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "u"})
	if !unknown {
		t.Fatal("U1 RED: the nav was never resolved by the walk, its boundary is unknown and must be reported")
	}
	// No page of the nav is in the set: the shell stops at the unknown widget and
	// no home page is read from a nav not known to be one.
	l1646Same(t, l1646Names(units), l1646Shell)
	if home {
		t.Fatal("no home page can be derived from a widget not known to declare nav items")
	}
}

func TestU1_1646_AWidgetThatWasResolvedIsKnown_EvenWithNoNavItems(t *testing.T) {
	h := l1646Declared(l1646Id)
	for _, e := range h.snapshot() {
		if e.W.GetName() == "stray" || e.W.GetName() == "other-root" || e.W.GetName() == "sider" {
			if !e.NavKnown || e.DeclaresNav {
				t.Fatalf("%s: resolved without nav items must be known=true declares=false, got known=%v declares=%v", e.W.GetName(), e.NavKnown, e.DeclaresNav)
			}
		}
	}
	// never noted: unknown, not false
	h2 := newNavWidgetHarvester()
	h2.harvestNavWidget(l1646Widget("x"), h1WidgetGVR, unpaginatedPrewarm)
	if e := l1646Unit(t, h2, "x"); e.NavKnown {
		t.Fatal("a widget the walk never resolved is unknown, not known-false")
	}
}

// ── the declared tree is a DAG ───────────────────────────────────────────────

// A widget shared by two pages hangs under both: each page's subtree is complete
// whichever page the walk reached it under first.
func TestD1_1646_ASharedWidgetIsInEveryDeclaringPagesSubtree(t *testing.T) {
	h := l1646DeclaredOpt(l1646Id, l1646Opt{shared: true})
	// home = pb: the shared widget was first reached under pa, but pb declares it too.
	got, home := l1646Landing(t, h, l1646StdMenu(), nil)
	if !home {
		t.Fatal("home page")
	}
	l1646Same(t, got, append(append([]string{}, l1646Shell...), "pb", "pb1", "pb2", "shared"))
	// and under pa as well
	menu := l1646ResolvedMenu([]any{l1646Item("/a", "ra", int64(1), nil)}, []any{l1646Ref("ra", "pa", true)})
	got, _ = l1646Landing(t, h, menu, nil)
	l1646Same(t, got, append(append([]string{}, l1646Shell...), "pa", "pa1", "shared"))
}
