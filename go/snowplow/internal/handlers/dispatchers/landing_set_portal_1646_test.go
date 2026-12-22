package dispatchers

// landing_set_portal_1646_test.go — #1646: the landing set on the REAL portal.
//
// The fixtures under testdata/portal_d3a3ef22 are rendered from
// krateo-platformops/portal at d3a3ef222c6811c66cfbab1e52921489bc357bac
// (`helm template rel ./helm/<chart> --namespace krateo-system --set
// platformName=demo`): layout.app-shell, menu.sidebar-nav, restaction.sidebar-nav,
// flex.sider-content, flex.header-context, tenant-chip, project-select, the
// shell's brand and theme widgets, and the widgets of two page charts
// (dashboard-page, blueprints-page). Nothing about the portal's shapes is
// hand-written here.
//
// The walk is emulated from those CRs through the production harvester
// primitives (noteRoot, noteEdge, harvestNavWidget, noteNavDeclared): from INIT
// down the CRs' own declared resourcesRefs, and, for the nav Menu, through the
// refs and items the portal's own widgetDataTemplate / resourcesRefsTemplate
// produce from the portal's own restaction.sidebar-nav filter over the page
// roots' real nav annotations (evaluated with the production jq engine). The
// Menu stores `items: []`; its items exist only in the RESOLVED object, which is
// what the walk reads (DeclaresNav).
//
// THE NEW SHAPE (frontend#839: Layout widgetData.headerContext, Menu items[].home)
// has no portal render yet: it is the closest real render plus exactly those two
// fields (the Layout's headerContext and its resourcesRefs entry; `home: true` on
// one item), added by newShape below.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/itchyny/gojq"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

const portalNS = "krateo-system"

var portalGroupVersion = schema.GroupVersion{Group: "widgets.templates.krateo.io", Version: "v1beta1"}

type portalCR struct {
	obj      *unstructured.Unstructured
	resource string
}

type portalRender struct {
	crs   map[string]*portalCR // resource + "/" + name
	ra    *unstructured.Unstructured
	pages []map[string]any // the page roots, as the RESTAction's `pages` stage yields them
}

func portalDocs(t *testing.T, file string) []*unstructured.Unstructured {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "portal_d3a3ef22", file))
	if err != nil {
		t.Fatalf("fixture %s: %v", file, err)
	}
	dec := k8syaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	var out []*unstructured.Unstructured
	for {
		m := map[string]any{}
		if err := dec.Decode(&m); err != nil {
			break
		}
		if len(m) == 0 {
			continue
		}
		out = append(out, &unstructured.Unstructured{Object: m})
	}
	if len(out) == 0 {
		t.Fatalf("fixture %s: no documents", file)
	}
	return out
}

func loadPortal(t *testing.T) *portalRender {
	t.Helper()
	r := &portalRender{crs: map[string]*portalCR{}}
	for _, f := range []string{"portal_shell.yaml", "page_dashboard_page.yaml", "page_blueprints_page.yaml"} {
		for _, u := range portalDocs(t, f) {
			gvr, _ := meta.UnsafeGuessKindToResource(u.GroupVersionKind())
			if gvr.Resource == "flexs" { // the guesser's plural of Flex; the CRD's is "flexes"
				gvr.Resource = "flexes"
			}
			r.crs[gvr.Resource+"/"+u.GetName()] = &portalCR{obj: u, resource: gvr.Resource}
			if ann := u.GetAnnotations(); ann["krateo.io/nav-path"] != "" {
				anns := map[string]any{}
				for k, v := range ann {
					anns[k] = v
				}
				r.pages = append(r.pages, map[string]any{"metadata": map[string]any{
					"name": u.GetName(), "namespace": u.GetNamespace(), "annotations": anns}})
			}
		}
	}
	r.ra = portalDocs(t, "portal_sidebar_nav_restaction.yaml")[0]
	if len(r.pages) < 4 {
		t.Fatalf("PRECONDITION: the two page charts render at least 4 page roots, got %d", len(r.pages))
	}
	return r
}

// jqOne evaluates a jq expression over input and returns its single result.
func jqOne(t *testing.T, expr string, input any) any {
	t.Helper()
	q, err := gojq.Parse(expr)
	if err != nil {
		t.Fatalf("jq %q: %v", expr, err)
	}
	it := q.Run(input)
	v, ok := it.Next()
	if !ok {
		t.Fatalf("jq %q: no result", expr)
	}
	if e, isErr := v.(error); isErr {
		t.Fatalf("jq %q: %v", expr, e)
	}
	return v
}

// jqTemplate is the portal's `${ ... }` expression form; anything else is a literal.
func jqTemplate(t *testing.T, s string, input any) any {
	t.Helper()
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "${") && strings.HasSuffix(s, "}") {
		return jqOne(t, strings.TrimSpace(s[2:len(s)-1]), input)
	}
	return s
}

// normalise turns an object into the []any / map[string]any / float64 form gojq reads.
func normalise(v any) any {
	switch x := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[k] = normalise(e)
		}
		return m
	case []any:
		l := make([]any, len(x))
		for i, e := range x {
			l[i] = normalise(e)
		}
		return l
	case int64:
		return int(x)
	}
	return v
}

// raOutput runs the portal's restaction.sidebar-nav top-level filter over the
// page roots (what its `pages` stage yields), with the production jq engine.
func (r *portalRender) raOutput(t *testing.T) map[string]any {
	t.Helper()
	filter, _, _ := unstructured.NestedString(r.ra.Object, "spec", "filter")
	if filter == "" {
		t.Fatal("PRECONDITION: the RESTAction has a filter")
	}
	pages := make([]any, 0, len(r.pages))
	for _, p := range r.pages {
		pages = append(pages, normalise(p))
	}
	out, ok := jqOne(t, filter, map[string]any{"pages": pages}).(map[string]any)
	if !ok {
		t.Fatal("the RESTAction filter must yield an object")
	}
	return out
}

func portalRefPath(resource, name, ns string) string {
	return "/call?resource=" + resource + "&apiVersion=" + url.QueryEscape(portalGroupVersion.String()) + "&name=" + name + "&namespace=" + ns
}

// resolveMenu is what the resolver makes of the portal's Menu CR from the
// RESTAction's output: widgetDataTemplate fills widgetData, resourcesRefsTemplate
// fills status.resourcesRefs.items[] (every ref allowed: the walk's SA identity).
// editItems may adjust the resolved items (the new shape's `home`).
func (r *portalRender) resolveMenu(t *testing.T, menu *unstructured.Unstructured, editItems func([]any)) map[string]any {
	t.Helper()
	ra := normalise(r.raOutput(t))
	status := map[string]any{"widgetData": map[string]any{}, "resourcesRefs": map[string]any{"items": []any{}}}
	wd := status["widgetData"].(map[string]any)
	tpl, _, _ := unstructured.NestedSlice(menu.Object, "spec", "widgetDataTemplate")
	for _, e := range tpl {
		m := e.(map[string]any)
		wd[m["forPath"].(string)] = jqTemplate(t, m["expression"].(string), ra)
	}
	rt, _, _ := unstructured.NestedSlice(menu.Object, "spec", "resourcesRefsTemplate")
	var refs []any
	for _, e := range rt {
		m := e.(map[string]any)
		iter := jqTemplate(t, m["iterator"].(string), ra)
		for _, el := range iter.([]any) {
			tm := m["template"].(map[string]any)
			get := func(k string) string { s, _ := jqTemplate(t, tm[k].(string), el).(string); return s }
			refs = append(refs, map[string]any{
				"id": get("id"), "verb": get("verb"), "allowed": true,
				"path": portalRefPath(get("resource"), get("name"), get("namespace")),
			})
		}
	}
	status["resourcesRefs"].(map[string]any)["items"] = refs
	// The resolved object is JSON on the wire: round-trip it (jq yields Go ints).
	raw, err := json.Marshal(map[string]any{"status": status})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]any{}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	if items, _, _ := unstructured.NestedSlice(out, "status", "widgetData", "items"); editItems != nil {
		editItems(items)
		_ = unstructured.SetNestedSlice(out, items, "status", "widgetData", "items")
	}
	return out
}

// newShape adds exactly the two frontend#839 fields to the real render: the
// Layout's headerContext (resourceRefId of the header-context widget, listed in
// its resourcesRefs) and `home: true` on the item at homePath.
func (r *portalRender) newShape(t *testing.T) {
	t.Helper()
	shell := r.crs["layouts/app-shell"].obj
	if err := unstructured.SetNestedField(shell.Object, "header-context", "spec", "widgetData", "headerContext"); err != nil {
		t.Fatal(err)
	}
	items, _, _ := unstructured.NestedSlice(shell.Object, "spec", "resourcesRefs", "items")
	items = append(items, map[string]any{"id": "header-context", "apiVersion": portalGroupVersion.String(),
		"name": "header-context", "namespace": portalNS, "resource": "flexes", "verb": "GET"})
	if err := unstructured.SetNestedSlice(shell.Object, items, "spec", "resourcesRefs", "items"); err != nil {
		t.Fatal(err)
	}
}

// walkPortal emulates the walk from INIT (layouts/app-shell) over the render
// through the production harvester primitives; menuResolved is the resolved Menu.
func (r *portalRender) walkPortal(t *testing.T, editItems func([]any)) (*navWidgetHarvester, map[string]any) {
	return r.walkPortalOpt(t, editItems, false)
}

// walkPortalOpt: failNav leaves the nav's resolve out of the record (a failed
// resolve): the walk harvests it and descends its refs (a replay) but cannot say
// whether it declares nav items.
func (r *portalRender) walkPortalOpt(t *testing.T, editItems func([]any), failNav bool) (*navWidgetHarvester, map[string]any) {
	t.Helper()
	h := newNavWidgetHarvester()
	visited := map[string]bool{}
	var resolvedMenu map[string]any
	var visit func(parentCoord string, c *portalCR)
	visit = func(parentCoord string, c *portalCR) {
		key := c.resource + "/" + c.obj.GetName()
		if visited[key] {
			return
		}
		visited[key] = true
		gvr := portalGroupVersion.WithResource(c.resource)
		harvestLive(h, c.obj.DeepCopy(), gvr, unpaginatedPrewarm)
		resolved := map[string]any{}
		var refs []map[string]string // resource, namespace, name
		if c.obj.GetKind() == "Menu" {
			resolved = r.resolveMenu(t, c.obj, editItems)
			resolvedMenu = resolved
			items, _, _ := unstructured.NestedSlice(resolved, "status", "resourcesRefs", "items")
			for _, it := range items {
				u, _ := url.Parse(it.(map[string]any)["path"].(string))
				refs = append(refs, map[string]string{"resource": u.Query().Get("resource"), "namespace": u.Query().Get("namespace"), "name": u.Query().Get("name")})
			}
		}
		if !(failNav && c.obj.GetKind() == "Menu") {
			h.noteNavDeclared(gvr, c.obj.GetNamespace(), c.obj.GetName(), resolved)
		}
		static, _, _ := unstructured.NestedSlice(c.obj.Object, "spec", "resourcesRefs", "items")
		for _, it := range static {
			m := it.(map[string]any)
			if v, _ := m["verb"].(string); v == "GET" {
				ns, _ := m["namespace"].(string)
				refs = append(refs, map[string]string{"resource": m["resource"].(string), "namespace": ns, "name": m["name"].(string)})
			}
		}
		coord := navWidgetCoordKey(gvr, c.obj.GetNamespace(), c.obj.GetName())
		for _, ref := range refs {
			// The declared edge is recorded for every recursed child, visited or not.
			h.noteEdge(gvr, c.obj.GetNamespace(), c.obj.GetName(), unpaginatedPrewarm, nil,
				navChildKey{Resource: ref["resource"], Namespace: ref["namespace"], Name: ref["name"]})
			if child, ok := r.crs[ref["resource"]+"/"+ref["name"]]; ok {
				visit(coord, child)
			}
		}
	}
	root := r.crs["layouts/app-shell"]
	if root == nil {
		t.Fatal("PRECONDITION: layout.app-shell in the render")
	}
	h.BeginRoot()
	h.noteRoot(portalGroupVersion.WithResource("layouts"), portalNS, "app-shell")
	visit("", root)
	return h, resolvedMenu
}

// closure is the test's OWN, independent reachability over the CRs' static
// resourcesRefs: the widgets below a page root (the expected home subtree).
func (r *portalRender) closure(rootResource, rootName string) []string {
	seen := map[string]bool{}
	var out []string
	var walk func(res, name string)
	walk = func(res, name string) {
		k := res + "/" + name
		c, ok := r.crs[k]
		if !ok || seen[k] {
			return
		}
		seen[k] = true
		out = append(out, name)
		static, _, _ := unstructured.NestedSlice(c.obj.Object, "spec", "resourcesRefs", "items")
		for _, it := range static {
			m := it.(map[string]any)
			if v, _ := m["verb"].(string); v == "GET" {
				walk(m["resource"].(string), m["name"].(string))
			}
		}
	}
	walk(rootResource, rootName)
	return out
}

func sortedNames(es []navWidgetEntry) []string {
	seen := map[string]bool{}
	var out []string
	for _, e := range es {
		n := e.Name
		if !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

func sameSet(t *testing.T, what string, got, want []string) {
	t.Helper()
	g := append([]string(nil), got...)
	w := append([]string(nil), want...)
	sort.Strings(g)
	sort.Strings(w)
	if strings.Join(g, ",") != strings.Join(w, ",") {
		t.Fatalf("%s:\n got  %v\n want %v", what, g, w)
	}
}

func portalLanding(t *testing.T, h *navWidgetHarvester, menu map[string]any) ([]navWidgetEntry, bool) {
	t.Helper()
	l1646StubMenu(t, func(cache.LearnedIdentity) (map[string]any, error) { return menu, nil })
	units, home, unknown := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "u"})
	if unknown {
		t.Fatal("every widget of the render was resolved by the emulated walk: no unknown boundary")
	}
	return units, home
}

// the shell the app-shell declares in the portal's current render: the Layout
// and the widgets its resourcesRefs name, the sider and the nav.
var portalShellOld = []string{"app-shell", "sider-content", "sidebar-nav", "brand-logo", "brand-glyph", "app-theme"}

// ── tests ────────────────────────────────────────────────────────────────────

func TestP1646_RealPortal_TheMenuStoresNoItems_TheNavIsDetectedFromTheResolvedOutput(t *testing.T) {
	r := loadPortal(t)
	menu := r.crs["menus/sidebar-nav"].obj
	items, found, _ := unstructured.NestedSlice(menu.Object, "spec", "widgetData", "items")
	if !found || len(items) != 0 {
		t.Fatalf("PRECONDITION: the real Menu stores items: [] (found=%v, n=%d)", found, len(items))
	}
	h, resolved := r.walkPortal(t, nil)
	if !resolvedDeclaresNavItems(resolved) {
		t.Fatal("the resolved Menu declares nav items")
	}
	declares := map[string]bool{}
	for _, e := range h.snapshot() {
		if e.DeclaresNav {
			declares[e.Name] = true
		}
	}
	if len(declares) != 1 || !declares["sidebar-nav"] {
		t.Fatalf("exactly the nav declares nav items, got %v", declares)
	}
}

func TestP1646_RealPortal_OldShape_ShellPlusTheHomePage_NotTheOtherPages(t *testing.T) {
	r := loadPortal(t)
	h, menu := r.walkPortal(t, nil)
	got, home := portalLanding(t, h, menu)
	if !home {
		t.Fatal("a home page: the rule's own fallback (no `home` in this render) is the first allowed route item")
	}
	// No `home` anywhere: the first allowed route item by order is the dashboard.
	want := append(append([]string{}, portalShellOld...), r.closure("flexes", "page-dashboard")...)
	sameSet(t, "landing set", sortedNames(got), want)

	// Not the other pages, not the header-context chain (the render's app-shell
	// does not declare it: the SPA names it in code).
	in := map[string]bool{}
	for _, n := range sortedNames(got) {
		in[n] = true
	}
	for _, not := range append(r.closure("flexes", "page-blueprints"), "page-blueprint-create", "page-blueprint-detail", "header-context", "tenant-chip", "project-select") {
		if in[not] && !contains(r.closure("flexes", "page-dashboard"), not) {
			t.Fatalf("%s must not be in the landing set", not)
		}
	}
	// The shell comes first, in walk order: the Layout, then what it declares.
	if first := l1646Name(got[0]); first != "app-shell" {
		t.Fatalf("the landing set starts at INIT, got %q", first)
	}
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

func TestP1646_RealPortal_NewShape_HeaderContextChainAndTheMarkedHomePage(t *testing.T) {
	r := loadPortal(t)
	r.newShape(t)
	markHome := func(items []any) {
		for _, it := range items {
			if m := it.(map[string]any); m["path"] == "/blueprints" {
				m["home"] = true
			}
		}
	}
	h, menu := r.walkPortal(t, markHome)
	got, home := portalLanding(t, h, menu)
	if !home {
		t.Fatal("home page")
	}
	shell := append(append([]string{}, portalShellOld...), "header-context", "tenant-chip", "project-select")
	want := append(append([]string{}, shell...), r.closure("flexes", "page-blueprints")...)
	sameSet(t, "landing set (new shape)", sortedNames(got), want)

	in := map[string]bool{}
	for _, n := range sortedNames(got) {
		in[n] = true
	}
	for _, n := range r.closure("flexes", "page-dashboard") {
		if in[n] && !contains(r.closure("flexes", "page-blueprints"), n) {
			t.Fatalf("%s (the dashboard page) must not be built when /blueprints is the marked home", n)
		}
	}
}

func TestP1646_RealPortal_TheAdmissionReservationIsNotTheWholePortal(t *testing.T) {
	r := loadPortal(t)
	r.newShape(t)
	h, _ := r.walkPortal(t, nil)
	snap := h.snapshot()
	bound := landingUpperBound(snap, h.roots())
	pages := 0 // the largest subtree below any page root the nav lists
	for _, root := range []string{"page-dashboard", "page-blueprints", "page-blueprint-create", "page-blueprint-detail"} {
		if n := len(r.closure("flexes", root)); n > pages {
			pages = n
		}
	}
	if want := len(portalShellOld) + 3 + pages; bound != want {
		t.Fatalf("reservation = %d, want the shell (%d) plus the largest page (%d) = %d", bound, len(portalShellOld)+3, pages, want)
	}
	if bound >= len(snap) {
		t.Fatalf("the reservation (%d) must be less than the whole harvested portal (%d)", bound, len(snap))
	}
}

// The nav's FIRST resolve fails (or the walk replays without one): its fact is
// unknown. On the real render the lane does not expand into the whole tree of
// pages: the landing set is what is known, flagged unknown.
func TestP1646_RealPortal_TheNavsFirstResolveFails_NoExpansionIntoTheWholeTree(t *testing.T) {
	r := loadPortal(t)
	h, menu := r.walkPortalOpt(t, nil, true)
	l1646StubMenu(t, func(cache.LearnedIdentity) (map[string]any, error) { return menu, nil })
	units, home, unknown := landingSetFor(context.Background(), rePrewarmDeps{navHarv: h}, cache.LearnedIdentity{Username: "u"})
	if !unknown {
		t.Fatal("the nav was never resolved: the boundary is unknown and must be reported")
	}
	if home {
		t.Fatal("no home page from a nav not known to declare items")
	}
	sameSet(t, "landing set with an unknown nav boundary", sortedNames(units), portalShellOld)
	if all := len(h.snapshot()); len(units) >= all {
		t.Fatalf("the unknown boundary must not expand into the whole tree (%d of %d)", len(units), all)
	}
}
