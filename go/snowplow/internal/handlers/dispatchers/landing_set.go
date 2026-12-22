// landing_set.go — #1646: the first-login lane's LANDING SET, read from the
// portal's declared tree. Spec: frontend#839 (krateo-platformops/frontend, "the
// header-context and the landing page come from the declared tree").
//
//	landing set = the SHELL ∪ the HOME PAGE
//
// THE SHELL is what the INIT widget (the first nav root the walk entered,
// config.json api.INIT) declares: the widget itself and its declared subtree, as
// the walk harvested it (navWidgetEntry.Children: every declared edge parent ->
// child, all parents kept, so a widget shared by two pages is in both subtrees;
// a widget the walk never resolved has an UNKNOWN boundary and is not expanded:
// NavKnown). That includes whatever the Layout lists in its resourcesRefs: the
// sider, the sidebar nav, the header-context widget (Layout
// widgetData.headerContext names it; listing it in resourcesRefs puts it in the
// declared tree) and that widget's own subtree. A widget that declares nav
// items (RESOLVED status.widgetData.items[].path, navWidgetEntry.DeclaresNav) is a LEAF of the shell: its resourcesRefs are
// the routes' pages, not shell, and the home rule below picks which one is built.
//
// THE HOME PAGE is where `/` opens for THIS class: the nav widget is resolved
// under the class's identity and landingOf (the one function holding the rule)
// picks the item; its page root (the resolved ref the item's resourceRefId names)
// and that page's declared subtree are built.
//
// NO NAMES. No route, page, widget or kind literal is read here; only the field
// names the frontend schemas declare: widgetData.items, items[].path / linkOnly /
// order / resourceRefId / home, status.resourcesRefs.items[].id / allowed / path
// / error.
//
// ABSENT FIELDS. A portal without `home` marks (for example 1.8.238) has no item
// with home:true: the rule's own fallback applies, the first allowed route item.
// A nav item with no resourceRefId has no declared page to build (the frontend
// derives its endpoint from a naming convention, which is a name literal this
// code does not read): the lane builds the shell only and says so
// (laneHomeUnresolved), and the engine seeds the rest.

package dispatchers

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ── the home rule (frontend#839) ─────────────────────────────────────────────

// navItem is one nav item of a resolved Menu (widgetData.items[]).
type navItem struct {
	Path          string
	LinkOnly      bool
	Order         float64
	HasOrder      bool
	ResourceRefID string
	Home          bool
}

// navRefs is what the resolved Menu's status.resourcesRefs.items says about the
// nav items' pages, in the frontend's terms:
//
//	Present — a ref answered allowed:true (the frontend's WidgetRenderer drops
//	          every allowed:false ref before the Menu sees it, so "present" is
//	          "survived the allowed filter");
//	Denied  — a ref answered allowed:false with no error (deniedRefIds);
//	Failed  — a ref that could not be resolved (an entry carrying an error:
//	          failedRefs), neither allowed nor denied.
type navRefs struct {
	Present map[string]bool
	Denied  map[string]bool
	Failed  map[string]bool
}

// navItemAllowed is the frontend's isNavEntryAllowed (frontend#839 navModel.ts):
// an item with no resourceRefId is allowed; so is one whose ref is present, and
// one whose ref failed; and when nothing was checked at all (no ref present, none
// denied) every item is allowed rather than none.
func navItemAllowed(it navItem, refs navRefs) bool {
	if it.ResourceRefID == "" {
		return true
	}
	if refs.Present[it.ResourceRefID] || refs.Failed[it.ResourceRefID] {
		return true
	}
	return len(refs.Present) == 0 && len(refs.Denied) == 0
}

// landingOf is THE home rule, verbatim from the `items[].home` schema
// description (frontend#839, Menu.schema.json), and the frontend's `landingOf`
// in navModel.ts:
//
//  1. the candidates are the items that register a route (`path` set, not
//     `linkOnly`), in `order` (a stable sort; a missing order counts as 100);
//  2. an item is ALLOWED by navItemAllowed;
//  3. `/` opens the first allowed item with `home: true`, else the first allowed
//     candidate, and if no route item is allowed, the first route item (the
//     browser keeps routes[0]); ok=false only when there is no route item.
//
// Step 3 is the schema line: "`/` opens the first allowed item with `home: true`;
// if there is none, the first allowed route item; if no route item is allowed,
// the first route item." (frontend#839, Menu.schema.json, items[].home). The lane
// builds that page under the class's own identity, so whatever the browser would
// get, a denial included, is what gets built.
//
// Several items with home:true are not an error: the first in order wins.
func landingOf(items []navItem, refs navRefs) (navItem, bool) {
	sorted := append([]navItem(nil), items...)
	sort.SliceStable(sorted, func(i, j int) bool { return orderOf(sorted[i]) < orderOf(sorted[j]) })
	var first, firstRoute *navItem
	for i := range sorted {
		it := sorted[i]
		if it.Path == "" || it.LinkOnly {
			continue
		}
		if firstRoute == nil {
			firstRoute = &sorted[i]
		}
		if !navItemAllowed(it, refs) {
			continue
		}
		if it.Home {
			return it, true
		}
		if first == nil {
			first = &sorted[i]
		}
	}
	if first != nil {
		return *first, true
	}
	if firstRoute != nil {
		return *firstRoute, true // no route item is allowed: the first route item
	}
	return navItem{}, false
}

func orderOf(it navItem) float64 {
	if !it.HasOrder {
		return 100
	}
	return it.Order
}

// ── reading a Menu (field names only) ────────────────────────────────────────

func toFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int64:
		return float64(n), true
	case int:
		return float64(n), true
	}
	return 0, false
}

// navItemsOf reads widgetData.items[] of obj under top ("status": the resolved
// widget).
func navItemsOf(obj map[string]any, top string) []navItem {
	raw, _, _ := unstructured.NestedSlice(obj, top, "widgetData", "items")
	var out []navItem
	for _, r := range raw {
		m, ok := r.(map[string]any)
		if !ok {
			continue
		}
		var it navItem
		it.Path, _ = m["path"].(string)
		it.LinkOnly, _ = m["linkOnly"].(bool)
		it.ResourceRefID, _ = m["resourceRefId"].(string)
		it.Home, _ = m["home"].(bool)
		it.Order, it.HasOrder = toFloat(m["order"])
		out = append(out, it)
	}
	return out
}

// resolvedDeclaresNavItems reports a widget whose RESOLVED output declares nav
// items: status.widgetData.items[] with a `path`. Such a widget is a leaf of the
// shell. It is decided from the resolved output, never the stored spec: the
// portal's nav stores `items: []` and fills it by widgetDataTemplate, so the
// items exist only after the resolve (what the browser reads).
func resolvedDeclaresNavItems(resolved map[string]any) bool {
	for _, it := range navItemsOf(resolved, "status") {
		if it.Path != "" {
			return true
		}
	}
	return false
}

// navRefsOf reads a resolved widget's status.resourcesRefs.items[].
func navRefsOf(obj map[string]any) (navRefs, map[string]string) {
	refs := navRefs{Present: map[string]bool{}, Denied: map[string]bool{}, Failed: map[string]bool{}}
	paths := map[string]string{}
	raw, _, _ := unstructured.NestedSlice(obj, "status", "resourcesRefs", "items")
	for _, r := range raw {
		m, ok := r.(map[string]any)
		if !ok {
			continue
		}
		id, _ := m["id"].(string)
		if id == "" {
			continue
		}
		allowed, _ := m["allowed"].(bool)
		_, failed := m["error"]
		switch {
		case failed && m["error"] != nil:
			refs.Failed[id] = true
		case allowed:
			refs.Present[id] = true
			if p, _ := m["path"].(string); p != "" {
				paths[id] = p
			}
		default:
			refs.Denied[id] = true
			if p, _ := m["path"].(string); p != "" {
				paths[id] = p // a denied page is still the page the browser opens
			}
		}
	}
	return refs, paths
}

// ── the declared tree ────────────────────────────────────────────────────────

// landingTree's nodes are widget VARIANTS (landingNode): a widget's coordinate,
// plus the extras it is reached with when it has some (#1792). A page that lists a
// tile for one value has that value's tile in its subtree, not the tiles other
// pages list. A node holds every pagination tuple of its variant: the walk visits a
// variant once, under the pagination it is first reached with, so a second page
// that declares another slice has no entry of its own to name.
type landingTree struct {
	byNode   map[string][]navWidgetEntry // node -> its entries (pagination tuples)
	children map[string][]string         // node -> declared child nodes (every parent, a DAG), in NavOrder
}

// landingNode is the node of an entry: its coordinate, or with extras its
// coordinate and them.
func landingNode(e navWidgetEntry) string {
	n := navWidgetCoordKey(e.GVR, e.Namespace, e.Name)
	if fp := extrasFingerprint(e.Extras); fp != "" {
		n += "|" + fp
	}
	return n
}

func newLandingTree(snap []navWidgetEntry) *landingTree {
	t := &landingTree{byNode: map[string][]navWidgetEntry{}, children: map[string][]string{}}
	es := make([]navWidgetEntry, 0, len(snap))
	es = append(es, snap...) // #859: an entry is a coordinate, never a held copy
	sortNavOrder(es)
	byRef := map[navChildKey][]string{}       // a child declared without extras, by what its /call path names
	byKey := make(map[string]string, len(es)) // a child declared with extras, by its harvest key
	for _, e := range es {
		c := landingNode(e)
		if len(t.byNode[c]) == 0 && len(e.Extras) == 0 {
			k := navChildKey{Resource: e.GVR.Resource, Namespace: e.Namespace, Name: e.Name}
			byRef[k] = append(byRef[k], c)
		}
		byKey[e.key] = c
		t.byNode[c] = append(t.byNode[c], e)
	}
	// EVERY declared parent keeps its edge: a widget shared by two pages is a
	// child of both, so each page's subtree is complete.
	for c, entries := range t.byNode {
		seen := map[string]struct{}{}
		var kids []string
		add := func(child string) {
			if _, dup := seen[child]; dup || child == c {
				return
			}
			seen[child] = struct{}{}
			kids = append(kids, child)
		}
		for _, e := range entries {
			for _, ck := range e.Children {
				for _, child := range byRef[ck] {
					add(child)
				}
			}
			for _, k := range e.ExtrasChildren {
				if child, ok := byKey[k]; ok {
					add(child)
				}
			}
		}
		sort.SliceStable(kids, func(i, j int) bool {
			return t.byNode[kids[i]][0].NavOrder < t.byNode[kids[j]][0].NavOrder
		})
		t.children[c] = kids
	}
	return t
}

// subtree returns the entries of the node rootNode and of every declared
// descendant, in nav order. A widget that declares nav items is included but not
// descended (its refs are routes' pages). A widget the walk never RESOLVED has an
// UNKNOWN boundary: unknown is not "no", so it is included but not descended and
// the result says so (unknown), instead of expanding into what may be a whole
// tree of pages.
func (t *landingTree) subtree(rootNode string) (out []navWidgetEntry, unknown bool) {
	seen := map[string]struct{}{}
	var walk func(c string)
	walk = func(c string) {
		if _, dup := seen[c]; dup {
			return
		}
		seen[c] = struct{}{}
		es := t.byNode[c]
		out = append(out, es...)
		for _, e := range es {
			if !e.NavKnown {
				unknown = true
				return
			}
			if e.DeclaresNav {
				return
			}
		}
		for _, ch := range t.children[c] {
			walk(ch)
		}
	}
	walk(rootNode)
	sortNavOrder(out)
	return out, unknown
}

func sortNavOrder(es []navWidgetEntry) {
	sort.SliceStable(es, func(i, j int) bool {
		if es[i].NavOrder != es[j].NavOrder {
			return es[i].NavOrder < es[j].NavOrder
		}
		return reseedWidgetNSName(es[i]) < reseedWidgetNSName(es[j])
	})
}

// shellOf is the INIT widget and its declared subtree: the entries, and the
// nav-declaring widgets among them (the Menus to resolve for the home rule).
// unknown reports a widget in the shell whose nav boundary the walk never
// resolved.
func shellOf(snap []navWidgetEntry, roots []navRootRef) (shell, menus []navWidgetEntry, tree *landingTree, unknown bool) {
	tree = newLandingTree(snap)
	if len(roots) == 0 {
		return nil, nil, tree, false
	}
	r := roots[0] // config.json api.INIT; the walk enters it first
	shell, unknown = tree.subtree(navWidgetCoordKey(r.GVR, r.Namespace, r.Name))
	for _, e := range shell {
		if e.DeclaresNav {
			menus = append(menus, e)
		}
	}
	return shell, menus, tree, unknown
}

// pageRoot finds the harvested widget a resolved ref path names, by the
// coordinate the /call URL carries (resource, namespace, name). The page is its
// variant without extras: a route is opened at the ref's path alone.
func (t *landingTree) pageRoot(path string) (string, bool) {
	ref, ok := objects.ParseCallPathToObjectRef(path)
	if !ok {
		return "", false
	}
	for c, es := range t.byNode {
		e := es[0]
		if len(e.Extras) == 0 && e.GVR.Resource == ref.Resource && e.Namespace == ref.Namespace && e.Name == ref.Name {
			return c, true
		}
	}
	return "", false
}

// landingUpperBound is how many units one class's landing set can hold at most:
// the shell plus the largest page below any nav widget. The lane's admission
// reserves it before the class's own home page is known.
func landingUpperBound(snap []navWidgetEntry, roots []navRootRef) int {
	shell, menus, tree, _ := shellOf(snap, roots)
	if len(shell) == 0 {
		return 0
	}
	most := 0
	for _, m := range menus {
		for _, ch := range tree.children[landingNode(m)] {
			sub, _ := tree.subtree(ch)
			if n := len(sub); n > most {
				most = n
			}
		}
	}
	return len(shell) + most
}

// ── the class's landing set ──────────────────────────────────────────────────

var errHomeNotAuthorised = errors.New("class not authorised for the nav widget")

// laneResolveMenuFn resolves a nav widget under the class's own identity and
// returns the resolved object: the seed's own resolve call (seedOneWidget), so
// the Menu is read exactly as the class's /call would resolve it. A seam.
var laneResolveMenuFn = func(ctx context.Context, deps rePrewarmDeps, id cache.LearnedIdentity, u navWidgetEntry) (map[string]any, error) {
	t, ok := laneTargetFor(id, u.GVR)
	if !ok {
		return nil, errHomeNotAuthorised
	}
	if err := cache.WaitRBACSnapshotComplete(ctx); err != nil {
		return nil, err
	}
	cctx, cancel := reseedCohortCtx(ctx, deps, t)
	defer cancel()
	// #859 — the Menu is read from the live informer now, as seedOneWidget
	// reads it: a private copy, never a copy held since the walk.
	live, ok := liveWidget(u)
	if !ok {
		return nil, fmt.Errorf("nav widget is not in the live informer")
	}
	res, err := widgetsResolveFn(cctx, widgets.ResolveOptions{
		In:      live,
		RC:      rcFromCtx(cctx),
		AuthnNS: deps.authnNS,
		PerPage: u.Pagination.PerPage,
		Page:    u.Pagination.Page,
		Extras:  u.Extras, // #1792: the unit's own, as its build resolves it
	})
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, fmt.Errorf("nav widget resolved to nothing")
	}
	return res.Object, nil
}

// laneMenuObjectFn is how the lane reads a nav widget (#1718): it BUILDS the
// Menu's unit through the same primitive every landing unit uses (so the Nav is
// a claimed key like any other, one builder, and a /call for it joins or takes
// it over) and reads the resolved widget back from the cell that build stored.
// Only when no cell was stored (a declined Put, a failed build) does it resolve
// the Menu directly (laneResolveMenuFn), as before. A seam.
var laneMenuObjectFn = laneMenuFromCell

func laneMenuFromCell(ctx context.Context, deps rePrewarmDeps, id cache.LearnedIdentity, u navWidgetEntry) (map[string]any, error) {
	t, ok := laneTargetFor(id, u.GVR)
	if !ok {
		return nil, errHomeNotAuthorised
	}
	req := reseedRequest{identity: t, isWidget: true, widget: u}
	if err := laneBuildUnit(ctx, deps, req); err == nil {
		// A nil with no cell is a promoted claim: the customer that took the key
		// over is still building it, so wait for that flight, not resolve twice.
		if obj, found := laneReadCell(ctx, deps, req, true); found {
			return obj, nil
		}
	}
	return laneResolveMenuFn(ctx, deps, id, u)
}

// landingSetFor is the class's landing set: the shell plus its home page's
// subtree, in nav order. home reports whether a home page was found.
func landingSetFor(ctx context.Context, deps rePrewarmDeps, id cache.LearnedIdentity) (units []navWidgetEntry, home, unknown bool) {
	snap := deps.navHarv.snapshot()
	shell, menus, tree, unknown := shellOf(snap, deps.navHarv.roots())
	if len(shell) == 0 {
		return nil, false, false
	}
	units = append(units, shell...)
	for _, m := range menus {
		obj, err := laneMenuObjectFn(ctx, deps, id, m)
		if err != nil {
			continue
		}
		items := navItemsOf(obj, "status")
		refs, paths := navRefsOf(obj)
		it, ok := landingOf(items, refs)
		if !ok || it.ResourceRefID == "" {
			continue // no home page, or none declared by a ref (see the file header)
		}
		coord, found := tree.pageRoot(paths[it.ResourceRefID])
		if !found {
			continue
		}
		page, pageUnknown := tree.subtree(coord)
		units = append(units, page...)
		unknown = unknown || pageUnknown
		home = true
		break
	}
	return dedupeUnits(units), home, unknown
}

func dedupeUnits(es []navWidgetEntry) []navWidgetEntry {
	seen := map[string]struct{}{}
	var out []navWidgetEntry
	for _, e := range es {
		k := navWidgetHarvestKey(e.GVR, e.Namespace, e.Name, e.Pagination.PerPage, e.Pagination.Page, e.Extras)
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, e)
	}
	return out // shell first, then the home page: each already in nav order
}
