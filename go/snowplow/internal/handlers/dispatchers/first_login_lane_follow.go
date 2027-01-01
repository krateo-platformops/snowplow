// first_login_lane_follow.go — what the first-login lane builds, and in which order.
//
// THE RULE. The lane starts at the frame (INIT, the first nav root the walk entered)
// and goes on as a browser does: a widget is next if the person's OWN resolved answer
// allows it (status.resourcesRefs.items[], allowed, a GET) and names it (its id occurs
// as a value in status.widgetData). A ref that widgetData doesn't name is a state or a
// branch that isn't shown; nobody asks for it on the first page, so it is left to the
// background preparation, which gets the person when the job ends and gives way to
// people. An id that is missing from widgetData costs one build at request time.
//
// THE MENU IS A LEAF, except for one ref: the page that `/` opens for this person
// (landingOf). That a widget is a menu is read from the same answer.
//
// NO NAMES. No route, page, widget or kind literal: only the field names that the
// frontend's schemas declare.
//
// ORDER. A job asks for one slot at a time (follow), and a freed slot goes to the
// oldest waiter, so the slots go round among the people who signed in.

package dispatchers

import (
	"context"
	"sync/atomic"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// laneFrame is the widget every page is drawn in: the harvest's entries of the first nav
// root (config.json api.INIT).
func laneFrame(h *navWidgetHarvester) (out []navWidgetEntry) {
	roots := h.roots()
	if len(roots) == 0 {
		return nil
	}
	r := roots[0]
	for _, e := range h.snapshot() {
		if e.GVR == r.GVR && e.Namespace == r.Namespace && e.Name == r.Name {
			out = append(out, e)
		}
	}
	return out
}

// laneNext is what a widget's resolved answer names as next (see the file header), in
// the answer's order. menu: the answer declares nav items, and next is at most the
// person's home page.
func laneNext(ctx context.Context, h *navWidgetHarvester, obj map[string]any) (next []navWidgetEntry, menu bool) {
	var wanted func(r navChildRef) bool
	if menu = resolvedDeclaresNavItems(obj); menu {
		refs, paths := navRefsOf(obj)
		home, ok := landingOf(navItemsOf(obj, "status"), refs)
		if !ok || home.ResourceRefID == "" {
			return nil, true // no home page, or none that a ref declares
		}
		wanted = func(r navChildRef) bool { return r.ID == home.ResourceRefID && r.Path == paths[r.ID] }
	} else {
		data, _, _ := unstructured.NestedFieldNoCopy(obj, "status", "widgetData")
		named := map[string]struct{}{}
		collectStrings(data, named)
		wanted = func(r navChildRef) bool {
			_, ok := named[r.ID]
			return ok && r.Allowed
		}
	}
	for _, r := range extractResourcesRefsItems(obj) {
		if r.ID == "" || !wanted(r) {
			continue
		}
		if e, ok := laneEntryOf(ctx, h, r); ok {
			next = append(next, e)
		}
	}
	return next, menu
}

// collectStrings adds every string value below v to into.
func collectStrings(v any, into map[string]struct{}) {
	switch x := v.(type) {
	case string:
		into[x] = struct{}{}
	case []any:
		for _, e := range x {
			collectStrings(e, into)
		}
	case map[string]any:
		for _, e := range x {
			collectStrings(e, into)
		}
	}
}

// laneEntryOf is the unit behind a ref: what its /call path names, at the pagination the
// browser asks for it with, for the handler that serves the path. false when no resolve
// handler serves it, when its name was never filled in, and for a widget that the live
// informer doesn't hold.
func laneEntryOf(ctx context.Context, h *navWidgetHarvester, r navChildRef) (navWidgetEntry, bool) {
	if !walkShouldRecurse(r) {
		return navWidgetEntry{}, false
	}
	ref, ok := objects.ParseCallPathToObjectRef(r.Path)
	if !ok || ref.Name == "" || refHasUnresolvedTemplateToken(ref) {
		return navWidgetEntry{}, false
	}
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return navWidgetEntry{}, false
	}
	e := navWidgetEntry{
		GVR: gv.WithResource(ref.Resource), Namespace: ref.Namespace, Name: ref.Name,
		Pagination: prewarmPaginationFor(ctx, r.Path), owner: h,
	}
	switch templatesv1.RouteKey(e.GVR) {
	case templatesv1.RouteRESTActions:
		e.RESTAction = true
		return e, true
	case templatesv1.RouteWidgets:
		_, live := peekLiveWidgetOK(e)
		return e, live
	}
	return navWidgetEntry{}, false
}

// follow builds first and then whatever next names, unit by unit, each once, until no
// answer names a new one. One slot is asked for at a time; the units that have one build
// on their own goroutines. next runs on the unit's goroutine after the unit has given its
// slot back, with a context that holds what the unit resolved (seedAnswerFrom).
//
// It returns, once every unit has ended, the units of this call with their results. After
// a cancellation or a unit's panic (wait raises it again) no further unit takes a slot.
func (s *laneUnitSet) follow(ctx context.Context, first []reseedRequest, next func(context.Context, reseedRequest) []reseedRequest) []laneOwnedRun {
	var ready, all []laneOwnedRun
	add := func(reqs []reseedRequest) {
		for _, req := range reqs {
			if r, owner := s.register(req); owner {
				o := laneOwnedRun{r: r, req: req}
				ready, all = append(ready, o), append(all, o)
			}
		}
	}
	add(first)
	named := make(chan []reseedRequest)
	for running := 0; len(ready) > 0 || running > 0; {
		if len(ready) == 0 {
			add(<-named)
			running--
			continue
		}
		o := ready[0]
		ready = ready[1:]
		if err := s.lane.acquireUnit(s.dispatch); err != nil {
			s.unbuilt(o.r, err)
			continue
		}
		running++
		go func() {
			uctx := withSeedAnswer(ctx)
			s.build(uctx, o.r, o.req)
			if o.r.err != nil {
				named <- nil // the engine seeds it, and what is below it
				return
			}
			named <- next(uctx, o.req)
		}()
	}
	return all
}

// ── a unit's answer ──────────────────────────────────────────────────────────

type seedAnswerKey struct{}

// seedAnswer is the widget that a seed under its context resolved. It is there whether
// or not the cell could be stored, so an answer that isn't stored still names what is
// next, without a second resolve.
type seedAnswer struct {
	obj atomic.Pointer[map[string]any]
}

func withSeedAnswer(ctx context.Context) context.Context {
	return context.WithValue(ctx, seedAnswerKey{}, &seedAnswer{})
}

// noteSeedAnswer is called by the widget seed with what it resolved. No-op without
// withSeedAnswer.
func noteSeedAnswer(ctx context.Context, res *widgets.Widget) {
	if a, _ := ctx.Value(seedAnswerKey{}).(*seedAnswer); a != nil && res != nil {
		a.obj.Store(&res.Object)
	}
}

func seedAnswerFrom(ctx context.Context) map[string]any {
	if a, _ := ctx.Value(seedAnswerKey{}).(*seedAnswer); a != nil {
		if p := a.obj.Load(); p != nil {
			return *p
		}
	}
	return nil
}

// laneAnswerFn is how the lane reads the answer of a unit it has built. A seam.
var laneAnswerFn = laneAnswerOf

// laneAnswerOf is a built unit's answer: what its own resolve gave, else the cell (it was
// there already, or the person's own request took the unit over: then that build is waited
// for, not repeated), else, when neither left anything, one resolve in a lane slot.
func laneAnswerOf(ctx context.Context, deps rePrewarmDeps, id cache.LearnedIdentity, u navWidgetEntry) (map[string]any, error) {
	if obj := seedAnswerFrom(ctx); obj != nil {
		return obj, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t, ok := laneTargetFor(id, u.GVR)
	if !ok {
		return nil, errHomeNotAuthorised
	}
	if obj, found := laneReadCell(ctx, deps, reseedRequest{identity: t, isWidget: true, widget: u}, true); found {
		return obj, nil
	}
	s := laneUnitSetFrom(ctx)
	if s == nil {
		return laneResolveAnswerFn(ctx, deps, id, u)
	}
	var obj map[string]any
	err := s.inSlot(func() (e error) {
		obj, e = laneResolveAnswerFn(ctx, deps, id, u)
		return e
	})
	return obj, err
}
