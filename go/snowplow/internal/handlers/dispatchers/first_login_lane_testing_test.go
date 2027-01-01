package dispatchers

// first_login_lane_testing_test.go — what the lane's arms share: the answers of a
// harvested tree, the units the lane reaches from the frame, and a plain way to put units
// into the lane's slots.

import (
	"context"
	"net/url"
	"strconv"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// l1646IsMenu: the fixture's nav widget, also when the walk never resolved it.
func l1646IsMenu(h *navWidgetHarvester, u navWidgetEntry) bool {
	for _, e := range h.snapshot() {
		if coordOf(e) == coordOf(u) {
			return e.DeclaresNav || e.Name == l1646Menu || e.GVR.Resource == "menus"
		}
	}
	return false
}

// l1646AnswerOf is the answer of a harvested widget that shows everything it declares:
// one allowed ref per declared child, each named in widgetData.
func l1646AnswerOf(h *navWidgetHarvester, u navWidgetEntry) map[string]any {
	tree := newLandingTree(h.declaredSnapshot())
	refs, items := []any{}, []any{}
	for _, c := range tree.children[coordOf(u)] {
		for i, e := range tree.byCoord[c] {
			q := url.Values{"apiVersion": {e.GVR.GroupVersion().String()}, "resource": {e.GVR.Resource}, "namespace": {e.Namespace}, "name": {e.Name}}
			if e.Pagination.PerPage > 0 && e.Pagination.Page > 0 {
				q.Set("perPage", strconv.Itoa(e.Pagination.PerPage))
				q.Set("page", strconv.Itoa(e.Pagination.Page))
			}
			id := "ref-" + e.GVR.Resource + "-" + e.Name + "-" + strconv.Itoa(i)
			refs = append(refs, map[string]any{"id": id, "verb": "GET", "allowed": true, "path": "/call?" + q.Encode()})
			items = append(items, map[string]any{"resourceRefId": id})
		}
	}
	return map[string]any{
		"apiVersion": u.GVR.GroupVersion().String(),
		"kind":       "Panel",
		"metadata":   map[string]any{"name": u.Name, "namespace": u.Namespace},
		"status": map[string]any{
			"widgetData":    map[string]any{"items": items},
			"resourcesRefs": map[string]any{"items": refs},
		},
	}
}

// landingSetFor is what the lane reaches for the class: the frame, what each answer names,
// depth first, and the home page last. Nothing is built.
func landingSetFor(ctx context.Context, deps rePrewarmDeps, id cache.LearnedIdentity) (units []navWidgetEntry, home bool) {
	seen := map[string]bool{}
	var pages []navWidgetEntry
	var walk func(e navWidgetEntry)
	walk = func(e navWidgetEntry) {
		if k := unitClaimKey(e); seen[k] {
			return
		} else {
			seen[k] = true
		}
		units = append(units, e)
		if e.RESTAction {
			return
		}
		obj, err := laneAnswerFn(ctx, deps, id, e)
		if err != nil {
			return
		}
		next, menu := laneNext(ctx, deps.navHarv, obj)
		if menu {
			pages = append(pages, next...)
			return
		}
		for _, n := range next {
			walk(n)
		}
	}
	for _, e := range laneFrame(deps.navHarv) {
		walk(e)
	}
	home = len(pages) > 0
	for i := 0; i < len(pages); i++ {
		walk(pages[i])
	}
	return units, home
}

// start registers the units and builds each in a lane slot, in order; it returns once
// every unit has started.
func (s *laneUnitSet) start(ctx context.Context, reqs []reseedRequest) {
	s.dispatchAll(ctx, s.registerAll(reqs))
}

// startAsync is start with the dispatching on its own goroutine: the units are registered
// when it returns, and the channel closes once every unit has started.
func (s *laneUnitSet) startAsync(ctx context.Context, reqs []reseedRequest) <-chan struct{} {
	owned := s.registerAll(reqs)
	started := make(chan struct{})
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer close(started)
		s.dispatchAll(ctx, owned)
	}()
	return started
}

func (s *laneUnitSet) registerAll(reqs []reseedRequest) (owned []laneOwnedRun) {
	for _, req := range reqs {
		if r, owner := s.register(req); owner {
			owned = append(owned, laneOwnedRun{r: r, req: req})
		}
	}
	return owned
}

func (s *laneUnitSet) dispatchAll(ctx context.Context, owned []laneOwnedRun) {
	for _, o := range owned {
		if err := s.lane.acquireUnit(s.dispatch); err != nil {
			s.unbuilt(o.r, err)
			continue
		}
		go s.build(ctx, o.r, o.req)
	}
}

func landingUpperBound(snap []navWidgetEntry, roots []navRootRef) int {
	parts, _ := landingReserve(snap, roots)
	return len(parts)
}
