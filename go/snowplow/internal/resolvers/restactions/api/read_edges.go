// read_edges.go — #1883: a cell depends on what its resolve READ.
//
// A dependency edge means "this cell's body can change when that object
// changes". Two cases recorded one that is not true, and each event on the list
// then refreshed the cell for nothing. In bench run 35e, whose users may not read
// alerts and incidents, that was at least 88% of the refreshes that changed nothing
// in one arm and 75% in the other: the dashboard's RESTAction names both lists.
//
// 1. A LIST THE REQUESTER WAS REFUSED. snowplow decides it from the requester's
// RBAC rules, never from the items (filterListByRBAC step 1), and the refusal it
// puts in the body is built from the request's own coordinates
// (canonicalForbiddenBody). So no change of the list can change the body.
//
// What can is a change of the requester's rights, and that needs no edge: every
// identity-bound key folds the RBAC class (rbac.IdentityClassOf), which moves on
// each binding that names the requester and each change of a role such a binding
// names, a role created later included, and never returns to a value it had. The
// class is checked again after the resolve, before the Put (identityClassDrift).
// The store admits no body evaluated under an incomplete RBAC snapshot
// (cache/put_admission.go). An evaluation inside a snapshot rebuild is stored
// under the class of that moment, and the rebuild retires that class
// (dispatchers/issue1883_refusal_window_test.go). An identity-free cell is never
// stored with a refusal (cache.DenialOnly).
//
// DECIDED, NOT PREDICTED. The edge is recorded by the item's own worker, once the
// serving path has answered, and left out only where that path returned the
// refusal. Every gate in front of the check (informer_dispatch.go: verb,
// subresource, cache mode, metadata-only type, representation, sensitive type,
// query, sync) sends the call to the apiserver instead, whose answer may come
// from a rule snowplow does not hold (a webhook authorizer): that call keeps its
// edge, whatever it answers, and so does a check the evaluator could not decide.
//
// RECORDING AFTER THE READ LOSES NO DELIVERED EVENT. A change delivered between the
// read and the record finds no edge and marks nothing, but it has moved the
// coordinate's sequence, or, when nobody depends on the coordinate yet, its
// type's, which the new bucket inherits (cache/deps.go bumpCoordinateGen,
// recordInternalMode). Every accepted Put compares each dependency with the
// sequence taken when the resolve BEGAN and refreshes the cell again when one
// moved (remarkIfDepsMovedFrom). A cold fill has always relied on exactly that:
// a mark on a key with no stored cell is dropped. What an informer's first LIST
// brings is never delivered as an event. The type's own event stands for it, once
// that LIST is in the store (#1787, cache/type_watched.go): it moves the type's
// sequence like a change, so the same check covers it.
//
// 2. A STAGE THAT SENT NO REQUEST, because its iterator yielded nothing. Its
// output does not depend on its target, but on what the iterator was computed
// from: earlier stages, with their own edges, and the extras, which are in the
// key. #279 recorded the target anyway, because at the time a source could have
// no edge at all. That is still possible, and then the target's edge is kept,
// since it may be the only thing that ever refreshes the cell. The rule does not
// look for the source: ANY read of the resolve that nothing can refresh the cell
// for keeps the edge (readGaps), so it is applied when the last stage has run. It
// can keep an edge too many, never drop one wrongly.

package api

import (
	"context"
	"expvar"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// recordReadEdge records the dependency of the cell under resolve on what call
// reads. The caller is the item's worker, once the serving path did not refuse
// it. Under the L1 key only, for a GET (httpcall's default verb).
func (r *resolveRun) recordReadEdge(gctx context.Context, id string, call httpcall.RequestOptions) {
	l1Key := cache.L1KeyFromContext(r.ctx)
	if l1Key == "" || cache.Disabled() || ptr.Deref(call.Verb, http.MethodGet) != http.MethodGet {
		return
	}
	gvr, ns, name, parseOK := cache.ParseAPIServerPathToDep(call.Path)
	own := targetsOwnCluster(gctx)
	// #603 (a') — a call no informer edge covers (an external stage, a path with
	// no dep coordinate): the key reads something nothing can mark it for.
	if _, installed := discoveryReadOf(gctx, call); installed {
		r.noteDiscoveryRead()
	} else {
		r.noteCoverage(gvr, parseOK && own)
	}
	r.reads.read(gvr, parseOK && own)
	if !parseOK {
		return
	}
	if name == "" {
		r.recordListEdge(id, l1Key, gvr, ns) // #603 PR-2: narrowable
	} else {
		cache.Deps().Record(r.ctx, l1Key, gvr, ns, name)
	}
	r.log.Debug("dep.recorded",
		slog.String("subsystem", "cache"),
		slog.String("edge_type", "innerCall"),
		slog.String("gvr", gvr.String()),
		slog.String("ns", ns),
		slog.String("name", name),
		slog.String("l1_key", l1Key),
	)
}

// noteRefusedList is recordReadEdge for a list the serving path refused to the
// requester (isRegateDenied): no edge, and no taint of the key's coverage, since
// the refusal is an input the key itself covers.
func (r *resolveRun) noteRefusedList(gctx context.Context, id string, call httpcall.RequestOptions) {
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(call.Path)
	if !ok || name != "" {
		r.recordReadEdge(gctx, id, call) // not a list: nothing is known here that spares the edge
		return
	}
	l1Key := cache.L1KeyFromContext(r.ctx)
	if l1Key == "" || cache.Disabled() {
		return
	}
	listDependencyCounts.refused.Add(1)
	cache.NoteUnreadList(r.ctx, l1Key, gvr, ns)
}

// ── the sources of an empty plan ─────────────────────────────────────────────

// Why an empty plan's target keeps its edge: the resolve made a read that nothing
// can refresh the cell for, and the iterator may come from it.
const (
	// readGapNoDependency: a read with no dependency coordinate (a discovery
	// document, another cluster).
	readGapNoDependency = "no_dependency"
	// readGapNoInformer: a type this process has no informer for, so no event of
	// it ever arrives, edge or not.
	readGapNoInformer = "no_informer"
	// readGapApiserverRefused: a 403 of the apiserver that snowplow's own RBAC
	// evaluation does not explain, so the key's class does not cover it.
	readGapApiserverRefused = "apiserver_refused"
	// readGapNested: an object resolved in process. Its own stages may have such a
	// read, which this resolve does not see.
	readGapNested = "nested"
)

// ReadGaps is the closed set of reasons; with several, the first is counted.
var ReadGaps = []string{readGapNoDependency, readGapNoInformer, readGapApiserverRefused, readGapNested}

// readGaps is what one resolve read, as facts of the resolve: the types, and the
// reasons for which a read of it cannot refresh the cell.
type readGaps struct {
	mu   sync.Mutex
	gvrs map[schema.GroupVersionResource]struct{}
	why  map[string]struct{}
	// installs (#1882) are the types this resolve found not installed: no informer of
	// their own, and the cell depends on the objects that would install them.
	installs map[schema.GroupVersionResource]struct{}
}

// noteInstallCovers records that the resolve depends on what would install gvr, so its
// missing informer is no gap.
func (r *resolveRun) noteInstallCovers(gvr schema.GroupVersionResource) {
	r.reads.mu.Lock()
	if r.reads.installs == nil {
		r.reads.installs = map[schema.GroupVersionResource]struct{}{}
	}
	r.reads.installs[gvr] = struct{}{}
	r.reads.mu.Unlock()
}

func (g *readGaps) read(gvr schema.GroupVersionResource, covered bool) {
	if !covered {
		g.note(readGapNoDependency)
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.gvrs == nil {
		g.gvrs = map[schema.GroupVersionResource]struct{}{}
	}
	g.gvrs[gvr] = struct{}{}
}

func (g *readGaps) note(why string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.why == nil {
		g.why = map[string]struct{}{}
	}
	g.why[why] = struct{}{}
}

// first returns the first reason in ReadGaps order, "" for none. The informer
// registry is asked now, not when the read ran: the read itself registers a type,
// and a CRD deleted since has taken its informer with it.
func (g *readGaps) first() string {
	rw := cache.Global()
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, why := range ReadGaps {
		if _, ok := g.why[why]; ok {
			return why
		}
		if why == readGapNoInformer {
			for gvr := range g.gvrs {
				if _, watched := g.installs[gvr]; !watched && !rw.IsRegistered(gvr) {
					return why
				}
			}
		}
	}
	return ""
}

// emptyPlanTarget is the static list (gvr, ns) a stage would have read, had its
// plan had a request to send.
type emptyPlanTarget struct {
	stage string
	gvr   schema.GroupVersionResource
	ns    string
}

// settleEmptyPlans decides the edges of the stages that sent no request, at every
// exit of the resolve: recorded when the resolve has a read gap, and noted as named
// but not read otherwise.
func (r *resolveRun) settleEmptyPlans() {
	l1Key := cache.L1KeyFromContext(r.ctx)
	if l1Key == "" {
		return
	}
	for _, t := range r.emptyPlans {
		r.settleEmptyPlan(l1Key, t.stage, t.gvr, t.ns)
	}
}

func (r *resolveRun) settleEmptyPlan(l1Key, id string, gvr schema.GroupVersionResource, ns string) {
	why := r.reads.first()
	listDependencyCounts.emptyPlan(why).Add(1)
	if why == "" {
		cache.NoteUnreadList(r.ctx, l1Key, gvr, ns)
		return
	}
	r.recordListEdge(id, l1Key, gvr, ns) // #603 PR-2: no call serves this edge, so it widens at commit
	r.log.Debug("dep.recorded",
		slog.String("subsystem", "cache"),
		slog.String("edge_type", "emptyFanSkeleton"),
		slog.String("read_gap", why),
		slog.String("gvr", gvr.String()),
		slog.String("ns", ns),
		slog.String("l1_key", l1Key),
	)
}

// refusedByRBACToo reports whether snowplow's own evaluation refuses the read the
// apiserver answered 403 on the requester's own dial. Then the refusal is one the
// key covers, like a refused list: a grant snowplow can see moves the class, and
// the next request resolves under another key. For a GET by name the target's edge
// could not even help a refresh: the background refresh asks this same evaluation
// before it dials (internal_dispatch.go, #677). For a list it is not so: where the
// informer does not answer, a refresh may dial. A right snowplow cannot see (a
// webhook authorizer) raises no event, so no edge brings it to the cell in time.
func refusedByRBACToo(ctx context.Context, call httpcall.RequestOptions) bool {
	allowed, decided := requesterMayRead(ctx, call) // not_installed.go
	return decided && !allowed
}

// ── snowplow_list_dependency_total ───────────────────────────────────────────

// Outcomes of the two cases, in emit order.
const (
	ListDependencyRefused     = "refused"      // a list refused to the requester: no edge
	ListDependencyEmptyPlan   = "empty_plan"   // no request sent, no read gap: no edge
	ListDependencyKeptForGaps = "kept_for_gap" // no request sent, a read gap: edge kept
)

type listDependencyCounters struct {
	refused, empty atomic.Uint64
	kept           [4]atomic.Uint64 // by ReadGaps
}

var listDependencyCounts listDependencyCounters

func (c *listDependencyCounters) emptyPlan(why string) *atomic.Uint64 {
	for i, g := range ReadGaps {
		if g == why {
			return &c.kept[i]
		}
	}
	return &c.empty
}

// ListDependencyCount is one {outcome, reason} cell; reason is a ReadGaps value
// for ListDependencyKeptForGaps and "none" otherwise.
type ListDependencyCount struct {
	Outcome, Reason string
	Count           uint64
}

// ListDependencySnapshot returns every cell, zeros included. expvar and OTLP both
// read it.
func ListDependencySnapshot() []ListDependencyCount {
	out := []ListDependencyCount{
		{ListDependencyRefused, "none", listDependencyCounts.refused.Load()},
		{ListDependencyEmptyPlan, "none", listDependencyCounts.empty.Load()},
	}
	for i, g := range ReadGaps {
		out = append(out, ListDependencyCount{ListDependencyKeptForGaps, g, listDependencyCounts.kept[i].Load()})
	}
	return out
}

// CFG-1: the same Disabled() gate as every other cache-side publisher here.
func init() {
	if cache.Disabled() {
		return
	}
	expvar.Publish("snowplow_list_dependency_total", expvar.Func(func() any {
		m := map[string]uint64{}
		for _, c := range ListDependencySnapshot() {
			k := c.Outcome
			if c.Outcome == ListDependencyKeptForGaps {
				k += "/" + c.Reason
			}
			m[k] = c.Count
		}
		return m
	}))
}
