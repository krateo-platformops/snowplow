// narrow.go — #603 PR-2 / #765 option B SHADOW, the record side.
//
// A RESTAction resolve records a LIST edge per inner GET (edge-3, resolve.go).
// This file decides what that edge's interest is: the item fields the resolved
// cell can observe (cache/deps_list_interest.go). The run only DECIDES
// (NarrowDecide); the key's scope applies the decisions at its terminal Put.
//
// The edge is narrowed (CommitListInterest; a union with any read set it
// already had) only when ALL of these hold:
//
//	(a) no stage of this resolve recorded an error, and it was not truncated:
//	    an error can put raw or partial data into the output, and a #681
//	    denial-only Put can store it;
//	(a') no call of this resolve, nor of a resolve nested in it, read an input
//	    the dependency graph does not cover (#603 step 2, "untracked_stage").
//	    The cell's output is then not a function of its tracked inputs, so
//	    "this event cannot change the cell" is false for EVERY edge of the
//	    resolve, not only the stage's own.
//
//	    TRACKED IS DEFINED BY COVERAGE, not by who dialled: a call is tracked
//	    iff it recorded a dependency edge (list, or exact by name) on a GVR with
//	    a registered informer, whose events therefore produce marks, and the
//	    stage targets this cluster (targetsOwnCluster, the #1017 provenance the
//	    informer dispatch itself requires). Then:
//	      - an informer-served read: tracked (its edge);
//	      - an apiserver fall-through GET of a watched GVR (internal REST
//	        config, or a live request's own clientconfig dial): tracked by the
//	        same edge, whoever dialled it. Its own edge still widens through
//	        (b), because the state it read may never have arrived as an event;
//	      - an in-process resolve:true of a direct RESTAction/widget path:
//	        tracked (an apiserver path with its own edge; the nested resolve's
//	        own calls are judged the same way, see below);
//	      - a call that produced a response and recorded no such edge: UNTRACKED.
//	        An external endpointRef (ClickHouse, sse-proxy, the blueprints
//	        endpoint, a read served from the shared external fetch of #1320),
//	        another cluster's endpoint, a bare group-discovery URL, a write verb,
//	        a path that names no apiserver resource, a GVR with no informer.
//	    The signal is the edge recorder (noteCoverage), the one place the edge
//	    is made. The ExternalTouchedSink is NOT used: it means "dialled outside
//	    the process" (also true of a live request's apiserver dial and of the
//	    requester-credential CR fetch), which is not "read something no mark
//	    covers".
//
//	    ONE SCOPE PER L1 KEY, ONE COMMIT PER KEY. A cell's output is a function
//	    of every resolve under its key (a widget's several apiRefs, each
//	    apiRef's RESTAction, a RESTAction nested in a stage) and of every edge
//	    that reaches the key by replay (a memo hit, a slice of the shared
//	    full-list cell). They share a cache.NarrowScope, installed where the key
//	    is established (cache.WithL1KeyContext), so no resolver kind can miss
//	    it. The scope COLLECTS the runs, the replayed edges (the producer's state
//	    is an input to the decision, never copied through) and the untracked
//	    fact. Until the key's terminal accepted Put every edge is pending, which
//	    reads as all: nothing is narrowed before the key's computation is
//	    complete. At the Put the scope decides all of them together, so an
//	    untracked read before, after or beside any other resolve of the key
//	    widens that resolve's edges in either order. A key that never reaches an
//	    accepted Put (an error, a declined or cancelled Put) narrows nothing.
//	    A RE-resolve of the key (a spec edit, a refresher pass, a concurrent
//	    /call) is the same rule: the scope that last recorded an edge OWNS it,
//	    recording resets a narrowed edge to pending, and only the owner's Put
//	    narrows it again; another computation's accepted Put leaves it pending.
//	    The cost is a few kept marks per refresh; it is sound by construction.
//	(b) every call of that stage on that edge was served from the informer
//	    (the "informer" dispatch) or from the informer-filled content cell
//	    ("apistage-content"). An apiserver fall-through may hold a state the
//	    informer never delivered as a transition (#603 E7, §2.4);
//	(c) jqinterest.Analyze on the RESTAction chain is not All, and does not
//	    read the whole item.
//
// Anything else WIDENS the edge to all, for good. Unknown is never narrowed.
//
// THE CHAIN CARRIES THE WIDGET'S OWN TEMPLATES (#1687). A widget cell's bytes
// are a function of its RESTAction's output AND of the widget's
// widgetDataTemplate / resourcesRefsTemplate jq, and that jq can read an input
// no edge covers (the clock: `now`; any builtin that is not a function of its
// input). widgets.Resolve registers the templates it renders on the key's
// NarrowScope (cache.RegisterNarrowWidget, from the same accessors the
// resolver renders from), and NarrowDecide analyses the chain WITH each of
// them (jqinterest.Chain.Widget): an unprovable construct widens every edge of
// the key, a widget that reads fields of the RESTAction output narrows by what
// it reads. A scope with no widget is a RESTAction cell (Widget == nil). A
// nested resolve:true widget shares its parent's key, so a scope holds every
// widget rendered under it and an edge keeps the union of the analyses
// (widened as soon as one is).
//
// spec.filter comes from ResolveOptions.SpecFilter; a caller that does not
// pass it gets the analysis of the whole dict, which is a sound
// over-approximation (the real output is a function of the dict).
//
// Shadow only: nothing here changes what is recorded in the forward index,
// what an event marks, or what is served.
package api

import (
	"encoding/json"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/cache/jqinterest"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type narrowEdgeKey struct {
	stage string
	dk    cache.DepKey
}

type narrowEdgeStat struct {
	recorded int
	served   int
}

// narrowRun is the per-resolve record of the list edges this resolve recorded
// under its L1 key, and how their calls were served.
type narrowRun struct {
	l1Key string
	mu    sync.Mutex
	edges map[narrowEdgeKey]*narrowEdgeStat
	// rights: what the userAccessFilter did with the calls behind an edge (narrow_rights.go).
	rights map[narrowEdgeKey]rightsStat
	dirty  atomic.Bool
	// unexplained: failed calls that keep the marks of the part; discovery: reads of what is
	// installed that were not answered from what snowplow watches (narrow_rights.go).
	unexplained, discovery atomic.Int64
	// scope is the L1 key's, shared by every resolve under it (cache.NarrowScope).
	scope *cache.NarrowScope
	run   *resolveRun
	// covered: the GVRs of this run's calls that recorded an edge. Checked
	// against the informer registry at commit, when lazy registration is done.
	covered map[schema.GroupVersionResource]struct{}
}

// newNarrowRun returns nil (plain recording) when there is nothing to narrow:
// cache off, shadow off, an inert resolve, or no L1 key on the ctx.
func newNarrowRun(r *resolveRun) *narrowRun {
	if cache.Disabled() || !cache.ListNarrowShadowOn() || cache.Inert(r.ctx) {
		return nil
	}
	l1Key := cache.L1KeyFromContext(r.ctx)
	if l1Key == "" {
		return nil
	}
	n := &narrowRun{l1Key: l1Key, run: r, edges: map[narrowEdgeKey]*narrowEdgeStat{},
		covered: map[schema.GroupVersionResource]struct{}{}}
	// The scope WithL1KeyContext installed; a ctx that carries none for this key
	// (a test building one by hand) gets a private scope.
	n.scope = cache.NarrowScopeFromContext(r.ctx, l1Key)
	if n.scope == nil {
		n.scope = cache.NewNarrowScope(l1Key)
	}
	n.scope.Register(n)
	return n
}

// recordListEdge is the edge-3 list record: narrowable when this resolve owns
// the key, plain otherwise (identical forward edge either way).
func (r *resolveRun) recordListEdge(stage, l1Key string, gvr schema.GroupVersionResource, ns string) {
	n := r.narrow
	if n == nil || l1Key != n.l1Key {
		cache.Deps().RecordList(r.ctx, l1Key, gvr, ns)
		return
	}
	cache.Deps().RecordListNarrowable(r.ctx, l1Key, gvr, ns)
	k := narrowEdgeKey{stage: stage, dk: cache.DepKey{GVR: gvr, Namespace: ns, Name: "*"}}
	n.mu.Lock()
	st := n.edges[k]
	if st == nil {
		st = &narrowEdgeStat{}
		n.edges[k] = st
	}
	st.recorded++
	n.mu.Unlock()
}

// noteNarrowServed records that one call of stage was served from the
// informer (directly or through the informer-filled content cell) and fed
// without error.
func (r *resolveRun) noteNarrowServed(stage, path string) {
	n := r.narrow
	if n == nil {
		return
	}
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(path)
	if !ok || name != "" {
		return
	}
	k := narrowEdgeKey{stage: stage, dk: cache.DepKey{GVR: gvr, Namespace: ns, Name: "*"}}
	n.mu.Lock()
	if st := n.edges[k]; st != nil {
		st.served++
	}
	n.mu.Unlock()
}

// taintNarrow marks the resolve as not clean: every edge it recorded widens.
func (r *resolveRun) taintNarrow() {
	if r.narrow != nil {
		r.narrow.dirty.Store(true)
		r.narrow.unexplained.Add(1)
	}
}

// noteCoverage is called by the edge recorder for every call of a stage: gvr
// is the call's edge, covered says the call recorded one and the stage targets
// this cluster. A call with no edge makes the whole scope untracked now; one
// with an edge is checked against the informer registry at commit.
func (r *resolveRun) noteCoverage(gvr schema.GroupVersionResource, covered bool) {
	n := r.narrow
	if n == nil {
		return
	}
	if !covered {
		n.scope.MarkUntracked()
		return
	}
	n.mu.Lock()
	n.covered[gvr] = struct{}{}
	n.mu.Unlock()
}

// NarrowRegistryMissing implements cache.NarrowRunner: a GVR this run read an
// edge on has no informer, so no event of it will ever produce a mark.
func (n *narrowRun) NarrowRegistryMissing() bool {
	rw := cache.Global()
	n.mu.Lock()
	defer n.mu.Unlock()
	for gvr := range n.covered {
		if !rw.IsRegistered(gvr) {
			return true
		}
	}
	return false
}

// NarrowDecide implements cache.NarrowRunner: this run's verdict for each of its
// list edges. Pure; the scope applies it at the key's terminal Put.
func (n *narrowRun) NarrowDecide(untracked bool) []cache.NarrowDecision {
	r := n.run
	n.mu.Lock()
	edges := make(map[narrowEdgeKey]narrowEdgeStat, len(n.edges))
	rights := make(map[narrowEdgeKey]cache.RightsVerdict, len(n.edges))
	for k, v := range n.edges {
		edges[k] = *v
		rights[k] = n.rights[k].verdict(v.recorded)
	}
	n.mu.Unlock()
	if len(edges) == 0 {
		return nil
	}
	dirty := n.dirty.Load()
	out := make([]cache.NarrowDecision, 0, len(edges))
	widen := func(k narrowEdgeKey, why string) {
		out = append(out, cache.NarrowDecision{DK: k.dk, Why: why, Rights: rights[k]})
	}
	var ra *jqinterest.RESTAction
	for k, st := range edges {
		if dirty {
			widen(k, cache.CommitWhyStageError)
			continue
		}
		if untracked {
			widen(k, cache.CommitWhyUntrackedStage)
			continue
		}
		if st.recorded == 0 || st.served != st.recorded {
			widen(k, cache.CommitWhyNotInformer)
			continue
		}
		if ra == nil {
			ra = narrowChainRA(r.opts.Items, r.opts.SpecFilter)
		}
		in := analyzeNarrowWidgets(ra, n.scope.Widgets(), k.stage)
		switch {
		case in.All:
			widen(k, cache.CommitWhyOfAnalysis(in.Why))
		case in.ReadsEverything():
			widen(k, cache.CommitWhyReadsWholeItem)
		default:
			out = append(out, cache.NarrowDecision{DK: k.dk, Narrow: true, Reads: in.Reads, Rights: rights[k]})
		}
	}
	return out
}

// narrowChainRA maps the RESTAction spec onto the analyzer's chain model.
func narrowChainRA(items []*templates.API, specFilter *string) *jqinterest.RESTAction {
	ra := &jqinterest.RESTAction{Filter: specFilter}
	for _, a := range items {
		if a == nil {
			continue
		}
		st := jqinterest.Stage{
			Name:    a.Name,
			Path:    a.Path,
			Payload: ptr.Deref(a.Payload, ""),
			Headers: append([]string(nil), a.Headers...),
			Filter:  a.Filter,
		}
		if a.DependsOn != nil {
			st.DependsOn = a.DependsOn.Name
			st.Iterator = ptr.Deref(a.DependsOn.Iterator, "")
		}
		if q := a.Access; q != nil {
			st.Access = []string{q.Verb, q.Group, q.Resource, q.Namespace, q.Name}
		}
		if u := a.UserAccessFilter; u != nil {
			st.UAF = &jqinterest.UAF{
				NamespaceFrom:    u.NamespaceFrom,
				NameFrom:         u.NameFrom,
				NameSpecificVerb: rbac.IsNameSpecificVerb(u.Verb),
				ResourcesFrom:    u.ResourcesFrom,
			}
		}
		ra.Stages = append(ra.Stages, st)
	}
	return ra
}

// The analysis is pure and deterministic in (chain, tracked stage): memoise it
// by the JSON of both. Bounded: past narrowMemoMax entries a miss is computed
// and not stored.
const narrowMemoMax = 4096

var (
	narrowMemo  sync.Map // string -> jqinterest.Interest
	narrowMemoN atomic.Int64
)

// sourcePaginationRead is the one ds read widgets.Resolve makes outside the
// templates: cache.SourcePagination(ds) takes slice.continue and slice.cursor
// of the data source into the resourcesRefs slice. It is part of the widget's
// reads, so a source that derives them from the list keeps its marks.
const sourcePaginationRead = "${ [.slice.continue, .slice.cursor] }"

// NarrowWidget maps the templates a widget renders onto the analyzer's model.
// widgets.Resolve calls it with the exact values it renders (the accessors'
// results), so the analysed templates are the rendered ones.
func NarrowWidget(wdt []templates.WidgetDataTemplate, rrt []templates.ResourceRefTemplate) *jqinterest.Widget {
	w := &jqinterest.Widget{DataTemplates: []string{sourcePaginationRead}}
	for _, t := range wdt {
		w.DataTemplates = append(w.DataTemplates, t.Expression)
	}
	for _, t := range rrt {
		w.ResourcesRefs = append(w.ResourcesRefs, jqinterest.ResourcesRef{
			Iterator: ptr.Deref(t.Iterator, ""),
			Fields: []string{t.Template.ID, t.Template.APIVersion, t.Template.Name,
				t.Template.Namespace, t.Template.Resource},
		})
	}
	return w
}

// analyzeNarrowWidgets is the edge's interest for a cell holding widgets: the
// union of the analyses of the chain with each widget, All as soon as one is.
// No widget is the RESTAction cell's analysis.
func analyzeNarrowWidgets(ra *jqinterest.RESTAction, ws []*jqinterest.Widget, tracked string) jqinterest.Interest {
	if len(ws) == 0 {
		return analyzeNarrow(ra, nil, tracked)
	}
	var out jqinterest.Interest
	for _, w := range ws {
		in := analyzeNarrow(ra, w, tracked)
		if in.All || in.ReadsEverything() {
			return in
		}
		for _, rd := range in.Reads {
			dup := false
			for _, have := range out.Reads {
				if reflect.DeepEqual(have, rd) {
					dup = true
					break
				}
			}
			if !dup {
				out.Reads = append(out.Reads, rd)
			}
		}
	}
	return out
}

func analyzeNarrow(ra *jqinterest.RESTAction, w *jqinterest.Widget, tracked string) jqinterest.Interest {
	b, err := json.Marshal(struct {
		RA      *jqinterest.RESTAction
		Widget  *jqinterest.Widget
		Tracked string
	}{ra, w, tracked})
	if err != nil {
		return jqinterest.Interest{All: true, Why: "parse: unmarshalable chain"}
	}
	key := string(b)
	if v, ok := narrowMemo.Load(key); ok {
		return v.(jqinterest.Interest)
	}
	in := jqinterest.Analyze(jqinterest.Chain{RA: *ra, Tracked: tracked, Widget: w}, jqsupport.ModuleLoader())
	if narrowMemoN.Load() < narrowMemoMax {
		if _, loaded := narrowMemo.LoadOrStore(key, in); !loaded {
			narrowMemoN.Add(1)
		}
	}
	return in
}
