// narrow.go — #603 PR-2 / #765 option B SHADOW, the record side.
//
// A RESTAction resolve records a LIST edge per inner GET (edge-3, resolve.go).
// This file decides, once the resolve is done, what that edge's interest is:
// the item fields the resolved cell can observe (cache/deps_list_interest.go).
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
//	    ONE SCOPE PER L1 KEY, whatever resolves under it. A cell's output is a
//	    function of every resolve under its key: a widget's several apiRefs,
//	    each apiRef's RESTAction, a RESTAction nested in a stage. They share a
//	    cache.NarrowScope, installed where the key is established
//	    (cache.WithL1KeyContext), so no resolver kind can miss it. An untracked
//	    read anywhere under the key marks the scope; the mark is monotone, so it
//	    needs no "finish" hook: it widens every edge the registered runs have
//	    recorded, committed or not, and a run that commits later reads the mark
//	    and widens its own. An untracked read before, after or beside another
//	    resolve of the key therefore widens that resolve's edges too, in either
//	    order.
//	(b) every call of that stage on that edge was served from the informer
//	    (the "informer" dispatch) or from the informer-filled content cell
//	    ("apistage-content"). An apiserver fall-through may hold a state the
//	    informer never delivered as a transition (#603 E7, §2.4);
//	(c) jqinterest.Analyze on the RESTAction chain is not All, and does not
//	    read the whole item.
//
// Anything else WIDENS the edge to all, for good. Unknown is never narrowed.
//
// THE CHAIN IS THE RESTACTION'S ONLY (Widget == nil), even when the cell is a
// widget whose resolve runs this RESTAction in-process. That is sound: a
// widget's output is a function of its RESTAction's output and of cell
// constants (extras and slice are in its key), so a list change that leaves
// the RESTAction's output unchanged leaves the widget's unchanged. It is less
// precise than analysing the widget templates too, which is a follow-up.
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
	dirty atomic.Bool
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
	n.scope.Register(n.widenAll)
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

// widenAll widens every edge this run recorded: the scope became untracked.
func (n *narrowRun) widenAll() {
	if cache.Inert(n.run.ctx) { // #443 — a dry-run resolve changes no shared state
		return
	}
	n.mu.Lock()
	dks := make([]cache.DepKey, 0, len(n.edges))
	for k := range n.edges {
		dks = append(dks, k.dk)
	}
	n.mu.Unlock()
	for _, dk := range dks {
		cache.Deps().WidenListInterest(n.l1Key, dk, cache.CommitWhyUntrackedStage)
	}
}

// checkRegistry marks the scope untracked when a GVR this run read an edge on
// has no informer: no event of it will ever produce a mark.
func (n *narrowRun) checkRegistry() {
	rw := cache.Global()
	n.mu.Lock()
	missing := false
	for gvr := range n.covered {
		if !rw.IsRegistered(gvr) {
			missing = true
			break
		}
	}
	n.mu.Unlock()
	if missing {
		n.scope.MarkUntracked()
	}
}

// commitNarrow settles every edge this resolve recorded (see the file doc). It
// runs when THIS resolve finishes; a resolve of the same key that finishes
// earlier or later is reconciled through the scope (cache.NarrowScope), so the
// order does not matter.
func (r *resolveRun) commitNarrow() {
	n := r.narrow
	// #443 — an inert (dry-run) resolve records no edge (newNarrowRun already
	// returns nil for it); checked here too, where the side effects are.
	if n == nil || cache.Inert(r.ctx) {
		return
	}
	n.checkRegistry()
	n.commitNarrow(n.scope.Untracked())
}

// commitNarrow settles this run's edges.
func (n *narrowRun) commitNarrow(untracked bool) {
	r := n.run
	n.mu.Lock()
	edges := make(map[narrowEdgeKey]narrowEdgeStat, len(n.edges))
	for k, v := range n.edges {
		edges[k] = *v
	}
	n.mu.Unlock()
	if len(edges) == 0 {
		return
	}
	deps := cache.Deps()
	dirty := n.dirty.Load()
	var ra *jqinterest.RESTAction
	for k, st := range edges {
		if dirty {
			deps.WidenListInterest(n.l1Key, k.dk, cache.CommitWhyStageError)
			continue
		}
		if untracked {
			deps.WidenListInterest(n.l1Key, k.dk, cache.CommitWhyUntrackedStage)
			continue
		}
		if st.recorded == 0 || st.served != st.recorded {
			deps.WidenListInterest(n.l1Key, k.dk, cache.CommitWhyNotInformer)
			continue
		}
		if ra == nil {
			ra = narrowChainRA(r.opts.Items, r.opts.SpecFilter)
		}
		in := analyzeNarrow(ra, k.stage)
		switch {
		case in.All:
			deps.WidenListInterest(n.l1Key, k.dk, cache.CommitWhyOfAnalysis(in.Why))
		case in.ReadsEverything():
			deps.WidenListInterest(n.l1Key, k.dk, cache.CommitWhyReadsWholeItem)
		default:
			deps.CommitListInterest(n.l1Key, k.dk, in.Reads)
		}
	}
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

func analyzeNarrow(ra *jqinterest.RESTAction, tracked string) jqinterest.Interest {
	b, err := json.Marshal(struct {
		RA      *jqinterest.RESTAction
		Tracked string
	}{ra, tracked})
	if err != nil {
		return jqinterest.Interest{All: true, Why: "parse: unmarshalable chain"}
	}
	key := string(b)
	if v, ok := narrowMemo.Load(key); ok {
		return v.(jqinterest.Interest)
	}
	in := jqinterest.Analyze(jqinterest.Chain{RA: *ra, Tracked: tracked}, jqsupport.ModuleLoader())
	if narrowMemoN.Load() < narrowMemoMax {
		if _, loaded := narrowMemo.LoadOrStore(key, in); !loaded {
			narrowMemoN.Add(1)
		}
	}
	return in
}
