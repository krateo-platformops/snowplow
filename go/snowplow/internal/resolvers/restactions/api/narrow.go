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
//	    NESTED RESOLVES share the outer L1 key, so they share one narrowScope:
//	    the untracked flag and the list of runs. A nested run does not commit;
//	    the OUTERMOST resolve of the key commits every run once, when it
//	    finishes, reading the flag as it then stands. An untracked read
//	    before or after a nested resolve is therefore seen by both.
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
	"context"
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
	// scope is shared with every resolve nested under the same L1 key;
	// owner is true for the outermost one, which commits for all of them.
	scope *narrowScope
	owner bool
	run   *resolveRun
	// covered: the GVRs of this run's calls that recorded an edge. Checked
	// against the informer registry at commit, when lazy registration is done.
	covered map[schema.GroupVersionResource]struct{}
}

// narrowScope is the per-L1-key state of one outermost resolve and everything
// nested under it (see (a')).
type narrowScope struct {
	l1Key     string
	mu        sync.Mutex
	runs      []*narrowRun
	untracked atomic.Bool
}

type narrowScopeCtxKey struct{}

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
	if sc, _ := r.ctx.Value(narrowScopeCtxKey{}).(*narrowScope); sc != nil && sc.l1Key == l1Key {
		n.scope = sc
	} else {
		n.scope = &narrowScope{l1Key: l1Key}
		n.owner = true
		r.ctx = context.WithValue(r.ctx, narrowScopeCtxKey{}, n.scope)
	}
	n.scope.mu.Lock()
	n.scope.runs = append(n.scope.runs, n)
	n.scope.mu.Unlock()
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
		n.scope.untracked.Store(true)
		return
	}
	n.mu.Lock()
	n.covered[gvr] = struct{}{}
	n.mu.Unlock()
}

// untrackedScope reports whether any call of any run of the scope was not
// covered. Called once, by the outermost resolve, after every run finished.
func (sc *narrowScope) untrackedScope() bool {
	if sc.untracked.Load() {
		return true
	}
	rw := cache.Global()
	sc.mu.Lock()
	runs := append([]*narrowRun(nil), sc.runs...)
	sc.mu.Unlock()
	for _, n := range runs {
		n.mu.Lock()
		for gvr := range n.covered {
			if !rw.IsRegistered(gvr) {
				n.mu.Unlock()
				return true
			}
		}
		n.mu.Unlock()
	}
	return false
}

// commitNarrow settles every edge this resolve, and the resolves nested under
// it, recorded (see the file doc). A nested resolve defers to the outermost.
func (r *resolveRun) commitNarrow() {
	n := r.narrow
	// #443 — an inert (dry-run) resolve records no edge (newNarrowRun already
	// returns nil for it); checked here too, where the side effects are.
	if n == nil || cache.Inert(r.ctx) || !n.owner {
		return
	}
	untracked := n.scope.untrackedScope()
	n.scope.mu.Lock()
	runs := append([]*narrowRun(nil), n.scope.runs...)
	n.scope.mu.Unlock()
	for _, run := range runs {
		run.commitNarrow(untracked)
	}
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
