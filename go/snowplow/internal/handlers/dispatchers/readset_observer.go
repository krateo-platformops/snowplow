package dispatchers

// readset_observer.go — #1759: the read-set observer.
//
// WHAT IT IS. A hook a program registers to learn the dependency coordinates one top-level customer
// /call read, at ANY response status. Production never registers one: the hook is nil, the
// response writer is not wrapped, and every site is a single atomic load and a return
// (TestReadSetObserver_NilObserverChangesNothing). The sandbox's js main registers one that the
// fake apiserver turns into `snowplow.read` event lines, so the sandbox capture learns which reads
// snowplow answered from its informer without an apiserver GET (#1668).
//
// It is NOT the served-objects observer (served_observer.go, #1735), whose population and
// semantics are unchanged: that one fires only for a 2xx body and drops list edges, because a
// scripted status write arms on an object the visitor was shown. This one differs on both counts:
//
//   - it fires for a call of ANY status, 2xx and non-2xx alike (a RESTAction whose stage failed and
//     answered 4xx/5xx still read what it read), and
//   - it delivers exact edges AND list edges (cache.DepKey name "*": a list read names no object).
//
// WHEN IT IS CALLED. For exactly the population customerServe counts (isTopLevelCustomerCall): the
// notification is made when the call's dispatch ends (customerServe.end), so a refresher refill, a
// seed, a prewarm walk, a demand revalidation, an export page, a stale re-run and a nested
// self-loopback never reach it. Not for a dry run (cache.Inert: it records nothing). It is called
// once per call, with the call's edges, and not at all for a call that recorded none.
//
// REFUSED CALLS. A call refused before its resolve (a bad request, a CR that could not be read, an
// RBAC denial) has no dependency record: its dispatch returns before a record exists, so it
// notifies nothing. (The #1116 reserved-extras 400 is answered once the resolve context exists, and
// that context's record holds only the dispatched CR's own coordinate, pre-declared at its creation;
// it is delivered like any other, at its status.)
//
// WHERE THE EDGES COME FROM, as for the served observer (served_observer.go): a call that ran a
// resolve reads that resolve's own dep-gen sink (cache.DepGenDepsFromContext), which every stage
// read fills once it is answered, before the cap check and whether or not the Put is declined, so
// continueOnError stages, informer-absence 404s and a failing stage are all in it. NOT in it, since
// #1883: a list snowplow refused to the requester, and the target of a stage whose iterator yielded
// nothing (restactions/api/read_edges.go): neither was read, and neither is a dependency. A call served a
// RESIDENT cell (a fresh or stale hit) reads the tracker, cache.Deps().EdgesUnder(key).
//
// WHAT IT RECEIVES: the edges' coordinates (group, version, resource, namespace, name), the call's
// own target (group, resource, namespace, name of the RESTAction or widget) and the HTTP status.
// No identity (no user, group or token), no key, no body, no path, no message.
//
// IDENTITY-NAMED COORDINATES. A stage may read a Secret whose name embeds identity
// (`<user>-clientconfig[-stepup]`, `delegated-<sha256>`): its edge is recorded like any other
// (resolve.go's innerCall site records every parsed GET path). Every namespace and name is passed
// through redact's rule (scrubCoordinate: redact.ErrorText, #1192) before the notification is
// queued, and a name it changes is replaced by redact.Redacted; the observer never holds the raw one.
//
// IT NEVER BLOCKS THE SERVE: the hand-off is the shared bounded queue (observer_worker.go).

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// ReadSetCall is the call a read set belongs to: the RESTAction or widget the customer called and
// the HTTP status snowplow answered with. Coordinates and a number only.
type ReadSetCall struct {
	Group, Resource, Namespace, Name string
	Status                           int
}

// ReadSetObserver receives the dependency coordinates one top-level customer call read: exact edges
// and list edges (Name "*"), without duplicates. It must not retain the slice. See the file comment.
type ReadSetObserver func(call ReadSetCall, edges []cache.DepKey)

// readSetQueueCap bounds the notifications waiting for the worker: one per call.
const readSetQueueCap = 256

type readSetNote struct {
	call  ReadSetCall
	edges []cache.DepKey
}

var (
	// readSetObserver is nil in production. SetReadSetObserver is its only writer.
	readSetObserver atomic.Pointer[observerWorker[readSetNote]]
	readSetSetMu    sync.Mutex
)

// SetReadSetObserver registers fn as the read-set observer, replacing any earlier one; nil removes
// it. Call it at program start, before the server takes requests (the sandbox's js main does;
// nothing in the server build does). It returns an error, and registers nothing, when the
// observer could never be told anything (ReadSetObserverAvailable).
func SetReadSetObserver(fn ReadSetObserver) error {
	readSetSetMu.Lock()
	defer readSetSetMu.Unlock()
	var next *observerWorker[readSetNote]
	if fn != nil {
		if err := ReadSetObserverAvailable(); err != nil {
			return err
		}
		next = startObserverWorker("read-set", "readset_observer", readSetQueueCap, func(n readSetNote) { fn(n.call, n.edges) })
	}
	replaceObserverWorker(&readSetObserver, next)
	return nil
}

// ReadSetObserverAvailable returns nil when a read-set observer can ever be told something, and
// otherwise why not: with the resolved-output cache off no key is minted and no dependency edge is
// recorded.
func ReadSetObserverAvailable() error {
	if !cache.ResolvedCacheEnabled() {
		return errReadSetCacheOff
	}
	return nil
}

var errReadSetCacheOff = errors.New("the read-set observer reads dependency edges, and none is recorded while CACHE_ENABLED or RESOLVED_CACHE_ENABLED is off")

// readStatusWriter records the status a handler wrote. It intercepts WriteHeader and nothing else:
// the body goes through the embedded writer's own Write, untouched and unseen. A status of 0 at the
// end of the dispatch means no WriteHeader was called, and net/http then answers 200 (an implicit
// header on the first Write, or an empty 200), so notifyReadSet reads 0 as 200.
type readStatusWriter struct {
	http.ResponseWriter
	status int
}

func (w *readStatusWriter) WriteHeader(code int) {
	if w.status == 0 {
		w.status = code
	}
	w.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *readStatusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// observeStatus returns the writer a handler must write through. With no observer, or on a call
// that is not counted, it is wri itself: nothing is wrapped and nothing moves.
func (s *customerServe) observeStatus(wri http.ResponseWriter) http.ResponseWriter {
	if !s.counted || readSetObserver.Load() == nil {
		return wri
	}
	s.statusW = &readStatusWriter{ResponseWriter: wri}
	return s.statusW
}

// readTarget records the call's own target, once the dispatched CR is known.
func (s *customerServe) readTarget(gvr schema.GroupVersionResource, ns, name string) {
	s.target = ReadSetCall{Group: gvr.Group, Resource: gvr.Resource, Namespace: ns, Name: name}
}

// readResolve records the context of the live resolve the call runs, whose dep-gen sink is what the
// resolve read.
func (s *customerServe) readResolve(ctx context.Context) { s.resolveCtx = ctx }

// readCell records the key of the resident cell the call is served.
func (s *customerServe) readCell(key string) { s.cellKey = key }

// notifyReadSet is called once, when the dispatch ends (customerServe.end).
func (s *customerServe) notifyReadSet() {
	st := readSetObserver.Load()
	if st == nil || !s.counted || cache.Inert(s.ctx) {
		return
	}
	var edges []cache.DepKey
	switch {
	case s.resolveCtx != nil:
		edges, _, _ = cache.DepGenDepsFromContext(s.resolveCtx)
	case s.cellKey != "":
		edges = cache.Deps().EdgesUnder(s.cellKey)
	}
	edges = dedupeEdges(edges)
	if len(edges) == 0 {
		return
	}
	edges = scrubEdges(edges)
	call := s.target
	call.Namespace, call.Name = scrubCoordinate(call.Namespace), scrubCoordinate(call.Name)
	call.Status = http.StatusOK // net/http answers 200 to a handler that wrote nothing
	if s.statusW != nil && s.statusW.status != 0 {
		call.Status = s.statusW.status
	}
	st.notify(s.ctx, readSetNote{call: call, edges: edges})
}

// scrubCoordinate applies redact's identity rule (#1192) to a namespace or name before it leaves
// the dispatcher: a stage may read a Secret whose name embeds a tenant's username
// (`<user>-clientconfig[-stepup]`) or a delegated credential Secret (`delegated-<sha256>`), and the
// edge of that read is recorded like any other. redact.ErrorText is the one rule for such names (it
// reads a quoted name, as an apiserver error quotes it); the name is replaced by redact.Redacted
// when the rule changes it. No second pattern lives here.
func scrubCoordinate(s string) string {
	if s == "" || s == "*" {
		return s
	}
	quoted := `"` + s + `"`
	if redact.ErrorText(quoted) != quoted {
		return redact.Redacted
	}
	return s
}

// scrubEdges returns edges with every namespace and name passed through scrubCoordinate. The
// slice is a fresh copy (DepGenDepsFromContext and EdgesUnder return copies), so it is edited in
// place; two identity names collapse to one redacted edge, so duplicates are dropped again.
func scrubEdges(edges []cache.DepKey) []cache.DepKey {
	for i := range edges {
		edges[i].Namespace = scrubCoordinate(edges[i].Namespace)
		edges[i].Name = scrubCoordinate(edges[i].Name)
	}
	return dedupeEdges(edges)
}

// dedupeEdges drops repeated coordinates, keeping the order of first sight.
func dedupeEdges(edges []cache.DepKey) []cache.DepKey {
	if len(edges) < 2 {
		return edges
	}
	seen := make(map[cache.DepKey]struct{}, len(edges))
	out := edges[:0:0]
	for _, e := range edges {
		if _, dup := seen[e]; dup {
			continue
		}
		seen[e] = struct{}{}
		out = append(out, e)
	}
	return out
}
