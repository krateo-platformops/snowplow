// marks_by_rights.go — whose stored parts does the change of an object not concern?
//
// THE QUESTION. A stored part (one L1 key) of a person who may not see an object is
// marked when that object changes, because the part read the list the object is in. If a
// userAccessFilter dropped the object from every one of those reads, the part's bytes
// cannot depend on it, and the refresh gives the same bytes again. Such a mark could be
// left out.
//
// WHAT IS DONE: ONLY COUNTING. For every mark of an object event this file finds either
// "leave_out" or the FIRST reason to make the mark. In doubt the mark counts as one to
// make. EVERY mark is made, whatever this file says; marks_check.go looks at what came of
// the ones that could be left out. The answer holds for one event and is never kept: the
// next event asks again, on the rights of then.
//
// WHEN A MARK COULD BE LEFT OUT. All of these must hold:
//
//  1. every read of the list under the key went through a filter that finished:
//     all stages, all resolves under the key, and all edges that came by replay
//     (the replay carries the producer's filters). One read without a filter
//     decides for the mark. A call with a query counts only if the query asks each
//     object for itself, as a selector does. A page (limit, continue) is no such
//     read: an object nobody sees moves the ones behind it to the next page;
//  2. the filter takes the namespace and the name of an object from
//     .metadata.namespace and .metadata.name, which never change. So the answer
//     is the same for the old and the new state, for a creation and a deletion;
//  3. the identity the part is stored for still has the RBAC class of the key,
//     and the RBAC snapshot is complete and the same one before and after. A right
//     that comes or goes moves the class, and a class never comes back (its sub-gen
//     only grows), so a part whose mark was left out would not be read with other rights;
//  4. the answer is "no" for every resource of every filter. An error is no "no".
//
// A part whose jq reads the clock changes although nothing it depends on did. Any mark
// renews it as well; such marks have their own reason. The same holds for a part that
// read something no event covers ("untracked_stage"): that reason is looked at LAST, so its
// number is what this reason alone costs.
//
// A CALL THAT FAILED does not keep the mark by itself (api/narrow_rights.go says which
// ones do). Neither does a document of what is installed, nor a type that is not
// installed, when snowplow answered from what it watches: the part then depends on the
// objects behind it.
//
// The counts are in marks_by_rights_expvar.go.
package cache

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unique"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// RightsReason is what one mark is counted as.
type RightsReason uint8

const (
	// RightsPlain: a read of the list nobody accounted for (a content cell's own
	// read, a dependency of a widget's targets). The zero value: unknown is kept.
	RightsPlain RightsReason = iota
	RightsLeaveOut
	RightsExact        // the part depends on the object by name
	RightsIdentityFree // the part is shared by everybody
	RightsNoIdentity   // nothing is stored under the key now, so it is nobody's part yet (or any more)
	RightsTypeEvent    // the event changed what is installed, too
	RightsDegraded     // the object's state is not known
	RightsNoTransition // the event says that something changed, not what: a repair, not a change that was watched
	RightsPending      // the part is being computed, or its computation did not store it
	RightsUnfiltered   // a read of the list without a userAccessFilter
	RightsOtherField   // the filter takes namespace or name from another field
	RightsFilterCut    // a filter did not finish, or asked for nothing that can be asked again
	RightsQuery        // the call's query is none that asks each object for itself (limit, continue, unknown)
	RightsClock        // the part's jq reads the clock
	RightsSnapshot     // the RBAC snapshot is incomplete, or changed meanwhile
	RightsClassMoved   // the identity is not in the key's class any more
	RightsNoAnswer     // the question failed
	RightsAllowed      // the identity may see the object
	RightsAwaited      // everything else says leave out, but somebody waits for the next refresh of the part
	RightsStageError   // the same, but a call failed and not from the rights or a watched absence
	RightsUntracked    // everything else says leave out, but the part read something no event covers
	rightsReasonCount
)

var rightsReasonNames = [rightsReasonCount]string{"plain_record", "leave_out", "exact", "identity_free", "no_identity",
	"type_event", "degraded", "no_transition", "pending", "unfiltered", "other_field", "filter_cut", "query", "clock", "snapshot", "class_moved",
	"no_answer", "allowed", "awaited", "stage_error", "untracked_stage"}

func (r RightsReason) String() string {
	if r < rightsReasonCount {
		return rightsReasonNames[r]
	}
	return "unknown"
}

// RightsFilter is what one userAccessFilter asks about an object: may the identity
// do Verb on the object's namespace (and name) for ANY of Resources of Group.
type RightsFilter struct {
	Verb, Group string
	Resources   []string
}

// rightsFilters is a set of filters as one word, "verb|group|resource,resource;…": equal
// sets are one handle, and a set nobody holds any more is gone. The zero value is none.
type rightsFilters = unique.Handle[string]

const rightsFilterMarks = "|,;"

func rightsFilterWord(f RightsFilter) string {
	return f.Verb + "|" + f.Group + "|" + strings.Join(f.Resources, ",")
}

// rightsFiltersOf are the filters of a word.
func rightsFiltersOf(word string) []RightsFilter {
	var out []RightsFilter
	for one := range strings.SplitSeq(word, ";") {
		verb, rest, _ := strings.Cut(one, "|")
		group, resources, _ := strings.Cut(rest, "|")
		out = append(out, RightsFilter{Verb: verb, Group: group, Resources: strings.Split(resources, ",")})
	}
	return out
}

// RightsPart is what holds for the whole part, not for one of its lists.
type RightsPart struct {
	Clock     bool // its jq reads the clock
	Failed    bool // a call failed, and not from the rights of the identity or a watched absence
	Unwatched bool // it read something no event covers
}

func (p RightsPart) or(o RightsPart) RightsPart {
	return RightsPart{Clock: p.Clock || o.Clock, Failed: p.Failed || o.Failed, Unwatched: p.Unwatched || o.Unwatched}
}

// RightsVerdict says how the reads behind one list edge were filtered. The zero
// value is "not known" and keeps every mark.
type RightsVerdict struct {
	filters rightsFilters // zero: why says what stands against it
	why     RightsReason
	part    RightsPart
}

func (v RightsVerdict) filtered() bool { return v.filters != rightsFilters{} }

// RightsFiltered is the verdict of a read that went through f to its end. A filter that
// asked for nothing, or for a name this file could not write down, keeps every mark.
func RightsFiltered(f RightsFilter) RightsVerdict {
	resources := slices.Clone(f.Resources)
	slices.Sort(resources)
	f.Resources = slices.Compact(resources)
	if len(f.Resources) == 0 || strings.ContainsAny(f.Verb+f.Group+strings.Join(f.Resources, ""), rightsFilterMarks) {
		return RightsKept(RightsFilterCut)
	}
	return RightsVerdict{filters: unique.Make(rightsFilterWord(f))}
}

// RightsKept is the verdict of a read that keeps every mark.
func RightsKept(why RightsReason) RightsVerdict { return RightsVerdict{why: why} }

// And is the verdict of two reads of one list: a mark can be left out only if both
// say so, and both filters are asked.
func (v RightsVerdict) And(o RightsVerdict) RightsVerdict {
	out := RightsVerdict{part: v.part.or(o.part)}
	switch {
	case !v.filtered():
		out.why = v.why
	case !o.filtered():
		out.why = o.why
	case v.filters == o.filters:
		out.filters = v.filters
	default:
		words := append(strings.Split(v.filters.Value(), ";"), strings.Split(o.filters.Value(), ";")...)
		slices.Sort(words)
		out.filters = unique.Make(strings.Join(slices.Compact(words), ";"))
	}
	return out
}

// --- the record side ------------------------------------------------------------

// rightsHolder is the identity a part is stored for. The groups are one word, so that
// equal holders are one handle; a holder nobody refers to any more is gone.
type rightsHolder struct {
	free     bool
	username string
	groups   string // each as "<length>:<group>"
	class    IdentityClass
}

func rightsGroupsWord(groups []string) string {
	var b strings.Builder
	for _, g := range groups {
		b.WriteString(strconv.Itoa(len(g)))
		b.WriteByte(':')
		b.WriteString(g)
	}
	return b.String()
}

func rightsGroupsOf(word string) []string {
	var out []string
	for word != "" {
		length, rest, _ := strings.Cut(word, ":")
		n, err := strconv.Atoi(length)
		if err != nil || n > len(rest) {
			return nil // cannot happen: rightsGroupsWord wrote it
		}
		out, word = append(out, rest[:n]), rest[n:]
	}
	return out
}

func rightsHolderOf(in *ResolvedKeyInputs) unique.Handle[rightsHolder] {
	if IsIdentityFreeClass(in.CacheEntryClass) {
		return unique.Make(rightsHolder{free: true})
	}
	return unique.Make(rightsHolder{username: in.RepresentativeUsername, groups: rightsGroupsWord(in.RepresentativeGroups), class: in.Class()})
}

// keyRights is a key's share (depSet.rights). mu is a leaf: nothing is called under it.
type keyRights struct {
	mu     sync.Mutex
	holder unique.Handle[rightsHolder] // zero: not known
	edges  []edgeRights                // list edges only, in no order
	at     map[DepKey]int              // where in edges, once they are more than edgesToSearch
	part   RightsPart                  // of the last computation that was stored
	known  bool                        // part is known
	// bytes is what edges and at hold, as last weighed, and weighed says that the store
	// counts it (register_weight.go).
	bytes   int64
	weighed bool
}

// edgesToSearch list edges are looked through, more are indexed. Most keys have one or
// two, and a map takes the room of eight for the first.
const edgesToSearch = 8

// edgeRights is the verdict of one list edge. As with the read sets
// (narrow_scope.go), the computation that recorded the edge last owns it, and only
// its accepted Put settles it; until then the edge is pending.
type edgeRights struct {
	dk      DepKey
	owner   uint64
	filters rightsFilters // with why, the verdict of a settled edge
	why     RightsReason
	settled bool
	plain   bool // recorded outside any computation of the key: for good
}

func (kr *keyRights) indexLocked(dk DepKey) int {
	if kr.at != nil {
		if i, ok := kr.at[dk]; ok {
			return i
		}
		return -1
	}
	return slices.IndexFunc(kr.edges, func(e edgeRights) bool { return e.dk == dk })
}

// edgeLocked is dk's entry, nil when it has none. It is good until the lock is released.
func (kr *keyRights) edgeLocked(dk DepKey) *edgeRights {
	if i := kr.indexLocked(dk); i >= 0 {
		return &kr.edges[i]
	}
	return nil
}

// makeLocked is dk's entry, made when it has none.
func (kr *keyRights) makeLocked(dk DepKey) *edgeRights {
	if e := kr.edgeLocked(dk); e != nil {
		return e
	}
	kr.edges = append(kr.edges, edgeRights{dk: dk})
	last := len(kr.edges) - 1
	switch {
	case kr.at != nil:
		kr.at[dk] = last
	case len(kr.edges) > edgesToSearch:
		kr.at = make(map[DepKey]int, len(kr.edges))
		for i := range kr.edges {
			kr.at[kr.edges[i].dk] = i
		}
	}
	return &kr.edges[last]
}

// forget drops what is known of an edge that was taken out of the key's set.
func (kr *keyRights) forget(dk DepKey) {
	kr.mu.Lock()
	defer kr.mu.Unlock()
	i := kr.indexLocked(dk)
	if i < 0 {
		return
	}
	last := len(kr.edges) - 1
	kr.edges[i] = kr.edges[last]
	kr.edges[last] = edgeRights{}
	kr.edges = kr.edges[:last]
	if kr.at != nil {
		if i != last {
			kr.at[kr.edges[i].dk] = i
		}
		delete(kr.at, dk)
	}
}

// noteStoredFor is the store's note of whose part it just stored, after noteStored has
// made the key's edge set. It runs under the store's lock, so it must never call back
// into the store.
func (d *DepTracker) noteStoredFor(l1Key string, in *ResolvedKeyInputs) {
	if in == nil {
		return
	}
	if dsI, ok := d.reverse.Load(l1Key); ok {
		kr, h := &dsI.(*depSet).rights, rightsHolderOf(in)
		kr.mu.Lock()
		kr.holder = h
		kr.mu.Unlock()
	}
}

// holderNow is whose part l1Key is. An edge set that was stripped and made anew has no
// note of the store: then it is looked up where the part is stored, once per edge set.
// ds is nil when the key has no edge set yet. stored: a part is stored under the key;
// with no holder that would be a gap here.
func (d *DepTracker) holderNow(l1Key string, ds *depSet) (h unique.Handle[rightsHolder], stored, known bool) {
	none := unique.Handle[rightsHolder]{}
	if ds != nil {
		ds.rights.mu.Lock()
		h = ds.rights.holder
		ds.rights.mu.Unlock()
		if h != none {
			return h, true, true
		}
	}
	d.storeMu.RLock()
	store := d.store
	d.storeMu.RUnlock()
	in, stored := store.peekEntryInputs(l1Key)
	if in == nil {
		return none, stored, false
	}
	h = rightsHolderOf(in)
	if ds != nil {
		ds.rights.mu.Lock()
		if ds.rights.holder == none {
			ds.rights.holder = h
		} else {
			h = ds.rights.holder // a note that came meanwhile is newer
		}
		ds.rights.mu.Unlock()
	}
	return h, true, true
}

func (d *DepTracker) withEdgeRights(l1Key string, dk DepKey, fn func(*edgeRights)) {
	if dsI, ok := d.reverse.Load(l1Key); ok {
		kr := &dsI.(*depSet).rights
		kr.mu.Lock()
		defer kr.mu.Unlock()
		fn(kr.makeLocked(dk))
		d.rightsGrewLocked(kr)
	}
}

// rightsTake: a computation of the key recorded the edge and will settle it.
func (d *DepTracker) rightsTake(l1Key string, dk DepKey, scope uint64) {
	d.withEdgeRights(l1Key, dk, func(e *edgeRights) { e.owner, e.settled = scope, false })
}

// rightsPlainRecord: a plain record of a list, so a read with no filter known. With a
// scope the computation's verdict says so; without one, the edge says so for good.
func (d *DepTracker) rightsPlainRecord(ctx context.Context, l1Key string, dk DepKey) {
	if dk.Name == listWildcard {
		d.rightsAccount(ctx, l1Key, dk, RightsVerdict{})
	}
}

// rightsAccount adds one read's verdict to the key's computation.
func (d *DepTracker) rightsAccount(ctx context.Context, l1Key string, dk DepKey, v RightsVerdict) {
	sc := NarrowScopeFromContext(ctx, l1Key)
	if sc == nil {
		d.withEdgeRights(l1Key, dk, func(e *edgeRights) { e.plain = true })
		return
	}
	sc.addRights(dk, v)
	d.rightsTake(l1Key, dk, sc.id)
}

// rightsReasserted: the store recorded a lost edge again for the part it stores now.
// It does not know the filters; the next computation of the key does.
func (d *DepTracker) rightsReasserted(l1Key string, dk DepKey) {
	if dk.Name == listWildcard {
		d.withEdgeRights(l1Key, dk, func(e *edgeRights) {
			e.owner, e.settled, e.filters, e.why = 0, true, rightsFilters{}, RightsPlain
		})
	}
}

// commitRights settles the edges of one computation at its accepted Put. A
// computation that lost an edge to a later one leaves it pending: the part now
// stored is not the later one's.
func (d *DepTracker) commitRights(scope uint64, l1Key string, rights map[DepKey]RightsVerdict, part RightsPart) {
	dsI, ok := d.reverse.Load(l1Key)
	if !ok {
		return
	}
	kr := &dsI.(*depSet).rights
	kr.mu.Lock()
	defer kr.mu.Unlock()
	kr.part, kr.known = part, true
	for dk, v := range rights {
		e := kr.makeLocked(dk)
		if e.owner == scope {
			e.settled, e.filters, e.why = true, v.filters, v.why
		} else {
			e.settled = false
		}
	}
	d.rightsGrewLocked(kr)
}

// verdict is the edge's verdict now, with what holds for the whole part. One that nobody
// knows, say because the edges were made anew, is taken for the worst.
func (kr *keyRights) verdict(dk DepKey) RightsVerdict {
	kr.mu.Lock()
	defer kr.mu.Unlock()
	v := RightsVerdict{part: kr.wholePartLocked()}
	switch e := kr.edgeLocked(dk); {
	case e == nil || e.plain:
	case !e.settled:
		v.why = RightsPending
	default:
		v.filters, v.why = e.filters, e.why
	}
	return v
}

func (kr *keyRights) wholePartLocked() RightsPart {
	if !kr.known {
		return RightsPart{Unwatched: true}
	}
	return kr.part
}

func (kr *keyRights) wholePart() RightsPart {
	kr.mu.Lock()
	defer kr.mu.Unlock()
	return kr.wholePartLocked()
}

// addPart collects what holds for a part whose answer this one reuses.
func (s *NarrowScope) addPart(p RightsPart) {
	s.mu.Lock()
	s.part = s.part.or(p)
	s.mu.Unlock()
}

// addRights collects a read that no NarrowRunner reports: a plain record, a replay.
func (s *NarrowScope) addRights(dk DepKey, v RightsVerdict) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if cur, ok := s.rights[dk]; ok {
		v = cur.And(v)
	}
	if s.rights == nil {
		s.rights = map[DepKey]RightsVerdict{}
	}
	s.rights[dk] = v
}

// rightsPartRunner is a NarrowRunner that can say what holds for the whole part.
type rightsPartRunner interface{ RightsPart() RightsPart }

// rightsOf is the verdict of every list edge of the key, from all its reads, and what
// holds for the whole part.
func (s *NarrowScope) rightsOf(runners []NarrowRunner, decs []NarrowDecision) (map[DepKey]RightsVerdict, RightsPart) {
	out := map[DepKey]RightsVerdict{}
	add := func(dk DepKey, v RightsVerdict) {
		if cur, ok := out[dk]; ok {
			v = cur.And(v)
		}
		out[dk] = v
	}
	for _, dec := range decs {
		add(dec.DK, dec.Rights)
	}
	var part RightsPart
	for _, r := range runners {
		if p, ok := r.(rightsPartRunner); ok {
			part = part.or(p.RightsPart())
		} else {
			part.Unwatched = part.Unwatched || r.NarrowRegistryMissing()
		}
	}
	for _, w := range s.Widgets() {
		part.Clock = part.Clock || w.ReadsClock()
	}
	s.mu.Lock()
	part = part.or(s.part)
	for dk, v := range s.rights {
		add(dk, v)
	}
	s.mu.Unlock()
	for _, v := range out {
		part = part.or(v.part)
	}
	for dk, v := range out {
		v.part = part
		out[dk] = v
	}
	return out, part
}

// --- the question ---------------------------------------------------------------

// RightsOracle answers from the live RBAC snapshot. Package rbac registers it: this
// package cannot import it.
type RightsOracle struct {
	Class   func(username string, groups []string) IdentityClass
	Allowed func(username string, groups []string, f RightsFilter, resource, namespace, name string) (bool, error)
}

var rightsOracle atomic.Pointer[RightsOracle]

// RegisterRightsOracle installs o.
func RegisterRightsOracle(o RightsOracle) { rightsOracle.Store(&o) }

// rightsAsk is one question about the object of an event: may the holders of a class do
// verb on resource where it is.
type rightsAsk struct {
	class                 IdentityClass
	verb, group, resource string
}

// rightsAskAll is all questions of one set of filters.
type rightsAskAll struct {
	class   IdentityClass
	filters rightsFilters
}

// rightsEvent decides the marks of ONE object event. Each question is asked once, however
// many parts, lists and filters lead to it: so at most as many questions as there are
// classes with such a part, times the resources their filters name.
//
// No answer is kept for the next event. A "no" holds for as long as the snapshot does, but
// most filters ask by name, so what would have to be kept grows with the objects times the
// classes, and nothing but a fixed limit would end it.
type rightsEvent struct {
	d               *DepTracker
	oracle          *RightsOracle
	namespace, name string
	dks             []DepKey     // the list edges the event matches, the whole cluster's last
	whole           RightsReason // a reason that holds for the whole event
	hasWhole        bool

	snap      *RBACSnapshot
	asked     bool
	current   map[unique.Handle[rightsHolder]]bool
	answers   map[rightsAsk]RightsReason
	together  map[rightsAskAll]RightsReason // of answers, for a whole set of filters
	questions uint64
}

func (d *DepTracker) newRightsEvent(gvr schema.GroupVersionResource, namespace, name string, state objectState, mask *eventMask, installMoved installChange) *rightsEvent {
	e := &rightsEvent{d: d, oracle: rightsOracle.Load(), namespace: namespace, name: name}
	if namespace != "" {
		e.dks = append(e.dks, DepKey{GVR: gvr, Namespace: namespace, Name: listWildcard})
	}
	e.dks = append(e.dks, DepKey{GVR: gvr, Name: listWildcard})
	switch {
	case installMoved != 0:
		e.whole, e.hasWhole = RightsTypeEvent, true
	case state != objExists && state != objAbsent:
		e.whole, e.hasWhole = RightsDegraded, true
	case mask == nil || mask.unknown:
		e.whole, e.hasWhole = RightsNoTransition, true
	}
	return e
}

// setOf is the edge set of a matched key: the one the match holds, unless that one was
// not there yet or was stripped meanwhile.
func (e *rightsEvent) setOf(l1Key string, m depMatch) *depSet {
	if m.ds != nil && !m.ds.gone.Load() {
		return m.ds
	}
	if v, ok := e.d.reverse.Load(l1Key); ok {
		return v.(*depSet)
	}
	return nil
}

func (e *rightsEvent) decide(l1Key string, m depMatch, ds *depSet) RightsReason {
	if !m.listOnly {
		return RightsExact
	}
	if e.hasWhole {
		return e.whole
	}
	h, stored, known := e.d.holderNow(l1Key, ds)
	if !known {
		if stored {
			e.d.rights.unknownStored.Add(1)
		}
		return RightsNoIdentity
	}
	if h.Value().free {
		return RightsIdentityFree
	}
	if ds == nil {
		return RightsPlain
	}
	var verdicts [2]RightsVerdict
	n, part := 0, RightsPart{}
	for _, dk := range e.dks {
		if _, has := ds.deps.Load(dk); !has {
			continue
		}
		v := ds.rights.verdict(dk)
		if !v.filtered() {
			return v.why
		}
		if v.part.Clock {
			return RightsClock
		}
		part = part.or(v.part)
		verdicts[n] = v
		n++
	}
	if n == 0 {
		return RightsPlain
	}
	for _, v := range verdicts[:n] {
		if a := e.ask(h, v.filters); a != RightsLeaveOut {
			return a
		}
	}
	switch {
	case refreshAwaited(l1Key):
		return RightsAwaited
	case part.Failed:
		return RightsStageError
	case part.Unwatched:
		return RightsUntracked
	}
	return RightsLeaveOut
}

// refreshAwaited reports whether the next refresh of a part is waited for although none is
// queued for a change: its last one failed and the next change brings another (known_stale.go),
// or a repair of the store counts the pages it has still to reach (store_swap_ledger.go).
func refreshAwaited(key string) bool {
	_, _, failed := KnownStale(key)
	return failed || swapLedger.waitsFor(key)
}

func (e *rightsEvent) ask(h unique.Handle[rightsHolder], f rightsFilters) RightsReason {
	if !e.asked {
		e.asked, e.snap = true, LiveRBACSnapshot()
		e.current = map[unique.Handle[rightsHolder]]bool{}
		e.answers, e.together = map[rightsAsk]RightsReason{}, map[rightsAskAll]RightsReason{}
	}
	if e.snap == nil || !e.snap.Synced {
		return RightsSnapshot
	}
	if e.oracle == nil {
		return RightsNoAnswer
	}
	who := h.Value()
	current, known := e.current[h]
	if !known {
		current = e.oracle.Class(who.username, rightsGroupsOf(who.groups)) == who.class
		e.current[h] = current
	}
	if !current {
		return RightsClassMoved
	}
	k := rightsAskAll{class: who.class, filters: f}
	a, known := e.together[k]
	if !known {
		a = e.answer(who, f)
		e.together[k] = a
	}
	return a
}

func (e *rightsEvent) answer(who rightsHolder, f rightsFilters) RightsReason {
	groups := rightsGroupsOf(who.groups)
	for _, one := range rightsFiltersOf(f.Value()) {
		for _, res := range one.Resources {
			k := rightsAsk{class: who.class, verb: one.Verb, group: one.Group, resource: res}
			a, known := e.answers[k]
			if !known {
				a = e.question(who.username, groups, one, res)
				e.answers[k] = a
			}
			if a != RightsLeaveOut {
				return a
			}
		}
	}
	return RightsLeaveOut
}

func (e *rightsEvent) question(username string, groups []string, one RightsFilter, res string) RightsReason {
	e.questions++
	allowed, err := e.oracle.Allowed(username, groups, one, res, e.namespace, e.name)
	switch {
	case err != nil:
		return RightsNoAnswer
	case allowed:
		return RightsAllowed
	}
	return RightsLeaveOut
}

// moved reports that the answers were given on a snapshot that is not the live one.
func (e *rightsEvent) moved() bool { return e.asked && LiveRBACSnapshot() != e.snap }

// --- the marks of one event -----------------------------------------------------

// judgeMarks says for each of toMark whether its mark could be left out, or why not. It is
// the one place that decides: whoever counts or leaves out marks asks here.
func (d *DepTracker) judgeMarks(gvr schema.GroupVersionResource, namespace, name string, state objectState, mask *eventMask,
	installMoved installChange, toMark []string, matched map[string]depMatch) (reasons []RightsReason, questions uint64) {
	e := d.newRightsEvent(gvr, namespace, name, state, mask, installMoved)
	reasons = make([]RightsReason, len(toMark))
	for i, l1Key := range toMark {
		reasons[i] = e.decide(l1Key, matched[l1Key], e.setOf(l1Key, matched[l1Key]))
	}
	if e.moved() {
		for i, reason := range reasons {
			if reason == RightsLeaveOut || reason > RightsAllowed {
				reasons[i] = RightsSnapshot
			}
		}
	}
	return reasons, e.questions
}

// countMarks counts the marks of one event and returns the enqueue they are to be made with,
// each once and in the order of toMark: every mark is made, in the same order, and one that
// is followed is told to the check of the answers (marks_check.go) on its way. A panic in
// here costs the count of this event and no mark.
func (d *DepTracker) countMarks(gvr schema.GroupVersionResource, namespace, name string, state objectState, mask *eventMask, installMoved installChange,
	toMark []string, matched map[string]depMatch, enqueue func(string, schema.GroupVersionResource)) (out func(string, schema.GroupVersionResource)) {
	if len(toMark) == 0 {
		return enqueue
	}
	defer func() {
		if rec := recover(); rec != nil {
			out = enqueue
			d.rights.panics.Add(1)
			// log-ctx-waiver: worker: the dep-event worker: a dequeued informer event
			slog.Warn("deps.marks_by_rights.panic",
				slog.String("subsystem", "cache"),
				slog.String("gvr", gvr.String()),
				slog.Any("panic", rec),
				slog.String("effect", "the marks of this event were made and not counted"))
		}
	}()
	t0 := time.Now()
	reasons, questions := d.judgeMarks(gvr, namespace, name, state, mask, installMoved, toMark, matched)
	kind := rightsKind(state, mask)
	d.rights.count(kind, reasons, questions, time.Since(t0))
	var notes [checkSides]*markNote
	var made [checkSides]uint64
	var again *markNote // for the parts whose refresh has failed: marks_check.go, AFTER A FAILURE
	event := depEventKey{gvr: gvr, namespace: namespace, name: name}
	seq := depEventSeq.Load() // this event has its number already (bumpCoordinateGen)
	noteOf := make([]*markNote, len(reasons))
	for i, reason := range reasons {
		if side, ok := reason.followed(); ok {
			if notes[side] == nil {
				notes[side] = &markNote{side: side, cell: d.markCellOf(side, gvr, kind), event: event, decoded: mask.decoded, seq: seq}
			}
			noteOf[i] = notes[side]
			made[side]++
		} else if reason == RightsAwaited && !swapLedger.waitsFor(toMark[i]) {
			if again == nil {
				again = &markNote{again: true, failed: true, event: event, seq: seq}
			}
			noteOf[i] = again
		}
	}
	for side, note := range notes {
		if note != nil {
			note.cell.event(made[side])
		}
	}
	d.rights.spent(time.Since(t0)) // not in it: what enqueueAs and the hook add to each mark
	if enqueue == nil || !slices.ContainsFunc(noteOf, func(n *markNote) bool { return n != nil }) {
		return enqueue
	}
	next := 0
	return func(l1Key string, gvr schema.GroupVersionResource) {
		i := next
		next++
		if i < len(toMark) && toMark[i] == l1Key && noteOf[i] != nil {
			d.seenOf(l1Key).enqueueAs(noteOf[i], func() { enqueue(l1Key, gvr) })
			return
		}
		enqueue(l1Key, gvr)
	}
}
