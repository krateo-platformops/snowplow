// first_login_share.go: while the first-login lane works on a person, what a RESTAction
// answers is computed once for that person.
//
// WHY. The parts of a first page ask the same few RESTActions, and each part computed its
// own, in the lane and in the person's own requests alike.
//
// THE RULE. The lane's job owns one FirstLoginShare. Its parts carry it, and so do the same
// person's own GET /calls that begin while the job runs (dispatchers/first_login_share.go
// says which). In apiref.Resolve, the one place where a widget reads a RESTAction, whoever
// needs an answer first computes it, whoever comes meanwhile waits, whoever comes later
// takes it. Nothing is kept past the job, and there is neither a timer nor a size limit.
// The lane reserves room for the answers of the page it prepares before it takes the job
// (laneSources).
//
// WHOSE. One share belongs to one user name with one set of groups, and is found under both.
// The key of an answer (Key) holds them once more, with the person's rights as they are at
// that moment, the RESTAction in the version that was read, the values handed to it and the
// page. Other rights are another key: nothing computed under the old ones is found again.
//
// WHAT IS NOT PASSED ON (ShareRun.Judge): what the store would refuse to keep, and more. An
// answer of a third party; one read with the token of who asks; one with a Secret in it; one
// of a RESTAction that writes; one that shows the identity of who asks through a nested
// widget; a failed or cut one; one built from something known to be old, from rights that
// were not read completely, or from anything that has changed since it began. An answer that
// is kept is judged again at every take (Load): once something it was built from has
// changed, it is gone. Between the takes nobody looks at it, so a change in the cluster costs
// nothing here, however many people sign in.
//
// CIRCLES. A nested resolve of an object that is already being resolved above it isn't done
// again: it gives the object as it is stored (nested_call.go). So what a RESTAction answers
// can depend on the widget that asked. An answer in which something ABOVE the computation
// stopped a nested resolve is not passed on. And one that was kept is not taken by who has
// above them something that it resolved: there, that resolve would have stopped. Whoever
// takes an answer gets the one that they would have computed.
//
// WAITING. Only a computation is waited for, and it never waits here itself: a RESTAction or
// widget resolved inside another one has no share (WithoutFirstLoginShare, in the nested
// resolve). So nobody waits in a ring, nor with a place in the queue of the nested
// resolves in hand. A wait ends with the computation; with the request of who waits; when
// the one who computes is cut (one of those who wait takes over); and as soon as the
// computation asks a third party, sends the person's token or meets a circle that begins
// above it, since the answer can't be passed on then.
//
// SHORT MEMORY. A part of the lane is background work: when memory is short it queues for it
// (the nested resolve and the filling of a list, restactions/api), and a person's own request
// never does. So a person's request doesn't wait for a computation that is queueing
// (NoteComputationParked): the first one that comes, or that waits already, computes the
// answer in its place, and everybody else, the parts of the lane too, waits for that one.
// With ten who wait there is one more computation, not ten. The parts of the lane alone go
// on waiting: they would only join the queue. The one that queued ends its own work when its
// turn comes; of the two answers the one that began later is kept.
//
// WHEN IT ENDS. With the job, and at once when the person signs out or the class goes back
// to the engine (FirstLoginLaneOwns): from then on nothing is taken and nothing is kept.

package cache

import (
	"context"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// FirstLoginShare holds the answers of one lane job. Its methods accept a nil receiver.
type FirstLoginShare struct {
	owner string // LearnedClassKey of the person

	mu      sync.Mutex
	answers map[string]*sharedAnswer // key -> the answer that is passed on
	runs    map[string]*ShareRun     // key -> the computation under way
	apart   map[string]struct{}      // keys whose answer can't be passed on
	ended   bool
}

// sharedAnswer is an answer as a seed pass keeps it, with the objects that it resolved
// inside it. Immutable once kept.
type sharedAnswer struct {
	seedMemoValue
	reached map[string]struct{}
}

var (
	// firstLoginShares is LearnedClassKey -> *FirstLoginShare, for the jobs under way.
	firstLoginShares     sync.Map
	firstLoginSharesOpen atomic.Int64
)

// OpenFirstLoginShare is the share of a job that begins for this person. End it (Close) when
// the job ends.
func OpenFirstLoginShare(username string, groups []string) *FirstLoginShare {
	s := &FirstLoginShare{owner: LearnedClassKey(username, groups), answers: map[string]*sharedAnswer{},
		runs: map[string]*ShareRun{}, apart: map[string]struct{}{}}
	firstLoginSharesOpen.Add(1)
	firstLoginShares.Store(s.owner, s)
	return s
}

// FirstLoginShareOf is the share of the job that is under way for this person, or nil.
func FirstLoginShareOf(username string, groups []string) *FirstLoginShare {
	if firstLoginSharesOpen.Load() == 0 {
		return nil // the usual case, without a lock
	}
	v, _ := firstLoginShares.Load(LearnedClassKey(username, groups))
	s, _ := v.(*FirstLoginShare)
	return s
}

// Close ends the share. Whoever still waits computes for themselves.
func (s *FirstLoginShare) Close() {
	if s == nil {
		return
	}
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	runs := s.runs
	s.runs, s.answers = map[string]*ShareRun{}, nil
	s.mu.Unlock()
	firstLoginShares.CompareAndDelete(s.owner, s)
	firstLoginSharesOpen.Add(-1)
	for _, r := range runs {
		r.finish(false)
	}
}

// open reports whether the job still runs and the person is still signed in.
func (s *FirstLoginShare) open() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	ended := s.ended
	s.mu.Unlock()
	return !ended && FirstLoginLaneOwns(s.owner)
}

type firstLoginShareCtxKey struct{}

// WithFirstLoginShare puts s on ctx. nil: ctx unchanged.
func WithFirstLoginShare(ctx context.Context, s *FirstLoginShare) context.Context {
	if s == nil || Disabled() {
		return ctx
	}
	return context.WithValue(ctx, firstLoginShareCtxKey{}, s)
}

// WithoutFirstLoginShare is ctx for a resolve inside another one: it neither waits nor takes.
func WithoutFirstLoginShare(ctx context.Context) context.Context {
	if FirstLoginShareFromContext(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, firstLoginShareCtxKey{}, (*FirstLoginShare)(nil))
}

// FirstLoginShareFromContext is the share on ctx, or nil.
func FirstLoginShareFromContext(ctx context.Context) *FirstLoginShare {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(firstLoginShareCtxKey{}).(*FirstLoginShare)
	return s
}

// Key is the key of one answer: the RESTAction with the type and the version that were read,
// and all that SeedResolveMemo.Key folds: who asks, with which rights (rbacClass), the
// values handed to it (extrasHash) and the page.
func (s *FirstLoginShare) Key(gvr schema.GroupVersionResource, version, raNS, raName, username string, groups []string,
	rbacClass, extrasHash string, perPage, page int) string {
	return strings.Join([]string{gvr.Group, gvr.Version, gvr.Resource, version,
		seedResolveMemoKey(raNS, raName, username, groups, rbacClass, extrasHash, perPage, page)}, "|")
}

// Load is the answer kept under key, while the share is open: only if nothing it was built
// from has changed, and only if who asks (ctx) would compute the same.
func (s *FirstLoginShare) Load(ctx context.Context, key string) (map[string]any, []DepKey, []EdgeNarrowState, uint64, LayeredSources, PutGateEffects, bool) {
	a := s.kept(key)
	if a == nil {
		return nil, nil, nil, 0, nil, PutGateEffects{}, false
	}
	if a.stoppedBelow(nestedResolveAncestors(ctx)) {
		NoteFirstLoginLane(LaneSharedRefusedCircle)
		return nil, nil, nil, 0, nil, PutGateEffects{}, false
	}
	body, err := decodeMemoBody(a.Body)
	if err != nil || body == nil {
		return nil, nil, nil, 0, nil, PutGateEffects{}, false
	}
	return body, a.Deps, a.Narrow, a.Stamp, a.Layers, a.Effects, true
}

// kept is the answer under key if it still holds, or nil. One that doesn't is dropped. It is
// judged without the lock: the judging can ask the store.
func (s *FirstLoginShare) kept(key string) *sharedAnswer {
	if !s.open() {
		return nil
	}
	s.mu.Lock()
	a := s.answers[key]
	s.mu.Unlock()
	if a == nil || !(a.moved() || a.Layers.superseded()) {
		return a
	}
	s.mu.Lock()
	if s.answers[key] == a {
		delete(s.answers, key)
	}
	s.mu.Unlock()
	return nil
}

// stoppedBelow reports that somebody with these objects above them would not have got this
// answer: it resolved one of them.
func (a *sharedAnswer) stoppedBelow(above map[string]struct{}) bool {
	for node := range above {
		if _, resolved := a.reached[node]; resolved {
			return true
		}
	}
	return false
}

// Begin is asked for a key that Load has no answer for. first: the caller computes it, and
// ends r (End). Else r is the computation to wait for, or nil: the caller computes it for
// itself, because the answer can't be passed on, or not to this caller (a circle), or the
// share has ended. A person's own request takes the place of a computation that queues for
// memory, and whoever waited for that one is woken to wait for this one.
func (s *FirstLoginShare) Begin(ctx context.Context, key string) (r *ShareRun, first bool) {
	if !s.open() {
		return nil, false
	}
	above, person := nestedResolveAncestors(ctx), neverQueues(ctx)
	var queueing *ShareRun
	defer func() { // after the unlock: finish takes the lock
		if queueing != nil {
			queueing.finish(true)
		}
	}()
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, apart := s.apart[key]; apart || s.ended {
		return nil, false
	}
	if a := s.answers[key]; a != nil && a.stoppedBelow(above) {
		return nil, false
	}
	if r := s.runs[key]; r != nil {
		if !person || r.queueing == 0 {
			return r, false
		}
		queueing = r
	}
	r = &ShareRun{share: s, key: key, cut: ctx.Done(), over: make(chan struct{}), parked: make(chan struct{}),
		above: above, reached: map[string]struct{}{}}
	s.runs[key] = r
	return r, true
}

// ShareRun is one computation under way. On, Judge, Keep and End belong to who computes, Wait
// to everybody else.
type ShareRun struct {
	share *FirstLoginShare
	key   string
	cut   <-chan struct{}     // closed when the request or the part that computes is cut
	above map[string]struct{} // the objects being resolved above the computation

	once  sync.Once
	over  chan struct{}
	again bool // read it only once over is closed: nobody has an answer, one who waits computes

	queueing int           // under share.mu: how many steps of the computation queue for memory
	parked   chan struct{} // under share.mu: closed while queueing isn't 0, then a new one

	outside  atomic.Bool // a third party was asked, or the token of who asks was sent
	ownToken atomic.Bool // the token of who asks was sent
	circle   atomic.Bool // something above the computation stopped a nested resolve in it
	judged   bool        // by who computes
	kept     bool

	mu      sync.Mutex
	reached map[string]struct{} // the objects resolved inside the computation
}

type shareRunCtxKey struct{}

// On is ctx for the computation: the nested resolves in it are told to r (NoteNestedResolve).
func (r *ShareRun) On(ctx context.Context) context.Context {
	return context.WithValue(ctx, shareRunCtxKey{}, r)
}

// NoteNestedResolve is told each nested resolve before it begins or is stopped (node:
// nestedResolveNodeKey). If ctx belongs to a computation that others may take, it notes the
// node, or that the resolve stops because of something above the computation: then those who
// wait go on, and one of them computes. Any other ctx: nothing.
func NoteNestedResolve(ctx context.Context, node string) {
	r, _ := ctx.Value(shareRunCtxKey{}).(*ShareRun)
	if r == nil {
		return
	}
	if _, stops := r.above[node]; stops {
		r.circle.Store(true)
		r.finish(true)
		return
	}
	r.mu.Lock()
	r.reached[node] = struct{}{}
	r.mu.Unlock()
}

// NoteComputationParked is told when a step under ctx begins to queue for memory; what it
// returns is called when that step goes on. If ctx belongs to a computation that others wait
// for, the persons' requests among them stop waiting. Any other ctx: nothing.
func NoteComputationParked(ctx context.Context) (goesOn func()) {
	r, _ := ctx.Value(shareRunCtxKey{}).(*ShareRun)
	if r == nil {
		return func() {}
	}
	r.share.mu.Lock()
	defer r.share.mu.Unlock()
	if r.queueing++; r.queueing == 1 {
		close(r.parked)
	}
	return func() {
		r.share.mu.Lock()
		defer r.share.mu.Unlock()
		if r.queueing--; r.queueing == 0 {
			r.parked = make(chan struct{})
		}
	}
}

// neverQueues reports whether a resolve under ctx is let past the queues for memory: a
// person's own request, and work that a person waits for (isBackgroundNestedTree and
// contentFillClassOf in restactions/api).
func neverQueues(ctx context.Context) bool {
	return CustomerTriggeredRefreshFromContext(ctx) || RefDenialOrigin(ctx) == RefDenialOriginServe
}

// finish wakes those who wait and lets the next one begin.
func (r *ShareRun) finish(again bool) {
	r.once.Do(func() {
		r.share.mu.Lock()
		if r.share.runs[r.key] == r {
			delete(r.share.runs, r.key)
		}
		r.share.mu.Unlock()
		r.again = again
		close(r.over)
	})
}

func (r *ShareRun) setApart() {
	r.share.mu.Lock()
	r.share.apart[r.key] = struct{}{}
	r.share.mu.Unlock()
}

// Wait returns when the computation is over, or can't help any more. again: the one who
// computed was cut, met a circle or had other rights in the end, or queues for memory while a
// person asks; look and begin again. Else look once more, and compute if there is nothing.
func (r *ShareRun) Wait(ctx context.Context) (again bool) {
	if h := shareWaitHookForTest.Load(); h != nil {
		(*h)()
	}
	began := time.Now()
	defer func() { noteFirstLoginSharedWait(time.Since(began)) }()
	var parked chan struct{} // nil, which never closes, for who would queue as well
	if neverQueues(ctx) {
		r.share.mu.Lock()
		parked = r.parked
		r.share.mu.Unlock()
	}
	select {
	case <-r.over:
	case <-parked:
		return true
	case <-r.cut:
		r.finish(true)
	case <-ctx.Done():
		return false
	}
	<-r.over
	return r.again
}

// Outside is told when the computation asks a third party, or sends the person's token
// (signedIn): nobody waits for such an answer, now or later in this job.
func (r *ShareRun) Outside(signedIn bool) {
	r.outside.Store(true)
	if signedIn {
		r.ownToken.Store(true)
	}
	r.setApart()
	r.finish(false)
}

// Judge decides whether the finished answer of the resolve under ctx may be passed on, and
// counts why not. ctx carries the sinks that this one computation has written to
// (WithPutGateEffectsCapture, WithSensitiveTouchedSink). sameRights: the person's rights are
// still the ones in the key.
func (r *ShareRun) Judge(ctx context.Context, sameRights bool) bool {
	r.judged = true
	v := PutGateVerdict(PutGateSinksFromContext(ctx), "widgets")
	why, apart, again := LaneSharedRefusedFailed, true, false
	switch {
	case r.ownToken.Load():
		why = LaneSharedRefusedOwnToken
	case ctx.Err() != nil:
		why, apart, again = LaneSharedRefusedCut, false, true
	case SensitiveTouchedSinkFromContext(ctx).Count() > 0:
		why = LaneSharedRefusedSecret
	case v.Reason() == PutReasonDeclaredWrite:
		why = LaneSharedRefusedWrite
	case v.Reason() == PutReasonRequesterIdentity:
		why = LaneSharedRefusedIdentity
	case v.Reason() == PutReasonExternal || r.outside.Load():
		why = LaneSharedRefusedOutside
	case r.circle.Load():
		why, apart = LaneSharedRefusedCircle, false
	case !v.Store(): // a failed step, or a sink that nobody installed
		apart = false // the next one may succeed: whoever comes then computes for others again
	case !sameRights:
		why, apart, again = LaneSharedRefusedRights, false, true
	case StaleServeSinkForWrite(ctx).StaleDerived():
		why, apart = LaneSharedRefusedOld, false
	case !rbacSnapshotComplete() || ExternalTouchedSinkFromContext(ctx).StartedIncomplete():
		why, apart = LaneSharedRefusedUncertain, false
	case !AdmitUnstored(ctx, v):
		why, apart = LaneSharedRefusedChanged, false
	default:
		r.kept = true
		return true
	}
	r.refuse(why, apart, again)
	return false
}

func (r *ShareRun) refuse(why FirstLoginLaneCounter, apart, again bool) {
	NoteFirstLoginLane(why)
	if apart {
		r.setApart()
	}
	r.finish(again)
}

// Keep holds the answer that Judge let pass for those who come later. Of two for one key the
// one that began later stays.
func (r *ShareRun) Keep(encoded []byte, deps []DepKey, states []EdgeNarrowState, stamp uint64, layers LayeredSources, effects PutGateEffects) {
	s := r.share
	if !r.kept || !s.open() {
		return
	}
	r.mu.Lock()
	a := &sharedAnswer{seedMemoValue: seedMemoValue{Body: encoded, Deps: deps, Stamp: stamp, Layers: layers, Narrow: states, Effects: effects},
		reached: maps.Clone(r.reached)}
	r.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	if cur := s.answers[r.key]; cur == nil || cur.Stamp < stamp {
		s.answers[r.key] = a
	}
}

// End is deferred by who computes. Without a verdict there was no answer: an error, a panic,
// or a cut.
func (r *ShareRun) End(ctx context.Context) {
	if !r.judged {
		r.judged = true
		if ctx.Err() != nil {
			r.refuse(LaneSharedRefusedCut, false, true)
			return
		}
		r.refuse(LaneSharedRefusedFailed, false, false)
		return
	}
	r.finish(false)
}

// Leave ends a run that computed nothing: the answer was there after all.
func (r *ShareRun) Leave() { r.finish(true) }

// shareWaitHookForTest, when set, runs at the start of every Wait. nil in production.
var shareWaitHookForTest atomic.Pointer[func()]

// SetShareWaitHookForTest installs fn and returns what puts the previous one back. TEST-ONLY.
func SetShareWaitHookForTest(fn func()) func() {
	prev := shareWaitHookForTest.Swap(&fn)
	return func() { shareWaitHookForTest.Store(prev) }
}
