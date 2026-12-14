package cache

// unserved_group_answer_test.go — #1817: the absent-group answer's decision and
// its re-resolve when the group is served, whatever made it appear.

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
)

var u1817GVR = schema.GroupVersionResource{Group: "kagent.dev", Version: "v1alpha2", Resource: "agents"}

// u1817Groups is a discovery double: the rbac group always, the agents group
// at the agents version while served (at v1 while otherVersion); fail makes
// the read error. stale models aggregated discovery with the agents version's
// backend down (#1819 review SF1): client-go v0.36.5 convertAPIGroup
// (discovery/aggregated_discovery.go) leaves a Stale version out of the
// group's versions and records it in failedGVs, and ServerGroups
// (discovery_client.go) drops failedGVs — so the group is listed at v1 only,
// and only GroupsAndMaybeResources reports the agents version as failed.
// legacy models unaggregated discovery (#1819 review round 3 SF-B): client-go
// v0.36.5 returns no failed versions and a nil resource map
// (discovery_client.go downloadLegacy/downloadAPIs, and :225-231 keeps
// resources only when both /api and /apis were aggregated).
// block makes a read hang until release; inFlight / maxInFlight count the
// reads running at once. servedFrom > 0 serves the agents version from the
// read numbered servedFrom on (counted by calls), so a read and the one after
// it can disagree.
type u1817Groups struct {
	served, fail, otherVersion atomic.Bool
	stale, legacy              atomic.Bool
	calls, servedFrom          atomic.Int64
	inFlight, maxInFlight      atomic.Int64
	gateMu                     sync.Mutex
	gate                       chan struct{}
}

func (d *u1817Groups) block() {
	d.gateMu.Lock()
	d.gate = make(chan struct{})
	d.gateMu.Unlock()
}

func (d *u1817Groups) release() {
	d.gateMu.Lock()
	if d.gate != nil {
		close(d.gate)
		d.gate = nil
	}
	d.gateMu.Unlock()
}

func u1817Group(name string, versions ...string) metav1.APIGroup {
	g := metav1.APIGroup{Name: name}
	for _, v := range versions {
		g.Versions = append(g.Versions, metav1.GroupVersionForDiscovery{GroupVersion: name + "/" + v, Version: v})
	}
	return g
}

func (d *u1817Groups) ServerGroups() (*metav1.APIGroupList, error) {
	l, _, err := d.read()
	return l, err
}

func (d *u1817Groups) GroupsAndMaybeResources() (*metav1.APIGroupList, map[schema.GroupVersion]*metav1.APIResourceList, map[schema.GroupVersion]error, error) {
	l, failed, err := d.read()
	if err != nil {
		return nil, nil, nil, err
	}
	if d.legacy.Load() {
		return l, nil, map[schema.GroupVersion]error{}, nil
	}
	return l, map[schema.GroupVersion]*metav1.APIResourceList{}, failed, nil
}

func (d *u1817Groups) read() (*metav1.APIGroupList, map[schema.GroupVersion]error, error) {
	call := d.calls.Add(1)
	servedNow := d.served.Load()
	if from := d.servedFrom.Load(); from > 0 && call >= from {
		servedNow = true
	}
	n := d.inFlight.Add(1)
	defer d.inFlight.Add(-1)
	for {
		m := d.maxInFlight.Load()
		if n <= m || d.maxInFlight.CompareAndSwap(m, n) {
			break
		}
	}
	d.gateMu.Lock()
	g := d.gate
	d.gateMu.Unlock()
	if g != nil {
		<-g
	}
	if d.fail.Load() {
		return nil, nil, errors.New("discovery unavailable")
	}
	l := &metav1.APIGroupList{Groups: []metav1.APIGroup{u1817Group("rbac.authorization.k8s.io", "v1")}}
	failed := map[schema.GroupVersion]error{}
	var vs []string
	switch {
	case d.stale.Load():
		failed[u1817GVR.GroupVersion()] = discovery.StaleGroupVersionError{}
	case servedNow:
		vs = append(vs, u1817GVR.Version)
	}
	if d.otherVersion.Load() || d.stale.Load() {
		vs = append(vs, "v1")
	}
	if len(vs) > 0 {
		l.Groups = append(l.Groups, u1817Group(u1817GVR.Group, vs...))
	}
	return l, failed, nil
}

// u1817GroupsOnly is a discovery client with ServerGroups but no
// GroupsAndMaybeResources: its list cannot say which versions failed.
type u1817GroupsOnly struct{ d *u1817Groups }

func (o u1817GroupsOnly) ServerGroups() (*metav1.APIGroupList, error) { return o.d.ServerGroups() }

func (o u1817GroupsOnly) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	return o.d.ServerResourcesForGroupVersion(gv)
}

// u1817WaitIdle waits until every discovery read started has finished and
// delivered its dirty-marks (#1819 review round 3 nit 4: on finished, not on
// the in-flight slot, which a read leaves before its marks run).
func u1817WaitIdle(t *testing.T) {
	t.Helper()
	done := make(chan struct{})
	go func() { waitServedGroupsReadsDone(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("a discovery read never finished")
	}
}

// u1817Cell is a ctx for the cell key, with the key's LIST edge on gvr
// recorded (as a stage records its edge before its dispatch).
func u1817Cell(key string, gvr schema.GroupVersionResource) context.Context {
	ctx := WithL1KeyContext(context.Background(), key)
	Deps().RecordList(ctx, key, gvr, "")
	return ctx
}

// u1817Note is a resolve that answered gvr "not served" on ctx's cell
// (NoteUnservedAnswer, with the definite-answer bumps recordUnservedAnswer
// makes), followed by the verdict-gated write that stores an identity-bound
// cell for ctx's L1 key: the Put registers the answers its verdict carries
// (#1819 review round 6 SF-2). An inert ctx notes nothing, so nothing is
// registered.
func u1817Note(ctx context.Context, gvr schema.GroupVersionResource) {
	u1817NoteClass(ctx, gvr, "restactions")
}

// u1817NoteClass is u1817Note for a cell of class; it reports whether the
// Put-gate admitted the cell.
func u1817NoteClass(ctx context.Context, gvr schema.GroupVersionResource, class string) bool {
	rctx, g := WithChildPutGateSinks(ctx)
	g.Stage.Bump("agents", "")
	g.Forbidden.BumpStage()
	NoteUnservedAnswer(rctx, gvr)
	v := PutGateVerdict(g, class)
	if v.Store() {
		registerStoredUnserved(v, L1KeyFromContext(ctx))
	}
	return v.Store()
}

// u1817Prime reads discovery once, synchronously (the #119 read).
func u1817Prime(d *u1817Groups) { servedGroupsSnapshot(d) }

func (d *u1817Groups) ServerResourcesForGroupVersion(string) (*metav1.APIResourceList, error) {
	return &metav1.APIResourceList{}, nil
}

// u1817ResourcesOnly has no ServerGroups surface.
type u1817ResourcesOnly struct{}

func (u1817ResourcesOnly) ServerResourcesForGroupVersion(string) (*metav1.APIResourceList, error) {
	return &metav1.APIResourceList{}, nil
}

func u1817Watcher(t *testing.T) *ResourceWatcher {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	rw := newSyntheticRemoveWatcher(t)
	prev := Global()
	SetGlobal(rw)
	ResetServedGroupsMemoForTest()
	ResetDepsForTest()
	t.Cleanup(func() {
		SetGlobal(prev)
		rw.Stop()
		ResetServedGroupsMemoForTest()
		ResetDepsForTest()
	})
	return rw
}

type u1817Marks struct {
	mu   sync.Mutex
	keys map[string]int
}

func u1817CaptureMarks(t *testing.T) *u1817Marks {
	t.Helper()
	m := &u1817Marks{keys: map[string]int{}}
	Deps().SetRefreshHook(func(k string, _ schema.GroupVersionResource) {
		m.mu.Lock()
		m.keys[k]++
		m.mu.Unlock()
	})
	t.Cleanup(func() { Deps().SetRefreshHook(nil) })
	return m
}

func (m *u1817Marks) count(k string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.keys[k]
}

// Three states: only a SUCCESSFUL ServerGroups that lacks the group answers.
func TestIssue1817_AnswerUnservedGroup_ThreeState(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)

	if AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Version: "v1", Resource: "pods"}) {
		t.Fatal("the core group was answered not served")
	}
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("a group a successful ServerGroups lacks was not answered")
	}

	ResetServedGroupsMemoForTest()
	d.fail.Store(true)
	c0 := d.calls.Load()
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("a failed ServerGroups (no prior snapshot) was read as absence")
	}
	// #1819 review N2: the read that decision started runs asynchronously;
	// once it has failed, the next decision must still not answer.
	u1817WaitIdle(t)
	if d.calls.Load() == c0 {
		t.Fatal("PRE: the decision started no discovery read")
	}
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("a failed ServerGroups (no prior snapshot), once finished, was read as absence")
	}

	ResetServedGroupsMemoForTest()
	rw.SetDiscoveryClient(u1817ResourcesOnly{})
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("a discovery client without ServerGroups was read as absence")
	}

	ResetServedGroupsMemoForTest()
	d.fail.Store(false)
	d.served.Store(true)
	rw.SetDiscoveryClient(d)
	u1817Prime(d)
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("a served group was answered not served")
	}

	t.Setenv("CACHE_ENABLED", "false")
	ResetServedGroupsMemoForTest()
	d.served.Store(false)
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("cache off: answered without the cache")
	}
}

// #443 / review N1: an inert (dry-run) resolve reads no discovery, refreshes
// nothing, registers nothing and delivers no dirty-mark.
func TestIssue1817_Inert_NoDiscoveryNoEntryNoMarks(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	marks := u1817CaptureMarks(t)
	bg := context.Background()
	inert := WithInert(bg)

	// No discovery list yet: an inert resolve does not read one.
	_ = AnswerUnservedGroup(inert, u1817GVR)
	time.Sleep(50 * time.Millisecond) // an asynchronous read would land here
	if n := d.calls.Load(); n != 0 {
		t.Fatalf("RED: an inert resolve read discovery %d times; want 0", n)
	}
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("an inert resolve left %d entries; want 0", n)
	}

	// A normal resolve's answer is held; the group then appears and the list
	// ages out. An inert resolve must neither re-read it nor deliver the mark.
	cell := u1817Cell("k-list", u1817GVR)
	u1817Prime(d)
	if !AnswerUnservedGroup(bg, u1817GVR) {
		t.Fatal("PRE: a normal resolve was not answered")
	}
	u1817Note(WithInert(cell), u1817GVR)
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("an inert resolve's recorded answer left %d entries; want 0", n)
	}
	u1817Note(cell, u1817GVR)
	if n := UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("PRE: the normal resolve's answer: %d entries, want 1", n)
	}
	d.served.Store(true)
	InvalidateServedGroupsMemo()
	c0 := d.calls.Load()
	_ = AnswerUnservedGroup(inert, u1817GVR)
	time.Sleep(50 * time.Millisecond)
	if n := d.calls.Load() - c0; n != 0 {
		t.Fatalf("RED: an inert resolve re-read discovery %d times; want 0", n)
	}
	if n := marks.count("k-list"); n != 0 {
		t.Fatalf("RED: an inert resolve delivered %d dirty-marks; want 0", n)
	}
	if n := UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("RED: an inert resolve drained the entry (%d left, want 1)", n)
	}
}

// Review S1: a failed re-read after an earlier good list is not absence. The
// #119 registration check keeps reading the earlier list (its own rule); the
// answer does not.
func TestIssue1817_FailedReRead_EarlierGoodListIsNotAbsence(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: a fresh good list that lacks the group must answer")
	}
	d.fail.Store(true)
	InvalidateServedGroupsMemo() // the list ages out; its re-read fails
	c0 := d.calls.Load()
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a list that is no longer fresh answered the read: staleness became absence")
	}
	// #1819 review N2: wait for the re-read that decision started to fail,
	// then decide again: the failed re-read must not have made the earlier
	// list fresh.
	u1817WaitIdle(t)
	if d.calls.Load() == c0 {
		t.Fatal("PRE: the decision started no re-read")
	}
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: after its re-read failed, the earlier list answered the read: staleness became absence")
	}
	if !groupAuthoritativelyAbsent(d, u1817GVR.Group) {
		t.Fatal("the #119 registration check stopped reading the earlier good list")
	}
}

// Review B1: discovery that hangs (and then fails) under concurrent dispatch.
// The dispatch-path decisions never wait on it; the #119 checks share ONE
// read; only one read is ever in flight.
func TestIssue1817_SlowDiscovery_DecisionsNotSerialised_OneReadInFlight(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	u1817Prime(d)
	InvalidateServedGroupsMemo() // the good list ages out
	d.block()
	t.Cleanup(d.release)
	c0 := d.calls.Load()
	bg := context.Background()

	var decisions, checks sync.WaitGroup
	for i := 0; i < 16; i++ {
		decisions.Add(1)
		go func() { defer decisions.Done(); _ = AnswerUnservedGroup(bg, u1817GVR) }()
	}
	for i := 0; i < 8; i++ {
		checks.Add(1)
		go func() { defer checks.Done(); _ = groupAuthoritativelyAbsent(d, u1817GVR.Group) }()
	}
	decided := make(chan struct{})
	go func() { decisions.Wait(); close(decided) }()
	serialised := false
	select {
	case <-decided:
	case <-time.After(2 * time.Second):
		serialised = true
	}
	time.Sleep(50 * time.Millisecond) // let every check reach the read
	maxIn := d.maxInFlight.Load()

	d.fail.Store(true) // the hanging read fails: a brownout
	d.release()
	done := make(chan struct{})
	go func() { decisions.Wait(); checks.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the callers never returned after the read failed")
	}
	reads := d.calls.Load() - c0

	if serialised {
		t.Fatal("RED: dispatch decisions waited on the hanging discovery read (serialised behind it)")
	}
	if maxIn != 1 {
		t.Fatalf("RED: %d discovery reads in flight at once; want 1", maxIn)
	}
	if reads != 1 {
		t.Fatalf("RED: %d discovery reads for one episode of 24 callers; want 1 shared read", reads)
	}
}

// Review S1 (versions): a group served only at another version does not serve
// the path's version: the same final 404.
func TestIssue1817_GroupServedAtAnotherVersion_IsAnswered(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	d.otherVersion.Store(true)
	rw.SetDiscoveryClient(d)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a version the group does not serve was not answered")
	}
	if AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Group: u1817GVR.Group, Version: "v1", Resource: "tools"}) {
		t.Fatal("a version the group serves was answered not served")
	}
}

// Review S3 (in-flight race): the stage's edge is recorded before its
// dispatch; the group appears after the answer was decided but before its
// Put lands. The Put is refused or re-marked, never held silently.
func TestIssue1817_GroupAppearsBeforeTheAnswersPut_IsRemarked(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	CompleteRBACSnapshotForTest(t)
	c, rl, _ := setup375(t)
	const K = "k1817-race"
	ctx := WithL1KeyContext(context.Background(), K)
	gen0 := c.CaptureGen(K)
	Deps().RecordList(ctx, K, u1817GVR, "")
	u1817Prime(d)
	if !AnswerUnservedGroup(ctx, u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	u1817Note(ctx, u1817GVR)
	d.served.Store(true)
	rw.RefreshDiscovery(context.Background())
	u1817WaitIdle(t)
	if !c.putIfGen(ctx, K, body375(`{"agents":0}`), gen0) {
		t.Fatal("PRE: the answer's Put was refused, so the arm cannot see whether it is re-marked")
	}
	if rl.count(K) != 1 {
		t.Fatalf("RED: the answer's Put landed after the group appeared and was not re-marked (%d remarks)", rl.count(K))
	}
}

// The discovery observation (RefreshDiscovery, no CRD event) dirty-marks every
// cell holding the answer — LIST and named-GET edges — once the group is
// served, and stops observing once nothing depends on an absence.
func TestIssue1817_GroupServed_MarksListAndExactEdges_NoCRDEvent(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	marks := u1817CaptureMarks(t)

	// Boot: the observation reads the list once; with no answer held, the
	// next one makes no discovery call.
	rw.RefreshDiscovery(context.Background())
	u1817WaitIdle(t) // the observation starts its read and does not wait (SF-D)
	if n := d.calls.Load(); n != 1 {
		t.Fatalf("the boot observation read ServerGroups %d times; want 1", n)
	}
	rw.RefreshDiscovery(context.Background())
	u1817WaitIdle(t)
	if n := d.calls.Load(); n != 1 {
		t.Fatalf("the observation read ServerGroups again (%d calls) with no absence answer held", n)
	}

	ctx := u1817Cell("k-list", u1817GVR)
	Deps().Record(ctx, "k-get", u1817GVR, "agents", "helper")
	Deps().Record(ctx, "k-other", schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "x", "y")
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	u1817Note(ctx, u1817GVR)

	// Still absent: an observation marks nothing.
	rw.RefreshDiscovery(ctx)
	u1817WaitIdle(t)
	if marks.count("k-list")+marks.count("k-get") != 0 {
		t.Fatal("cells were marked while the group is still absent")
	}

	d.served.Store(true) // an APIService appears: no CRD, no CRD event
	rw.RefreshDiscovery(ctx)
	u1817WaitIdle(t)
	if marks.count("k-list") != 1 || marks.count("k-get") != 1 {
		t.Fatalf("marks list=%d get=%d, want 1/1: the answer outlives the group's appearance",
			marks.count("k-list"), marks.count("k-get"))
	}
	if marks.count("k-other") != 0 {
		t.Fatal("a cell with no edge on the served resource was marked")
	}

	// The registry is drained: the next observation is a no-op.
	c0 := d.calls.Load()
	rw.RefreshDiscovery(ctx)
	u1817WaitIdle(t)
	if d.calls.Load() != c0 {
		t.Fatal("the observation kept reading ServerGroups after the answer was re-resolved")
	}
}

// Any reader that finds the list stale (here: after a CRD-bridge
// invalidation) starts a read, and that read delivers the transition, on its
// own goroutine.
func TestIssue1817_GroupServed_MemoRefreshByAnyReaderMarks(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	marks := u1817CaptureMarks(t)
	cell := u1817Cell("k-list", u1817GVR)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	u1817Note(cell, u1817GVR)
	d.served.Store(true)
	InvalidateServedGroupsMemo()
	if AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Group: u1817GVR.Group, Version: "v1", Resource: "tools"}) {
		t.Fatal("a stale list answered a read")
	}
	u1817Eventually(t, func() bool { return marks.count("k-list") == 1 },
		"the read the stale decision started did not mark the answer")
}

// An answer noted after the read that serves its group was published (the
// decision used the older list): one more read takes it and marks it.
func TestIssue1817_AnswerNotedAfterTheGroupAppeared_IsMarked(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	marks := u1817CaptureMarks(t)
	bg := context.Background()
	cell := u1817Cell("k-late", u1817GVR)
	u1817Prime(d)
	if !AnswerUnservedGroup(bg, u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	d.served.Store(true)
	InvalidateServedGroupsMemo()
	u1817Prime(d) // a read publishes the served list; nothing is held yet
	u1817Note(cell, u1817GVR)
	u1817Eventually(t, func() bool { return marks.count("k-late") == 1 && UnservedAnswersRegisteredForTest() == 0 },
		"an answer noted after its group appeared was never marked")
}

func u1817Eventually(t *testing.T, ok func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// #1819 review SF1: aggregated discovery with a version's backend down. The
// group is listed without that version (it is Stale), and the apiserver
// answers a read of it 503, not 404. A group with a failed version is
// undecided at every version: the read is dialled.
func TestIssue1817_StaleVersion_IsUndecided(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	d.stale.Store(true)
	rw.SetDiscoveryClient(d)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Group: "absent.example", Version: "v1", Resource: "things"}) {
		t.Fatal("PRE: a group absent from a fresh list must be answered")
	}
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a version discovery reports Stale (its backend is down: the apiserver answers 503) was answered not served")
	}
	if AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Group: u1817GVR.Group, Version: "v1alpha3", Resource: "agents"}) {
		t.Fatal("RED: a group with a failed version was answered not served at another version")
	}
}

// #1819 review SF1: a discovery client that cannot report failed versions
// (ServerGroups only) cannot tell a Stale version from an absent one: its
// list decides #119's group presence, never the answer.
func TestIssue1817_ListerWithoutFailedVersions_IsUndecided(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	lister := u1817GroupsOnly{d: d}
	rw.SetDiscoveryClient(lister)
	servedGroupsSnapshot(lister)
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a list that cannot report failed versions answered the read")
	}
	if !groupAuthoritativelyAbsent(lister, u1817GVR.Group) {
		t.Fatal("the #119 registration check stopped reading a ServerGroups-only list")
	}
}

// #1819 review SF2: a failing discovery under steady dispatch is read at most
// once per servedGroupsMemoTTL by the dispatch path, not once per decision.
func TestIssue1817_FailingReads_AtMostOnePerTTL_UnderSteadyDispatch(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	d.fail.Store(true)
	rw.SetDiscoveryClient(d)
	for i := 0; i < 20; i++ {
		if AnswerUnservedGroup(context.Background(), u1817GVR) {
			t.Fatal("a failing discovery answered the read")
		}
		u1817WaitIdle(t) // the read this decision started, if any, has failed
	}
	if n := d.calls.Load(); n != 1 {
		t.Fatalf("RED: 20 decisions over a failing discovery made %d reads; want 1 per %s", n, servedGroupsMemoTTL)
	}
}

// #1819 review N3: an answer is registered only for a cell that holds an edge
// on its resource: without one, a dirty-mark reaches nothing.
func TestIssue1817_AnswerWithoutACellEdge_IsNotRegistered(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	u1817Note(context.Background(), u1817GVR) // no cell at all
	other := u1817Cell("k-other", schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"})
	u1817Note(other, u1817GVR) // a cell with no edge on the resource
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("RED: %d entries for answers no cell can be re-resolved by; want 0", n)
	}
	u1817Note(u1817Cell("k-held", u1817GVR), u1817GVR)
	if n := UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("a cell holding the edge: %d entries, want 1", n)
	}
}

// #1819 review N6: an entry is dropped once no cell holds an edge on its
// resource (the cell left the cache), and the observation stops re-reading
// discovery for it.
func TestIssue1817_EntryDroppedWhenNoCellHoldsAnEdge(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	cell := u1817Cell("k-gone", u1817GVR)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	u1817Note(cell, u1817GVR)
	if n := UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("PRE: %d entries, want 1", n)
	}
	Deps().RemoveL1Key("k-gone") // the cell is evicted: its edges go with it
	rw.RefreshDiscovery(context.Background())
	u1817WaitIdle(t)
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("RED: %d entries held for a resource no cell depends on; want 0", n)
	}
	c0 := d.calls.Load()
	rw.RefreshDiscovery(context.Background())
	u1817WaitIdle(t)
	if n := d.calls.Load() - c0; n != 0 {
		t.Fatalf("RED: the observation re-read discovery %d times for an entry no cell needs", n)
	}
}

// #1819 review SF2 (the spacing's other side): once servedGroupsMemoTTL has
// passed since the last read started, the next decision reads again; an
// invalidation allows one read at once.
func TestIssue1817_FailingReads_NextReadAfterTTLOrInvalidation(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	d.fail.Store(true)
	rw.SetDiscoveryClient(d)
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	if n := d.calls.Load(); n != 1 {
		t.Fatalf("PRE: %d reads, want 1", n)
	}
	servedReadMu.Lock()
	servedLastRead.startedAt = servedLastRead.startedAt.Add(-servedGroupsMemoTTL)
	servedReadMu.Unlock()
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	if n := d.calls.Load(); n != 2 {
		t.Fatalf("a decision %s after the last read started made %d reads in all; want 2", servedGroupsMemoTTL, n)
	}
	InvalidateServedGroupsMemo()
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	if n := d.calls.Load(); n != 3 {
		t.Fatalf("an invalidation then two decisions: %d reads in all; want 3 (one for the new generation)", n)
	}
}

// #1819 review round 3 SF-B: unaggregated (legacy) discovery reports no failed
// versions whatever the apiserver's backends are doing, so its list decides no
// absence answer, even from a client that has GroupsAndMaybeResources.
func TestIssue1817_LegacyDiscovery_IsUndecided(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	d.legacy.Store(true)
	rw.SetDiscoveryClient(d)
	u1817Prime(d)
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a legacy (unaggregated) discovery list, which cannot report a failed version, answered the read")
	}
	if !groupAuthoritativelyAbsent(d, u1817GVR.Group) {
		t.Fatal("the #119 registration check stopped reading a legacy list")
	}
}

// #1819 review round 3 SF-A: the CRD bridge sees a CRD ADD before the
// apiserver lists its group. The list read after the event still lacks the
// group, and is fresh. A version the apiserver serves through the CRD (its
// spec serves it, and the CRD is Established) is not absent: the read is
// dialled. A version the spec does not serve is still answered. (Round 4: the
// CRD carries its Established condition; one that is not serving yet is
// TestIssue1817_CRDNotServing_IsAnswered.)
func TestIssue1817_CRDAddBeforeDiscoveryListsIt_IsUndecided(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served before the CRD exists")
	}
	crd := u1817CRD("NamesAccepted", "Established")
	n := 0
	drive218(t, &n, crd, crdLifecycleAdd)
	// The bridge invalidated the list; the next decision re-reads it, and the
	// apiserver does not list the group yet.
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	if v := servedView.Load(); !v.fresh() || v.serves(u1817GVR.Group, u1817GVR.Version) {
		t.Fatal("PRE: a fresh list read after the CRD event that still lacks the group")
	}
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a version the CRD the bridge just saw serves was answered not served from a list read before the apiserver listed it")
	}
	if !AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Group: u1817GVR.Group, Version: "v9", Resource: u1817GVR.Resource}) {
		t.Fatal("a version the CRD's spec does not serve was not answered")
	}
}

// u1817Held registers an answer for a cell holding an edge on the agents
// resource, on a fresh list that lacks the group.
func u1817Held(t *testing.T, d *u1817Groups, key string) {
	t.Helper()
	cell := u1817Cell(key, u1817GVR)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	u1817Note(cell, u1817GVR)
	if n := UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("PRE: %d entries, want 1", n)
	}
}

// #1819 review round 3 SF-D (a): while an answer is held, the discovery
// refresh does not wait for its observation read, which delivers its own
// marks: the confirm pass never queues behind a slow discovery. (It replaces
// round 2's N4 arm, which checked that the refresh honoured its ctx while it
// waited; round 4 N-2: with no wait, that arm could not fail.)
func TestIssue1817_Refresh_DoesNotWaitForTheObservationRead(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	u1817Held(t, d, "k-sfd-a")
	d.block()
	t.Cleanup(d.release)
	done := make(chan struct{})
	go func() { rw.RefreshDiscovery(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RED: the discovery refresh waited on its observation read (discovery hangs)")
	}
}

// #1819 review round 3 SF-D (b): while an answer is held, a spec-changing CRD
// event does not make the serial CRD worker wait for a discovery read.
func TestIssue1817_CRDWorker_DoesNotWaitForTheObservationRead(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	u1817Held(t, d, "k-sfd-b")
	d.block()
	t.Cleanup(d.release)
	crd := crd218("widgets.g1817.io", "g1817.io", []map[string]any{crdVer218("v1", true, true, "foo")}, nil)
	crdDiscoverySingleton().submitCRDLifecycleEvent(crd, crdLifecycleAdd)
	if !WaitCRDDiscoveryProcessedForTest(1, 2000) {
		t.Fatal("RED: the CRD worker waited on the observation read (discovery hangs) and processed nothing")
	}
}

// #1819 review round 3 nit 3: concurrent late notes of one resource share one
// dirty-mark (its two forward-index scans run once).
func TestIssue1817_LateNotes_ShareOneMark(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	c1 := u1817Cell("k-late-1", u1817GVR)
	c2 := u1817Cell("k-late-2", u1817GVR)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	d.served.Store(true)
	InvalidateServedGroupsMemo()
	u1817Prime(d) // the served list is published; nothing is held
	var mu sync.Mutex
	counts := map[string]int{}
	gate := make(chan struct{})
	Deps().SetRefreshHook(func(k string, _ schema.GroupVersionResource) {
		mu.Lock()
		counts[k]++
		mu.Unlock()
		<-gate
	})
	t.Cleanup(func() { Deps().SetRefreshHook(nil) })
	total := func() int {
		mu.Lock()
		defer mu.Unlock()
		return counts["k-late-1"] + counts["k-late-2"]
	}
	u1817Note(c1, u1817GVR)
	u1817Eventually(t, func() bool { return total() >= 1 }, "the late note's mark never started")
	u1817Note(c2, u1817GVR) // while the first mark runs
	time.Sleep(50 * time.Millisecond)
	close(gate)
	u1817Eventually(t, func() bool { return total() >= 2 }, "the late note's mark never finished")
	time.Sleep(100 * time.Millisecond) // a second mark, if one was started, lands here
	mu.Lock()
	a, b := counts["k-late-1"], counts["k-late-2"]
	mu.Unlock()
	if a != 1 || b != 1 {
		t.Fatalf("RED: two concurrent late notes of one resource marked its cells %d/%d times; want 1/1 (one shared mark)", a, b)
	}
}

// #1819 review round 3 SF-C: the prune's note-sequence guard. An answer noted
// again between the prune's edge lookup and its delete phase (a new cell
// recorded its edge after the lookup) is kept.
func TestIssue1817_Prune_KeepsAnEntryNotedDuringTheEdgeLookup(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	u1817Held(t, d, "k-prune-a")
	Deps().RemoveL1Key("k-prune-a") // the first cell is gone: no edge left
	hook := func() { u1817Note(u1817Cell("k-prune-b", u1817GVR), u1817GVR) }
	pruneEdgeLookupHook.Store(&hook)
	t.Cleanup(func() { pruneEdgeLookupHook.Store(nil) })
	pruneUnservedAnswers()
	if n := UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("an answer noted during the prune's edge lookup was dropped (%d entries, want 1): its new cell is never re-resolved", n)
	}
}

// #1819 review N1, with a seam: a read publishes its list before it leaves
// the in-flight slot, so a caller that finds no read in flight finds the list.
// The hook runs between the two steps.
func TestIssue1817_Read_PublishesBeforeLeavingTheSlot(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	var mu sync.Mutex
	var violated, ran bool
	hook := func() {
		servedReadMu.Lock()
		free := servedReadInFlight == nil
		servedReadMu.Unlock()
		mu.Lock()
		ran = true
		if free || servedView.Load() == nil {
			violated = true // between the two steps: the slot must be held, the list published
		}
		mu.Unlock()
	}
	servedReadPublishedHook.Store(&hook)
	t.Cleanup(func() { servedReadPublishedHook.Store(nil) })
	u1817Prime(d)
	u1817WaitIdle(t)
	mu.Lock()
	defer mu.Unlock()
	if !ran {
		t.Fatal("PRE: the hook did not run")
	}
	if violated {
		t.Fatal("the read left the in-flight slot before it published its list: a caller in between finds neither")
	}
}

// u1817CRD is the agents CRD, serving u1817GVR's version in its spec, with the
// status conditions named set True (none: a CRD the apiserver has not
// accepted yet). "NamesAccepted=False" sets that condition False.
func u1817CRD(conds ...string) *unstructured.Unstructured {
	crd := crd218(u1817GVR.Resource+"."+u1817GVR.Group, u1817GVR.Group, []map[string]any{crdVer218(u1817GVR.Version, true, true, "foo")}, nil)
	crd.Object["spec"].(map[string]any)["names"] = map[string]any{"plural": u1817GVR.Resource, "singular": "agent", "kind": "Agent", "listKind": "AgentList"}
	if len(conds) > 0 {
		var cs []any
		for _, c := range conds {
			status := "True"
			if i := strings.Index(c, "="); i >= 0 {
				c, status = c[:i], c[i+1:]
			}
			cs = append(cs, map[string]any{"type": c, "status": status})
		}
		crd.Object["status"] = map[string]any{"conditions": cs}
	}
	return crd
}

// #1819 review round 4 SF-1: a "not served" answer held from before the CRD
// existed. The CRD's ADD arrives before the apiserver serves it (no status
// yet), and its discovery read still lacks the group. The apiserver starts
// serving it when the CRD's status says so (NamesAccepted, then Established),
// which is a status UPDATE: no spec fingerprint changes, so no discovery read
// follows. That UPDATE alone must dirty-mark the held answer within 1 s. No
// discovery refresh runs in this arm (RefreshDiscovery is never called).
func TestIssue1817_CRDBecomesServed_MarksHeldAnswers_NoRefresh(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	marks := u1817CaptureMarks(t)
	u1817Held(t, d, "k-r4-held")
	n := 0
	drive218(t, &n, u1817CRD(), crdLifecycleAdd)
	u1817WaitIdle(t)
	if marks.count("k-r4-held") != 0 {
		t.Fatal("PRE: the CRD ADD marked the answer while the apiserver does not serve the CRD yet")
	}
	calls := d.calls.Load()
	drive218(t, &n, u1817CRD("NamesAccepted", "Established"), crdLifecycleUpdate)
	deadline := time.Now().Add(time.Second)
	for marks.count("k-r4-held") == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if marks.count("k-r4-held") != 1 {
		t.Fatalf("RED: the CRD became served (Established) and the cell holding its 404 was not marked within 1s (marks %d): "+
			"it keeps the 404 until a discovery refresh", marks.count("k-r4-held"))
	}
	if UnservedAnswersRegisteredForTest() != 0 {
		t.Fatal("the marked answer is still held")
	}
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("the re-resolve was answered not served from the list that predates the CRD being served")
	}
	t.Logf("discovery reads after the status UPDATE: %d", d.calls.Load()-calls)
}

// #1819 review round 4 SF-1, the held-nothing variant. Two decisions were
// taken on the list from before the CRD. The CRD ADD comes while nothing is
// held, so its observation returns at once. One answer is noted between the
// ADD and the status UPDATE that makes the CRD served: the UPDATE marks it
// within 1 s, with no discovery refresh. The other is noted after the
// UPDATE's mark has run (its resolve decided before the event; its Put may
// land after that mark): the note itself marks it again, on the late-note
// path, and holds nothing.
func TestIssue1817_CRDBecomesServed_AnswersNotedAroundIt_AreMarked(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	marks := u1817CaptureMarks(t)
	before := u1817Cell("k-r4-before", u1817GVR)
	after := u1817Cell("k-r4-after", u1817GVR)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) || !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	n := 0
	drive218(t, &n, u1817CRD(), crdLifecycleAdd) // nothing held
	u1817WaitIdle(t)
	u1817Note(before, u1817GVR)
	if UnservedAnswersRegisteredForTest() != 1 {
		t.Fatal("PRE: the answer noted while the CRD is not served yet is held")
	}
	drive218(t, &n, u1817CRD("NamesAccepted", "Established"), crdLifecycleUpdate)
	deadline := time.Now().Add(time.Second)
	for marks.count("k-r4-before") == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if marks.count("k-r4-before") != 1 {
		t.Fatalf("RED: the answer noted before the CRD became served was not marked within 1s (marks %d)", marks.count("k-r4-before"))
	}
	u1817WaitIdle(t) // the UPDATE's mark has run: it reached every cell with an edge, "after" included
	m0 := marks.count("k-r4-after")
	u1817Note(after, u1817GVR)
	u1817WaitIdle(t)
	if got := marks.count("k-r4-after") - m0; got != 1 {
		t.Fatalf("RED: an answer noted after the CRD became served was marked %d times by its own note; want 1 (the late-note path)", got)
	}
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("an answer noted after the CRD became served is held (%d entries); want 0", n)
	}
}

// #1819 review round 4 N-1: a CRD the apiserver never serves (its names are
// not accepted, so it never becomes Established) leaves the answer to the
// discovery list: the apiserver answers 404 too, and a read of it is not
// dialled again and again.
func TestIssue1817_CRDNotServing_IsAnswered(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	n := 0
	drive218(t, &n, u1817CRD("NamesAccepted=False"), crdLifecycleAdd)
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	if v := servedView.Load(); !v.fresh() {
		t.Fatal("PRE: a fresh list read after the CRD event")
	}
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a CRD the apiserver does not serve (NamesAccepted=False, not Established) made its version undecided: " +
			"every seed pass dials it")
	}
}

// #1819 review round 4 SF-2: a read in flight under generation G, then an
// invalidation, then an observation: the read that follows, under G+1, runs,
// publishes and marks. Here the G read finds the group absent and the next
// read finds it served.
func TestIssue1817_Rerun_AfterInvalidation_PublishesAndMarks(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	marks := u1817CaptureMarks(t)
	u1817Held(t, d, "k-rerun")
	d.servedFrom.Store(d.calls.Load() + 2) // the read after the next one serves the group
	d.block()
	t.Cleanup(d.release)
	ObserveServedGroups() // the G read starts and hangs
	u1817Eventually(t, func() bool { return d.inFlight.Load() == 1 }, "PRE: the observation started no read")
	InvalidateServedGroupsMemo()
	ObserveServedGroups() // a read is in flight under an older generation
	d.release()
	u1817Eventually(t, func() bool { return marks.count("k-rerun") == 1 && UnservedAnswersRegisteredForTest() == 0 },
		"the read under the new generation did not run, publish and mark: the answer outlives an invalidation that "+
			"came while an older read was in flight")
	if v := servedView.Load(); v == nil || !v.serves(u1817GVR.Group, u1817GVR.Version) || !v.fresh() {
		t.Fatal("the new generation's list was not published")
	}
}

// #1819 review round 4 N-5: the read that follows reads the client of the
// observation that asked for it, not the older read's.
func TestIssue1817_Rerun_ReadsTheCurrentClient(t *testing.T) {
	rw := u1817Watcher(t)
	old := &u1817Groups{}
	rw.SetDiscoveryClient(old)
	marks := u1817CaptureMarks(t)
	u1817Held(t, old, "k-rerun-client")
	cur := &u1817Groups{}
	cur.served.Store(true)
	old.block()
	t.Cleanup(old.release)
	observeServedGroups(old)
	u1817Eventually(t, func() bool { return old.inFlight.Load() == 1 }, "PRE: the observation started no read")
	InvalidateServedGroupsMemo()
	observeServedGroups(cur)
	old.release()
	u1817Eventually(t, func() bool { return marks.count("k-rerun-client") == 1 },
		"RED: the read that followed re-read the older client, not the one the current observation gave")
	if cur.calls.Load() != 1 {
		t.Fatalf("the current client was read %d times; want 1", cur.calls.Load())
	}
}

// #1819 review round 4 N-4: a spec-changing CRD event does not run the
// registry's prune (one pass over the dependency index) on the serial CRD
// worker. The prune is held here; the worker must still process the event.
func TestIssue1817_CRDWorker_DoesNotPrune(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	u1817Held(t, d, "k-r4-prune")
	gate := make(chan struct{})
	var once sync.Once
	open := func() { once.Do(func() { close(gate) }) }
	hook := func() { <-gate }
	pruneEdgeLookupHook.Store(&hook)
	t.Cleanup(func() { open(); pruneEdgeLookupHook.Store(nil) })
	crd := crd218("widgets.g1817.io", "g1817.io", []map[string]any{crdVer218("v1", true, true, "foo")}, nil)
	crdDiscoverySingleton().submitCRDLifecycleEvent(crd, crdLifecycleAdd)
	ok := WaitCRDDiscoveryProcessedForTest(1, 2000)
	open()
	if !ok {
		t.Fatal("RED: the CRD worker ran the registry's prune (held here) and processed nothing")
	}
}

// #1819 review round 5 SF-a: the apiserver serves a CRD once its NamesAccepted
// OR its Established condition is True (crdServing, the CR handler's own
// test). With several apiservers Established follows NamesAccepted after 5 s,
// and the handler serves in between. Each condition alone, on a CRD ADD: the
// answer held from before the CRD is marked, and a decision on a fresh list
// that does not list the group yet dials (no 404 is answered, so none is
// stored).
func TestIssue1817_CRDServingOnEitherCondition_MarksAndDials(t *testing.T) {
	for _, cond := range []string{"NamesAccepted", "Established"} {
		t.Run(cond+"Only", func(t *testing.T) {
			rw := u1817Watcher(t)
			d := &u1817Groups{}
			rw.SetDiscoveryClient(d)
			setup218(t)
			marks := u1817CaptureMarks(t)
			key := "k-r5-" + cond
			u1817Held(t, d, key)
			n := 0
			drive218(t, &n, u1817CRD(cond), crdLifecycleAdd)
			u1817WaitIdle(t)
			if got := marks.count(key); got != 1 {
				t.Fatalf("RED: a CRD with only %s True (the apiserver serves it) marked the held answer %d times; want 1", cond, got)
			}
			if n := UnservedAnswersRegisteredForTest(); n != 0 {
				t.Fatalf("RED: the answer is still held (%d entries) after the apiserver started serving the CRD (%s only)", n, cond)
			}
			_ = AnswerUnservedGroup(context.Background(), u1817GVR)
			u1817WaitIdle(t)
			if v := servedView.Load(); !v.fresh() || v.serves(u1817GVR.Group, u1817GVR.Version) {
				t.Fatal("PRE: a fresh list read after the CRD event that still lacks the group")
			}
			if AnswerUnservedGroup(context.Background(), u1817GVR) {
				t.Fatalf("RED: a version the apiserver serves through a CRD with only %s True was answered not served", cond)
			}
		})
	}
}

// #1819 review round 5 SF-b: a CRD's DELETE clears its serving record. An
// Established CRD makes its version undecided (it dials); once the CRD is
// deleted, a fresh list that does not list the group answers the read again.
// Without the clear, a deleted group would be dialled on every seed pass.
func TestIssue1817_CRDDeleted_ServingRecordCleared_IsAnswered(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	crd := u1817CRD("NamesAccepted", "Established")
	n := 0
	drive218(t, &n, crd, crdLifecycleAdd)
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	if v := servedView.Load(); !v.fresh() || v.serves(u1817GVR.Group, u1817GVR.Version) {
		t.Fatal("PRE: a fresh list read after the CRD ADD that lacks the group")
	}
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: a version an Established CRD serves must dial")
	}
	drive218(t, &n, crd, crdLifecycleDelete)
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	if v := servedView.Load(); !v.fresh() || v.serves(u1817GVR.Group, u1817GVR.Version) {
		t.Fatal("PRE: a fresh list read after the CRD DELETE that lacks the group")
	}
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: the CRD was deleted and its version is still undecided: the deleted group is dialled on every pass")
	}
}

// #1819 review round 5 N-a: a CRD present at boot arrives in the CRD
// informer's initial list, which never reaches the lifecycle bridge. The
// apiserver serves it (NamesAccepted True) but discovery does not list it yet
// (not Established). Its serving versions are still recorded: a decision on a
// fresh list that lacks the group dials, an answer held from before the
// initial list is marked, and none of the bridge's ADD work runs.
func TestIssue1817_InitialListCRD_Serving_Dials(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	marks := u1817CaptureMarks(t)
	u1817Held(t, d, "k-r5-boot")
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served before the CRD informer's initial list")
	}
	rw.depEventHandler(crdGVR).OnAdd(u1817CRD("NamesAccepted"), true)
	u1817WaitIdle(t)
	if v := servedView.Load(); !v.fresh() || v.serves(u1817GVR.Group, u1817GVR.Version) {
		t.Fatal("PRE: the list that lacks the group is still fresh")
	}
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a CRD present at boot that the apiserver serves (NamesAccepted) was answered not served: " +
			"its 404 is stored until its next UPDATE or discovery read")
	}
	if got := marks.count("k-r5-boot"); got != 1 {
		t.Fatalf("RED: the answer held from before the initial list was marked %d times; want 1", got)
	}
	if s := CRDDiscoveryStatsSnapshot(); s.EventsEnqueued != 0 || s.DiscoveryInvoked != 0 {
		t.Fatalf("an initial-list CRD ran the bridge's ADD work (enqueued %d, discovery %d); want only the serving record",
			s.EventsEnqueued, s.DiscoveryInvoked)
	}
}

// u1817Verdict is the Put-gate verdict of a resolve on ctx that answered gvr
// "not served" (NoteUnservedAnswer, with the definite-answer bumps
// recordUnservedAnswer makes), for a cell of class.
func u1817Verdict(ctx context.Context, gvr schema.GroupVersionResource, class string) PutVerdict {
	rctx, g := WithChildPutGateSinks(ctx)
	g.Stage.Bump("agents", "")
	g.Forbidden.BumpStage()
	NoteUnservedAnswer(rctx, gvr)
	return PutGateVerdict(g, class)
}

// #1819 review round 6 SF-2 (round 7 N-1: each class on its own registry, and
// the identity-free rows test the registration, not only the Put-gate). The
// same resolve's answer is registered when an identity-bound cell stores it.
// For an identity-free class the verdict carries no answer at all, so even a
// write that ignored its decline would register nothing.
func TestIssue1817_Registration_FollowsTheCellsClass(t *testing.T) {
	for _, class := range append(IdentityFreeClasses(), "restactions", "widgets", CacheEntryClassRAFullList) {
		t.Run(class, func(t *testing.T) {
			rw := u1817Watcher(t)
			setSnapshot1233(t, &RBACSnapshot{Synced: true}) // the store admits writes only on a complete snapshot (#1233)
			d := &u1817Groups{}
			rw.SetDiscoveryClient(d)
			u1817Prime(d)
			if !AnswerUnservedGroup(context.Background(), u1817GVR) {
				t.Fatal("PRE: the group must be answered not served")
			}
			key := "k-r7-" + class
			v := u1817Verdict(u1817Cell(key, u1817GVR), u1817GVR, class)
			if IsIdentityFreeClass(class) {
				if v.Store() {
					t.Fatalf("PRE: the Put-gate admitted a stage error into the identity-free class %s", class)
				}
				registerStoredUnserved(v, key) // as a write that ignored the decline would
				if n := UnservedAnswersRegisteredForTest(); n != 0 {
					t.Fatalf("RED: an identity-free %s cell's verdict registered %d entries; want 0", class, n)
				}
				return
			}
			if !v.Store() || !v.DenialOnly() {
				t.Fatalf("PRE: the Put-gate did not admit a denial-only %s cell (%+v)", class, v)
			}
			if !newResolvedCache(100, 1<<30, time.Hour).PutResolved(v, key, &ResolvedEntry{RawJSON: []byte(`{"agents":0}`)}) {
				t.Fatalf("PRE: the %s cell was not stored", class)
			}
			if n := UnservedAnswersRegisteredForTest(); n != 1 {
				t.Fatalf("RED: a stored identity-bound %s cell holding the 404: %d entries; want 1", class, n)
			}
		})
	}
}

// #1819 review round 7 S-1: every verdict-gated write that can store a cell
// registers the answers its verdict carries. One row per writer; a row fails
// alone when its writer does not register. Round 8 N3: and only when it
// stored. Each row also runs a refused write (the store admits no write on an
// incomplete RBAC snapshot, #1233; a replace writer never inserts, so it is
// refused on an absent key) and requires nothing registered.
func TestIssue1817_EveryGatedWriter_RegistersTheStoredAnswer(t *testing.T) {
	entry := func() *ResolvedEntry { return &ResolvedEntry{RawJSON: []byte(`{"agents":0}`)} }
	full := func() map[string]any { return map[string]any{"agents": 0} }
	raIn := ResolvedKeyInputs{CacheEntryClass: CacheEntryClassRAFullList, Group: "templates.krateo.io", Version: "v1", Resource: "restactions", Namespace: "ns", Name: "ra"}
	// live seeds a resident cell for the replace writers (they never insert).
	live := func(c *ResolvedCacheStore, key string) {
		if !c.PutResolved(PutVerdict{decision: PutStore}, key, entry()) {
			t.Fatal("PRE: the resident cell was not stored")
		}
	}
	type writer func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool
	rows := []struct {
		name  string
		class string
		write writer
	}{
		{"PutResolved", "restactions", func(_ context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.PutResolved(v, key, entry())
		}},
		{"PutResolvedIfGen", "restactions", func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.PutResolvedIfGen(ctx, v, key, entry(), c.CaptureGen(key))
		}},
		{"PutResolvedIfGenOutcome", "restactions", func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.PutResolvedIfGenOutcome(ctx, v, key, entry(), c.CaptureGen(key)).Stored()
		}},
		{"PutResolvedThenRemark", "restactions", func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.PutResolvedThenRemark(ctx, v, key, entry()).Stored()
		}},
		{"PutResolvedEndingKnownStale", "widgets", func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.PutResolvedEndingKnownStale(ctx, v, key, entry()).Stored()
		}},
		{"ReplaceResolvedIfGen", "restactions", func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.ReplaceResolvedIfGen(ctx, v, key, entry(), c.CaptureGen(key))
		}},
		{"ReplaceResolvedIfGenRefresh", "restactions", func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.ReplaceResolvedIfGenRefresh(ctx, v, key, entry(), c.CaptureGen(key)).Stored()
		}},
		{"PutRAFullList", CacheEntryClassRAFullList, func(_ context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			_, _ = c.PutRAFullList(v, key, raIn, full())
			_, ok := c.GetNoTouch(key)
			return ok
		}},
		{"PutRAFullListIfGen", CacheEntryClassRAFullList, func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.PutRAFullListIfGen(ctx, v, key, raIn, full(), c.CaptureGen(key))
		}},
		{"PutRAFullListIfGenOutcome", CacheEntryClassRAFullList, func(ctx context.Context, c *ResolvedCacheStore, v PutVerdict, key string) bool {
			return c.PutRAFullListIfGenOutcome(ctx, v, key, raIn, full(), "", c.CaptureGen(key)).Stored()
		}},
	}
	for _, r := range rows {
		replace := strings.HasPrefix(r.name, "Replace")
		for _, stored := range []bool{true, false} {
			name := r.name + "/stored"
			if !stored {
				name = r.name + "/refused"
			}
			t.Run(name, func(t *testing.T) {
				rw := u1817Watcher(t)
				setSnapshot1233(t, &RBACSnapshot{Synced: true}) // the store admits writes only on a complete snapshot (#1233)
				d := &u1817Groups{}
				rw.SetDiscoveryClient(d)
				u1817Prime(d)
				key := "k-r7-writer-" + r.name
				cell := u1817Cell(key, u1817GVR)
				v := u1817Verdict(cell, u1817GVR, r.class)
				if !v.Store() || !v.DenialOnly() {
					t.Fatalf("PRE: a denial-only verdict (%+v)", v)
				}
				c := newResolvedCache(100, 1<<30, time.Hour)
				switch {
				case stored && replace:
					live(c, key)
				case !stored && !replace:
					setSnapshot1233(t, &RBACSnapshot{}) // incomplete: the store admits no write
				}
				if got := r.write(cell, c, v, key); got != stored {
					t.Fatalf("PRE: %s stored=%v; want %v", r.name, got, stored)
				}
				want := 0
				if stored {
					want = 1
				}
				if n := UnservedAnswersRegisteredForTest(); n != want {
					t.Fatalf("RED: %s (stored=%v) with a cell holding the 404: %d entries; want %d", r.name, stored, n, want)
				}
			})
		}
	}
}

// #1819 review round 7 B-1: a seed-memo hit stores a cell whose resolve never
// ran. The producer resolved under the memo's capture (its own Put refused:
// nothing of it is stored); a sibling hits the memo, replays the producer's
// effects onto its own sinks and stores its cell. That cell holds the 404, so
// it is registered for the sibling's key and marked when the group appears.
func TestIssue1817_MemoHit_StoredCellIsRegistered(t *testing.T) {
	rw := u1817Watcher(t)
	setSnapshot1233(t, &RBACSnapshot{Synced: true}) // the store admits writes only on a complete snapshot (#1233)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	marks := u1817CaptureMarks(t)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	// The producer: its resolve, under the capture; its own Put is refused.
	pctx, capture := WithPutGateEffectsCapture(u1817Cell("k-r7-producer", u1817GVR))
	StageErrorSinkFromContext(pctx).Bump("agents", "")
	PerIdentityForbiddenSinkFromContext(pctx).BumpStage()
	NoteUnservedAnswer(pctx, u1817GVR)
	effects := capture.Effects()
	// The sibling: a memo hit on its own cell.
	hit := u1817Cell("k-r7-hitter", u1817GVR)
	hctx, g := WithChildPutGateSinks(hit)
	effects.Replay(hctx)
	v := PutGateVerdict(g, "restactions")
	if !v.Store() || !v.DenialOnly() {
		t.Fatalf("PRE: the hitter's replayed verdict is not a denial-only store (%+v)", v)
	}
	// Round 8 N3: a hit whose write is refused (an incomplete snapshot: the
	// store admits no write, #1233) registers nothing.
	store := newResolvedCache(100, 1<<30, time.Hour)
	setSnapshot1233(t, &RBACSnapshot{})
	if store.PutResolved(v, "k-r7-hitter", &ResolvedEntry{RawJSON: []byte(`{"agents":0}`)}) {
		t.Fatal("PRE: the store admitted a write on an incomplete snapshot")
	}
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("RED: a memo hit whose write was refused registered %d entries; want 0", n)
	}
	setSnapshot1233(t, &RBACSnapshot{Synced: true})
	if !store.PutResolved(v, "k-r7-hitter", &ResolvedEntry{RawJSON: []byte(`{"agents":0}`)}) {
		t.Fatal("PRE: the hitter's cell was not stored")
	}
	if n := UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("RED: a memo hit stored the 404 and registered %d entries; want 1 (else the sibling keeps it until its TTL)", n)
	}
	d.served.Store(true)
	InvalidateServedGroupsMemo()
	_ = AnswerUnservedGroup(context.Background(), u1817GVR)
	u1817WaitIdle(t)
	if marks.count("k-r7-hitter") != 1 {
		t.Fatalf("RED: the group appeared and the memo-served cell was marked %d times; want 1", marks.count("k-r7-hitter"))
	}
}

// #1819 review round 6 N-1: the serving record has two writers (the bridge
// worker and the CRD informer's delivery goroutine). Its read-compute-write is
// one step, so concurrent records of the same newly served CRD report the
// version as started exactly once.
func TestIssue1817_ServingRecord_StartedReportedOnce(t *testing.T) {
	for round := 0; round < 200; round++ {
		c := &crdDiscovery{}
		crd := u1817CRD("NamesAccepted")
		var started atomic.Int64
		var wg sync.WaitGroup
		gate := make(chan struct{})
		for w := 0; w < 8; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-gate
				started.Add(int64(len(c.recordServingVersions(crd))))
			}()
		}
		close(gate)
		wg.Wait()
		if n := started.Load(); n != 1 {
			t.Fatalf("RED (round %d): the version was reported started %d times by 8 concurrent records; want 1", round, n)
		}
	}
}

// #1819 review round 6 N-2: a malformed CRD in the initial list (here a value
// no JSON copy can take, which panics the deep copy of its versions) does not
// panic the CRD informer's listener goroutine: the record is skipped and the
// panic counted.
func TestIssue1817_InitialListCRD_Malformed_DoesNotPanic(t *testing.T) {
	rw := u1817Watcher(t)
	setup218(t)
	crd := u1817CRD("NamesAccepted")
	crd.Object["spec"].(map[string]any)["versions"] = []any{make(chan int)}
	p0 := CRDDiscoveryStatsSnapshot().PanicsRecovered
	rw.depEventHandler(crdGVR).OnAdd(crd, true)
	if got := CRDDiscoveryStatsSnapshot().PanicsRecovered - p0; got != 1 {
		t.Fatalf("the malformed initial-list CRD: %d panics recovered; want 1", got)
	}
	if crdDiscoverySingleton().apiserverServes(u1817GVR) {
		t.Fatal("a malformed CRD was recorded as serving")
	}
}

// #1819 review round 8 N2: an inert (dry-run) memo hit notes no "not served"
// answer, as an inert resolve's NoteUnservedAnswer notes none.
func TestIssue1817_Replay_InertNotesNothing(t *testing.T) {
	pctx, capture := WithPutGateEffectsCapture(context.Background())
	NoteUnservedAnswer(pctx, u1817GVR)
	e := capture.Effects()
	if e.Unserved == nil {
		t.Fatal("PRE: the producer's effects carry no answer")
	}
	ictx, g := WithChildPutGateSinks(WithInert(context.Background()))
	e.Replay(ictx)
	if got := g.Forbidden.unservedGVRs(); len(got) != 0 {
		t.Fatalf("RED: an inert replay noted %v", got)
	}
	hctx, h := WithChildPutGateSinks(context.Background())
	e.Replay(hctx)
	if got := h.Forbidden.unservedGVRs(); len(got) != 1 {
		t.Fatalf("PRE: a normal replay noted %v; want the one answer", got)
	}
}
