package cache

// unserved_group_answer_test.go — #1817: the absent-group answer's decision and
// its re-resolve when the group is served, whatever made it appear.

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
// reads running at once.
type u1817Groups struct {
	served, fail, otherVersion atomic.Bool
	stale, legacy              atomic.Bool
	calls                      atomic.Int64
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
	d.calls.Add(1)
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
	case d.served.Load():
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
	NoteUnservedAnswer(WithInert(cell), u1817GVR)
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("an inert resolve's recorded answer left %d entries; want 0", n)
	}
	NoteUnservedAnswer(cell, u1817GVR)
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
	NoteUnservedAnswer(ctx, u1817GVR)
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
	NoteUnservedAnswer(ctx, u1817GVR)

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
	NoteUnservedAnswer(cell, u1817GVR)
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
	NoteUnservedAnswer(cell, u1817GVR)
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

// #1819 review N4: the refresher's observation returns when its ctx is
// cancelled, even while the discovery read hangs. (Round 3 SF-D: it no longer
// waits for the read at all; TestIssue1817_Refresh_DoesNotWaitForTheObservationRead.)
func TestIssue1817_Observation_HonoursTheRefreshersCtx(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	cell := u1817Cell("k-n4", u1817GVR)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	NoteUnservedAnswer(cell, u1817GVR)
	d.block()
	t.Cleanup(d.release)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { rw.RefreshDiscovery(ctx); close(done) }()
	time.Sleep(50 * time.Millisecond) // the observation is waiting on the hanging read
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RED: the discovery refresh ignored its cancelled ctx and kept waiting on the hanging read")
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
	NoteUnservedAnswer(context.Background(), u1817GVR) // no cell at all
	other := u1817Cell("k-other", schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"})
	NoteUnservedAnswer(other, u1817GVR) // a cell with no edge on the resource
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("RED: %d entries for answers no cell can be re-resolved by; want 0", n)
	}
	NoteUnservedAnswer(u1817Cell("k-held", u1817GVR), u1817GVR)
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
	NoteUnservedAnswer(cell, u1817GVR)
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
// group, and is fresh. A version the CRD's spec serves is not absent: the read
// is dialled. A version the spec does not serve is still answered.
func TestIssue1817_CRDAddBeforeDiscoveryListsIt_IsUndecided(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	setup218(t)
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served before the CRD exists")
	}
	crd := crd218("agents.kagent.dev", u1817GVR.Group, []map[string]any{crdVer218(u1817GVR.Version, true, true, "foo")}, nil)
	crd.Object["spec"].(map[string]any)["names"] = map[string]any{"plural": u1817GVR.Resource, "singular": "agent", "kind": "Agent", "listKind": "AgentList"}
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
	NoteUnservedAnswer(cell, u1817GVR)
	if n := UnservedAnswersRegisteredForTest(); n != 1 {
		t.Fatalf("PRE: %d entries, want 1", n)
	}
}

// #1819 review round 3 SF-D (a): while an answer is held, the discovery
// refresh does not wait for its observation read, which delivers its own
// marks: the confirm pass never queues behind a slow discovery.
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
	NoteUnservedAnswer(c1, u1817GVR)
	u1817Eventually(t, func() bool { return total() >= 1 }, "the late note's mark never started")
	NoteUnservedAnswer(c2, u1817GVR) // while the first mark runs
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
	hook := func() { NoteUnservedAnswer(u1817Cell("k-prune-b", u1817GVR), u1817GVR) }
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
