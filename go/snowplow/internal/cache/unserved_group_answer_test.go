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
)

var u1817GVR = schema.GroupVersionResource{Group: "kagent.dev", Version: "v1alpha2", Resource: "agents"}

// u1817Groups is a ServerGroups double: the rbac group always, the agents
// group at the agents version while served (at v1 while otherVersion); fail
// makes ServerGroups error. block makes ServerGroups hang until release;
// inFlight / maxInFlight count the calls running at once.
type u1817Groups struct {
	served, fail, otherVersion atomic.Bool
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
		return nil, errors.New("discovery unavailable")
	}
	l := &metav1.APIGroupList{Groups: []metav1.APIGroup{u1817Group("rbac.authorization.k8s.io", "v1")}}
	var vs []string
	if d.served.Load() {
		vs = append(vs, u1817GVR.Version)
	}
	if d.otherVersion.Load() {
		vs = append(vs, "v1")
	}
	if len(vs) > 0 {
		l.Groups = append(l.Groups, u1817Group(u1817GVR.Group, vs...))
	}
	return l, nil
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
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("a failed ServerGroups (no prior snapshot) was read as absence")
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
	Deps().RecordList(bg, "k-list", u1817GVR, "")
	u1817Prime(d)
	if !AnswerUnservedGroup(bg, u1817GVR) {
		t.Fatal("PRE: a normal resolve was not answered")
	}
	NoteUnservedAnswer(inert, u1817GVR)
	if n := UnservedAnswersRegisteredForTest(); n != 0 {
		t.Fatalf("an inert resolve's recorded answer left %d entries; want 0", n)
	}
	NoteUnservedAnswer(bg, u1817GVR)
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
	if AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("RED: a list that is no longer fresh, whose re-read failed, answered the read: staleness became absence")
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
	if c.putIfGen(ctx, K, body375(`{"agents":0}`), gen0) && rl.count(K) != 1 {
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
	if n := d.calls.Load(); n != 1 {
		t.Fatalf("the boot observation read ServerGroups %d times; want 1", n)
	}
	rw.RefreshDiscovery(context.Background())
	if n := d.calls.Load(); n != 1 {
		t.Fatalf("the observation read ServerGroups again (%d calls) with no absence answer held", n)
	}

	ctx := context.Background()
	Deps().RecordList(ctx, "k-list", u1817GVR, "")
	Deps().Record(ctx, "k-get", u1817GVR, "agents", "helper")
	Deps().Record(ctx, "k-other", schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "x", "y")
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	NoteUnservedAnswer(ctx, u1817GVR)

	// Still absent: an observation marks nothing.
	rw.RefreshDiscovery(ctx)
	if marks.count("k-list")+marks.count("k-get") != 0 {
		t.Fatal("cells were marked while the group is still absent")
	}

	d.served.Store(true) // an APIService appears: no CRD, no CRD event
	rw.RefreshDiscovery(ctx)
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
	Deps().RecordList(context.Background(), "k-list", u1817GVR, "")
	u1817Prime(d)
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	NoteUnservedAnswer(context.Background(), u1817GVR)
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
	Deps().RecordList(bg, "k-late", u1817GVR, "")
	u1817Prime(d)
	if !AnswerUnservedGroup(bg, u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	d.served.Store(true)
	InvalidateServedGroupsMemo()
	u1817Prime(d) // a read publishes the served list; nothing is held yet
	NoteUnservedAnswer(bg, u1817GVR)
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
