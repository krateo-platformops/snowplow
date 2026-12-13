package cache

// unserved_group_answer_test.go — #1817: the absent-group answer's decision and
// its re-resolve when the group is served, whatever made it appear.

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var u1817GVR = schema.GroupVersionResource{Group: "kagent.dev", Version: "v1alpha2", Resource: "agents"}

// u1817Groups is a ServerGroups double: the rbac group always, the agents
// group while served; fail makes ServerGroups error.
type u1817Groups struct {
	served, fail atomic.Bool
	calls        atomic.Int64
}

func (d *u1817Groups) ServerGroups() (*metav1.APIGroupList, error) {
	d.calls.Add(1)
	if d.fail.Load() {
		return nil, errors.New("discovery unavailable")
	}
	l := &metav1.APIGroupList{Groups: []metav1.APIGroup{{Name: "rbac.authorization.k8s.io"}}}
	if d.served.Load() {
		l.Groups = append(l.Groups, metav1.APIGroup{Name: u1817GVR.Group})
	}
	return l, nil
}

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

// #443: an inert (dry-run) resolve gets the answer but registers nothing; a
// normal resolve of the same GVR registers it.
func TestIssue1817_AnswerUnservedGroup_InertRegistersNothing(t *testing.T) {
	rw := u1817Watcher(t)
	rw.SetDiscoveryClient(&u1817Groups{})
	registered := func() int {
		servedGroupsMu.Lock()
		defer servedGroupsMu.Unlock()
		return len(unservedAnswered[u1817GVR.Group])
	}

	if !AnswerUnservedGroup(WithInert(context.Background()), u1817GVR) {
		t.Fatal("an inert resolve was not answered")
	}
	if n := registered(); n != 0 {
		t.Fatalf("an inert resolve registered %d answers; want 0", n)
	}
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("a normal resolve was not answered")
	}
	if n := registered(); n != 1 {
		t.Fatalf("a normal resolve registered %d answers; want 1", n)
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

	// No answer registered: the observation makes no discovery call.
	rw.RefreshDiscovery(context.Background())
	if n := d.calls.Load(); n != 0 {
		t.Fatalf("the observation read ServerGroups %d times with no absence answer registered", n)
	}

	ctx := context.Background()
	Deps().RecordList(ctx, "k-list", u1817GVR, "")
	Deps().Record(ctx, "k-get", u1817GVR, "agents", "helper")
	Deps().Record(ctx, "k-other", schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}, "x", "y")
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}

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

// Any reader that refreshes the memo (here: a CRD-bridge invalidation followed
// by the next decision) delivers the transition too.
func TestIssue1817_GroupServed_MemoRefreshByAnyReaderMarks(t *testing.T) {
	rw := u1817Watcher(t)
	d := &u1817Groups{}
	rw.SetDiscoveryClient(d)
	marks := u1817CaptureMarks(t)
	Deps().RecordList(context.Background(), "k-list", u1817GVR, "")
	if !AnswerUnservedGroup(context.Background(), u1817GVR) {
		t.Fatal("PRE: the group must be answered not served")
	}
	d.served.Store(true)
	InvalidateServedGroupsMemo()
	if AnswerUnservedGroup(context.Background(), schema.GroupVersionResource{Group: u1817GVR.Group, Version: "v1", Resource: "tools"}) {
		t.Fatal("a served group was answered not served after the memo was invalidated")
	}
	if marks.count("k-list") != 1 {
		t.Fatalf("the memo refresh marked the answer %d times, want 1", marks.count("k-list"))
	}
}
