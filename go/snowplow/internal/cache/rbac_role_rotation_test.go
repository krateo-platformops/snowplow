// rbac_role_rotation_test.go — a role's rules and the keys of the people bound to
// it move in one publish, and no event handler is needed for it.
//
// HOW THE ARMS KEEP THE HANDLERS OUT. They write the changed role into the
// informer's indexer themselves, which is what client-go does before it calls a
// handler, and then rebuild. No event is delivered, now or later: the longest
// possible delay of a handler. The rebuild is the production one, over a real
// watcher.
//
// WHEN THEY LOOK. In the post-Store hook: the new snapshot is live, and the
// writer has done nothing after it yet.
//
// Mutants, each RED here:
//   - rebuildRBACSnapshot publishes `taken` instead of taken.withRoleChanges(...)
//     -> _MovesTheKeyInThePublish, _APanicLosesNothing, _NoReaderSees...
//   - stampRotation leaves snap.rotated nil (the counters are raised after the
//     Store all the same) -> _MovesTheKeyInThePublish at the post-Store hook
//   - raiseTakenSubGens does not raise the counters -> _StaysAfterTheNextPublish
//   - rbacLastPublished is set right after the Store, before the counters are
//     raised -> _APanicAfterThePublishLosesNothing
//   - only the bindings of the new snapshot are asked -> _TakenOutAndPutBack
//   - the state is taken before the pre-Store hook instead of under rbacStateMu
//     -> _AGlobalRotationDuringTheRebuild
//   - policyRulesEqual returns false -> _WhatMovesNobody
//
// Not shown by any arm: that RBACSubGenForSubject loads the snapshot BEFORE the
// counters. The other order is wrong only when two whole publishes fall between
// two of its loads; _NoReaderSees... may miss it. See the comment there.
package cache

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientcache "k8s.io/client-go/tools/cache"
)

// publishComparedT publishes next as a rebuild does that published prev last.
// For arms that build their snapshots by hand.
func publishComparedT(prev, next *RBACSnapshot) {
	rotation := takePendingSubGenBumps().withRoleChanges(prev, next)
	rbacStateMu.Lock()
	state := next.stampRotation(rotation)
	rbacSnap.Store(next)
	rbacStateMu.Unlock()
	bumpTakenSubGens(rotation, state)
}

const (
	rotGroup   = "g-rot"
	rotOutside = "g-outside"
)

func rotState(group string) uint64 { return RBACSubGenForSubject("nobody-rot", []string{group}) }

// rotCase is one role, one binding to it, and one binding of another group to
// another role.
type rotCase struct {
	name    string
	gvr     schema.GroupVersionResource
	role    func(rules []rbacv1.PolicyRule) runtime.Object
	binding runtime.Object
	// resource reads what the live snapshot's role grants, "" for no role.
	resource func() string
}

func rotRules(rules []rbacv1.PolicyRule) string {
	if len(rules) == 0 {
		return ""
	}
	return rules[0].Resources[0]
}

func rotCases() []rotCase {
	role := func(rules []rbacv1.PolicyRule) runtime.Object { return c1458Role("a", "r-rot", rules) }
	clusterRole := func(rules []rbacv1.PolicyRule) runtime.Object { return c1458CR("cr-rot", rules) }
	ofRole := func() string {
		if r := LiveRBACSnapshot().RolesByNSName["a/r-rot"]; r != nil {
			return rotRules(r.Rules)
		}
		return ""
	}
	ofClusterRole := func() string {
		if r := LiveRBACSnapshot().ClusterRolesByName["cr-rot"]; r != nil {
			return rotRules(r.Rules)
		}
		return ""
	}
	toClusterRole := c1458RB("a", "rb-cr-rot", "cr-rot", rotGroup)
	toClusterRole.RoleRef.Kind = "ClusterRole"
	return []rotCase{
		{"rolebinding-to-role", c1458RoleGVR, role, c1458RB("a", "rb-rot", "r-rot", rotGroup), ofRole},
		{"rolebinding-to-clusterrole", c1458CRGVR, clusterRole, toClusterRole, ofClusterRole},
		{"clusterrolebinding", c1458CRGVR, clusterRole, c1458CRB("crb-rot", "cr-rot", rotGroup), ofClusterRole},
	}
}

// rotWorld starts a watcher over the case's binding, the outsider's own role and
// binding, and more; it returns the changed role's indexer.
func rotWorld(t *testing.T, c rotCase, more ...runtime.Object) (*ResourceWatcher, clientcache.Indexer) {
	t.Helper()
	// A Role of the same name in another namespace, bound to the outsider.
	seed := append([]runtime.Object{c.binding, c1458Role("b", "r-rot", c1458Rules("configmaps")), c1458RB("b", "rb-out", "r-rot", rotOutside)}, more...)
	rw, _, _ := c1458Watcher(t, false, seed...)
	if err := WaitRBACRebuildQuiesceForTest(30 * time.Second); err != nil {
		t.Fatal(err)
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	return rw, rw.informers[c.gvr].Informer().GetIndexer()
}

// rotAfterStore runs f in every rebuild right after its Store.
func rotAfterStore(t *testing.T, f func()) {
	t.Helper()
	t.Cleanup(SetRebuildWindowsForTest(RebuildWindowsForTest{AfterStore: f}))
}

type rotChange struct {
	name     string
	before   []rbacv1.PolicyRule // nil: the role is absent
	after    []rbacv1.PolicyRule
	source   string
	wantRole string
}

func rotChanges() []rotChange {
	return []rotChange{
		{"edited", c1458Rules("configmaps"), c1458Rules("pods"), bumpSrcKeyRoleUpdate, "pods"},
		{"created", nil, c1458Rules("pods"), bumpSrcKeyRoleAdd, "pods"},
		{"deleted", c1458Rules("configmaps"), nil, bumpSrcKeyRoleDelete, ""},
	}
}

func rotApply(t *testing.T, ix clientcache.Indexer, c rotCase, ch rotChange) {
	t.Helper()
	var err error
	if ch.after == nil {
		err = ix.Delete(c.role(ch.before))
	} else {
		err = ix.Update(c.role(ch.after))
	}
	if err != nil {
		t.Fatal(err)
	}
}

func rotSeed(c rotCase, ch rotChange) []runtime.Object {
	if ch.before == nil {
		return nil
	}
	return []runtime.Object{c.role(ch.before)}
}

func TestRoleRotation_MovesTheKeyInThePublish(t *testing.T) {
	for _, c := range rotCases() {
		for _, ch := range rotChanges() {
			t.Run(c.name+"/"+ch.name, func(t *testing.T) {
				rw, ix := rotWorld(t, c, rotSeed(c, ch)...)
				ResetSubGenBumpsBySourceForTest()
				t.Cleanup(ResetSubGenBumpsBySourceForTest)
				bound, outside := rotState(rotGroup), rotState(rotOutside)
				rotApply(t, ix, c, ch)
				if rotState(rotGroup) != bound {
					t.Fatal("the key moved before the publish: a new key with the old rules")
				}
				looked, atStore := 0, uint64(0)
				rotAfterStore(t, func() {
					looked++
					if got := c.resource(); got != ch.wantRole {
						t.Errorf("SETUP: the live snapshot's role grants %q, want %q", got, ch.wantRole)
					}
					atStore = rotState(rotGroup)
				})
				RebuildRBACSnapshotForTest(rw)
				if looked != 1 {
					t.Fatalf("SETUP: %d publishes, want 1", looked)
				}
				if atStore == bound {
					t.Errorf("THE NEW RULES ARE LIVE UNDER THE OLD KEY: the sub-generation is still %d", bound)
				}
				if got := rotState(rotGroup); got != atStore {
					t.Errorf("the key moved twice for one change: %d, then %d", atStore, got)
				}
				if got := rotState(rotOutside); got != outside {
					t.Errorf("somebody bound to another role moved: %d, was %d", got, outside)
				}
				for source, n := range RBACSubGenBumpsBySourceSnapshot() {
					if want := map[bool]uint64{true: 1}[source == ch.source]; n != want {
						t.Errorf("source %s counted %d, want %d", source, n, want)
					}
				}
			})
		}
	}
}

// The rotation is in the snapshot of ITS publish only. The next one must not
// give the old key back.
func TestRoleRotation_StaysAfterTheNextPublish(t *testing.T) {
	c := rotCases()[0]
	ch := rotChanges()[0]
	rw, ix := rotWorld(t, c, rotSeed(c, ch)...)
	bound := rotState(rotGroup)
	rotApply(t, ix, c, ch)
	RebuildRBACSnapshotForTest(rw)
	moved := rotState(rotGroup)
	if moved == bound {
		t.Fatal("SETUP: the change did not move the key")
	}
	bumps := RBACSubGenBumpsTotal()
	for i := 0; i < 3; i++ {
		RebuildRBACSnapshotForTest(rw)
	}
	if LiveRBACSnapshot().rotated != nil {
		t.Error("SETUP: a publish without a change carries a rotation")
	}
	if got := rotState(rotGroup); got != moved {
		t.Errorf("after publishes without a change the sub-generation is %d, want %d", got, moved)
	}
	if got := RBACSubGenBumpsTotal(); got != bumps {
		t.Errorf("publishes without a change counted %d bumps", got-bumps)
	}
}

func TestRoleRotation_WhatMovesNobody(t *testing.T) {
	two := append(c1458Rules("configmaps"), c1458Rules("pods")...)
	swapped := append(c1458Rules("pods"), c1458Rules("configmaps")...)
	for _, c := range rotCases() {
		t.Run(c.name, func(t *testing.T) {
			rw, ix := rotWorld(t, c, c.role(two))
			before, bumps := rotState(rotGroup), RBACSubGenBumpsTotal()
			// Another object with the same rules in another order: a relist, a
			// label-only write (#257).
			if err := ix.Update(c.role(swapped)); err != nil {
				t.Fatal(err)
			}
			RebuildRBACSnapshotForTest(rw)
			// A role nobody is bound to.
			if err := ix.Add(map[bool]runtime.Object{true: c1458Role("a", "r-unbound", two), false: c1458CR("cr-unbound", two)}[c.gvr == c1458RoleGVR]); err != nil {
				t.Fatal(err)
			}
			RebuildRBACSnapshotForTest(rw)
			if got := rotState(rotGroup); got != before {
				t.Errorf("the sub-generation moved from %d to %d and no right changed", before, got)
			}
			if got := RBACSubGenBumpsTotal() - bumps; got != 0 {
				t.Errorf("%d bumps counted, want 0", got)
			}
		})
	}
}

// A snapshot from before every informer had its initial list says nothing about
// what changed: the roles still to be listed are no news to anybody.
func TestRoleRotation_AnIncompleteSnapshotIsNotCompared(t *testing.T) {
	role := c1458CR("cr-rot", c1458Rules("pods"))
	bindings := []*rbacv1.ClusterRoleBinding{c1458CRB("crb-rot", "cr-rot", rotGroup)}
	prev, next := buildSnap(bindings, nil), buildSnap(bindings, []*rbacv1.ClusterRole{role})
	next.Synced = true
	if got := (takenSubGenBumps{}).withRoleChanges(prev, next); len(got.subjects) != 0 {
		t.Errorf("compared with an incomplete snapshot: %v", got.subjects)
	}
	if got := (takenSubGenBumps{}).withRoleChanges(nil, next); len(got.subjects) != 0 {
		t.Errorf("compared with nothing: %v", got.subjects)
	}
	prev.Synced = true
	if got := (takenSubGenBumps{}).withRoleChanges(prev, next); len(got.subjects) != 1 {
		t.Errorf("CONTROL: compared with a complete snapshot, want the one bound group: %v", got.subjects)
	}
}

func TestRoleRotation_APanicLosesNothing(t *testing.T) {
	c := rotCases()[2]
	ch := rotChanges()[0]
	rw, ix := rotWorld(t, c, rotSeed(c, ch)...)
	bound := rotState(rotGroup)
	rotApply(t, ix, c, ch)
	panics := 0
	restore := SetRebuildWindowsForTest(RebuildWindowsForTest{BeforeStore: func() {
		if panics < 3 {
			panics++
			panic("on purpose, before the publish")
		}
	}})
	t.Cleanup(restore)
	RebuildRBACSnapshotForTest(rw) // tries again until one publishes
	if panics != 3 || c.resource() != ch.wantRole {
		t.Fatalf("SETUP: panics=%d, the live role grants %q", panics, c.resource())
	}
	if rotState(rotGroup) == bound {
		t.Error("the publish after the panics brought the new rules and moved nobody")
	}
}

// The publish is out and the counters are not raised: the next snapshot has to
// carry the rotation again, and the one after it nothing.
func TestRoleRotation_APanicAfterThePublishLosesNothing(t *testing.T) {
	for _, c := range rotCases() {
		for _, ch := range rotChanges() {
			t.Run(c.name+"/"+ch.name, func(t *testing.T) {
				rw, ix := rotWorld(t, c, rotSeed(c, ch)...)
				ResetSubGenBumpsBySourceForTest()
				t.Cleanup(ResetSubGenBumpsBySourceForTest)
				bound := rotState(rotGroup)
				rotApply(t, ix, c, ch)
				panics := 0
				rotAfterStore(t, func() {
					if got := c.resource(); got != ch.wantRole {
						t.Errorf("SETUP: the live snapshot's role grants %q, want %q", got, ch.wantRole)
					}
					if panics < 3 {
						panics++
						panic("on purpose, after the publish")
					}
				})
				RebuildRBACSnapshotForTest(rw) // tries again until one comes to its end
				if panics != 3 {
					t.Fatalf("SETUP: %d panics, want 3", panics)
				}
				moved := rotState(rotGroup)
				RebuildRBACSnapshotForTest(rw)
				if got := rotState(rotGroup); moved == bound || got != moved {
					t.Errorf("the sub-generation was %d, is %d after the panics and %d one publish later", bound, moved, got)
				}
				if got := RBACSubGenBumpsBySource(ch.source); got != 1 {
					t.Errorf("source %s counted %d, want 1", ch.source, got)
				}
			})
		}
	}
}

// Leaving a binding and coming back to it does not bring back a key from before the
// role changed, also when no handler has recorded anything.
func TestRoleRotation_TakenOutAndPutBack(t *testing.T) {
	for _, c := range rotCases() {
		for _, ch := range rotChanges() {
			t.Run(c.name+"/"+ch.name, func(t *testing.T) {
				rw, ix := rotWorld(t, c, rotSeed(c, ch)...)
				gvr := c1458RBGVR
				var without runtime.Object
				switch b := c.binding.(type) {
				case *rbacv1.RoleBinding:
					o := b.DeepCopy()
					o.Subjects = c1458Groups("g-somebody-else")
					without = o
				case *rbacv1.ClusterRoleBinding:
					gvr = c1458CRBGVR
					o := b.DeepCopy()
					o.Subjects = c1458Groups("g-somebody-else")
					without = o
				}
				rw.mu.RLock()
				bindings := rw.informers[gvr].Informer().GetIndexer()
				rw.mu.RUnlock()
				isBound := func() bool {
					s := LiveRBACSnapshot()
					return len(s.CRBsByGroup[rotGroup])+len(s.RBsByGroupAllNS[rotGroup]) == 1
				}
				bound := rotState(rotGroup)
				if !isBound() {
					t.Fatal("SETUP: the group is not bound at the start")
				}
				if err := bindings.Update(without); err != nil {
					t.Fatal(err)
				}
				rotApply(t, ix, c, ch)
				RebuildRBACSnapshotForTest(rw)
				if isBound() || c.resource() != ch.wantRole {
					t.Fatalf("SETUP: after the first publish bound=%v, the role grants %q", isBound(), c.resource())
				}
				if err := bindings.Update(c.binding); err != nil {
					t.Fatal(err)
				}
				RebuildRBACSnapshotForTest(rw)
				if !isBound() {
					t.Fatal("SETUP: the group is not bound again")
				}
				if got := rotState(rotGroup); got == bound {
					t.Errorf("BACK UNDER THE OLD KEY: the same binding set and the sub-generation %d from before the role changed", got)
				}
			})
		}
	}
}

// A rebuild comes out above a rotation of everybody (#682) that falls into it.
func TestRoleRotation_AGlobalRotationDuringTheRebuild(t *testing.T) {
	c := rotCases()[0]
	ch := rotChanges()[0]
	rw, ix := rotWorld(t, c, rotSeed(c, ch)...)
	rotApply(t, ix, c, ch)
	during := uint64(0)
	t.Cleanup(SetRebuildWindowsForTest(RebuildWindowsForTest{BeforeStore: func() {
		rbacEventSeenPreBuild.Store(true)
		if !rotateIfRBACEventSeenPreBuild() {
			t.Error("SETUP: no global rotation")
		}
		during = rotState(rotGroup)
	}}))
	RebuildRBACSnapshotForTest(rw)
	if during == 0 || c.resource() != ch.wantRole {
		t.Fatalf("SETUP: state during the rebuild %d, the live role grants %q", during, c.resource())
	}
	if got := rotState(rotGroup); got <= during {
		t.Errorf("the rebuild did not come out above the rotation: %d during it, %d after it", during, got)
	}
}

// Whoever has seen rules v must read v's sub-generation or a later one, whatever
// the writer is doing. Every second publish brings no change, so a rotation is
// carried by a snapshot for one publish only.
func TestRoleRotation_NoReaderSeesTheNewRulesWithTheOldKey(t *testing.T) {
	const versions = 4000
	c := rotCases()[2]
	rw, ix := rotWorld(t, c, c.role(c1458Rules("0")))
	var want [versions + 1]atomic.Uint64 // the state of version v, 0 until known
	type seen struct {
		version int
		state   uint64
	}
	stop, readers := make(chan struct{}), sync.WaitGroup{}
	const n = 4
	reads := make([][]seen, n)
	for g := 0; g < n; g++ {
		readers.Add(1)
		go func(g int) {
			defer readers.Done()
			last := seen{}
			for {
				select {
				case <-stop:
					return
				default:
				}
				v, err := strconv.Atoi(c.resource())
				if err != nil {
					t.Errorf("SETUP: %v", err)
					return
				}
				if s := (seen{v, rotState(rotGroup)}); s != last {
					last = s
					reads[g] = append(reads[g], s)
				}
			}
		}(g)
	}
	for v := 1; v <= versions; v++ {
		if err := ix.Update(c.role(c1458Rules(strconv.Itoa(v)))); err != nil {
			t.Fatal(err)
		}
		RebuildRBACSnapshotForTest(rw)
		want[v].Store(rotState(rotGroup))
		RebuildRBACSnapshotForTest(rw)
	}
	close(stop)
	readers.Wait()
	total, bad := 0, 0
	for _, rs := range reads {
		for _, s := range rs {
			total++
			if s.state < want[s.version].Load() {
				if bad++; bad <= 5 {
					t.Errorf("rules of version %d read with state %d, its own is %d", s.version, s.state, want[s.version].Load())
				}
			}
		}
	}
	t.Logf("different reads=%d, of them with an older key than their rules=%d", total, bad)
	if total < versions/10 {
		t.Fatalf("VACUOUS: %d different reads over %d versions", total, versions)
	}
	if want[versions].Load() < versions {
		t.Fatalf("SETUP: %d versions and the last state is %d", versions, want[versions].Load())
	}
}

// BenchmarkRoleRotation_Compare is what the comparison adds to one rebuild at
// 95,000 roles and as many bindings: with no role changed, with one, and after a
// relist, which replaces every object: all rules are then compared by value.
func BenchmarkRoleRotation_Compare(b *testing.B) {
	const n = 95000
	world := func() *RBACSnapshot {
		s := &RBACSnapshot{Synced: true, ClusterRolesByName: map[string]*rbacv1.ClusterRole{},
			RolesByNSName: make(map[string]*rbacv1.Role, n), RoleBindingsByNS: map[string][]*rbacv1.RoleBinding{}}
		for i := 0; i < n; i++ {
			ns, name := "ns-"+strconv.Itoa(i%1000), "r-"+strconv.Itoa(i)
			s.RolesByNSName[ns+"/"+name] = c1458Role(ns, name, c1458Rules("configmaps"))
			s.RoleBindingsByNS[ns] = append(s.RoleBindingsByNS[ns], c1458RB(ns, "b-"+name, name, "g-"+strconv.Itoa(i%1000)))
		}
		return s
	}
	was := world()
	next := func(edited, relisted bool) *RBACSnapshot {
		s := *was
		s.RolesByNSName = make(map[string]*rbacv1.Role, n)
		for k, r := range was.RolesByNSName {
			if relisted {
				r = r.DeepCopy()
			}
			s.RolesByNSName[k] = r
		}
		if edited {
			s.RolesByNSName["ns-7/r-7"] = c1458Role("ns-7", "r-7", c1458Rules("pods"))
		}
		return &s
	}
	for _, c := range []struct {
		name             string
		edited, relisted bool
		want             int
	}{{"nothing-changed", false, false, 0}, {"one-role-changed", true, false, 1}, {"relisted", false, true, 0}, {"relisted-one-changed", true, true, 1}} {
		now := next(c.edited, c.relisted)
		b.Run(c.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				if got := len((takenSubGenBumps{}).withRoleChanges(was, now).subjects); got != c.want {
					b.Fatalf("%d subjects, want %d", got, c.want)
				}
			}
		})
	}
}
