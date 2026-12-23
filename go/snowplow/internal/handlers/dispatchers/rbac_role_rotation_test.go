// rbac_role_rotation_test.go — a person's rights through a role, and the key of
// the answers stored for them, change at the same moment.
//
// End to end: a real watcher over a fake apiserver, a RESTAction that lists
// objects, the real evaluator and the store. A list is stored under the person's
// key; then a role changes and the person reads. The answer has to be the one the
// NEW rights allow, on every read from the publish on, also while
//
//   - the event handler of the change stands still (_WhileTheHandlerStands);
//   - the rebuild has published and done nothing after it (_RightAfterThePublish);
//   - there is no bindings index to ask (_WithoutTheIndex).
//
// The mutants are named in cache/rbac_role_rotation_test.go. Here: publishing
// `taken` instead of taken.withRoleChanges(...) makes all three RED; a snapshot
// that does not carry the rotation makes _RightAfterThePublish RED; comparing
// only with a ready index makes _WithoutTheIndex RED.
package dispatchers

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// rotWay is one change of a role that gives or takes the right to make the list.
type rotWay struct {
	name   string
	arm    i1449Arm
	before []rbacv1.PolicyRule // nil: the role is absent
	after  []rbacv1.PolicyRule
	gains  bool
}

func rotWays() []rotWay {
	grants := i1449GrantRules(psArm{target: psConfigmapsGVR})
	var ways []rotWay
	for _, arm := range []i1449Arm{
		{name: "rolebinding-to-role", bindingKind: "RoleBinding", roleKind: "Role"},
		{name: "rolebinding-to-clusterrole", bindingKind: "RoleBinding", roleKind: "ClusterRole"},
		{name: "clusterrolebinding", bindingKind: "ClusterRoleBinding", roleKind: "ClusterRole"},
	} {
		ways = append(ways,
			rotWay{arm.name + "/edited-loses", arm, grants, i1449RevokedRules, false},
			rotWay{arm.name + "/edited-gains", arm, i1449RevokedRules, grants, true},
			rotWay{arm.name + "/created", arm, nil, grants, true},
			rotWay{arm.name + "/deleted", arm, grants, nil, false},
		)
	}
	return ways
}

type rotEnv struct {
	*i1449Env
	way rotWay
}

// rotBegin is the world before the change. holdReady: the bindings index is not
// ready until release is called.
func rotBegin(t *testing.T, way rotWay, holdReady bool) (*rotEnv, func()) {
	t.Helper()
	world := []runtime.Object{way.arm.binding()}
	// The fake's watch does not deliver the delete of an object seeded typed, so a
	// role that will be deleted is created through the client.
	if way.before != nil && way.after != nil {
		world = append(world, way.arm.role(way.before))
	}
	env, release := i1458Setup(t, way.arm, holdReady, world...)
	t.Cleanup(release)
	e := &rotEnv{env, way}
	if way.before != nil && way.after == nil {
		e.create(way.before)
		e.settle("the role to delete", e.canList)
	}
	if e.canList() == way.gains {
		t.Fatalf("PRE: the right before the change is %v", e.canList())
	}
	return e, release
}

func (e *rotEnv) key() string {
	e.t.Helper()
	k, _ := k423RAKey(e.t, e.ctx)
	return k
}

func (e *rotEnv) create(rules []rbacv1.PolicyRule) {
	e.t.Helper()
	if _, err := e.roleClient().Create(context.Background(), i1449Unstructured(e.t, e.arm.role(rules)), metav1.CreateOptions{}); err != nil {
		e.t.Fatalf("SETUP: create the role: %v", err)
	}
}

// change sends the change and does not wait for anything.
func (e *rotEnv) change() {
	e.t.Helper()
	switch {
	case e.way.before == nil:
		e.create(e.way.after)
	case e.way.after != nil:
		e.setRules(e.way.after)
	default:
		var err error
		if e.arm.roleKind == "ClusterRole" {
			err = e.dyn.Resource(i1449CRGVR).Delete(context.Background(), i1449RoleName, metav1.DeleteOptions{})
		} else {
			err = e.dyn.Resource(icsRoleGVR).Namespace(psTargetNS).Delete(context.Background(), i1449RoleName, metav1.DeleteOptions{})
		}
		if err != nil {
			e.t.Fatalf("SETUP: delete the role: %v", err)
		}
	}
}

// store reads twice, so that the answer of the old rights is stored and served
// from the store, and returns its key.
func (e *rotEnv) store() string {
	e.t.Helper()
	if r := e.read(); r.row == e.way.gains {
		e.t.Fatalf("PRE: the first read carries row=%v: %s", r.row, r.body)
	}
	if r := e.read(); r.row == e.way.gains || r.hits == 0 {
		e.t.Fatalf("PRE: the second read is not served from the store (row=%v hits=%d)", r.row, r.hits)
	}
	return e.key()
}

// right reads n times: never under the old key, never the old answer.
func (e *rotEnv) right(when, old string, n int) {
	e.t.Helper()
	sameKey, wrong := 0, 0
	for i := 0; i < n; i++ {
		if e.key() == old {
			sameKey++
		}
		if e.read().row != e.way.gains {
			wrong++
		}
	}
	if sameKey > 0 || wrong > 0 {
		e.t.Errorf("%s: of %d reads after the change %d had the old key and %d got the old answer", when, n, sameKey, wrong)
	}
}

// rotStop returns a function that stands still when it is called, the channel that
// says so, and the function that lets it go on.
func rotStop(t *testing.T) (stand func(), standing <-chan struct{}, open func()) {
	t.Helper()
	in, gate := make(chan struct{}, 256), make(chan struct{})
	var once sync.Once
	open = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(open)
	return func() { in <- struct{}{}; <-gate }, in, open
}

func rotAwait(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(10 * time.Second):
		t.Fatalf("SETUP: %s", what)
	}
}

const rotReads = 20

func TestRoleRotation_WhileTheHandlerStands(t *testing.T) {
	for _, way := range rotWays() {
		t.Run(way.name, func(t *testing.T) {
			e, _ := rotBegin(t, way, false)
			old := e.store()
			stand, standing, open := rotStop(t)
			restore := cache.SetRBACHandlerScheduledHookForTest(stand)
			t.Cleanup(restore)
			e.change()
			rotAwait(t, standing, "the handler never came to the stop")
			e.settle("the publish", func() bool { return e.canList() == way.gains })
			e.right("while the handler stands", old, rotReads)
			restore()
			open()
			e.right("after the handler went on", old, rotReads)
		})
	}
}

func TestRoleRotation_RightAfterThePublish(t *testing.T) {
	for _, way := range rotWays() {
		t.Run(way.name, func(t *testing.T) {
			e, _ := rotBegin(t, way, false)
			old := e.store()
			if err := cache.WaitRBACRebuildQuiesceForTest(30 * time.Second); err != nil {
				t.Fatalf("SETUP: %v", err)
			}
			stand, standing, open := rotStop(t)
			restore := cache.SetRebuildWindowsForTest(cache.RebuildWindowsForTest{AfterStore: stand})
			t.Cleanup(restore)
			e.change()
			rotAwait(t, standing, "no rebuild published")
			if e.canList() != way.gains {
				t.Fatal("SETUP: the publish does not hold the change")
			}
			at := e.key()
			e.right("right after the publish", old, rotReads)
			restore()
			open()
			e.settle("the end of the rebuild", func() bool { return true })
			e.right("after the rebuild", old, rotReads)
			if got := e.key(); got != at {
				t.Error("one change moved the key twice: at the publish and after it")
			}
		})
	}
}

func TestRoleRotation_WithoutTheIndex(t *testing.T) {
	for _, way := range rotWays() {
		t.Run(way.name, func(t *testing.T) {
			e, release := rotBegin(t, way, true)
			old := e.store()
			e.change()
			e.settle("the publish", func() bool { return e.canList() == way.gains })
			if cache.BindingsByGVRIndexBuilt() {
				t.Fatal("SETUP: the index is ready already")
			}
			e.right("without the index", old, rotReads)
			release()
			if err := cache.Global().WaitInitialRBACPublishForTest(30 * time.Second); err != nil {
				t.Fatalf("SETUP: %v", err)
			}
			e.right("with the index", old, rotReads)
		})
	}
}
