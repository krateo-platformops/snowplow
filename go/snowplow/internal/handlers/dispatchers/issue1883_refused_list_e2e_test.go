// issue1883_refused_list_e2e_test.go — #1883: a stored refusal has no edge on the
// list it refuses, and every way of gaining the right still brings the list.
//
// THE ARMS (TestIssue1883_EveryWayOfGainingTheRightBringsTheList). A user reads a
// RESTAction whose one stage is a list the user may not make. The answer, with
// the refusal in it, is stored and served from the store. Then the right arrives,
// each way it can: a binding is created, the user is added to a binding, the
// rules of the bound role change, the role a binding names is created, an
// aggregated role gets its rules, a rule's resourceNames change; through a Role, a ClusterRole and a
// ClusterRoleBinding; for a user, a group, every authenticated identity and a
// ServiceAccount. NO event on the list is sent at any point, and none would do
// anything: the cell has no edge on it. The next request must carry the list. The
// right is then taken away the same way, and the request after that must not.
//
// REAL BOUNDARY: the #1449/#1458 harness: a real ResourceWatcher over the fake
// apiserver, the real snapshot rebuild and its bumps, the real key derivation,
// the real restActionHandler.ServeHTTP (Put and hit path), the real evaluator.
//
// Mutations, each RED here: noteRefusedList records the edge (the edge
// assertion); a rules edit, a role create or a binding event that does not bump
// or does not move the binding set (the row after the grant).
package dispatchers

import (
	"context"
	"sync"
	"testing"

	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	i1883SAName = "robot"
	i1883SAUser = "system:serviceaccount:" + psOtherNS + ":" + i1883SAName
)

// i1883Way is one way of gaining, and then losing, the right to make the list.
type i1883Way struct {
	name    string
	arm     i1449Arm
	subject rbacv1.Subject
	user    string // "" = psCarol
	query   string // of the stage's path
	world   func(*i1883E2E) []runtime.Object
	grant   func(*i1883E2E)
	revoke  func(*i1883E2E)
}

type i1883E2E struct {
	*i1449Env
	way i1883Way
}

func (w i1883Way) identity() (string, []string) {
	if w.user != "" {
		return w.user, []string{psGroup}
	}
	return psCarol, []string{psGroup}
}

func (e *i1883E2E) binding(subjects ...rbacv1.Subject) runtime.Object {
	switch b := e.way.arm.binding().(type) {
	case *rbacv1.ClusterRoleBinding:
		b.Subjects = subjects
		return b
	case *rbacv1.RoleBinding:
		b.Subjects = subjects
		return b
	}
	return nil
}

func (e *i1883E2E) must(what string, err error) {
	e.t.Helper()
	if err != nil {
		e.t.Fatalf("SETUP: %s: %v", what, err)
	}
}

func (e *i1883E2E) allowed() bool {
	user, groups := e.way.identity()
	ok, _, err := rbac.EvaluateRBAC(context.Background(), rbac.CollectionCheck(user, groups, e.a.target, psTargetNS, e.way.query))
	return err == nil && ok
}

func (e *i1883E2E) targetEdges(key string) (out []cache.DepKey) {
	for _, d := range cache.Deps().EdgesUnder(key) {
		if d.GVR == e.a.target {
			out = append(out, d)
		}
	}
	return out
}

func TestIssue1883_EveryWayOfGainingTheRightBringsTheList(t *testing.T) {
	ctx := context.Background()
	other := rbacv1.Subject{Kind: "User", APIGroup: rbacv1.GroupName, Name: "somebody-else"}
	carol := i1439UserSubject()
	group := func(n string) rbacv1.Subject {
		return rbacv1.Subject{Kind: "Group", APIGroup: rbacv1.GroupName, Name: n}
	}

	granting := func(e *i1883E2E) runtime.Object { return e.way.arm.role(i1449GrantRules(e.a)) }
	inert := func(e *i1883E2E) runtime.Object { return e.way.arm.role(i1449RevokedRules) }
	createBinding := func(e *i1883E2E) {
		_, err := e.bindingClient().Create(ctx, i1449Unstructured(e.t, e.binding(e.way.subject)), metav1.CreateOptions{})
		e.must("create binding", err)
	}
	deleteBinding := func(e *i1883E2E) {
		e.must("delete binding", e.bindingClient().Delete(ctx, i1449BindingName, metav1.DeleteOptions{}))
	}
	subjects := func(e *i1883E2E, s ...rbacv1.Subject) {
		_, err := e.bindingClient().Update(ctx, i1449Unstructured(e.t, e.binding(s...)), metav1.UpdateOptions{})
		e.must("update binding", err)
	}
	dropRules := func(e *i1883E2E) { e.setRules(i1449RevokedRules) }

	roleOnly := func(e *i1883E2E) []runtime.Object { return []runtime.Object{granting(e)} }
	bound := func(e *i1883E2E) []runtime.Object { return []runtime.Object{inert(e), e.binding(e.way.subject)} }
	bindingOnly := func(e *i1883E2E) []runtime.Object { return []runtime.Object{e.binding(e.way.subject)} }

	var ways []i1883Way
	for _, k := range []struct{ name, binding, role string }{
		{"rolebinding-to-role", "RoleBinding", "Role"},
		{"rolebinding-to-clusterrole", "RoleBinding", "ClusterRole"},
		{"clusterrolebinding", "ClusterRoleBinding", "ClusterRole"},
	} {
		arm := i1449Arm{bindingKind: k.binding, roleKind: k.role}
		ways = append(ways,
			i1883Way{name: "binding-created/" + k.name, arm: arm, subject: carol, world: roleOnly, grant: createBinding, revoke: deleteBinding},
			i1883Way{name: "subject-added/" + k.name, arm: arm, subject: carol,
				world:  func(e *i1883E2E) []runtime.Object { return []runtime.Object{granting(e), e.binding(other)} },
				grant:  func(e *i1883E2E) { subjects(e, other, carol) },
				revoke: func(e *i1883E2E) { subjects(e, other) }},
			i1883Way{name: "role-rules-edited/" + k.name, arm: arm, subject: carol, world: bound,
				grant: func(e *i1883E2E) { e.setRules(i1449GrantRules(e.a)) }, revoke: dropRules},
			i1883Way{name: "role-created-late/" + k.name, arm: arm, subject: carol, world: bindingOnly,
				grant: func(e *i1883E2E) {
					_, err := e.roleClient().Create(ctx, i1449Unstructured(e.t, granting(e)), metav1.CreateOptions{})
					e.must("create role", err)
				},
				revoke: func(e *i1883E2E) { e.deleteRole() }},
		)
	}
	crb := i1449Arm{bindingKind: "ClusterRoleBinding", roleKind: "ClusterRole"}
	agg := crb
	agg.aggregate = true
	ways = append(ways,
		i1883Way{name: "aggregated-role-gets-its-rules", arm: agg, subject: carol,
			world: func(e *i1883E2E) []runtime.Object {
				return []runtime.Object{e.way.arm.role(nil), e.binding(carol)}
			},
			grant: func(e *i1883E2E) { e.grant() }, revoke: dropRules},
		i1883Way{name: "subject-kind/group", arm: crb, subject: group(psGroup), world: roleOnly, grant: createBinding, revoke: deleteBinding},
		i1883Way{name: "subject-kind/system:authenticated", arm: crb, subject: group("system:authenticated"), world: roleOnly, grant: createBinding, revoke: deleteBinding},
		i1883Way{name: "subject-kind/serviceaccount", arm: crb, user: i1883SAUser,
			subject: rbacv1.Subject{Kind: "ServiceAccount", Namespace: psOtherNS, Name: i1883SAName},
			world:   roleOnly, grant: createBinding, revoke: deleteBinding},
	)

	// A list narrowed to one name is a list of that name: a rule with resourceNames
	// allows it, as on the apiserver.
	named := func(e *i1883E2E, name string) []rbacv1.PolicyRule {
		rules := i1449GrantRules(e.a)
		rules[0].ResourceNames = []string{name}
		return rules
	}
	ways = append(ways, i1883Way{name: "resourceNames-edited", arm: crb, subject: carol, query: "fieldSelector=metadata.name%3D" + psTargetObj,
		world: func(e *i1883E2E) []runtime.Object {
			return []runtime.Object{e.way.arm.role(named(e, "another-name")), e.binding(carol)}
		},
		grant:  func(e *i1883E2E) { e.setRules(named(e, psTargetObj)) },
		revoke: func(e *i1883E2E) { e.setRules(named(e, "another-name")) }})

	for _, way := range ways {
		t.Run(way.name, func(t *testing.T) {
			e := &i1883E2E{way: way}
			e.i1449Env = &i1449Env{t: t, a: psArm{target: psConfigmapsGVR}, arm: way.arm} // what world() reads
			env, _ := i1458Setup(t, way.arm, false, way.world(e)...)
			e.i1449Env = env
			user, groups := way.identity()
			e.ctx = i1439Ctx(user, groups)
			if way.query != "" {
				stage := e.cr.Object["spec"].(map[string]any)["api"].([]any)[0].(map[string]any)
				stage["path"] = stage["path"].(string) + "?" + way.query
			}
			if way.user != "" {
				// This identity's own clientconfig, as authn writes one.
				secret := kubeutil.MakeDNS1123Compatible(user) + "-clientconfig"
				cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
					secret: {ObjectMeta: authnMeta(psAuthnNS, secret, user),
						Data: map[string][]byte{"server-url": []byte(e.srvURL), "token": []byte("tok-none")}},
				}})
			}
			// What an event on the list marks, and nothing else: another type's mark can fall
			// into the same moment, for example the RESTAction type's own "watched" event
			// (#1787), which rightly refreshes every page and runs on a goroutine of its own.
			marked := func() (has func(key string) bool, stop func()) {
				var mu sync.Mutex
				keys := map[string]bool{}
				cache.Deps().SetRefreshHook(func(k string, gvr schema.GroupVersionResource) {
					if gvr == e.a.target {
						mu.Lock()
						keys[k] = true
						mu.Unlock()
					}
				})
				return func(k string) bool {
					mu.Lock()
					defer mu.Unlock()
					return keys[k]
				}, func() { cache.Deps().SetRefreshHook(nil) }
			}

			// Refuse and store.
			if e.allowed() {
				t.Fatal("PRE: the list is allowed already")
			}
			if r := e.read(); r.row {
				t.Fatalf("PRE: the refused read carries the row: %s", r.body)
			}
			k0, _ := k423RAKey(t, e.ctx)
			refused, resident := cache.ResolvedCache().GetNoTouch(k0)
			if !resident {
				t.Fatal("PRE: the answer with the refusal is not stored, so this arm shows nothing")
			}
			if again := e.read(); again.row || again.hits == 0 {
				t.Fatalf("PRE: the stored refusal is not what the next read gets (hits=%d)", again.hits)
			}

			// No edge, and an event on the list does nothing.
			if ed := e.targetEdges(k0); len(ed) != 0 {
				t.Errorf("RED: the refusal's cell depends on the list it refuses: %v", ed)
			}
			if refused.UnreadLists() != 1 {
				t.Errorf("the cell names %d refused lists, want 1", refused.UnreadLists())
			}
			has, stop := marked()
			cache.Deps().OnAdd(e.a.target, psTargetNS, "another-object")
			if has(k0) {
				t.Error("RED: an event on the refused list refreshes the cell")
			}
			stop()

			// The right arrives. No event on the list.
			way.grant(e)
			e.settle("the grant", e.allowed)
			k1, _ := k423RAKey(t, e.ctx)
			got := e.read()
			t.Logf("after the grant: key moved=%v row=%v hits=%d dials=%d", k1 != k0, got.row, got.hits, got.dials)
			if !got.row {
				t.Fatalf("RED: the user may make the list now and the request does not carry it (key moved=%v, hits=%d): %s", k1 != k0, got.hits, got.body)
			}
			if cell, ok := cache.ResolvedCache().GetNoTouch(k1); !ok || !psHasSentinel(cell.RawJSON) {
				t.Fatal("PRE: the answer with the list is not stored")
			}
			if len(e.targetEdges(k1)) == 0 {
				t.Error("RED: the answer that carries the list has no edge on it")
			}
			has, stop = marked()
			cache.Deps().OnAdd(e.a.target, psTargetNS, "a-third-object")
			if !has(k1) {
				t.Error("RED: an event on the list does not refresh the cell that carries it")
			}
			stop()

			// The right goes.
			way.revoke(e)
			e.settle("the revoke", func() bool { return !e.allowed() })
			if k2, _ := k423RAKey(t, e.ctx); k2 == k1 {
				t.Error("RED: the key did not move with the revoke")
			}
			if got := e.read(); got.row {
				t.Errorf("RED: the right is gone and the request carries the list: %s", got.body)
			}
		})
	}
}
