// uaf_rbac_rotation_1651_test.go — #1651 falsifiers (a), (b), (c), (e): with the
// #118 (d) 300 s cap gone, a permission-filtered (userAccessFilter) cell is kept
// correct by the key alone. Each RBAC edit below is delivered by the REAL RBAC
// informer hooks (a dynamic-client update or delete over a fake apiserver, the
// real ResourceWatcher, onRoleUpdated / onRoleRulesChanged / onBindingDelete),
// and the key is the REAL dispatchCacheLookupKey (RBACSubGen + SubjectBindingSet).
// No counter is bumped by hand. The narrowing is real too: a1UAFResolve calls
// the real rbac.EvaluateRBAC per object, so a body can only be stale if the cache
// served an old cell.
//
//	(a) a Role rule edit, no binding change, rotates the key of the Role's
//	    subjects only, and the old cell is not served to them
//	(b) a ClusterRole edit, likewise, for every subject bound to it
//	(c) a binding revoke through a group, likewise, and the sub-generation moves
//	(e) a cell written by the production Put carries no TTLOverride and a store
//	    lifetime, with the retired knob set
//
// MUTANTS (each run and recorded in the PR): (1) drop the recordPendingSubGenBumps
// call in onRoleRulesChanged -> (a) and (b) go RED; (2) re-add the cap at the
// restactions Put (TTLOverride from HasUAF) -> (e) goes RED; (3) drop the
// recordPendingSubGenBumps call in onBindingDelete -> (c)'s sub-generation arm
// goes RED.

package dispatchers

import (
	"bytes"
	"context"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var (
	r1651CRGVR  = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	r1651CRBGVR = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}
	r1651RGVR   = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}
)

func r1651CMRule() rbacv1.PolicyRule {
	return rbacv1.PolicyRule{Verbs: []string{"get", "list"}, APIGroups: []string{""}, Resources: []string{"configmaps"}}
}

func r1651Setup(t *testing.T, extra ...runtime.Object) {
	t.Helper()
	a1ExtraSeed = extra
	t.Cleanup(func() { a1ExtraSeed = nil })
	a1BuildTwoTenantWatcher(t)
	// The edits below must reach the hooks AFTER the bindings index is ready,
	// or they would be covered by the #682 boot-window note instead of by the
	// per-subject bump this file pins.
	for end := time.Now().Add(5 * time.Second); !cache.BindingsByGVRIndexBuilt(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("PRECONDITION: the bindings index never became ready")
		}
	}
	if a1Dyn == nil {
		t.Fatal("PRECONDITION: the fixture exposed no dynamic client")
	}
	// Settle the watcher's own initial publish and any rebuild its events still
	// have in flight, so the edit below is the only RBAC event in the window.
	if err := cache.Global().WaitInitialRBACPublishForTest(30 * time.Second); err != nil {
		t.Fatalf("PRECONDITION: initial RBAC publish: %v", err)
	}
	if err := cache.WaitRBACRebuildQuiesceForTest(30 * time.Second); err != nil {
		t.Fatalf("PRECONDITION: RBAC rebuild quiesce: %v", err)
	}
}

// r1651Serve drives the REAL restactions handler for one user and returns the
// response bytes and the resolver-call counter.
type r1651Server struct {
	t     *testing.T
	calls atomic.Int64
}

func (s *r1651Server) serve(ctx context.Context) []byte {
	s.t.Helper()
	cr := a1RAUnstructured(true)
	cr.SetName(a1RAName2)
	inner := a1UAFResolve(s.t)
	restore := installRAFakes(s.t, cr, func() bool { return true },
		func(c context.Context, o restactions.ResolveOptions) (*templatesv1.RESTAction, error) {
			s.calls.Add(1)
			return inner(c, o)
		})
	defer restore()
	rec := httptest.NewRecorder()
	RESTAction().ServeHTTP(rec, httptest.NewRequest("GET", "/call", nil).WithContext(ctx))
	if rec.Code != 200 {
		s.t.Fatalf("dispatch must serve 200; got %d body=%s", rec.Code, rec.Body.String())
	}
	return rec.Body.Bytes()
}

func r1651Key(ctx context.Context) (string, *cache.ResolvedKeyInputs) {
	key, _, in := dispatchCacheLookupKey(ctx, "restactions",
		h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, a1RAName2, -1, -1, nil)
	return key, in
}

// r1651WaitRotated waits for the user's key to leave old, the observable effect
// of the informer event having rotated it. A mutant that never rotates fails on
// the timeout.
func r1651WaitRotated(t *testing.T, ctx context.Context, user, old string) (string, *cache.ResolvedKeyInputs) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if k, in := r1651Key(ctx); k != old {
			return k, in
		}
	}
	t.Fatalf("#1651 RED: %s's key did not rotate within 5 s of the RBAC edit — the cell minted before the edit would be served to them with nothing to evict it (the #118 (d) cap is gone)", user)
	return "", nil
}

func r1651Unstructured(t *testing.T, obj runtime.Object) *unstructured.Unstructured {
	t.Helper()
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		t.Fatalf("to unstructured: %v", err)
	}
	return &unstructured.Unstructured{Object: m}
}

func r1651Has(body []byte, ns string) bool { return bytes.Contains(body, []byte(ns)) }

// (a) a Role rule edit, no binding change.
func TestUAFCell_1651_RoleRuleEditRotatesTheKeyAndTheOldCellIsNotServed(t *testing.T) {
	r1651Setup(t)
	alice, bob := a1UserCtx(a1Alice), a1UserCtx(a1Bob)
	srv := &r1651Server{t: t}

	if b := srv.serve(alice); !r1651Has(b, a1TenantA) || r1651Has(b, a1TenantB) {
		t.Fatalf("setup: alice must see tenant-a only; got %s", b)
	}
	srv.serve(bob)
	aliceKey0, _ := r1651Key(alice)
	bobKey0, _ := r1651Key(bob)
	calls0 := srv.calls.Load()
	if b := srv.serve(alice); !r1651Has(b, a1TenantA) || srv.calls.Load() != calls0 {
		t.Fatalf("setup: the second identical call must be a cache hit (resolver calls %d -> %d); body %s", calls0, srv.calls.Load(), b)
	}

	// The edit: alice's Role in tenant-a stops granting configmaps. No binding
	// is touched, so SubjectBindingSet is unchanged; only the sub-generation can
	// rotate the key.
	role := &rbacv1.Role{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role"},
		ObjectMeta: metav1.ObjectMeta{Namespace: a1TenantA, Name: "cm-reader"},
		Rules:      []rbacv1.PolicyRule{{Verbs: []string{"get"}, APIGroups: []string{""}, Resources: []string{"secrets"}}},
	}
	if _, err := a1Dyn.Resource(r1651RGVR).Namespace(a1TenantA).Update(context.Background(), r1651Unstructured(t, role), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update role: %v", err)
	}
	aliceKey1, _ := r1651WaitRotated(t, alice, a1Alice, aliceKey0)

	before := srv.calls.Load()
	b := srv.serve(alice)
	if r1651Has(b, a1TenantA) {
		t.Fatalf("#1651 RED: alice was served tenant-a after her Role stopped granting it — the old cell (key %s) was served; body %s", aliceKey0, b)
	}
	if srv.calls.Load() != before+1 {
		t.Fatalf("alice's post-edit call must re-resolve under the new key %s (resolver calls %d -> %d)", aliceKey1, before, srv.calls.Load())
	}
	// Negative control: the edit concerns alice's Role only; bob's key is stable
	// and his cell is still a hit (no herd, and the instrument is not just
	// rotating everything).
	if k, _ := r1651Key(bob); k != bobKey0 {
		t.Fatalf("a Role edit that concerns only alice's binding rotated bob's key (%s -> %s)", bobKey0, k)
	}
}

// (b) a ClusterRole edit, for every subject bound to it.
func TestUAFCell_1651_ClusterRoleEditRotatesTheKeyAndTheOldCellIsNotServed(t *testing.T) {
	// A ClusterRole that grants nothing yet, bound to the group both users present.
	cr := &rbacv1.ClusterRole{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{Name: "cm-extra"},
	}
	crb := &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: "cm-extra-bind", UID: "uid-cm-extra-bind"},
		Subjects:   []rbacv1.Subject{{Kind: "Group", APIGroup: "rbac.authorization.k8s.io", Name: a1Group}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "cm-extra"},
	}
	r1651Setup(t, cr, crb)
	alice, bob := a1UserCtx(a1Alice), a1UserCtx(a1Bob)
	srv := &r1651Server{t: t}

	if b := srv.serve(alice); !r1651Has(b, a1TenantA) || r1651Has(b, a1TenantB) {
		t.Fatalf("setup: alice must see tenant-a only; got %s", b)
	}
	if b := srv.serve(bob); !r1651Has(b, a1TenantB) || r1651Has(b, a1TenantA) {
		t.Fatalf("setup: bob must see tenant-b only; got %s", b)
	}
	aliceKey0, _ := r1651Key(alice)
	bobKey0, _ := r1651Key(bob)

	// The edit: the ClusterRole now grants get configmaps cluster-wide, so both
	// users gain the other tenant. No binding changes.
	edited := cr.DeepCopy()
	edited.Rules = []rbacv1.PolicyRule{r1651CMRule()}
	if _, err := a1Dyn.Resource(r1651CRGVR).Update(context.Background(), r1651Unstructured(t, edited), metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update clusterrole: %v", err)
	}
	r1651WaitRotated(t, alice, a1Alice, aliceKey0)
	r1651WaitRotated(t, bob, a1Bob, bobKey0)

	if b := srv.serve(alice); !r1651Has(b, a1TenantA) || !r1651Has(b, a1TenantB) {
		t.Fatalf("#1651 RED: alice must now see both tenants (her old tenant-a-only cell must not be served); got %s", b)
	}
	if b := srv.serve(bob); !r1651Has(b, a1TenantA) || !r1651Has(b, a1TenantB) {
		t.Fatalf("#1651 RED: bob must now see both tenants (his old tenant-b-only cell must not be served); got %s", b)
	}
}

// (c) a binding revoke through a group.
func TestUAFCell_1651_GroupBindingRevokeRotatesTheKeyAndTheOldCellIsNotServed(t *testing.T) {
	cr := &rbacv1.ClusterRole{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole"},
		ObjectMeta: metav1.ObjectMeta{Name: "cm-all"},
		Rules:      []rbacv1.PolicyRule{r1651CMRule()},
	}
	crb := &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: "cm-all-bind", UID: "uid-cm-all-bind"},
		Subjects:   []rbacv1.Subject{{Kind: "Group", APIGroup: "rbac.authorization.k8s.io", Name: a1Group}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "cm-all"},
	}
	r1651Setup(t)
	alice, bob := a1UserCtx(a1Alice), a1UserCtx(a1Bob)
	srv := &r1651Server{t: t}

	// The group grant is created through the informers (a delete of a SEEDED
	// object is not delivered by the fake apiserver's watch; a created one is),
	// then the cache is let to catch up before the first call.
	if _, err := a1Dyn.Resource(r1651CRGVR).Create(context.Background(), r1651Unstructured(t, cr), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create clusterrole: %v", err)
	}
	if _, err := a1Dyn.Resource(r1651CRBGVR).Create(context.Background(), r1651Unstructured(t, crb), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create clusterrolebinding: %v", err)
	}
	for end := time.Now().Add(5 * time.Second); len(cache.RBACSnapshotForTest().ClusterRoleBindings) < 2; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("PRECONDITION: the created group binding never reached the RBAC snapshot")
		}
	}
	if err := cache.WaitRBACRebuildQuiesceForTest(30 * time.Second); err != nil {
		t.Fatalf("PRECONDITION: RBAC rebuild quiesce: %v", err)
	}

	if b := srv.serve(alice); !r1651Has(b, a1TenantA) || !r1651Has(b, a1TenantB) {
		t.Fatalf("setup: through the group grant alice must see both tenants; got %s", b)
	}
	srv.serve(bob)
	aliceKey0, aliceIn0 := r1651Key(alice)
	bobKey0, _ := r1651Key(bob)

	// The revoke: the group's binding is deleted.
	if err := a1Dyn.Resource(r1651CRBGVR).Delete(context.Background(), "cm-all-bind", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete clusterrolebinding: %v", err)
	}
	_, aliceIn1 := r1651WaitRotated(t, alice, a1Alice, aliceKey0)
	r1651WaitRotated(t, bob, a1Bob, bobKey0)
	// The sub-generation itself moved (the digest also changes on a binding
	// delete; this arm pins the bump the hook records, which is what a role-only
	// change relies on).
	if aliceIn1.RBACSubGen == aliceIn0.RBACSubGen {
		t.Fatalf("#1651 RED: a group binding delete did not move the sub-generation (%d)", aliceIn0.RBACSubGen)
	}

	if b := srv.serve(alice); r1651Has(b, a1TenantB) || !r1651Has(b, a1TenantA) {
		t.Fatalf("#1651 RED: after the group grant was revoked alice must see tenant-a only (the both-tenants cell must not be served); got %s", b)
	}
	if b := srv.serve(bob); r1651Has(b, a1TenantA) || !r1651Has(b, a1TenantB) {
		t.Fatalf("#1651 RED: after the group grant was revoked bob must see tenant-b only; got %s", b)
	}
}

// (e) the production Put: no TTLOverride, a store lifetime, with the retired knob
// set so a revived cap is distinguishable from "off".
func TestUAFCell_1651_ProductionPutCarriesNoTTLOverride(t *testing.T) {
	t.Setenv("UAF_RESOLVED_TTL_SECONDS", "300")
	r1651Setup(t)
	alice := a1UserCtx(a1Alice)
	srv := &r1651Server{t: t}
	srv.serve(alice)

	key, _ := r1651Key(alice)
	store := cache.ResolvedCache()
	e, ok := store.GetNoTouch(key)
	if !ok || e == nil {
		t.Fatalf("setup: the production Put stored no cell under %s", key)
	}
	if e.Inputs == nil || !e.Inputs.HasUAF {
		t.Fatalf("setup: the cell must carry HasUAF (the refilter ran); inputs=%+v", e.Inputs)
	}
	if e.TTLOverride != 0 {
		t.Fatalf("#1651 RED: the production Put stamped TTLOverride=%v on a UAF cell — the #118 (d) cap is back", e.TTLOverride)
	}
	m, ok := store.MetadataForKey(key)
	if !ok || m.TTLOverrideSeconds != 0 || m.TTLRemainingSeconds <= 300 {
		t.Fatalf("#1651 RED: UAF cell lives %ds with override %ds; want a store lifetime well past 300 s (ok=%v)", m.TTLRemainingSeconds, m.TTLOverrideSeconds, ok)
	}
}
