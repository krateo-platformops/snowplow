package absence

// absence_test.go — #1668: the shared decision's own rules, driven directly (the
// two read sites gate on servability and presence themselves, so a dropped rule
// here would not show through them):
//
//	servable   a GVR whose informer is not servable is Undecided
//	present    an object the informer holds is Undecided (the caller serves it)
//	absent     allowed -> NotFound, denied -> Forbidden, each counted once
//	unpublished a deny with no published RBAC snapshot is Undecided, uncounted

import (
	"context"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

var cmGVR = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
var unwatchedGVR = schema.GroupVersionResource{Group: "x.example.io", Version: "v1", Resource: "things"}

func userCtx(name string) context.Context {
	return xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: name}))
}

func harness(t *testing.T) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	rb := func(kind, name string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: kind}
	}
	kinds := map[schema.GroupVersionResource]string{
		cmGVR: "ConfigMapList", unwatchedGVR: "ThingList",
		rb("roles", ""): "RoleList", rb("rolebindings", ""): "RoleBindingList",
		rb("clusterroles", ""): "ClusterRoleList", rb("clusterrolebindings", ""): "ClusterRoleBindingList",
	}
	sch := runtime.NewScheme()
	_ = rbacv1.AddToScheme(sch)
	meta := func(k string) metav1.TypeMeta {
		return metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: k}
	}
	seed := []runtime.Object{
		&rbacv1.ClusterRole{TypeMeta: meta("ClusterRole"), ObjectMeta: metav1.ObjectMeta{Name: "cm-getter"},
			Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}}}},
		&rbacv1.RoleBinding{TypeMeta: meta("RoleBinding"), ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "allowed"},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: "allowed-user"}},
			RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "cm-getter"}},
		&unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"namespace": "ns", "name": "present"}}},
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(sch, kinds, seed...)
	rw, err := cache.NewResourceWatcher(context.Background(), dyn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rw.Stop(); time.Sleep(50 * time.Millisecond) })
	if _, ch := rw.EnsureResourceType(cmGVR); ch != nil {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("informer did not sync")
		}
	}
	wctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rw.WaitForCacheSync(wctx, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := rw.WaitInitialRBACPublishForTest(5 * time.Second); err != nil {
		t.Fatal(err)
	}
	cache.RebuildRBACSnapshotForTest(rw)
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	ResetForTest()
}

func TestDecide_Rules(t *testing.T) {
	harness(t)
	allowed, denied := userCtx("allowed-user"), userCtx("nobody")

	if d := Decide(allowed, cmGVR, "ns", "ghost"); d.Verdict != NotFound {
		t.Fatalf("allowed + absent: want NotFound, got %v", d.Verdict)
	}
	if d := Decide(denied, cmGVR, "ns", "ghost"); d.Verdict != Forbidden {
		t.Fatalf("denied + absent: want Forbidden, got %v", d.Verdict)
	}
	if s := Snapshot(); s[OutcomeNotFound] != 1 || s[OutcomeForbidden] != 1 {
		t.Fatalf("each answer counts once: %v", s)
	}

	before := Snapshot()
	if d := Decide(allowed, cmGVR, "ns", "present"); d.Verdict != Undecided {
		t.Fatalf("an object the informer holds is the caller's to serve: got %v", d.Verdict)
	}
	if d := Decide(allowed, unwatchedGVR, "ns", "ghost"); d.Verdict != Undecided {
		t.Fatalf("a GVR with no servable informer must fall through: got %v", d.Verdict)
	}
	if d := Decide(context.Background(), cmGVR, "ns", "ghost"); d.Verdict != Undecided {
		t.Fatalf("no identity must fall through: got %v", d.Verdict)
	}
	if after := Snapshot(); after[OutcomeNotFound] != before[OutcomeNotFound] || after[OutcomeForbidden] != before[OutcomeForbidden] {
		t.Fatalf("an undecided verdict must not count: %v -> %v", before, after)
	}
}

func TestDecide_ADenyWithNoPublishedSnapshotIsUndecided(t *testing.T) {
	harness(t)
	cache.PublishRBACSnapshotForTest(nil)
	if d := Decide(userCtx("nobody"), cmGVR, "ns", "ghost"); d.Verdict != Undecided {
		t.Fatalf("no published snapshot must fall through: got %v", d.Verdict)
	}
	if s := Snapshot(); s[OutcomeForbidden] != 0 {
		t.Fatalf("must not count: %v", s)
	}
}
