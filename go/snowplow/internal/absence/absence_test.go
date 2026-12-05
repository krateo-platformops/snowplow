package absence

// absence_test.go — #1668: the shared decision's own rules, driven directly (the
// two read sites gate on servability and presence themselves, so a dropped rule
// here would not show through them):
//
//	allowed     an absent object the caller may get -> NotFound, counted once
//	denied      NEVER answered: Undecided (the apiserver answers), counted as deferred
//	resourceNames a grant on one name decides per name
//	servable    a GVR whose informer is not servable is Undecided
//	present     an object the informer holds is Undecided (the caller serves it)
//	evaluator   an evaluator error (no published snapshot) is Undecided, never a verdict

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
	rb := func(kind string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: kind}
	}
	kinds := map[schema.GroupVersionResource]string{
		cmGVR: "ConfigMapList", unwatchedGVR: "ThingList",
		rb("roles"): "RoleList", rb("rolebindings"): "RoleBindingList",
		rb("clusterroles"): "ClusterRoleList", rb("clusterrolebindings"): "ClusterRoleBindingList",
	}
	sch := runtime.NewScheme()
	_ = rbacv1.AddToScheme(sch)
	meta := func(k string) metav1.TypeMeta {
		return metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: k}
	}
	role := func(name string, names ...string) *rbacv1.ClusterRole {
		return &rbacv1.ClusterRole{TypeMeta: meta("ClusterRole"), ObjectMeta: metav1.ObjectMeta{Name: name},
			Rules: []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}, ResourceNames: names}}}
	}
	bind := func(name, user, roleName string) *rbacv1.RoleBinding {
		return &rbacv1.RoleBinding{TypeMeta: meta("RoleBinding"), ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: "rbac.authorization.k8s.io", Name: user}},
			RoleRef:  rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: roleName}}
	}
	seed := []runtime.Object{
		role("cm-getter"), bind("allowed", "allowed-user", "cm-getter"),
		role("cm-named", "only-this"), bind("named", "named-user", "cm-named"),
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

func TestDecide_AllowedAbsentIsNotFound_DeniedIsNeverAnswered(t *testing.T) {
	harness(t)
	if d := Decide(userCtx("allowed-user"), cmGVR, "ns", "ghost"); d.Verdict != NotFound {
		t.Fatalf("allowed + absent: want NotFound, got %v", d.Verdict)
	}
	if s := Snapshot(); s[OutcomeNotFound] != 1 || s[OutcomeDeniedDeferred] != 0 {
		t.Fatalf("one answered absence: %v", s)
	}
	// Denied: the same verdict for a missing and an existing object, and never a
	// local answer (an IAM-granted caller is served by the apiserver).
	for _, name := range []string{"ghost", "present"} {
		if d := Decide(userCtx("nobody"), cmGVR, "ns", name); d.Verdict != Undecided {
			t.Fatalf("denied %q must be left to the apiserver, got %v", name, d.Verdict)
		}
	}
	if s := Snapshot(); s[OutcomeNotFound] != 1 || s[OutcomeDeniedDeferred] != 1 {
		t.Fatalf("a denied miss is counted once as deferred (a present object never reaches the evaluator): %v", s)
	}
}

func TestDecide_AResourceNamesGrantDecidesPerName(t *testing.T) {
	harness(t)
	ctx := userCtx("named-user")
	if d := Decide(ctx, cmGVR, "ns", "only-this"); d.Verdict != NotFound {
		t.Fatalf("the granted name, absent: want NotFound, got %v", d.Verdict)
	}
	if d := Decide(ctx, cmGVR, "ns", "something-else"); d.Verdict != Undecided {
		t.Fatalf("a name outside resourceNames must go to the apiserver, got %v", d.Verdict)
	}
}

func TestDecide_FallsThroughWhenItCannotAnswer(t *testing.T) {
	harness(t)
	allowed := userCtx("allowed-user")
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
	if after := Snapshot(); after[OutcomeNotFound] != before[OutcomeNotFound] || after[OutcomeDeniedDeferred] != before[OutcomeDeniedDeferred] {
		t.Fatalf("an undecided verdict must not count: %v -> %v", before, after)
	}
}

// An evaluator ERROR (no published RBAC snapshot) is not a verdict: even for a
// caller who would be allowed, the read goes to the apiserver.
func TestDecide_AnEvaluatorErrorFallsThrough(t *testing.T) {
	harness(t)
	cache.PublishRBACSnapshotForTest(nil)
	allowed, decided, noIdentity, err := EvaluateGet(userCtx("allowed-user"), cmGVR, "ns", "ghost")
	if decided || noIdentity || err == nil || allowed {
		t.Fatalf("PRE: with no snapshot the evaluator must error (allowed=%v decided=%v noIdentity=%v err=%v)", allowed, decided, noIdentity, err)
	}
	if d := Decide(userCtx("allowed-user"), cmGVR, "ns", "ghost"); d.Verdict != Undecided {
		t.Fatalf("an evaluator error must fall through, got %v", d.Verdict)
	}
	if s := Snapshot(); s[OutcomeNotFound] != 0 || s[OutcomeDeniedDeferred] != 0 {
		t.Fatalf("must not count: %v", s)
	}
}
