package main

import (
	"context"
	"reflect"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The copy of a binding for its audit record comes from the watch the process
// runs anyway. Without one there is no copy, never an empty one.
func TestCachedBinding(t *testing.T) {
	i1362Watcher(t,
		&rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "grant", Namespace: "team-a", UID: "u1", ResourceVersion: "7"},
			RoleRef: rbacv1.RoleRef{Kind: "Role", Name: "role-a"}, Subjects: []rbacv1.Subject{{Kind: "User", Name: "person-a"}}},
		&rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "grant", UID: "u2"},
			RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "role-b"}})

	if b := handlers.CachedBinding(context.Background(), "rolebindings", "team-a", "grant"); b == nil || b.UID != "u1" || b.ResourceVersion == "" ||
		b.RoleRef.Name != "role-a" || len(b.Subjects) != 1 || b.Subjects[0].Name != "person-a" {
		t.Errorf("RED: RoleBinding: %+v", b)
	}
	if b := handlers.CachedBinding(context.Background(), "clusterrolebindings", "", "grant"); b == nil || b.UID != "u2" || b.RoleRef.Name != "role-b" || len(b.Subjects) != 0 {
		t.Errorf("RED: ClusterRoleBinding: %+v", b)
	}
	if b := handlers.CachedBinding(context.Background(), "rolebindings", "team-b", "grant"); b != nil {
		t.Errorf("RED: one that is not there: %+v", b)
	}
	cache.SetGlobal(nil)
	if b := handlers.CachedBinding(context.Background(), "rolebindings", "team-a", "grant"); b != nil {
		t.Errorf("RED: no cache: %+v", b)
	}
}

func TestCachedRole(t *testing.T) {
	rules := []rbacv1.PolicyRule{{Verbs: []string{"get"}, APIGroups: []string{""}, Resources: []string{"pods"}, ResourceNames: []string{"a"}}}
	i1362Watcher(t,
		&rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "team-a", UID: "u1"}, Rules: rules},
		&rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "r", UID: "u2"}, Rules: rules})
	for uid, r := range map[string]*audit.RoleCopy{"u1": handlers.CachedRole(context.Background(), "roles", "team-a", "r"), "u2": handlers.CachedRole(context.Background(), "clusterroles", "", "r")} {
		if r == nil || r.UID != uid || !reflect.DeepEqual(r.Rules, rules) {
			t.Errorf("RED: %s: %+v", uid, r)
		}
	}
	if r := handlers.CachedRole(context.Background(), "roles", "team-b", "r"); r != nil {
		t.Errorf("RED: one that is not there: %+v", r)
	}
	cache.SetGlobal(nil)
	if r := handlers.CachedRole(context.Background(), "roles", "team-a", "r"); r != nil {
		t.Errorf("RED: no cache: %+v", r)
	}
}
