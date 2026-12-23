// refreshes_role_rules_1883_test.go — #1883: an OPEN tab that shows a refusal
// learns of the right without any event on the refused list.
//
// Since #1883 the cell of a refused list has no edge on it, so no publish on the
// tab's key can come from the list. What reaches the tab is the #819 rotation
// frame, and #819's arms move the class with an epoch bump and a new binding.
// These arms move it the two remaining ways: the rules of a role the tab's
// binding names change, and the role such a binding names is created. Each sends
// exactly one frame on the old key, and the key derived after it is another one:
// the refetch reads a new cell. The way back does the same.
//
// The harness is refreshes_rotation_819_test.go's: the real informer, snapshot
// rebuild, bump, stream and wire.

package handlers

import (
	"context"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func role1883(name string, resources ...string) *unstructured.Unstructured {
	rules := []any{map[string]any{"apiGroups": []any{panelGVR.Group}, "resources": []any{panelGVR.Resource}, "verbs": []any{"get", "list"}}}
	for _, r := range resources {
		rules = append(rules, map[string]any{"apiGroups": []any{"alerts.example.io"}, "resources": []any{r}, "verbs": []any{"list"}})
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole",
		"metadata": map[string]any{"name": name}, "rules": rules}}
}

func TestIssue1883_AnOpenTabLearnsOfTheRight(t *testing.T) {
	ctx := context.Background()
	const res = "incidents"
	may := func(role string) func(*cache.RBACSnapshot) bool {
		return func(s *cache.RBACSnapshot) bool { return grants1883(s.ClusterRolesByName[role], res) }
	}
	for _, c := range []struct {
		name, role string
		late       bool
	}{{"role-rules-edited", "panel-reader", false}, {"role-created-late", "late-1883", true}} {
		t.Run(c.name, func(t *testing.T) {
			const widget = "refused-1883"
			dyn := setup819(t, widget)
			if c.late {
				b := crb819("late-1883-bind", "devs")
				b["roleRef"] = map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": c.role}
				create819(t, dyn, crb819GVR, b)
				awaitPublished(t, "the binding to a role that does not exist", hasCRB("late-1883-bind"))
			}
			cache.SeedBindingsIndexFromSnapshotForTest(nil)
			if err := cache.WaitRBACRebuildQuiesceForTest(30 * time.Second); err != nil {
				t.Fatal(err)
			}
			base := refreshServer(t)

			k0 := widgetsKey819(t, widget)
			frames, cancel := openArmedStreamSub(t, base, widgetsSub819(widget), []string{k0})
			defer cancel()
			if c.late {
				create819(t, dyn, cr819GVR, role1883(c.role, res).Object)
			} else if _, err := dyn.Resource(cr819GVR).Update(ctx, role1883(c.role, res), metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			awaitPublished(t, "the right", may(c.role))
			expectOneFrame(t, frames, k0, c.name+"/gained")
			k1 := widgetsKey819(t, widget)
			if k1 == k0 {
				t.Fatal("RED: the frame announced a key that is still the current one: the refetch reads the stored refusal")
			}

			frames1, cancel1 := openArmedStreamSub(t, base, widgetsSub819(widget), []string{k1})
			defer cancel1()
			if _, err := dyn.Resource(cr819GVR).Update(ctx, role1883(c.role), metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			awaitPublished(t, "the end of the right", func(s *cache.RBACSnapshot) bool { return !may(c.role)(s) })
			expectOneFrame(t, frames1, k1, c.name+"/lost")
			if widgetsKey819(t, widget) == k1 {
				t.Fatal("RED: the key did not move with the end of the right")
			}
		})
	}
}

func grants1883(cr *rbacv1.ClusterRole, res string) bool {
	if cr == nil {
		return false
	}
	for _, r := range cr.Rules {
		for _, x := range r.Resources {
			if x == res {
				return true
			}
		}
	}
	return false
}
