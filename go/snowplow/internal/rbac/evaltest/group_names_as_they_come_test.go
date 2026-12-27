package evaltest

// group_names_as_they_come_test.go — group names are used exactly as they come. Some
// identity providers send paths ("/company/admins"): a slash at either end, the path
// itself and upper case are part of the name, as they are for the API server. The tests
// of the certificate, the memo keys and impersonation are in internal/cache, that of the
// token in internal/handlers/middleware.

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/krateo-platformops/plumbing/jwtutil"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
)

// groupNames are six different groups.
var groupNames = []string{"/a/admins", "/admins", "admins", "/A/admins", "/a/admins/", "a/admins"}

// groupNamesFixture gives each name a ClusterRoleBinding to a type of its own, and in the
// namespace "team" a RoleBinding to another one.
func groupNamesFixture(names []string) (out []runtime.Object) {
	get := func(resource string) rbacv1.PolicyRule {
		return rule([]string{""}, []string{resource}, []string{"get"})
	}
	for i, name := range names {
		all, team := fmt.Sprint("all", i), fmt.Sprint("team", i)
		out = append(out,
			clusterRole(all, get(all)), k423CRB(all, "uid-"+all, all, k423Group(name)),
			clusterRole(team, get(team)), k423RB("team", team, "uid-"+team, team, k423Group(name)))
	}
	return out
}

// A member of one group gets what is bound to its name, and nothing of the other names.
// It is one person throughout, so the answers kept in memory are asked as well.
func TestGroupNamesAsTheyCome_Rights(t *testing.T) {
	newTestWatcher(t, groupNamesFixture(groupNames)...)
	may := func(group, namespace, resource string) (bool, string) {
		t.Helper()
		ok, uid, err := rbac.EvaluateRBAC(context.Background(), rbac.EvaluateOptions{
			Username: "erin", Groups: []string{group}, Verb: "get", Resource: resource, Namespace: namespace,
		})
		if err != nil {
			t.Fatalf("EvaluateRBAC: %v", err)
		}
		return ok, uid
	}
	for i, member := range groupNames {
		for j, bound := range groupNames {
			all, team := fmt.Sprint("all", j), fmt.Sprint("team", j)
			if ok, uid := may(member, "", all); ok != (i == j) || (ok && uid != "C:uid-"+all) {
				t.Errorf("RED: a member of %q, the ClusterRoleBinding of %q: allowed %v by %q, want %v", member, bound, ok, uid, i == j)
			}
			if ok, uid := may(member, "team", team); ok != (i == j) || (ok && uid != "R:team/uid-"+team) {
				t.Errorf("RED: a member of %q, the RoleBinding of %q: allowed %v by %q, want %v", member, bound, ok, uid, i == j)
			}
		}
	}
}

// Different bindings are a different class, in whatever order the groups come, and names
// that read alike once they are put side by side stay apart.
func TestGroupNamesAsTheyCome_Class(t *testing.T) {
	names := append([]string{"/a", "b", "/a b", "/ab", "/a,b", "/a/b"}, groupNames...)
	newTestWatcher(t, groupNamesFixture(names)...)
	rbac.ResetSubjectBindingSetMemoForTest()
	t.Cleanup(rbac.ResetSubjectBindingSetMemoForTest)

	sets := [][]string{{"/a", "b"}, names}
	for _, name := range names {
		sets = append(sets, []string{name})
	}
	classOf := func(groups []string) cache.IdentityClass {
		return rbac.IdentityClassOf(jwtutil.UserInfo{Username: "erin", Groups: groups})
	}
	classes, hashes := map[cache.IdentityClass][]string{}, map[uint64][]string{}
	for _, set := range sets {
		class, hash := classOf(set), rbac.CanonicalGroupsHash(set)
		if class.SubjectBindingSet == "" {
			t.Fatalf("PRECONDITION: no class for %q", set)
		}
		if other, taken := classes[class]; taken {
			t.Errorf("RED: %q and %q have different bindings and are one class", other, set)
		}
		if other, taken := hashes[hash]; taken {
			t.Errorf("RED: %q and %q are one key of the rights check's memo", other, set)
		}
		classes[class], hashes[hash] = set, set

		turned := slices.Clone(set)
		slices.Reverse(turned)
		if got := classOf(turned); got != class {
			t.Errorf("RED: %q is another class than the same groups the other way round", set)
		}
		rbac.ResetSubjectBindingSetMemoForTest() // computed again, not remembered
		if got := classOf(turned); got != class {
			t.Errorf("RED: %q computed the other way round is another class", set)
		}
		for _, before := range sets { // the next set meets a memo that knows all others
			classOf(before)
		}
	}
}
