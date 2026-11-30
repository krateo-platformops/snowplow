// issue1644_group_representative_test.go — #1644: system:authenticated enters an
// RBAC evaluation at the evaluator, never through UserInfo.
//
// A request evaluates (username, the credential's own groups); the matcher adds
// the apiserver's implicit group for a non-empty username. The prewarm group
// representative has no username, so its seed marks the ctx
// (rbac.WithGroupRepresentative) and the evaluator adds the group for it. The
// verdicts must be what they were when the seed put the group into UserInfo:
// a binding to system:authenticated still grants on BOTH paths, a binding to
// another group grants on neither, and a representative presenting
// system:unauthenticated is still not authenticated.

package evaltest

import (
	"context"
	"reflect"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/rbac"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

const p1644APIGroup = "p1644.test"

func p1644World() []runtime.Object {
	crA := clusterRole("cr-1644-auth", rule([]string{p1644APIGroup}, []string{"viaauth"}, []string{"get"}))
	crbA := clusterRoleBinding("crb-1644-auth", crA.Name, groupSubject("system:authenticated"))
	crbA.UID = types.UID("uid-crb-1644-auth")
	crO := clusterRole("cr-1644-other", rule([]string{p1644APIGroup}, []string{"viaother"}, []string{"get"}))
	crbO := clusterRoleBinding("crb-1644-other", crO.Name, groupSubject("l1644-other"))
	crbO.UID = types.UID("uid-crb-1644-other")
	return []runtime.Object{crA, crbA, crO, crbO}
}

func p1644Can(t *testing.T, ctx context.Context, username string, groups []string, resource string) bool {
	t.Helper()
	ok, _, err := rbac.EvaluateRBAC(ctx, rbac.EvaluateOptions{
		Username: username, Groups: groups, Verb: "get", Group: p1644APIGroup, Resource: resource,
	})
	if err != nil {
		t.Fatalf("EvaluateRBAC: %v", err)
	}
	return ok
}

func TestIssue1644_AuthenticatedGroupAddedOnlyAtTheEvaluator(t *testing.T) {
	newTestWatcher(t, p1644World()...)
	plain := context.Background()
	rep := rbac.WithBackgroundIdentity(plain, "", nil)
	devs := []string{"l1644-devs"}

	cases := []struct {
		name     string
		ctx      context.Context
		username string
		groups   []string
		res      string
		want     bool
	}{
		// The request path: a username, the credential's own groups, no mark.
		{"request: system:authenticated binding grants", plain, "alice", devs, "viaauth", true},
		{"request: other-group binding does not grant", plain, "alice", devs, "viaother", false},
		{"request: member of the other group is granted by it", plain, "alice", []string{"l1644-other"}, "viaother", true},
		// The seed path: the group representative, no username, the same groups.
		{"seed rep: system:authenticated binding grants", rep, "", devs, "viaauth", true},
		{"seed rep: other-group binding does not grant", rep, "", devs, "viaother", false},
		{"seed rep of the other group is granted by it", rep, "", []string{"l1644-other"}, "viaother", true},
		// The boundary itself: without the mark, no username means no requester.
		{"unmarked no-username evaluation has no implicit group", plain, "", devs, "viaauth", false},
		// The mark changes nothing for a requester that has a username.
		{"mark + username: same verdict (grant)", rep, "alice", devs, "viaauth", true},
		{"mark + username: same verdict (deny)", rep, "alice", devs, "viaother", false},
		// system:unauthenticated is never authenticated, marked or not.
		{"rep presenting system:unauthenticated gets no implicit group", rep, "", []string{"system:unauthenticated"}, "viaauth", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := append([]string(nil), c.groups...)
			if got := p1644Can(t, c.ctx, c.username, c.groups, c.res); got != c.want {
				t.Errorf("verdict = %v, want %v", got, c.want)
			}
			if !reflect.DeepEqual(before, append([]string(nil), c.groups...)) {
				t.Errorf("EvaluateRBAC mutated the caller's groups: %q -> %q", before, c.groups)
			}
		})
	}
}

// The group set a marked representative evaluates with is the apiserver's, and
// the caller's slice is never grown in place (UserInfo.Groups is shared with
// the key fold and the template).
func TestIssue1644_EvaluationGroups(t *testing.T) {
	rep := rbac.WithBackgroundIdentity(context.Background(), "", nil)
	plain := context.Background()
	in := make([]string, 1, 4) // spare capacity: an append would write into it
	in[0] = "g"
	got := rbac.EvaluationGroups(rep, "", in)
	if !reflect.DeepEqual(got, []string{"g", "system:authenticated"}) {
		t.Fatalf("marked rep groups = %q", got)
	}
	if len(in) != 1 || in[:2][1] != "" {
		t.Fatalf("EvaluationGroups wrote into the caller's slice: %q", in[:2])
	}
	for name, g := range map[string][]string{
		"unmarked":              rbac.EvaluationGroups(plain, "", in),
		"marked with a user":    rbac.EvaluationGroups(rep, "alice", in),
		"unmarked with a user":  rbac.EvaluationGroups(plain, "alice", in),
		"rep, already has auth": rbac.EvaluationGroups(rep, "", []string{"g", "system:authenticated"}),
	} {
		want := []string{"g"}
		if name == "rep, already has auth" {
			want = []string{"g", "system:authenticated"}
		}
		if !reflect.DeepEqual(g, want) {
			t.Errorf("%s: groups = %q, want %q", name, g, want)
		}
	}
	if got := rbac.EvaluationGroups(rep, "", []string{"system:unauthenticated"}); !reflect.DeepEqual(got, []string{"system:unauthenticated"}) {
		t.Errorf("rep presenting system:unauthenticated got %q", got)
	}
}

// The guard: a username-less requester carrying groups that reaches the
// evaluator WITHOUT the mark is counted (always zero in production, asserted
// zero by the seed, refresher and repick arms in the dispatchers package).
func TestNoUsernamelessEvaluationIsUnmarked1644(t *testing.T) {
	newTestWatcher(t, p1644World()...)
	before := rbac.UnmarkedUsernamelessEvaluations()
	p1644Can(t, context.Background(), "", []string{"l1644-devs"}, "viaauth")
	if got := rbac.UnmarkedUsernamelessEvaluations() - before; got != 1 {
		t.Fatalf("an unmarked username-less evaluation was counted %d times, want 1", got)
	}
	before = rbac.UnmarkedUsernamelessEvaluations()
	p1644Can(t, rbac.WithBackgroundIdentity(context.Background(), "", []string{"l1644-devs"}), "", []string{"l1644-devs"}, "viaauth")
	p1644Can(t, context.Background(), "alice", []string{"l1644-devs"}, "viaauth")
	if got := rbac.UnmarkedUsernamelessEvaluations() - before; got != 0 {
		t.Fatalf("a marked representative or a requester with a username was counted %d times", got)
	}
}
