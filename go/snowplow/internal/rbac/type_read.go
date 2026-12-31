package rbac

import (
	"context"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func init() { cache.SetTypeReadRefused(readsNothingOf) }

// readsNothingOf is the answer cache.TypeReadRefused asks for: no binding of the
// identity on ctx has a rule that gets or lists anything of gvr. A rule counts
// in whatever namespace it applies and whatever names it is limited to, because
// an informer is of the type, not of one object. It decides whether a type is
// registered and how a read is sent, never whether a read is answered: rules
// this snapshot lacks and authorizers other than RBAC are the apiserver's to
// know.
//
// It is false when nothing is known: no identity, or no published snapshot.
// It keeps nothing and is asked only for a type that has no informer.
func readsNothingOf(ctx context.Context, gvr schema.GroupVersionResource) bool {
	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		return false
	}
	snap := cache.LiveRBACSnapshot()
	if snap == nil {
		return false
	}
	id := EvaluateOptions{Username: user.Username, Groups: user.Groups}
	who := subjectMatcher(id)
	for _, crb := range selectCRBCandidates(snap, id) {
		if anySubjectMatches(&who, crb.Subjects) {
			if rules, ok := lookupRoleRefRules(snap, "", crb.RoleRef); ok && readSomethingOf(rules, gvr) {
				return false
			}
		}
	}
	for _, rb := range selectRBCandidatesAllNS(snap, id) {
		if anySubjectMatches(&who, rb.Subjects) {
			if rules, ok := lookupRoleRefRules(snap, rb.Namespace, rb.RoleRef); ok && readSomethingOf(rules, gvr) {
				return false
			}
		}
	}
	return true
}

func readSomethingOf(rules []rbacv1.PolicyRule, gvr schema.GroupVersionResource) bool {
	for _, r := range rules {
		if (stringSliceMatches(r.Verbs, "get") || stringSliceMatches(r.Verbs, "list")) &&
			stringSliceMatches(r.APIGroups, gvr.Group) && stringSliceMatches(r.Resources, gvr.Resource) {
			return true
		}
	}
	return false
}
