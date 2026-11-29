package rbac

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// group_representative.go — #1644. WHERE system:authenticated enters an RBAC
// evaluation for a requester with no username.
//
// A request carries the credential's OWN groups in its UserInfo (authn never
// puts a system: group in a certificate or a JWT; the apiserver adds
// system:authenticated itself when it evaluates RBAC). The identity a widget
// folds into its key and template is therefore the bare groups. Snowplow's
// evaluator mirrors the apiserver for a requester with a username
// (cache.NewSubjectMatcher adds the implicit group), but it deliberately treats
// Username=="" as "no requester" and adds none.
//
// The prewarm group representative is exactly that requester: no username,
// standing for any member of its groups. To be granted what a real member is
// granted through system:authenticated, its evaluation needs the group. The
// seed used to put it into UserInfo.Groups, which also made the widget fold
// and render it, under a key and a body no browser ever reads. Now the seed
// marks its ctx (WithGroupRepresentative) and the evaluator adds the group at
// this one boundary, so UserInfo stays the credential's own groups on both
// paths.
type groupRepresentativeKey struct{}

// WithGroupRepresentative marks ctx as resolving for a group representative: a
// requester with no username whose RBAC evaluation holds the apiserver's
// implicit group. It never changes UserInfo. A request path never sets it.
func WithGroupRepresentative(ctx context.Context) context.Context {
	return context.WithValue(ctx, groupRepresentativeKey{}, true)
}

// EvaluationGroups is the group set an RBAC evaluation of (username, groups)
// under ctx uses: groups unchanged, except for a marked group representative,
// which gets the apiserver's implicit group (WithAuthenticatedGroup, so a
// representative presenting system:unauthenticated still gets none). The one
// site that decides it; EvaluateRBAC and the dark shadow hook both read it.
func EvaluationGroups(ctx context.Context, username string, groups []string) []string {
	if username != "" {
		return groups
	}
	if v, _ := ctx.Value(groupRepresentativeKey{}).(bool); !v {
		return groups
	}
	return cache.WithAuthenticatedGroup(username, groups)
}
