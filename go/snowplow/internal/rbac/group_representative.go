package rbac

import (
	"context"
	"sync/atomic"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"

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

// WithBackgroundIdentity is the ONE constructor of the identity a background
// resolve (the prewarm seed, the refresher, a repick) runs under. It installs
// UserInfo{username, a copy of groups}: the credential's own identity, exactly
// what a request carries, which is what the widget folds and renders. For a
// requester with no username (a group representative) it also marks the ctx so
// the evaluator gives its RBAC evaluation the apiserver's implicit group
// (EvaluationGroups). Nothing else sets the mark: a username-less UserInfo built
// any other way is evaluated as "no requester" (TestNoUsernamelessEvaluationIsUnmarked1644).
func WithBackgroundIdentity(ctx context.Context, username string, groups []string) context.Context {
	ctx = xcontext.BuildContext(ctx, xcontext.WithUserInfo(jwtutil.UserInfo{
		Username: username,
		Groups:   append([]string(nil), groups...),
	}))
	if username == "" {
		ctx = context.WithValue(ctx, groupRepresentativeKey{}, true)
	}
	return ctx
}

// unmarkedUsernameless counts evaluations of a username-less requester that
// carries groups and no mark: a group representative built without
// WithBackgroundIdentity, whose evaluation would silently lack
// system:authenticated (#424, #1644). Always zero in production.
var unmarkedUsernameless atomic.Uint64

// UnmarkedUsernamelessEvaluations is the guard's reading.
func UnmarkedUsernamelessEvaluations() uint64 { return unmarkedUsernameless.Load() }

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
		if len(groups) > 0 {
			unmarkedUsernameless.Add(1)
		}
		return groups
	}
	return cache.WithAuthenticatedGroup(username, groups)
}
