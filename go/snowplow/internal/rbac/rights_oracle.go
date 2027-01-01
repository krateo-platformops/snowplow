package rbac

import (
	"context"
	"log/slog"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

// Whether a mark could be left out (cache/marks_by_rights.go) is asked with what the
// userAccessFilter asked when the part was computed: the same check, for the same
// identity, with the live snapshot. For the public identity that is its own name and
// group, as for any other: the part says for whom it was stored.
//
// No request stands behind the question, so the log is the process's own, as it is when the
// question is asked (this init runs before main sets it). Without one in the context the
// evaluator writes a line for each question to stderr, whatever the log level.
func init() {
	cache.RegisterRightsOracle(cache.RightsOracle{
		Class: func(username string, groups []string) cache.IdentityClass {
			return IdentityClassOf(jwtutil.UserInfo{Username: username, Groups: groups})
		},
		Allowed: func(username string, groups []string, f cache.RightsFilter, resource, namespace, name string) (bool, error) {
			opts := ObjectCheck(username, groups, f.Verb, ObjectTarget{Group: f.Group, Resource: resource, Namespace: namespace, Name: name})
			opts.SkipBindingUID = true
			ctx := xcontext.BuildContext(context.Background(), xcontext.WithLogger(slog.Default()))
			allowed, _, err := EvaluateRBAC(WithBackgroundIdentity(ctx, username, groups), opts)
			return allowed, err
		},
	})
}
