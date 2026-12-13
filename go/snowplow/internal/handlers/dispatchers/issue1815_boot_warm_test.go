package dispatchers

import (
	"context"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	restapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/client-go/rest"
)

// i1815BootWarm writes the cluster-wide cell the way boot does on this tree.
// #1815 removed the Step 7.5 cluster_list prewarm (the writer of a PLAIN
// cluster-list cell; on main this helper called
// restapi.PrewarmClusterListCells). The boot writer that remains is the F2
// content pass: a resolve of the RESTAction under withContentPrewarmSAContext
// (WithApistagePrewarm), which fills each stage's content cell through the
// content fill. This is the only file of the #1815 arms that names a writer:
// the arms themselves assert on what the customer is served.
func i1815BootWarm(t *testing.T, _ context.Context, ra *templates.RESTAction, ep endpoints.Endpoint) {
	t.Helper()
	rc := &rest.Config{Host: ep.ServerURL}
	rctx := withContentPrewarmSAContext(context.Background(), ep, rc)
	restapi.Resolve(rctx, restapi.ResolveOptions{
		RC: rc, Items: ra.Spec.API, PerPage: -1, Page: -1,
		RESTActionNamespace: ra.Namespace, RESTActionName: ra.Name,
	})
}
