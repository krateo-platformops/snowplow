package dispatchers

import (
	"context"
	"log/slog"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

// i1815BootWarm writes the cluster-wide cell the way boot does on this tree:
// the Step 7.5 cluster_list prewarm (restapi.PrewarmClusterListCells, the
// writer of a PLAIN cluster-list cell) over the RESTAction carrying the direct
// cluster-scope stage. This is the only file of the #1815 arms that names a
// writer: the arms themselves assert on what the customer is served.
func i1815BootWarm(t *testing.T, ctx context.Context, ra *templates.RESTAction, ep endpoints.Endpoint) {
	t.Helper()
	log := slog.Default()
	roster := restapi.EnumerateClusterListCells(ctx, log, []*templates.RESTAction{ra})
	if len(roster.Cells) == 0 {
		t.Fatalf("precondition: the boot roster holds no cluster-wide cell for the direct stage")
	}
	if n, _, err := restapi.PrewarmClusterListCells(ctx, log, roster, ep, cache.ResolvedCache(), 1); err != nil || n == 0 {
		t.Fatalf("precondition: boot warm populated %d cells (err %v)", n, err)
	}
}
