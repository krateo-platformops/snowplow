package dispatchers

// issue1882_not_installed_decode_test.go — #1882: what the answer costs in memory work.
// Apart from the other arms because it reads a counter the change brings.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// H — a CRD is decoded once per change of it, however often it is asked for.
func TestIssue1882N_H_ACRDIsReadOncePerChange(t *testing.T) {
	e := n1882Setup(t)
	e.crd(n1882Agents, []string{"v1"}, "NamesAccepted", "Established")
	e.apiService(n1882Agents, "true", false)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs)
	read := func(what string, want uint64) {
		t.Helper()
		before := cache.InstallFactDecodesForTest()
		for i := 0; i < 5; i++ {
			cache.ResetResolvedCacheForTest()
			cache.Deps().SetStore(cache.ResolvedCache())
			n1882Want(e.visit(n1882Alice), "agents")
		}
		if got := cache.InstallFactDecodesForTest() - before; got != want {
			t.Errorf("RED #1882: %s: 5 visits decoded %d objects, want %d", what, got, want)
		}
	}
	read("the first visits", 2) // the CRD and the APIService
	read("nothing changed", 0)
	e.crd(n1882Agents, []string{"v1", "v2"}, "NamesAccepted", "Established")
	i1126WaitFor(t, 20*time.Second, "the CRD's change to arrive", func() bool {
		o, ok := e.rw.GetObject(context.Background(), n1882CRDs, "", "agents.kagent.dev")
		return ok && strings.Contains(fmt.Sprint(o.Object["spec"]), "v2")
	})
	read("the CRD changed", 1)
}
