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

// H — a CRD is decoded once per change of it, however often it is asked for; and what was
// read from it before the change is not used after it.
func TestIssue1882N_H_ACRDIsReadOncePerChange(t *testing.T) {
	e := n1882Setup(t)
	defer e.holdList(n1882Agents)() // the type's own informer must not answer in their place
	e.crd(n1882Agents, []string{"v1"}, "NamesAccepted", "Established")
	e.apiService(n1882Agents, "true", false)
	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs)
	read := func(what string, want uint64, first func()) {
		t.Helper()
		before := cache.InstallFactDecodesForTest()
		first()
		for i := 0; i < 5; i++ {
			cache.ResetResolvedCacheForTest()
			cache.Deps().SetStore(cache.ResolvedCache())
			n1882Want(e.visit(n1882Alice), "agents")
		}
		if got := cache.InstallFactDecodesForTest() - before; got != want {
			t.Errorf("RED #1882: %s: it and 5 visits decoded %d objects, want %d", what, got, want)
		}
	}
	read("the first visits", 2, func() {}) // the CRD and the APIService
	read("nothing changed", 0, func() {})
	change := func(version string) {
		t.Helper()
		seq := cache.DepGenEpochNow()
		e.crd(n1882Agents, []string{"v1", version}, "NamesAccepted", "Established")
		i1126WaitFor(t, 20*time.Second, "the CRD's change to arrive", func() bool {
			o, ok := e.rw.GetObject(context.Background(), n1882CRDs, "", "agents.kagent.dev")
			return ok && strings.Contains(fmt.Sprint(o.Object["spec"]), "name:"+version+" ") &&
				cache.ContentCoordinateMovedSince(n1882CRDs, "", "agents.kagent.dev", seq) // and its event is over
		})
	}
	read("the CRD changed", 1, func() { change("v2") })

	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	change("v1alpha2")
	cache.ResetResolvedCacheForTest()
	cache.Deps().SetStore(cache.ResolvedCache())
	if a := e.visit(n1882Alice); a.reads == 0 || a.parts["agents"].Missing {
		t.Errorf("RED #1882: the CRD serves the version now, and the page says that it is not installed (%d requests): %+v", a.reads, a.parts["agents"])
	}
}
