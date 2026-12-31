package dispatchers

// issue1334_old_list_test.go: a type was listed by discovery a moment ago and isn't
// installed any more. The watched CRDs and APIServices say so, and they beat the list
// that snowplow still holds (internal/cache/watcher.go, registerType).

import (
	"reflect"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1334_I_AnInstallAfterAnOldList(t *testing.T) {
	e := n1882Setup(t)
	cache.ResetResourceVerbsMemoForTest()
	t.Cleanup(cache.ResetResourceVerbsMemoForTest)
	there := func(on bool) {
		e.set(e.served, n1882Servers, on)
		e.set(e.listed, n1882Servers, on)
		e.set(e.listed, n1882Agents, on)
	}
	there(true)
	e.rw.EnsureResourceType(n1882Servers) // from here on snowplow holds the version's list
	e.rw.RemoveResourceType(n1882Servers)
	there(false)
	cache.ResetServedGroupsMemoForTest()

	e.page(n1882Stage("agents", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	if !cache.ResourceVerbsMemoHasGVForTest(n1882Agents.GroupVersion().String()) {
		t.Fatal("SETUP: snowplow holds no list of the version")
	}
	n1882Want(e.visit(n1882Alice), "agents")
	if e.rw.IsRegistered(n1882Agents) {
		t.Fatal("RED: a type that isn't installed is watched because an old list names it")
	}
	frames := e.refresh(n1882Alice)

	e.install(n1882Agents)
	e.becomes(n1882Alice, "the installed type", func(p map[string]n1882Part) bool { return !p["agents"].Missing && p["agents"].Error == nil })
	n1882Told(t, frames, "the install")
	i1126WaitFor(t, 20*time.Second, "RED: the installed type to be watched", func() bool { return e.isWatched(n1882Agents) })
	e.object(n1882Agents, "later")
	e.becomes(n1882Alice, "the first object", func(p map[string]n1882Part) bool { return reflect.DeepEqual(p["agents"].Names, []string{"later"}) })
}
