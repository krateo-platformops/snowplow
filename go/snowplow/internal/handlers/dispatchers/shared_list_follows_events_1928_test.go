package dispatchers

// shared_list_follows_events_1928_test.go — #1928: the background fill stores a list
// across namespaces as one that follows events. A visitor who comes after its first
// change gets the new content without waiting until the whole list was read again.
//
// The world is setup1928's: a real change, a real visitor, and the refresher is held, so
// nothing but the visitor could read the list. Mutation: store it as a plain copy → RED.

import (
	"bytes"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

func TestSharedListFollowsEvents1928_AVisitorNeverWaitsForAWholeRead(t *testing.T) {
	e := setup1928(t, listEverywhere1928(), true)
	e.call(t, c681A) // starts the background fill
	restactionsapi.WaitClusterListAsyncIdleForTest()
	shared, ok := sharedCopy1928("", "")
	if !ok || !bytes.Contains(shared.Raw(), []byte(old1928)) {
		t.Fatalf("PRECONDITION: there is no shared list with the old content (stored %v)", ok)
	}
	if !shared.ListCell().Anchored() {
		t.Error("RED: the background fill stored a plain copy, which does not follow events")
	}
	reads := func() (n uint64) {
		for _, v := range restactionsapi.ContentFillStatsSnapshot().Total {
			n += v
		}
		return n
	}
	warm, _ := cache.ClusterListCellCounters()
	e.change(t)
	before := reads()
	body, _ := e.call(t, c681B)
	if got, _ := cache.ClusterListCellCounters(); got != warm+1 {
		t.Fatalf("PRECONDITION: the visitor did not use the shared list (%d uses)", got-warm)
	}
	if !bytes.Contains(body, []byte(new1928)) || bytes.Contains(body, []byte(old1928)) {
		t.Errorf("RED: the visitor was answered with the old content: %s", s425Trunc(body))
	}
	if got := reads() - before; got != 0 {
		t.Errorf("RED: the visitor waited for %d whole reads of the list, want none", got)
	}
}
