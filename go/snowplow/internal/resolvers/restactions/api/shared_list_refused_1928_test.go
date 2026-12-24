package api

// shared_list_refused_1928_test.go — #1928, commit 4: when the store refuses the list a
// background fill has read (its entry was removed meanwhile), the list that already
// follows events is closed. Otherwise it would take every event for nobody, for good.
// Mutation: do not close it → RED.

import (
	"context"
	"net/http"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestSharedListRefused1928(t *testing.T) {
	newClusterListWatcher(t)
	withClusterListCollapseEnabledForTest(t)
	store := cache.ResolvedCache()
	key := cache.ComputeKey(contentKeyInputs(f1WidgetsGVR, "", ""))
	stage := &templates.API{Name: "widgets", Path: `${ "/apis/widgets.krateo.io/v1/namespaces/" + .ns + "/widgets" }`, Verb: ptr.To(http.MethodGet),
		DependsOn: &templates.Dependency{Iterator: ptr.To(`[{"ns":"team-a"}]`)}}
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: clusterListBroadUser}))
	fill := func() bool {
		return populateClusterListCellSync(ctx, clusterListLogger(t), stage, f1WidgetsGVR, key, buildClusterListCall(stage, endpoints.Endpoint{}, f1WidgetsGVR), store)
	}

	orig := dispatchViaInformerFn
	t.Cleanup(func() { dispatchViaInformerFn = orig })
	dispatchViaInformerFn = func(ctx context.Context, call httpcall.RequestOptions) ([]byte, bool, context.Context) {
		raw, ok, fall := orig(ctx, call)
		store.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{"other":"writer"}`)})
		store.DeleteForTest(key) // the entry was removed while the list was read
		return raw, ok, fall
	}
	before := cache.ListCellStatsSnapshot()
	if fill() {
		t.Fatal("PRECONDITION: the store accepted the list")
	}
	after := cache.ListCellStatsSnapshot()
	if after.Anchors != before.Anchors+1 {
		t.Fatalf("PRECONDITION: the list did not follow events when it was refused (%d lists do)", after.Anchors-before.Anchors)
	}
	if got := after.Unanchors["put_refused"] - before.Unanchors["put_refused"]; got != 1 || after.Live != before.Live {
		t.Errorf("RED: the refused list still follows events (closed %d, following %d, before %d)", got, after.Live, before.Live)
	}

	dispatchViaInformerFn = orig
	if !fill() {
		t.Fatal("CONTROL: without the removal the list is not stored")
	}
	if e, ok := store.GetNoTouch(key); !ok || !e.ListCell().Anchored() {
		t.Fatal("CONTROL: the stored list does not follow events")
	}
}
