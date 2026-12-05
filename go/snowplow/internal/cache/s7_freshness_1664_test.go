package cache

// s7_freshness_1664_test.go — #1664, freshness of the S7 "read my own object"
// RESTAction (a GET stage on the caller's own ConfigMap, errorKey mapping the
// miss). Three arms, each a different way the cell goes stale:
//
//   F1  404 then CREATE: the edge a GET stage records for a named object is the
//       exact coordinate (gvr, ns, name), recorded BEFORE the dial and whatever
//       the answer, so a CREATE of that name marks the cell dirty and the
//       refresher is enqueued. (The resolver half, that a 404 stage does record
//       the edge, is TestS7Freshness_404StageRecordsTheEdge in
//       internal/resolvers/restactions/api.)
//   F2  403 then GRANT: a Role and a binding for the caller rotate the caller's
//       sub-generation, which folds into every identity-bound key, so the cell
//       the 403 was stored under is unreachable.
//   F3  UPDATE of the existing ConfigMap marks the cell that holds the 200.

import (
	"context"
	"sync"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

var s7CMGVR = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

const (
	s7NS   = "krateo-user-layouts"
	s7Name = "dashboard-2bd806c97f0e00af" // dashboard-<first 16 hex of sha256("alice")>
	s7Key  = "L1-s7-layout-cell"
)

// s7Fixture records the S7 stage's edge on (s7CMGVR, s7NS, s7Name) under s7Key
// and captures what the refresher is enqueued with.
func s7Fixture(t *testing.T) (*DepTracker, *[]string) {
	t.Helper()
	d := newTestDepTracker(t, 1_000)
	store := newResolvedCache(100, 1<<20, time.Hour)
	d.SetStore(store)
	var mu sync.Mutex
	got := &[]string{}
	d.SetRefreshHook(func(l1Key string, _ schema.GroupVersionResource) {
		mu.Lock()
		*got = append(*got, l1Key)
		mu.Unlock()
	})
	store.put(s7Key, &ResolvedEntry{RawJSON: []byte(`{}`)})
	d.Record(context.Background(), s7Key, s7CMGVR, s7NS, s7Name)
	return d, got
}

func TestS7Freshness_CreateAfter404_MarksTheCell(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	d, got := s7Fixture(t)
	if n := d.OnAdd(s7CMGVR, s7NS, s7Name); n != 1 {
		t.Fatalf("a CREATE of the object the 404 GET named marked %d cells, want 1", n)
	}
	if len(*got) != 1 || (*got)[0] != s7Key {
		t.Fatalf("the refresher was enqueued with %v, want [%s]", *got, s7Key)
	}
	// control: another user's ConfigMap name does not touch this cell.
	if n := d.OnAdd(s7CMGVR, s7NS, "dashboard-ffffffffffffffff"); n != 0 {
		t.Fatalf("a CREATE of another name marked %d cells, want 0", n)
	}
}

func TestS7Freshness_UpdateMarksTheCellHoldingThe200(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	d, got := s7Fixture(t)
	if n := d.OnUpdate(s7CMGVR, s7NS, s7Name); n != 1 {
		t.Fatalf("an UPDATE of the object marked %d cells, want 1", n)
	}
	if len(*got) != 1 || (*got)[0] != s7Key {
		t.Fatalf("the refresher was enqueued with %v, want [%s]", *got, s7Key)
	}
	if n := d.OnUpdate(s7CMGVR, s7NS, "dashboard-ffffffffffffffff"); n != 0 {
		t.Fatalf("an UPDATE of another name marked %d cells, want 0", n)
	}
}

func TestS7Freshness_GrantAfter403_RotatesTheCallersKey(t *testing.T) {
	reset682(t)
	BumpRBACGenForTest()
	SeedBindingsIndexFromSnapshotForTest(nil)
	before := identityKeys682() // the key the 403 cell was stored under

	// The grant: a Role for the ConfigMap, then a binding of the caller's group
	// to it (the two objects an operator creates), through the real handlers.
	roleHandler682.OnAdd(role682(cmRule682), false)
	bindingHandler682.OnAdd(rb682("cm", "team682"), false)
	flushPendingSubGenBumps()

	after := identityKeys682()
	for _, class := range []string{"restactions", "widgets", CacheEntryClassRAFullList} {
		if before[class] == after[class] {
			t.Errorf("the %s key did not rotate on a Role + binding grant: the 403 cell stays reachable", class)
		}
	}
	// control: a user the grant does not name keeps her key.
	other := ComputeKey(ResolvedKeyInputs{
		CacheEntryClass: "restactions", Group: "templates.krateo.io", Version: "v1", Resource: "restactions",
		Namespace: "krateo-system", Name: "ra682", BindingUID: "C:uid682", SubjectBindingSet: "set682",
		RBACSubGen: RBACSubGenForSubject("carol682", []string{"other-team"}),
	})
	if other != ComputeKey(ResolvedKeyInputs{
		CacheEntryClass: "restactions", Group: "templates.krateo.io", Version: "v1", Resource: "restactions",
		Namespace: "krateo-system", Name: "ra682", BindingUID: "C:uid682", SubjectBindingSet: "set682", RBACSubGen: 0,
	}) {
		t.Errorf("a user outside the grant had her key rotated")
	}
}
