// shared_answer_leaves_test.go: people of one class share a stored answer. When the store
// removes it, at once (evictOrphan) or when a refresh finds that nobody recorded for it is
// left (EvictUnrefreshable), an open page that watches it is told that it left, with the
// key that the page sent and nothing else.
//
// Real: the handler, the bindings from the informers, the class, the removal, the
// refresher, the informer event of the change, the stream's channel. Supplied: the
// RESTAction itself (as in the #444 tests), and the loop of the /refreshes handler, which
// this package cannot import (sharedLeavesFollow).

package dispatchers

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

var sharedLeavesReaders = []string{"shared-r1", "shared-r2", "shared-r3", "shared-r4"}

func sharedLeavesBinding(ns, name, role string, users []string) *rbacv1.RoleBinding {
	rb := &rbacv1.RoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID("uid-rb-" + name)},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: role},
	}
	for _, u := range users {
		rb.Subjects = append(rb.Subjects, rbacv1.Subject{Kind: "User", APIGroup: "rbac.authorization.k8s.io", Name: u})
	}
	return rb
}

// sharedLeavesTab is what /refreshes keeps for one connection: the armed key and the class
// it was derived under.
func sharedLeavesTab(t *testing.T, ctx context.Context, want string) *SubscriptionRotationTracker {
	t.Helper()
	ctx = cache.WithInformerOnlyReads(ctx)
	tr := NewSubscriptionRotationTracker(ctx)
	key, ok, _ := tr.Derive(ctx, SubscriptionCoordinates{Class: "restactions", Group: h1RAGVR.Group,
		Version: h1RAGVR.Version, Resource: h1RAGVR.Resource, Namespace: h1NS, Name: psRAName, PerPage: -1, Page: -1})
	if !ok || key != want {
		t.Fatalf("PRECONDITION: the page subscribes to the answer's own key (derived %v)", ok)
	}
	return tr
}

func sharedLeavesFrame(keys <-chan string, d time.Duration) bool {
	select {
	case <-keys:
		return true
	case <-time.After(d):
		return false
	}
}

func TestSharedAnswerLeaves_AnotherReadersPageIsTold(t *testing.T) {
	for _, tc := range []struct {
		name    string
		atEvent bool // removed at once; else a refresh finds it
		recent  bool // the page's reader is among the last four: the answer stays
	}{
		{"removed at once", true, false},
		{"removed by a refresh", false, false},
		{"among the last readers, at once", true, true},
		{"among the last readers, refresh", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("REFRESH_SSE_ENABLED", "true")
			t.Setenv("REFRESH_COALESCE_WINDOW_MS", "0")
			users := psUsers
			psUsers = append(slices.Clone(users), sharedLeavesReaders...)
			t.Cleanup(func() { psUsers = users })

			a := psArm{target: psConfigmapsGVR}
			everybody := append([]string{psCarol, psDave}, sharedLeavesReaders...)
			e := i444Setup(t, append(k423PortalReaders(a),
				sharedLeavesBinding(psTargetNS, "all-shared-target", "target-reader", everybody))...)
			cache.ResetRefreshBroadcasterForTest()
			t.Cleanup(cache.ResetRefreshBroadcasterForTest)
			if d := identityClassDrift(context.Background(), &e.stored, "", psGroups(e.a)); d == "" {
				t.Fatal("PRECONDITION: the group alone is not in the class, else it would replace the recorded person")
			}

			// Dave opens the page, and it stays open. Then four others read the same answer.
			if rec := psServeCR(t, e.cr, e.srvURL, e.daveCtx); !psHasSentinel(rec.Body.Bytes()) || strings.Contains(rec.Body.String(), i444New) {
				t.Fatal("PRECONDITION: dave reads the answer as it is before the change")
			}
			dave, carol := sharedLeavesTab(t, e.daveCtx, e.key), sharedLeavesTab(t, e.carolCtx, e.key)
			page := cache.SubscribeRefreshStreamAs(cache.StaleSubject(psDave), map[string]struct{}{e.key: {}})
			t.Cleanup(page.Unsub)
			if !tc.recent {
				for _, u := range sharedLeavesReaders {
					ctx := psUserCtx(e.a, u)
					if k, _ := k423RAKey(t, ctx); k != e.key {
						t.Fatal("PRECONDITION: the four readers share the answer")
					}
					psServeCR(t, e.cr, e.srvURL, ctx)
				}
			}
			ent, _ := cache.ResolvedCache().GetNoTouch(e.key)
			hitters := ent.RecentHitters()
			if in := slices.ContainsFunc(hitters, func(h cache.HitterIdentity) bool { return h.Username == psDave }); in != tc.recent {
				t.Fatalf("PRECONDITION: dave is among the last readers: %v, want %v (%d noted)", in, tc.recent, len(hitters))
			}

			// Everybody but dave gets a binding of their own: their keys move, his stays.
			if !tc.atEvent {
				cache.RegisterOrphanPredicate(nil)
				t.Cleanup(func() { cache.RegisterOrphanPredicate(orphanPredicate) })
			}
			leave := append([]string{psCarol}, sharedLeavesReaders...)
			m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(sharedLeavesBinding(psOtherNS, "others-shared", "pod-reader", leave))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := e.dyn.Resource(k424RBGVR).Namespace(psOtherNS).Create(context.Background(), &unstructured.Unstructured{Object: m}, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if !i444Wait(10*time.Second, func() bool {
				for _, u := range leave {
					if k, _ := k423RAKey(t, psUserCtx(e.a, u)); k == e.key {
						return false
					}
				}
				return true
			}) {
				t.Fatal("PRECONDITION: the keys of the others move")
			}
			if k, _ := k423RAKey(t, e.daveCtx); k != e.key {
				t.Fatal("PRECONDITION: dave's key stays")
			}
			if got := carol.Rotated(); !slices.Equal(got, []string{e.key}) {
				t.Fatalf("PRECONDITION: the connection of somebody whose key moved is told (#819), got %d keys", len(got))
			}
			if n := len(dave.Rotated()); n != 0 {
				t.Fatalf("PRECONDITION: dave's key did not move, so his connection is told of no move, got %d keys", n)
			}
			gone := func() bool { return e.body() == "<absent>" }
			if tc.atEvent && !tc.recent {
				if !i444Wait(10*time.Second, gone) {
					t.Fatal("PRECONDITION: the answer is removed at once")
				}
			} else if i444Wait(time.Second, gone) {
				t.Fatal("PRECONDITION: the answer stays for now")
			}
			atRemoval := sharedLeavesFrame(page.Keys, 2*time.Second)

			// The data changes.
			e.loop(t)
			i431UpdateCM(t, e.dyn, i444New)
			switch {
			case tc.recent:
				if !i444Wait(10*time.Second, func() bool { return strings.Contains(e.body(), i444New) }) {
					t.Fatal("PRECONDITION: the answer is refreshed under dave")
				}
			case !tc.atEvent:
				if !i444Wait(10*time.Second, gone) {
					t.Fatal("PRECONDITION: the refresh removes the answer")
				}
			}
			after := sharedLeavesFrame(page.Keys, 5*time.Second)
			wantDrop, wantEvict := uint64(0), uint64(0)
			switch {
			case tc.recent:
			case tc.atEvent:
				wantDrop = 1
			default:
				wantEvict = 1
			}
			if st := cache.ResolvedCache().Stats(); st.OrphanDropTotal != wantDrop || st.EvictNoRepresentativeTotal != wantEvict {
				t.Fatalf("RED: orphan_drop_total %d, evict_no_representative_total %d, want %d and %d",
					st.OrphanDropTotal, st.EvictNoRepresentativeTotal, wantDrop, wantEvict)
			}
			// Reading it again gives the new content.
			if !i444Wait(10*time.Second, func() bool {
				return strings.Contains(psServeCR(t, e.cr, e.srvURL, e.daveCtx).Body.String(), i444New)
			}) {
				t.Fatal("PRECONDITION: a read of dave's own gives the new content")
			}
			t.Logf("TOLD at once: %v; after the change: %v", atRemoval, after)
			if !atRemoval && !after {
				t.Fatal("RED: the open page heard nothing")
			}
		})
	}
}

// sharedLeavesFollow is what the /refreshes handler does beside writing frames: when a class
// may have moved, it tells the page of its own keys that did (#819).
func sharedLeavesFollow(t *testing.T, tr *SubscriptionRotationTracker, page cache.RefreshStream) {
	t.Helper()
	moved := cache.IdentityClassesMayHaveMoved()
	stop, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		for {
			select {
			case <-moved:
				moved = cache.IdentityClassesMayHaveMoved()
				if keys := tr.Rotated(); len(keys) > 0 {
					page.Rotated(keys)
				}
			case <-stop:
				return
			}
		}
	}()
	t.Cleanup(func() { close(stop); <-ended })
}

// What a page hears is the key that it sent itself, and nothing else. A removal is told once.
// Beside it, the handler tells a page whose own key moved of that, on the same key: with it
// the page hears one frame or two, never none. What the page reads next is answered under
// its reader's current class.
func TestSharedAnswerLeaves_ThePageHearsOnlyItsOwnKey(t *testing.T) {
	for _, tc := range []struct {
		name    string
		atEvent bool // removed at once; else a refresh finds it
		handler bool // the handler's loop runs beside
	}{
		{"removed at once", true, false},
		{"removed by a refresh", false, false},
		{"removed at once, with the handler's loop", true, true},
		{"removed by a refresh, with the handler's loop", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("REFRESH_SSE_ENABLED", "true")
			t.Setenv("REFRESH_COALESCE_WINDOW_MS", "0")
			e := i444Setup(t, k423PortalReaders(psArm{target: psConfigmapsGVR})...)
			cache.ResetRefreshBroadcasterForTest()
			t.Cleanup(cache.ResetRefreshBroadcasterForTest)
			if rec := psServeCR(t, e.cr, e.srvURL, e.daveCtx); !psHasSentinel(rec.Body.Bytes()) {
				t.Fatal("PRECONDITION: dave reads the content")
			}
			page := cache.SubscribeRefreshStreamAs(cache.StaleSubject(psDave), map[string]struct{}{e.key: {}})
			t.Cleanup(page.Unsub)
			if tc.handler {
				sharedLeavesFollow(t, sharedLeavesTab(t, e.daveCtx, e.key), page)
			}
			if !tc.atEvent {
				cache.RegisterOrphanPredicate(nil)
				t.Cleanup(func() { cache.RegisterOrphanPredicate(orphanPredicate) })
			}

			// The binding of dave, carol and their group goes, so their keys move. The
			// fixture seeds it typed, and an informer drops the deletion of a typed object
			// ("Unexpected watch event object type"). It cannot be seeded otherwise: the
			// fake client's first LIST takes typed ones only. So it is written once more
			// as it is, the way a client writes it, and then deleted.
			rb := k423PortalReaders(psArm{target: psConfigmapsGVR})[0].(*rbacv1.RoleBinding)
			rb.TypeMeta = metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"}
			bindings := e.dyn.Resource(k424RBGVR).Namespace(rb.Namespace)
			if _, err := bindings.Update(context.Background(), i1883Unstructured(rb), metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := bindings.Delete(context.Background(), rb.Name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			if !i444Wait(10*time.Second, func() bool { k, _ := k423RAKey(t, e.daveCtx); return k != e.key }) {
				t.Fatal("PRECONDITION: dave's key moves")
			}
			gone := func() bool { return e.body() == "<absent>" }
			if tc.atEvent && !i444Wait(10*time.Second, gone) {
				t.Fatal("PRECONDITION: the answer is removed at once")
			}
			e.loop(t)
			i431UpdateCM(t, e.dyn, i444New)
			if !i444Wait(10*time.Second, gone) {
				t.Fatal("PRECONDITION: the answer is removed")
			}

			frames := 0
			for wait := 5 * time.Second; ; wait = 500 * time.Millisecond {
				k, ok := "", false
				select {
				case k = <-page.Keys:
					ok = true
				case <-time.After(wait):
				}
				if !ok {
					break
				}
				if k != e.key {
					t.Fatal("RED: the page heard something else than the key that it sent")
				}
				frames++
			}
			most := 1
			if tc.handler {
				most = 2
			}
			t.Logf("FRAMES: %d", frames)
			if frames < 1 || frames > most {
				t.Fatalf("RED: the page heard %d frames, want 1 to %d", frames, most)
			}
			body := psServeCR(t, e.cr, e.srvURL, e.daveCtx).Body
			if psHasSentinel(body.Bytes()) || strings.Contains(body.String(), i444New) {
				t.Fatal("RED: the next read is not answered under the current class")
			}
		})
	}
}
