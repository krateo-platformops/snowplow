// refresh_rotation.go — #819: an armed key whose identity class moved is
// announced to its tab.
//
// THE GAP. An identity-bound key folds the requester's class (binding-set
// digest + RBAC sub-generation, the #682 epoch included). When the class moves,
// the cell is refreshed and published under the NEW key while the tab is armed
// on the old one, which nothing publishes on again. The tab learns the new key
// only from the X-Snowplow-Refresh-Key header of its next /call, and a tab that
// is not refetching never makes one: live refresh silently stops (bench run 10,
// the passive tab got 0 pushes after the epoch flipped).
//
// THE FIX. The /refreshes connection keeps, per identity-bound armed key, the
// class the key was derived under. On cache.IdentityClassesMayHaveMoved it
// recomputes its identity's CURRENT class (rbac.IdentityClassOf — a memoised
// digest and a few atomics: no apiserver read, no key derivation) and returns
// every key minted under a different class, ONCE. The handler sends
// one existing `refresh` frame on each; the SPA refetches (refreshSse.ts
// dispatchRefresh), records the new key from the response header
// (useWidgetQuery.ts recordRefreshHeaders) and re-arms under it
// (useWidgetLiveRefresh.ts → a new stream). No new endpoint, no new frame.
//
// ONCE PER ARMED KEY. One RBAC edit can move a class twice in a few
// milliseconds (the binding-set digest at one publish, the sub-gen bump it
// owes at the next, #703), and the tab needs one refetch, not two: the refetch
// returns the key current at THAT moment, and the stream the SPA then opens
// tracks that key's class from scratch. So a key, once announced, is done on
// this connection.
//
// NOT FOR A NAMED PART (#1324). A client that sends the key it knows a part by
// keeps its stream: the handler derives the part again at every move of the class
// and arms the new key (subscription.follow), so the old one is not here any more
// when Rotated looks. That holds for an identity-free key too, though it stays the
// same: it is not tracked for such a part (DeriveNamed), and the handler tells the
// tab at every move of the class.
//
// GENERAL. The test is "the class this key folds is not the requester's class
// now" — no resource, class or cause is named. Identity-free classes
// (cache.IsIdentityFreeClass) fold no class and never rotate, so they are not
// tracked for rotation; #1328 tracks their served VIEW instead
// (refresh_gated_view.go). A class that is back at the minted one (a binding
// added then removed between two checks) makes the key live again: no frame.
//
// ISOLATION. Only the connection's own keys, derived under its own identity,
// are ever announced, and only on that connection (RefreshStream.Rotated).

package dispatchers

import (
	"context"
	"sort"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/absence"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// SubscriptionRotationTracker records the class each identity-bound armed key
// of one /refreshes connection was derived under. Not safe for concurrent use:
// the connection goroutine owns it.
type SubscriptionRotationTracker struct {
	// ctx is the arm ctx (#101 informer-only, carrying the connection's
	// identity): the identity a gated key's served view is computed for (#1328).
	ctx  context.Context
	ui   jwtutil.UserInfo
	keys map[string]*trackedArm
	// gated (#1328, refresh_gated_view.go): the armed identity-free keys, each
	// with the digest of what this connection's tab is served from it, and the
	// identity class those digests were read under.
	gated      map[string]*gatedArm
	gatedClass cache.IdentityClass
	// class is the identity's class at the last ClassMoved.
	class cache.IdentityClass
	// viewer (#1430) is ctx's identity as the served-view memo keys it, digested
	// once for the connection: every gated key and every catch-up check uses it.
	viewer servedViewer
}

type trackedArm struct {
	minted    cache.IdentityClass // the class the key was derived under
	announced bool
}

// NewSubscriptionRotationTracker builds the tracker for ctx's identity (the
// connection's authenticated UserInfo, the identity every key is derived
// under).
func NewSubscriptionRotationTracker(ctx context.Context) *SubscriptionRotationTracker {
	ui, _ := xcontext.UserInfo(ctx)
	return &SubscriptionRotationTracker{ctx: ctx, ui: ui, keys: map[string]*trackedArm{}, viewer: servedViewerOf(ctx)}
}

// Derive is DeriveSubscriptionKeyWithReason that also tracks an armed
// identity-bound key's class, and (#1328) an armed identity-free key's served
// view.
func (t *SubscriptionRotationTracker) Derive(ctx context.Context, coords SubscriptionCoordinates) (string, bool, SubscriptionSkipReason) {
	key, inputs, ok, reason := deriveSubscriptionWithReason(ctx, coords)
	switch {
	case !ok:
	case cache.IsIdentityFreeClass(coords.Class):
		t.trackGated(key, coords.Class)
	case inputs != nil:
		t.keys[key] = &trackedArm{minted: inputs.Class()}
	}
	return key, ok, reason
}

// DeriveNamed is Derive for a part that was sent with a key (#1324). Only the class is
// tracked, and what is known of a key that is tracked already stays. Where the key would
// name no binding, no key can be derived: nothing is ever stored under it.
func (t *SubscriptionRotationTracker) DeriveNamed(ctx context.Context, coords SubscriptionCoordinates) (string, bool, SubscriptionSkipReason) {
	key, inputs, ok, reason := deriveSubscriptionWithReason(ctx, coords)
	if !ok || cache.IsIdentityFreeClass(coords.Class) {
		return key, ok, reason
	}
	if !serveFromCacheEligible(inputs) {
		return "", false, SubscriptionSkipOther
	}
	if t.keys[key] == nil {
		t.keys[key] = &trackedArm{minted: inputs.Class()}
	}
	return key, true, reason
}

// Forget ends the tracking of a key that the connection is not armed on any more.
func (t *SubscriptionRotationTracker) Forget(key string) {
	delete(t.keys, key)
	delete(t.gated, key)
}

// Outdated reports whether key folds another class than the identity had at the last
// ClassMoved. Never for a key that folds none.
func (t *SubscriptionRotationTracker) Outdated(key string) bool {
	a, ok := t.keys[key]
	return ok && a.minted != t.class
}

// ClassMoved reports whether the identity's class is another one than at the last call.
func (t *SubscriptionRotationTracker) ClassMoved() bool {
	was := t.class
	t.class = rbac.IdentityClassOf(t.ui)
	return t.class != was
}

// ReadRefused reports whether no key can be derived for coords because of the verdict that
// every /call is dispatched by (rbac.EvaluateRBAC), asked and not decided here. No verdict,
// and one from an RBAC snapshot that is not complete, is no refusal.
func (t *SubscriptionRotationTracker) ReadRefused(coords SubscriptionCoordinates) bool {
	if !cache.RBACSnapshotComplete() {
		return false
	}
	gvr := schema.GroupVersionResource{Group: coords.Group, Version: coords.Version, Resource: coords.Resource}
	allowed, decided, _, _ := absence.EvaluateGet(t.ctx, gvr, coords.Namespace, coords.Name)
	return decided && !allowed
}

// Tracking reports whether any armed key can rotate or (#1328) has a served
// view an RBAC change can move.
func (t *SubscriptionRotationTracker) Tracking() bool { return len(t.keys) > 0 || len(t.gated) > 0 }

// Rotated returns, sorted, the not-yet-announced armed keys whose class is
// not the identity's current class, and marks them announced.
func (t *SubscriptionRotationTracker) Rotated() []string {
	if len(t.keys) == 0 {
		return nil
	}
	cur := rbac.IdentityClassOf(t.ui)
	var out []string
	for k, a := range t.keys {
		if a.announced || a.minted == cur {
			continue
		}
		a.announced = true
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
