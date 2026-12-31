// type_read.go — a caller's request starts the informer of a type the caller
// may read and the apiserver serves, and of no other.
//
// The first read of a type starts its informer before the read goes out, so
// that the type is watched as early as possible (0.30.92). An informer watches
// a type cluster-wide with snowplow's own credential and stays, so for a
// caller's request (ForRequester) two things are asked first, where a type is
// registered and nowhere else (registerType):
//
//   - may the caller read anything of the type? The RBAC evaluator answers it
//     from memory (SetTypeReadRefused). When it doesn't know, because no RBAC
//     snapshot is published yet, the type is registered as before;
//   - does the apiserver serve the type? Only a list that names it says yes
//     (listedForWatch), and it is asked for once. An answer that did not come
//     is no yes: the caller chose the name. Where snowplow watches the CRDs and
//     the APIServices, they answer first (installState): the list can be 30 s
//     old, and an informer started for a type that isn't there stays unready for
//     longer than the type then takes to be installed (#1882).
//
// NEITHER ANSWER REFUSES A READ. The read goes to the apiserver with the
// caller's credential, as for every type without an informer. When the
// apiserver answers it, the type is served and the caller may read it, whatever
// was assumed here: an authorizer that isn't RBAC, a type installed a moment
// ago, a discovery that failed. The read site says so (EnsureAnsweredType) and
// the informer starts then. Nothing is lost by the later start: the result that
// was stored meanwhile is marked when its type becomes watched
// (type_watched.go).
//
// A 404 ANSWERS ONE OF THE TWO. The apiserver authorizes before it looks, so the
// caller may read the type; whether the type or only the object is missing, a
// stage's 404 doesn't say, and discovery is asked (EnsureListedType). Without it
// the 404 of a page's optional object would be asked for again at every visit: it
// is stored only for a watched type (#1080).
//
// AN ANSWER SPEAKS OF THE MOMENT IT WAS GIVEN. A type that was registered when
// the read was sent and isn't when the answer is there was removed in between:
// the answer is older than that and starts nothing (#1883: the resolve still has
// to see that nothing watches the type). So a site asks before the read whether
// the type is registered.
//
// Snowplow's own work (the walk, the seed, the refresher, the CRD events) reads
// what stored objects name and asks neither question.
package cache

import (
	"context"
	"maps"
	"sync/atomic"

	xcontext "github.com/krateo-platformops/plumbing/context"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// registration says how registerType treats a type that isn't registered yet.
type registration uint8

const (
	asksRights registration = 1 << iota // a caller's request: may the caller read the type
	asksListed                          // a caller's request: does the apiserver serve it
	navigated                           // the group joins the navigation-discovered ones

	asksFirst = asksRights | asksListed
)

var typeReadRefused atomic.Pointer[func(context.Context, schema.GroupVersionResource) bool]

// SetTypeReadRefused installs the evaluator's answer: true when the identity on
// ctx may read nothing of the type, false when it may or when that isn't known.
// The rbac package installs it; this package can't import it. nil removes it.
func SetTypeReadRefused(fn func(context.Context, schema.GroupVersionResource) bool) {
	if fn == nil {
		typeReadRefused.Store(nil)
		return
	}
	typeReadRefused.Store(&fn)
}

// ForRequester reports whether ctx is a caller's request rather than snowplow's
// own work. The public identity's request carries an internal credential, as
// snowplow's own work does, but one that impersonates the caller.
func ForRequester(ctx context.Context) bool {
	if ctx == nil || BackgroundResolveFromContext(ctx) {
		return false
	}
	if !RequesterCredentialFor(ctx) && !ImpersonatedDialFromContext(ctx) {
		return false
	}
	_, err := xcontext.UserInfo(ctx)
	return err == nil
}

// TypeReadRefused reports whether ctx is the request of a caller who, as far as
// the RBAC rules snowplow holds say, may read nothing of gvr.
func TypeReadRefused(ctx context.Context, gvr schema.GroupVersionResource) bool {
	fn := typeReadRefused.Load()
	return fn != nil && ForRequester(ctx) && (*fn)(ctx, gvr)
}

// EnsureAnsweredType is EnsureResourceTypeFor after the apiserver answered a
// read of gvr: its answer stands for both questions.
func (rw *ResourceWatcher) EnsureAnsweredType(ctx context.Context, gvr schema.GroupVersionResource) {
	if Inert(ctx) {
		return
	}
	rw.ensureResourceType(ctx, gvr)
}

// EnsureListedType is EnsureNavigatedType after the apiserver answered a read of
// gvr with a 404: the caller may read the type, and discovery says whether it is
// served.
func (rw *ResourceWatcher) EnsureListedType(ctx context.Context, gvr schema.GroupVersionResource) {
	if Inert(ctx) {
		return
	}
	rw.registerType(ctx, gvr, asksListed|navigated)
}

// EnsureNavigatedType is EnsureResourceTypeFor for a type a stage's path names.
// Its group joins the navigation-discovered ones, just before the type is
// registered, because the registration looks there. A type that isn't
// registered leaves its group out too.
func (rw *ResourceWatcher) EnsureNavigatedType(ctx context.Context, gvr schema.GroupVersionResource) (added bool, sync <-chan struct{}) {
	if Inert(ctx) {
		return false, closedInertCh
	}
	return rw.registerType(ctx, gvr, asksFirst|navigated)
}

// GroupRegistered reports whether a type of group is registered.
func (rw *ResourceWatcher) GroupRegistered(group string) bool {
	if rw == nil || rw.mode == modePassthrough {
		return false
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	for gvr := range rw.informers {
		if gvr.Group == group {
			return true
		}
	}
	return false
}

// listedForWatch reports whether discovery lists gvr as a type an informer can
// list and watch. It asks at most one question, outside the lock of what the
// registrations hold (resourceVerbsMu), and an answer that didn't come is false.
// fetched is the list when it was read just now. SKIP_UNSERVED_GROUP_INFORMERS
// doesn't turn it off: that is about the types stored objects name.
//
// Without a discovery client there is nothing to ask, and a type counts as
// listed, as everywhere (resourceTypeConfirmedLocked).
func listedForWatch(disco ResourceTypeDiscovery, gvr schema.GroupVersionResource) (listed bool, fetched map[string]metav1.Verbs) {
	if disco == nil {
		return true, nil
	}
	gv := groupVersionString(gvr)
	byName, held := heldResourceVerbs(gv)
	if !held {
		list, err := disco.ServerResourcesForGroupVersion(gv)
		if err != nil || list == nil {
			return false, nil
		}
		byName = holdResourceVerbs(gv, list)
		fetched = maps.Clone(byName)
	}
	verbs, ok := byName[gvr.Resource]
	return ok && (len(verbs) == 0 || listsAndWatches(gv, gvr.Resource, verbs)), fetched
}
