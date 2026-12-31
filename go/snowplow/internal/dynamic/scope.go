// scope.go — Issue #156 (/call cluster-scoped read+write): authoritative
// GVR→scope resolution for the raw /call passthrough handler.
//
// WHY — handlers.buildURIPath (internal/handlers/call.go) needs to know
// whether a GVR is namespaced or cluster-scoped to decide whether to emit
// the `namespaces/<ns>` URI segment. The authoritative signal is the
// discovery RESTMapping's Scope (mirrors resourceInterfaceFor at
// client.go:137-158, which already has `.Scope` in hand), NOT the
// caller-supplied namespace (a proxy, not the real signal).
//
// This file exposes that scope signal through the SAME process-wide SA
// discovery singleton the ValidateObjectStatus path already uses
// (SharedSADiscoveryClient / cached_client.go), so:
//   - the discovery download is paid ONCE per process (already warmed at
//     boot by Phase 1);
//   - a newly-installed CRD's scope stays fresh via the existing
//     InvalidateSADiscovery CRD-lifecycle wiring (cached_client.go:277);
//   - handlers.Call() needs NO rc threading through main.go — it calls the
//     package accessor lazily.
//
// RBAC-SAFE — the SA mapper reads cluster SHAPE ONLY (which resources are
// namespaced). It is NEVER used to authorize or perform the write; the
// /call write still runs entirely under the caller's own per-user
// endpoint (call.go ep = xcontext.UserConfig). This is shape metadata
// below the per-user layer (cached_client.go:44-52).

package dynamic

import (
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	cacheddiscovery "k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/restmapper"
)

// scopeRESTMapper is the narrow slice of meta.RESTMapper that scope
// resolution needs. Both the real *DeferredDiscoveryRESTMapper and a test
// fake satisfy it, so ScopeForGVR is unit-testable without a real
// discovery client.
type scopeRESTMapper interface {
	KindFor(resource schema.GroupVersionResource) (schema.GroupVersionKind, error)
	RESTMapping(gk schema.GroupKind, versions ...string) (*meta.RESTMapping, error)
}

// ScopeForGVR resolves the cluster scope of a GVR through the given
// RESTMapper. It mirrors the two-step KindFor→RESTMapping that
// resourceInterfaceFor performs (client.go:139-146) — a bare GVR carries
// no Scope, so we must resolve GVR→GVK→RESTMapping to reach
// RESTMapping.Scope.
//
// Returns namespaced=true iff the resource is namespace-scoped
// (RESTScopeNameNamespace). Any resolution error (unknown GVR, mapper not
// yet synced, ambiguous resource) is returned to the caller so the /call
// path can FAIL-CLOSED (4xx) rather than guess a scope — see the
// namespace-absent branch in handlers.validateRequest. Single-sited so the
// two-step is fake-injectable and cannot drift from client.go.
func ScopeForGVR(mapper scopeRESTMapper, gvr schema.GroupVersionResource) (namespaced bool, err error) {
	if mapper == nil {
		return false, fmt.Errorf("dynamic.ScopeForGVR: nil RESTMapper")
	}

	gvk, err := mapper.KindFor(gvr)
	if err != nil {
		return false, fmt.Errorf("dynamic.ScopeForGVR: KindFor(%s): %w", gvr.String(), err)
	}

	m, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version)
	if err != nil {
		return false, fmt.Errorf("dynamic.ScopeForGVR: RESTMapping(%s): %w", gvk.String(), err)
	}

	return m.Scope.Name() == meta.RESTScopeNameNamespace, nil
}

// SharedSAScopeForGVR resolves a GVR's cluster scope through the
// process-wide SA discovery singleton (SharedSADiscoveryClient), so
// callers with no rest.Config in hand (handlers.Call() is arg-less,
// mounted at ~6 sites in main.go) can consult cluster shape lazily with
// ZERO main.go plumbing.
//
// It self-resolves the SA rest.Config (ServiceAccountRESTConfig, memoized)
// and the SA singleton's typed mapper, then delegates to ScopeForGVR.
//
// Every error (nil/erroring rc, singleton not built, KindFor/RESTMapping
// miss) is returned so the /call caller FAILS-CLOSED. This accessor is
// consulted ONLY when the /call request omits a namespace (a 400 today);
// the namespaced path never reaches here, so a discovery-lag / cold-mapper
// window can never regress a currently-working namespaced request.
//
// Goroutine-safe (SharedSADiscoveryClient + the mapper are).
func SharedSAScopeForGVR(gvr schema.GroupVersionResource) (namespaced bool, err error) {
	rc, err := ServiceAccountRESTConfig()
	if err != nil {
		return false, fmt.Errorf("dynamic.SharedSAScopeForGVR: SA rest.Config: %w", err)
	}

	mapper, err := sharedSAMapper(rc)
	if err != nil {
		return false, fmt.Errorf("dynamic.SharedSAScopeForGVR: SA mapper: %w", err)
	}

	return ScopeForGVR(mapper, gvr)
}

// KnownScopeForGVR is SharedSAScopeForGVR from memory alone: known is false when
// the SA singleton does not hold the type right now, and nothing is asked. The
// mapper itself cannot answer that way: it downloads discovery when it has none
// yet, and once more for a type it does not find.
//
// Goroutine-safe.
func KnownScopeForGVR(gvr schema.GroupVersionResource) (namespaced, known bool) {
	held := heldTypes()
	if held == nil {
		return false, false
	}
	namespaced, known = held.namespaced[gvr]
	return namespaced, known
}

// ServedName is the type gvr names, from the same memory: gvr itself, or the
// type of its group and version whose plural or singular it is without regard to
// case, which is how a read's mapper matches a name. known is false when the
// memory can't tell: it holds nothing right now, or its last reading of gvr's
// group and version failed. known without listed says that no such type was
// served when the memory was read.
//
// Goroutine-safe.
func ServedName(gvr schema.GroupVersionResource) (as schema.GroupVersionResource, listed, known bool) {
	return heldTypes().servedName(gvr)
}

func (held *notedTypes) servedName(gvr schema.GroupVersionResource) (as schema.GroupVersionResource, listed, known bool) {
	if held == nil || held.allUnread {
		return gvr, false, false
	}
	if _, unread := held.unread[gvr.GroupVersion()]; unread {
		return gvr, false, false
	}
	if _, ok := held.namespaced[gvr]; ok {
		return gvr, true, true
	}
	if name, ok := held.names[gvr.GroupVersion().WithResource(strings.ToLower(gvr.Resource))]; ok {
		return gvr.GroupVersion().WithResource(name), true, true
	}
	return gvr, false, true
}

func init() {
	cache.SetServedTypeName(func(gvr schema.GroupVersionResource) (schema.GroupVersionResource, bool) {
		scopes := sharedScopes()
		if scopes == nil {
			return gvr, false
		}
		as, listed, _ := scopes.last.Load().servedName(gvr)
		return as, listed
	})
}

func heldTypes() *notedTypes {
	scopes := sharedScopes()
	if scopes == nil {
		return nil
	}
	return scopes.held.Load()
}

func sharedScopes() *notedScopes {
	saDiscoveryMu.RLock()
	defer saDiscoveryMu.RUnlock()
	if saDiscoveryInstance == nil {
		return nil
	}
	return saDiscoveryInstance.scopes
}

// notedTypes is what one reading of discovery said of the types. Immutable.
type notedTypes struct {
	namespaced map[schema.GroupVersionResource]bool
	names      map[schema.GroupVersionResource]string // by plural and singular in lower case: the plural
	unread     map[schema.GroupVersion]error          // the group versions that could not be read
	allUnread  bool                                   // the reading failed as a whole
}

// notedScopes is the discovery cache of a mapper that notes the scope and the
// names of every type the mapper is built from. The mapper reads it with
// ServerGroupsAndResources and drops it with Invalidate, both under one lock of
// its own, so the notes are those of the mapper's current state, and none
// between a drop and the next read.
type notedScopes struct {
	discovery.CachedDiscoveryInterface
	held atomic.Pointer[notedTypes]
	// last is the last reading, kept when held is dropped. It names a type for a
	// counter (cache.SetServedTypeName); no read goes by it.
	last atomic.Pointer[notedTypes]
}

func (n *notedScopes) ServerGroupsAndResources() ([]*metav1.APIGroup, []*metav1.APIResourceList, error) {
	groups, lists, err := n.CachedDiscoveryInterface.ServerGroupsAndResources()
	held := &notedTypes{
		namespaced: map[schema.GroupVersionResource]bool{},
		names:      map[schema.GroupVersionResource]string{},
	}
	if err != nil {
		failed, some := discovery.GroupDiscoveryFailedErrorGroups(err)
		held.unread, held.allUnread = failed, !some
	}
	for _, list := range lists { // with an error: what could be read
		gv, bad := schema.ParseGroupVersion(list.GroupVersion)
		if bad != nil {
			continue
		}
		for _, r := range list.APIResources {
			held.namespaced[gv.WithResource(r.Name)] = r.Namespaced
			held.names[gv.WithResource(strings.ToLower(r.Name))] = r.Name
		}
		for _, r := range list.APIResources { // a plural goes before a singular
			if singular := gv.WithResource(strings.ToLower(r.SingularName)); r.SingularName != "" {
				if _, taken := held.names[singular]; !taken {
					held.names[singular] = r.Name
				}
			}
		}
	}
	n.held.Store(held)
	if !held.allUnread {
		n.last.Store(held)
	}
	return groups, lists, err
}

func (n *notedScopes) Invalidate() {
	n.held.Store(nil)
	n.CachedDiscoveryInterface.Invalidate()
}

// ScopeResolverForConfig builds a scope-resolver func backed by a FRESH
// DeferredDiscoveryRESTMapper constructed from rc. Unlike
// SharedSAScopeForGVR (which self-resolves the in-cluster SA rest.Config
// and reuses the process singleton), this takes an explicit rc — the
// integration/kind arm needs it because the test process runs OUTSIDE the
// cluster and has no projected SA volume, so the SA singleton path is
// unavailable. Production uses SharedSAScopeForGVR; this is the
// arbitrary-rc constructor. Returns an error only if the discovery client
// cannot be built; per-GVR resolution errors surface from the returned func.
func ScopeResolverForConfig(rc *rest.Config) (func(schema.GroupVersionResource) (bool, error), error) {
	if rc == nil {
		return nil, fmt.Errorf("dynamic.ScopeResolverForConfig: nil *rest.Config")
	}
	discoveryClient, err := credhttp.Discovery(rc)
	if err != nil {
		return nil, fmt.Errorf("dynamic.ScopeResolverForConfig: NewDiscoveryClientForConfig: %w", err)
	}
	mapper := restmapper.NewDeferredDiscoveryRESTMapper(
		cacheddiscovery.NewMemCacheClient(discoveryClient),
	)
	return func(gvr schema.GroupVersionResource) (bool, error) {
		return ScopeForGVR(mapper, gvr)
	}, nil
}

// sharedSAMapper returns the typed RESTMapper held by the SA discovery
// singleton, building it (once) if needed. It reuses SharedSADiscoveryClient's
// build/cache/invalidation machinery: the first call builds the singleton
// (and pays the discovery download), later calls return the SAME warm
// mapper, and InvalidateSADiscovery keeps a newly-installed CRD's scope
// fresh. Returns an error (never a nil mapper) when the singleton is not
// available, so SharedSAScopeForGVR fails-closed.
func sharedSAMapper(rc *rest.Config) (scopeRESTMapper, error) {
	// Ensure the singleton is built (pays the discovery download once; a
	// no-op on the warm path). We discard the Client — we only need the
	// co-located typed mapper, which the Client interface does not expose.
	if _, err := SharedSADiscoveryClient(rc); err != nil {
		return nil, err
	}

	saDiscoveryMu.RLock()
	st := saDiscoveryInstance
	saDiscoveryMu.RUnlock()
	if st == nil || st.mapper == nil {
		return nil, fmt.Errorf("SA discovery singleton has no mapper")
	}
	return st.mapper, nil
}
