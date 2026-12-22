// type_installed.go — #1882: is this type installed on this cluster? One answer, from
// two objects snowplow watches, for a stage that reads the type
// (restactions/api/not_installed.go), the registration of its informer
// (ensureResourceType) and the seed's classification of a 404 (api/not_served.go). A
// direct read of an object keeps its own (statusdetails.TypeNotInstalledError, #1414).
//
// THE ANSWER IS THE API SERVER'S OWN RULE, read from the objects it is made of.
//
//   - INSTALLED: the CRD <resource>.<group> serves the version (spec.versions[].served)
//     and its names are accepted or it is Established. That is what the API server tests
//     before it serves a custom resource (apiextensions-apiserver v0.36.5,
//     customresource_handler.go: HasServedCRDVersion, NamesAccepted, Established).
//   - NOT INSTALLED: no such CRD does, and nothing else can: the APIService
//     <version>.<group> is absent, or it is the one the API server keeps for a group of
//     CRDs (its automanaged label is "true", crdregistration_controller.go, and no
//     service of its own is behind it).
//   - UNKNOWN: anything else, and then the API server is asked, as always. A group of the
//     API server itself (its APIService is labelled "onstart"), an extension API server
//     (spec.service), an APIService nobody labelled, and any moment at which snowplow
//     does not watch both types soundly: not started, first list pending, watch broken,
//     not allowed.
//
// So "not installed" is never concluded from a 404, a 403 or a discovery that failed, and
// what it rests on is two watched objects. An answer built on it depends on them like on
// any other object (RecordInstall): when either appears or changes, the answer is
// refreshed. Discovery is not asked, so it cannot be old.
//
// THE COST. Both informers start at the first 404 nothing explains (WatchInstalls): a
// type that is missing, or a missing object of a type whose own informer has not loaded
// yet. Until both have loaded every such read is asked and not stored.
//
//   - Once the CRD informer runs, a CRD that is created OR CHANGED makes snowplow discover
//     and watch every type of its group (crd_discovery_side_effect.go): the first list
//     leaves no fingerprint there, so the first event of any CRD counts as a change. Where
//     no page lists the CRDs this is new, and it is the main cost.
//   - The store keeps each CRD whole, schemas included.
//   - A CRD is decoded once per change of it: what is read from it here is kept beside the
//     stored object (installFacts).

package cache

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/workclass"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// InstallState is InstallStateOf's answer.
type InstallState uint8

const (
	InstallUnknown InstallState = iota // ask the API server
	NotInstalled
	Installed
)

// apiServiceGVR is the type of the objects that say who serves a group and version.
var apiServiceGVR = schema.GroupVersionResource{Group: "apiregistration.k8s.io", Version: "v1", Resource: "apiservices"}

// apiServiceManagedLabel is kube-aggregator's AutoRegisterManagedLabel: "true" on an
// APIService it keeps for a group of CRDs, "onstart" on one of its own groups.
const apiServiceManagedLabel = "kube-aggregator.kubernetes.io/automanaged"

// installNames are the names of the two objects gvr's answer rests on.
func installNames(gvr schema.GroupVersionResource) (crd, apiService string) {
	return gvr.Resource + "." + gvr.Group, gvr.Version + "." + gvr.Group
}

// InstallStateOf says whether gvr is installed, from the process watcher alone: no
// request, no side effect.
func InstallStateOf(gvr schema.GroupVersionResource) InstallState { return Global().installState(gvr) }

func (rw *ResourceWatcher) installState(gvr schema.GroupVersionResource) InstallState {
	if rw == nil || rw.mode == modePassthrough || gvr.Group == "" || gvr.Version == "" || gvr.Resource == "" {
		return InstallUnknown
	}
	crdName, apiName := installNames(gvr)
	crd, sound := rw.installFactOf(crdGVR, crdName)
	if !sound {
		return InstallUnknown
	}
	if crd != nil && crd.accepted && crd.served[gvr.Version] {
		return Installed
	}
	api, sound := rw.installFactOf(apiServiceGVR, apiName)
	if !sound || (api != nil && !api.managed) {
		return InstallUnknown
	}
	return NotInstalled
}

// apiServiceExists reports that a watched APIService names gvr's group and version.
func (rw *ResourceWatcher) apiServiceExists(gvr schema.GroupVersionResource) bool {
	_, name := installNames(gvr)
	api, sound := rw.installFactOf(apiServiceGVR, name)
	return sound && api != nil
}

// RegisterIfInstalled starts gvr's informer if a watched CRD serves it or a watched
// APIService names its group and version. The caller is about to read gvr from the API
// server. Its own registration of the type may have come a moment too early; without an
// informer nothing would refresh what the read returns (#1882, R1).
func (rw *ResourceWatcher) RegisterIfInstalled(ctx context.Context, gvr schema.GroupVersionResource) {
	if rw == nil || rw.mode == modePassthrough || Inert(ctx) || gvr.Group == "" {
		return
	}
	if rw.installState(gvr) == Installed || rw.apiServiceExists(gvr) {
		rw.ensureResourceType(ctx, gvr)
	}
}

// installFact is what InstallStateOf reads from one stored CRD or APIService. Immutable.
type installFact struct {
	obj      any // the stored object it was read from: another one means the object changed
	served   map[string]bool
	accepted bool
	managed  bool
}

type installFactKey struct {
	gvr  schema.GroupVersionResource
	name string
}

// installFacts holds one fact per object that was asked for and exists: an absent object
// takes its own out. installFactDecodes counts the decodes (tests).
var (
	installFacts       sync.Map // installFactKey -> *installFact
	installFactDecodes atomic.Uint64
)

// installFactOf returns the fact of the stored object, nil when it does not exist. sound
// is false when the watcher cannot tell: the type is not servable, or the stored object
// cannot be read.
func (rw *ResourceWatcher) installFactOf(gvr schema.GroupVersionResource, name string) (fact *installFact, sound bool) {
	rw.mu.RLock()
	gi, ok := rw.servableLocked(gvr)
	if !ok {
		rw.mu.RUnlock()
		return nil, false
	}
	obj, exists, err := gi.Informer().GetIndexer().GetByKey(name)
	rw.mu.RUnlock()
	if err != nil {
		return nil, false
	}
	key := installFactKey{gvr, name}
	if !exists {
		installFacts.Delete(key)
		return nil, true
	}
	if v, ok := installFacts.Load(key); ok && v.(*installFact).obj == obj {
		return v.(*installFact), true
	}
	u, ok := decodeBytesObject(obj)
	if !ok || u == nil {
		return nil, false
	}
	installFactDecodes.Add(1)
	fact = readInstallFact(u)
	fact.obj = obj
	installFacts.Store(key, fact)
	return fact, true
}

func readInstallFact(u *unstructured.Unstructured) *installFact {
	f := &installFact{served: map[string]bool{}}
	for _, g := range crdServedGVRs(u) {
		f.served[g.Version] = true
	}
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		m, _ := c.(map[string]any)
		if t := m["type"]; (t == "NamesAccepted" || t == "Established") && m["status"] == "True" {
			f.accepted = true
		}
	}
	svc, _, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "service")
	f.managed = u.GetLabels()[apiServiceManagedLabel] == "true" && svc == nil
	return f
}

// RecordInstall makes l1Key depend on the two objects gvr's answer rests on, so that an
// install, by a CRD or by an extension API server, refreshes it. The caller answered "not
// installed"; it recorded its dependency on the type itself as for any read. The first
// key to depend on a missing type logs it, once: an answer, not a failure.
func (d *DepTracker) RecordInstall(ctx context.Context, l1Key string, gvr schema.GroupVersionResource) {
	if d == nil || l1Key == "" || Inert(ctx) {
		return
	}
	crd, apiService := installNames(gvr)
	if _, known := d.forward.Load(DepKey{GVR: crdGVR, Name: crd}); !known {
		slog.InfoContext(ctx, "cache.type_not_installed",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.String("effect", "answers that read it say so and are stored; its CRD or APIService refreshes them"))
	}
	d.Record(ctx, l1Key, crdGVR, "", crd)
	d.Record(ctx, l1Key, apiServiceGVR, "", apiService)
}

// WatchInstalls starts the CRD and the APIService informer, if they do not run yet. The
// caller got a 404 that nothing explains. It returns at once, however many callers there
// are: one goroutine starts both, and until they have listed everything is as before.
//
// Not before the discovery client is wired: until then a registration cannot be refused
// (unregisterableReason fails open), and an API server that serves no APIServices would
// get a list that fails for ever.
func (rw *ResourceWatcher) WatchInstalls(ctx context.Context) {
	if rw == nil || rw.mode == modePassthrough || Inert(ctx) {
		return
	}
	rw.mu.RLock()
	settled := rw.installsWatchedLocked() || rw.disco == nil
	rw.mu.RUnlock()
	if settled {
		return
	}
	rw.mu.Lock()
	defer rw.mu.Unlock()
	if rw.installWatchStarting || rw.installsWatchedLocked() || rw.stopRequestedLocked() {
		return
	}
	rw.installWatchStarting = true
	rw.goroutineWG.Add(1)
	go func() {
		defer rw.goroutineWG.Done()
		workclass.ClearGoroutine() // nobody's request
		// ctx only for the log (#1184): a failure carries the trace of the read that asked.
		rw.ensureResourceType(ctx, crdGVR)
		rw.ensureResourceType(ctx, apiServiceGVR)
		rw.mu.Lock()
		rw.installWatchStarting = false
		rw.mu.Unlock()
	}()
}

func (rw *ResourceWatcher) installsWatchedLocked() bool {
	_, crds := rw.informers[crdGVR]
	_, apiServices := rw.informers[apiServiceGVR]
	return crds && apiServices
}

// InstallFactDecodesForTest is the number of stored objects decoded for an answer so far.
func InstallFactDecodesForTest() uint64 { return installFactDecodes.Load() }
