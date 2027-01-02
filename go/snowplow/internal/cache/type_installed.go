// type_installed.go — #1882: is this type installed on this cluster? One answer, from
// two objects snowplow watches, for a stage that reads the type
// (restactions/api/not_installed.go), the registration of its informer
// (ensureResourceType), the seed's classification of a 404 (api/not_served.go) and the
// look ahead for nested writes (api/nested_write.go, by NameStateOf). The
// discovery documents (#1896, discovery_answer.go) and the OpenAPI documents
// (openapi_answer.go) are made of the same facts. A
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
// what it rests on is two watched objects. An answer built on it is refreshed when what
// they say changes (RecordInstall). Discovery is not asked, so it cannot be old.
//
// WHEN WHAT THEY SAY CHANGES, NOT AT EVERY WRITE. An install writes the CRD three times and
// the APIService twice, and only one of these writes changes an answer: the one that gets
// the CRD's names accepted. So a page depends on the two objects' answer, a coordinate of
// its own (installAnswerNS), and not on the objects. A write moves that coordinate if the
// object says something else after it than before (sayTheSame).
//
//   - The two states are compared where the informer hands them over, in the order in which
//     they happened (depEventHandler), and the verdict stays with the event until its marks
//     are made. Nothing is read twice, so nothing can happen in between.
//   - "Unknown" counts: an APIService of an extension API server, or one nobody labelled,
//     says something else than none and than the API server's own. So does an informer
//     that stays unable to answer when a write of the object is worked on.
//   - A watch that breaks moves nothing by itself, because a refresh could not be stored
//     then. The list that follows delivers what changed meanwhile, and that is compared
//     like any write.
//   - An informer that is built anew delivers no states. Its "watched" event (#1787)
//     refreshes every page that depends on its type, these too.
//   - A page that reads or lists CRDs or APIServices depends on the objects, as before.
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
//   - A CRD is decoded once per change of it, and only if a page asks about its type or
//     about its group (a discovery document, or a name: NameStateOf): what is read from it
//     is kept beside the stored object (installFacts). The other CRDs never are.

package cache

import (
	"context"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/workclass"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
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
	if gvr.Version == runtime.APIVersionInternal {
		return InstallUnknown // no API server serves it, and client-go's mapper drops it from a path
	}
	crdName, apiName := installNames(gvr)
	crd, sound := rw.installFactOf(crdGVR, crdName)
	if !sound {
		return InstallUnknown
	}
	if crd.serves()[gvr.Version] {
		return Installed
	}
	api, sound := rw.installFactOf(apiServiceGVR, apiName)
	if !sound || api.otherServer() {
		return InstallUnknown
	}
	return NotInstalled
}

// NameStateOf is InstallStateOf for a read that finds its type by name, as client-go's
// mapper does (objects.Get without an informer): gvr.Resource may be the plural or the
// singular of a type, in any case. It is NotInstalled only if no CRD serves the version
// under that name either. A group that has no CRD at all has none that does.
//
// The names come from the watched CRDs too (DiscoveryResources), not from the discovery
// that snowplow has read (dynamic.ServedName). That one is emptied when a CRD
// changes, until somebody reads it again, may be from before an install, and has no event that
// would refresh an answer built on it.
func NameStateOf(gvr schema.GroupVersionResource) InstallState {
	state := InstallStateOf(gvr)
	if state != NotInstalled {
		return state
	}
	types, state := DiscoveryResources(gvr.GroupVersion())
	if state != Installed {
		return state
	}
	for _, r := range types.APIResources {
		if strings.EqualFold(r.Name, gvr.Resource) || strings.EqualFold(r.SingularName, gvr.Resource) {
			return Installed
		}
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
		rw.registerType(ctx, gvr, asksFirst)
	}
}

// installFact is what InstallStateOf reads from one stored CRD or APIService. Immutable.
type installFact struct {
	obj      any // the stored object it was read from: another one means the object changed
	served   map[string]bool
	accepted bool
	other    bool // an APIService the API server does not keep for a group of CRDs

	discovery discoveryFact     // what the discovery documents take from it (discovery_answer.go)
	openAPI   map[string]string // the same for the OpenAPI documents: a digest per version (openapi_answer.go)
}

// serves are the versions the API server serves by this CRD; none for a nil fact.
func (f *installFact) serves() map[string]bool {
	if f == nil || !f.accepted {
		return nil
	}
	return f.served
}

// otherServer reports an APIService whose types can come from anywhere: it is not the one
// the API server keeps for a group of CRDs. False for a nil fact.
func (f *installFact) otherServer() bool { return f != nil && f.other }

// sayTheSame reports that two states of one CRD or APIService (nil: it does not exist)
// give installState the same answer for every type. It compares what installState reads.
func sayTheSame(a, b *installFact) bool {
	return maps.Equal(a.serves(), b.serves()) && a.otherServer() == b.otherServer()
}

// InstallsInterrupted reports that snowplow cannot tell AT THE MOMENT what the CRDs and the
// APIServices say, although it has listed both: the watch of one is broken, or its type is
// not confirmed. It is false before the first lists.
func InstallsInterrupted() (interrupted bool) {
	for _, gvr := range []schema.GroupVersionResource{crdGVR, apiServiceGVR} {
		s := Global().ServabilitySnapshotFor(gvr)
		if !s.Registered || !s.HasSynced {
			return false
		}
		interrupted = interrupted || !s.WatchHealthy || !s.TypeConfirmed
	}
	return interrupted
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
	if !exists {
		installFacts.Delete(installFactKey{gvr, name})
		return nil, true
	}
	return factOfObject(gvr, name, obj)
}

// factOfObject returns the fact of obj, a state of the object name; ok is false when obj
// cannot be read.
func factOfObject(gvr schema.GroupVersionResource, name string, obj any) (fact *installFact, ok bool) {
	key := installFactKey{gvr, name}
	if v, ok := installFacts.Load(key); ok && v.(*installFact).obj == obj {
		return v.(*installFact), true
	}
	u, ok := decodeBytesObject(obj)
	if !ok || u == nil {
		return nil, false
	}
	installFactDecodes.Add(1)
	fact = readInstallFact(gvr, u)
	fact.obj = obj
	installFacts.Store(key, fact)
	return fact, true
}

func readInstallFact(gvr schema.GroupVersionResource, u *unstructured.Unstructured) *installFact {
	f := &installFact{served: map[string]bool{}}
	if gvr == apiServiceGVR {
		svc, _, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "service")
		f.other = u.GetLabels()[apiServiceManagedLabel] != "true" || svc != nil
		f.discovery = apiServiceDiscoveryFact(u)
		return f
	}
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
	f.discovery = crdDiscoveryFact(u)
	f.openAPI = crdOpenAPIDigests(u, f.discovery.resources)
	return f
}

// installAnswerNS is the namespace under which a key depends on what a CRD or an
// APIService says about types, apart from the object itself. Both kinds are
// cluster-scoped, and no namespace can have this name.
const installAnswerNS = "<install-answer>"

func installAnswerDep(gvr schema.GroupVersionResource, name string) DepKey {
	return DepKey{GVR: gvr, Namespace: installAnswerNS, Name: name}
}

func isInstallGVR(gvr schema.GroupVersionResource) bool { return gvr == crdGVR || gvr == apiServiceGVR }

// installChange is what one write of a CRD or an APIService changed: which of the answers
// that rest on it.
type installChange uint8

const (
	typeAnswerMoved   installChange = 1 << iota // is the type installed (installAnswerNS)
	groupAnswerMoved                            // the discovery documents of its group (groupAnswerNS)
	openAPIMoved                                // the OpenAPI documents of the versions noted (openAPIVersionsMoved)
	openAPIGroupMoved                           // the OpenAPI documents of its group, whatever the version

	allAnswersMoved = typeAnswerMoved | groupAnswerMoved
)

// unknownInstallChange is the change of an event that does not know what the object said
// before: every answer, if gvr is one of the two types.
func unknownInstallChange(gvr schema.GroupVersionResource) installChange {
	switch gvr {
	case crdGVR:
		return allAnswersMoved | openAPIGroupMoved
	case apiServiceGVR:
		return allAnswersMoved
	}
	return 0
}

// installAnswerMoved is asked by the informer's handler, for each change of an object in
// turn, with its states before and after (before is nil for a new object, after for a
// deleted one). It reports which answers that rest on a CRD or an APIService changed; none
// for every other type.
//
// It says yes when it cannot tell: a state that cannot be read, a delete (what comes with
// it need not be the state that was handed over before), or no key that depends on this
// answer yet. That key may be on its way: it read the object before the change and
// records its dependency after this. (It also keeps the CRDs nobody asks about from being
// decoded.) While a key depends on the answer, "no" is true for one that comes later too:
// whichever of the two states it read, they say the same.
//
// The OpenAPI documents are no exception, although such a key records its dependency before
// it reads (RecordOpenAPI). Another request for the same key that ends without storing takes
// the edges away, and they come back only when the first one's answer is stored (#890,
// reassertOwnEdges). So a change that finds no key says that the documents of the whole
// group moved, and a key that is there again when the event is worked on gets its mark.
func installAnswerMoved(gvr schema.GroupVersionResource, name string, before, after any) installChange {
	if !isInstallGVR(gvr) {
		return 0
	}
	openAPI := openAPIAsked(gvr, name)
	var openAPIUnknown installChange
	if gvr == crdGVR {
		openAPIUnknown = openAPIGroupMoved
	}
	if gvr == crdGVR && (after == nil || !openAPI) {
		dropOpenAPI(installGroupOf(name), "")
	}
	if after == nil {
		installFacts.Delete(installFactKey{gvr, name})
		return allAnswersMoved | openAPIUnknown
	}
	moved := allAnswersMoved
	if !openAPI {
		moved |= openAPIUnknown
	}
	_, asked := Deps().forward.Load(installAnswerDep(gvr, name))
	if asked {
		moved &^= typeAnswerMoved
	}
	if groupAnswerAsked(gvr, name) {
		moved &^= groupAnswerMoved
	}
	if moved&allAnswersMoved == allAnswersMoved && !openAPI {
		// Nobody reads the fact of the old state again, and it would hold the old object.
		installFacts.Delete(installFactKey{gvr, name})
		return moved
	}
	var old *installFact
	if before != nil {
		var ok bool
		if old, ok = factOfObject(gvr, name, before); !ok {
			return allAnswersMoved | openAPIUnknown
		}
	}
	now, ok := factOfObject(gvr, name, after)
	if !ok {
		return allAnswersMoved | openAPIUnknown
	}
	if openAPI {
		if versions := openAPIVersionsChanged(old, now); len(versions) > 0 {
			noteOpenAPIVersions(name, versions)
			for _, v := range versions {
				dropOpenAPI(installGroupOf(name), v)
			}
			moved |= openAPIMoved
		}
	}
	if !sayTheSame(old, now) {
		moved |= typeAnswerMoved
	}
	if !sayTheSameInDiscovery(old, now) {
		moved |= groupAnswerMoved
	}
	return moved
}

// RecordInstall makes l1Key depend on what the two objects say that gvr's answer rests on,
// so that an install, by a CRD or by an extension API server, refreshes it when the answer
// changes (installAnswerMoved). The caller answered "not installed"; it recorded its
// dependency on the type itself as for any read. The first key to depend on a missing type
// logs it, once: an answer, not a failure.
func (d *DepTracker) RecordInstall(ctx context.Context, l1Key string, gvr schema.GroupVersionResource) {
	if d == nil || l1Key == "" || Inert(ctx) {
		return
	}
	crd, apiService := installNames(gvr)
	if _, known := d.forward.Load(installAnswerDep(crdGVR, crd)); !known {
		slog.InfoContext(ctx, "cache.type_not_installed",
			slog.String("subsystem", "cache"),
			slog.String("gvr", gvr.String()),
			slog.String("effect", "answers that read it say so and are stored; its CRD or APIService refreshes them"))
	}
	d.Record(ctx, l1Key, crdGVR, installAnswerNS, crd)
	d.Record(ctx, l1Key, apiServiceGVR, installAnswerNS, apiService)
}

// RecordNameState is RecordInstall for an answer that rests on NameStateOf. The CRD that
// brings the name need not be called after it, so l1Key depends also on what the CRDs of
// the group say in discovery: every install in the group refreshes it.
func (d *DepTracker) RecordNameState(ctx context.Context, l1Key string, gvr schema.GroupVersionResource) {
	if d == nil || l1Key == "" || Inert(ctx) {
		return
	}
	d.RecordInstall(ctx, l1Key, gvr)
	d.Record(ctx, l1Key, crdGVR, groupAnswerNS, gvr.Group)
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
