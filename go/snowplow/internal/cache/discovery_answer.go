// discovery_answer.go — #1896: the API server's discovery documents, answered from what
// snowplow watches, so that a stored page that reads one is refreshed when it changes.
//
// THE DOCUMENTS ARE BUILT, NOT KEPT. A copy asked for after an event can be the one from
// before it: the API server builds its own documents from its own watch, a moment later,
// and each replica for itself. Such a copy, once stored, would have no event left to
// refresh it. What is built here comes from the objects the event is about.
//
// BY THE API SERVER'S OWN RULE:
//
//   - /apis and /apis/<group>: from the APIServices alone, built-in groups and extension
//     API servers included (kube-aggregator, pkg/apiserver/handler_apis.go, the same code
//     from v1.28 to v1.36). Groups by their highest groupPriorityMinimum, versions by
//     versionPriority; the first version is the preferred one. The aggregator's own group
//     has no APIService and is named first. An APIService that is not available is listed
//     like any other, so its availability is no part of the answer.
//   - /apis/<group>/<version>: from the CRDs of the group, if the APIService is the one the
//     API server keeps for CRDs (apiextensions-apiserver,
//     pkg/apiserver/customresource_discovery_controller.go). The API server lists the types
//     in the order of a map, another one each time; here they are in the order of their
//     names.
//
// BETWEEN A CRD AND ITS APISERVICE the group does not exist yet, here and in the API
// server's /apis. Every version a CRD serves gets an APIService, also when the CRD's names
// are refused: crdregistration_controller.go asks for it, and autoregister_controller.go
// tries until it is written (the same rule from v1.28 to v1.36). So the answer "no such
// group" is stored like any other, and the APIService's event refreshes it. A CRD that
// serves no version gets none, and then the answer stays right. In that moment the API
// server may already answer /apis/<group> from the CRD: "no" is then late by the time the
// APIService takes. If the API server is kept from writing it (an admission webhook that
// refuses it), "no" stays until it can, as in the API server's /apis.
//
// UNKNOWN, and the caller asks the API server as before: a version of a built-in group or
// of an extension API server (nothing watched says which types it has), and any moment at
// which snowplow does not watch both types soundly.
//
// WHAT REFRESHES A PAGE THAT READ ONE is a coordinate per group, apart from the objects'
// (groupAnswerNS, RecordDiscovery). It moves when a write changes what is read here from
// the object, and not when its availability, a schema or a label changes (schemas have an
// answer of their own: schema_document.go). The look ahead
// for nested writes (#943) depends on it too, for a name it found no type for
// (RecordNameState).

package cache

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"reflect"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/version"
)

// discoveryFact is what the discovery documents take from one CRD or APIService. The zero
// value is an object that contributes nothing, like one that does not exist.
type discoveryFact struct {
	// of an APIService
	gv                             schema.GroupVersion
	groupPriority, versionPriority int64
	// of a CRD that is Established: what each served version lists
	resources map[string][]metav1.APIResource
}

func apiServiceDiscoveryFact(u *unstructured.Unstructured) (d discoveryFact) {
	d.gv.Group, _, _ = unstructured.NestedString(u.Object, "spec", "group")
	d.gv.Version, _, _ = unstructured.NestedString(u.Object, "spec", "version")
	d.groupPriority, _, _ = unstructured.NestedInt64(u.Object, "spec", "groupPriorityMinimum")
	d.versionPriority, _, _ = unstructured.NestedInt64(u.Object, "spec", "versionPriority")
	return d
}

// crdDiscoveryFact is DiscoveryController.sync for one CRD.
func crdDiscoveryFact(u *unstructured.Unstructured) (d discoveryFact) {
	conds := map[string]bool{}
	raw, _, _ := unstructured.NestedFieldNoCopy(u.Object, "status", "conditions")
	list, _ := raw.([]any)
	for _, c := range list {
		if m, ok := c.(map[string]any); ok {
			t, _ := m["type"].(string)
			conds[t] = m["status"] == "True"
		}
	}
	if !conds["Established"] {
		return d
	}
	str := func(fields ...string) string {
		s, _, _ := unstructured.NestedString(u.Object, fields...)
		return s
	}
	names := func(field string) []string {
		s, _, _ := unstructured.NestedStringSlice(u.Object, "status", "acceptedNames", field)
		return s
	}
	verbs := metav1.Verbs{"delete", "deletecollection", "get", "list", "patch", "create", "update", "watch"}
	if conds["Terminating"] {
		verbs = metav1.Verbs{"delete", "deletecollection", "get", "list", "watch"}
	}
	object := metav1.APIResource{
		Name:         str("status", "acceptedNames", "plural"),
		SingularName: str("status", "acceptedNames", "singular"),
		Namespaced:   str("spec", "scope") == "Namespaced",
		Kind:         str("status", "acceptedNames", "kind"),
		Verbs:        verbs,
		ShortNames:   names("shortNames"),
		Categories:   names("categories"),
	}
	subVerbs := metav1.Verbs{"get", "patch", "update"}

	d.resources = map[string][]metav1.APIResource{}
	raw, _, _ = unstructured.NestedFieldNoCopy(u.Object, "spec", "versions") // the schemas are not copied
	versions, _ := raw.([]any)
	for _, v := range versions {
		vm, _ := v.(map[string]any)
		name, _ := vm["name"].(string)
		if served, _ := vm["served"].(bool); !served || name == "" {
			continue
		}
		if storage, _ := vm["storage"].(bool); storage {
			object.StorageVersionHash = storageVersionHash(str("spec", "group"), name, str("spec", "names", "kind"))
		}
		rows := []metav1.APIResource{object}
		subs, _ := vm["subresources"].(map[string]any)
		if subs["status"] != nil {
			rows = append(rows, metav1.APIResource{Name: object.Name + "/status", Namespaced: object.Namespaced,
				Kind: object.Kind, Verbs: subVerbs})
		}
		if subs["scale"] != nil {
			rows = append(rows, metav1.APIResource{Group: "autoscaling", Version: "v1", Kind: "Scale",
				Name: object.Name + "/scale", Namespaced: object.Namespaced, Verbs: subVerbs})
		}
		d.resources[name] = rows
	}
	// Every version carries the hash of the stored one, wherever it stands in the list.
	for _, rows := range d.resources {
		rows[0].StorageVersionHash = object.StorageVersionHash
	}
	return d
}

// storageVersionHash is k8s.io/apiserver's discovery.StorageVersionHash (held to it by
// TestIssue1896_TheHashIsTheAPIServers).
func storageVersionHash(group, version, kind string) string {
	sum := sha256.Sum256([]byte(group + "/" + version + "/" + kind))
	return base64.StdEncoding.EncodeToString(sum[:8])
}

// inDiscovery is what the documents take from the object; nothing for a nil fact.
func (f *installFact) inDiscovery() discoveryFact {
	if f == nil {
		return discoveryFact{}
	}
	return f.discovery
}

// sayTheSameInDiscovery is sayTheSame for the discovery documents.
func sayTheSameInDiscovery(a, b *installFact) bool {
	return a.otherServer() == b.otherServer() && reflect.DeepEqual(a.inDiscovery(), b.inDiscovery())
}

// ── the answers ──────────────────────────────────────────────────────────────

// installGroupOf is the group of a CRD (<resource>.<group>) or an APIService
// (<version>.<group>) by its name. The API server accepts no other name for either, and
// neither a resource nor a version has a dot.
func installGroupOf(name string) string {
	_, group, _ := strings.Cut(name, ".")
	return group
}

// installFactsOf returns the facts of every stored CRD or APIService that keep accepts,
// by name. sound is as for installFactOf.
func (rw *ResourceWatcher) installFactsOf(gvr schema.GroupVersionResource, keep func(name string) bool) (facts map[string]*installFact, sound bool) {
	rw.mu.RLock()
	gi, ok := rw.servableLocked(gvr)
	if !ok {
		rw.mu.RUnlock()
		return nil, false
	}
	objs := map[string]any{}
	for _, name := range gi.Informer().GetIndexer().ListKeys() {
		if !keep(name) {
			continue
		}
		obj, exists, err := gi.Informer().GetIndexer().GetByKey(name)
		if err != nil {
			rw.mu.RUnlock()
			return nil, false
		}
		if exists {
			objs[name] = obj
		}
	}
	rw.mu.RUnlock()
	facts = make(map[string]*installFact, len(objs))
	for name, obj := range objs {
		fact, ok := factOfObject(gvr, name, obj)
		if !ok {
			return nil, false
		}
		facts[name] = fact
	}
	return facts, true
}

// canAnswerDiscovery reports a watcher that has informers at all.
func (rw *ResourceWatcher) canAnswerDiscovery() bool { return rw != nil && rw.mode != modePassthrough }

// DiscoveryGroups is /apis: every group with its versions. It is Installed or
// InstallUnknown.
func DiscoveryGroups() (*metav1.APIGroupList, InstallState) {
	rw := Global()
	if !rw.canAnswerDiscovery() {
		return nil, InstallUnknown
	}
	facts, sound := rw.installFactsOf(apiServiceGVR, func(string) bool { return true })
	if !sound {
		return nil, InstallUnknown
	}
	return &metav1.APIGroupList{
		TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"},
		Groups:   append([]metav1.APIGroup{groupDocument([]discoveryFact{{gv: apiServiceGVR.GroupVersion()}})}, groupDocuments(facts)...),
	}, Installed
}

// DiscoveryGroup is /apis/<group>. NotInstalled is the API server's 404: no APIService
// names the group (yet). It is unknown for the aggregator's own group, which has none.
func DiscoveryGroup(group string) (*metav1.APIGroup, InstallState) {
	rw := Global()
	if !rw.canAnswerDiscovery() || group == "" || group == apiServiceGVR.Group {
		return nil, InstallUnknown
	}
	facts, sound := rw.installFactsOf(apiServiceGVR, func(name string) bool { return installGroupOf(name) == group })
	if !sound {
		return nil, InstallUnknown
	}
	docs := groupDocuments(facts)
	if len(docs) == 0 {
		return nil, NotInstalled
	}
	docs[0].TypeMeta = metav1.TypeMeta{Kind: "APIGroup", APIVersion: "v1"}
	return &docs[0], Installed
}

// crdsOf returns the CRDs of gv's group, by name. known is false if gv is a built-in version
// or an extension API server's, and while snowplow does not watch both types soundly.
func (rw *ResourceWatcher) crdsOf(gv schema.GroupVersion) (crds map[string]*installFact, known bool) {
	if !rw.canAnswerDiscovery() || gv.Group == "" || gv.Group == apiServiceGVR.Group || gv.Version == "" {
		return nil, false
	}
	api, sound := rw.installFactOf(apiServiceGVR, gv.Version+"."+gv.Group)
	if !sound || api.otherServer() {
		return nil, false
	}
	return rw.installFactsOf(crdGVR, func(name string) bool { return installGroupOf(name) == gv.Group })
}

// DiscoveryResources is /apis/<group>/<version> of a group of CRDs, whether or not its
// APIService is written yet: the API server answers it from the CRDs in both cases, and
// serves the objects (InstallStateOf). NotInstalled is its 404: no CRD serves the version.
func DiscoveryResources(gv schema.GroupVersion) (*metav1.APIResourceList, InstallState) {
	crds, known := Global().crdsOf(gv)
	if !known {
		return nil, InstallUnknown
	}
	out := &metav1.APIResourceList{TypeMeta: metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}, GroupVersion: gv.String()}
	names := make([]string, 0, len(crds))
	for name := range crds {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		out.APIResources = append(out.APIResources, crds[name].inDiscovery().resources[gv.Version]...)
	}
	if len(out.APIResources) == 0 {
		return nil, NotInstalled
	}
	return out, Installed
}

// groupDocuments is kube-aggregator's SortedByGroupAndVersion followed by
// convertToDiscoveryAPIGroup. The core group is not among the groups of /apis.
func groupDocuments(facts map[string]*installFact) []metav1.APIGroup {
	names := make([]string, 0, len(facts))
	for name := range facts {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		a, b := facts[names[i]].discovery.groupPriority, facts[names[j]].discovery.groupPriority
		if a != b {
			return a > b
		}
		return names[i] < names[j]
	})
	var order []string
	groups := map[string][]discoveryFact{}
	for _, name := range names {
		d := facts[name].discovery
		if d.gv.Group == "" {
			continue
		}
		if groups[d.gv.Group] == nil {
			order = append(order, d.gv.Group)
		}
		groups[d.gv.Group] = append(groups[d.gv.Group], d)
	}
	out := make([]metav1.APIGroup, 0, len(order))
	for _, group := range order {
		vs := groups[group]
		sort.Slice(vs, func(i, j int) bool {
			if vs[i].versionPriority != vs[j].versionPriority {
				return vs[i].versionPriority > vs[j].versionPriority
			}
			return version.CompareKubeAwareVersionStrings(vs[i].gv.Version, vs[j].gv.Version) > 0
		})
		out = append(out, groupDocument(vs))
	}
	return out
}

// groupDocument is one group with its versions, the preferred one first.
func groupDocument(vs []discoveryFact) metav1.APIGroup {
	g := metav1.APIGroup{Name: vs[0].gv.Group}
	for _, v := range vs {
		g.Versions = append(g.Versions, metav1.GroupVersionForDiscovery{GroupVersion: v.gv.String(), Version: v.gv.Version})
	}
	g.PreferredVersion = g.Versions[0]
	return g
}

// ── what refreshes a page that read one ──────────────────────────────────────

// groupAnswerNS is the namespace under which a key depends on what the CRDs or the
// APIServices of a group say in discovery: it read a discovery document, or it found no
// type under a name (RecordNameState). The name is the group, and every group for a key
// that read /apis. As with installAnswerNS, no namespace can have this name.
const groupAnswerNS = "<group-answer>"

// answerAsked reports a key that depends on what name says in ns: groupAnswerNS (discovery)
// or schemaAnswerNS (the schema documents).
func answerAsked(ns string, gvr schema.GroupVersionResource, name string) bool {
	for _, n := range []string{installGroupOf(name), listWildcard} {
		if _, asked := Deps().forward.Load(DepKey{GVR: gvr, Namespace: ns, Name: n}); asked {
			return true
		}
	}
	return false
}

// RecordDiscovery makes l1Key depend on a discovery document: every group ("" and false),
// a group's list of versions (false), or the types of one of its versions (true).
func (d *DepTracker) RecordDiscovery(ctx context.Context, l1Key, group string, types bool) {
	if d == nil || l1Key == "" || Inert(ctx) {
		return
	}
	if group == "" {
		d.RecordList(ctx, l1Key, apiServiceGVR, groupAnswerNS)
		return
	}
	d.Record(ctx, l1Key, apiServiceGVR, groupAnswerNS, group)
	if types {
		d.Record(ctx, l1Key, crdGVR, groupAnswerNS, group)
	}
}
