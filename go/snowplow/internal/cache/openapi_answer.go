// openapi_answer.go: /openapi/v3/apis/<group>/<version>, the OpenAPI document of a group of
// CRDs, answered from the CRDs snowplow watches. discovery_answer.go does the same for the
// discovery documents.
//
// BUILT FROM THE CRDS, NOT FETCHED. The API server publishes this document some time after
// it has written the CRD: a controller with its own watch and queue makes it, in each
// replica (apiextensions-apiserver, pkg/controller/openapiv3/controller.go). A copy asked
// for at the CRD's event can be the one from before it, and no later event would come. Its
// ETag says that it is another document than before, not that the change is in it, and a
// write that changes nothing in the document never changes the ETag. So the document is
// built here from the very object the event is about, by the controller's own code
// (internal/crdopenapi) and rule: the CRDs of the group that are Established and serve the
// version.
//
// ONE DIFFERENCE, on purpose: when a CRD stops serving a version, the API server leaves the
// schema in that version's document until the CRD is deleted or the API server starts again
// (the controller's sync skips such a version, and its start does not read it). Here it is
// gone at once.
//
// UNKNOWN, and the API server is asked: a built-in group or an extension API
// server (no event says that a schema changed there), any moment at which snowplow does
// not watch CRDs and APIServices soundly, and a CRD the builder refuses.
//
// WHAT REFRESHES A PAGE THAT READ ONE: a change of what the builder reads of a CRD, for the
// versions it concerns and no others (every version of a blueprint is one of the same
// group). A label, a status, a short name or a printer column is not in the document.
//
// ONE COPY OF EACH DOCUMENT somebody asked for stays in memory, for everybody, until a CRD
// of it changes. What makes it valid is the digest of what it was built from.

package cache

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"sync"

	"github.com/krateo-platformops/snowplow/internal/crdopenapi"
	"github.com/krateo-platformops/snowplow/internal/redact"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// crdOpenAPIDigests is, for each version in served, a digest of everything the builder
// reads of the CRD. served is what the CRD lists in discovery: nothing unless it is
// Established, which is the OpenAPI controller's condition too. It is made with every fact
// that is read of a CRD, also where nobody reads an OpenAPI document: that costs one
// encoding of its schemas per change of the CRD.
func crdOpenAPIDigests(u *unstructured.Unstructured, served map[string][]metav1.APIResource) map[string]string {
	if len(served) == 0 {
		return nil
	}
	field := func(fields ...string) any {
		v, _, _ := unstructured.NestedFieldNoCopy(u.Object, fields...)
		return v
	}
	out := make(map[string]string, len(served))
	versions, _ := field("spec", "versions").([]any)
	for _, v := range versions {
		vm, _ := v.(map[string]any)
		name, _ := vm["name"].(string)
		if _, ok := served[name]; !ok {
			continue
		}
		subs, _ := vm["subresources"].(map[string]any)
		raw, _ := json.Marshal([]any{ // it was JSON: this does not fail
			field("spec", "group"), field("spec", "scope"), field("spec", "preserveUnknownFields"),
			field("spec", "names", "plural"), field("spec", "names", "kind"), field("spec", "names", "listKind"),
			vm["schema"], vm["selectableFields"], subs["status"] != nil, subs["scale"] != nil,
		})
		sum := sha256.Sum256(raw)
		out[name] = string(sum[:])
	}
	return out
}

// inOpenAPI is what the documents take from the object; nothing for a nil fact.
func (f *installFact) inOpenAPI() map[string]string {
	if f == nil {
		return nil
	}
	return f.openAPI
}

// openAPIVersionsChanged are the versions whose document two states of one CRD change.
func openAPIVersionsChanged(before, after *installFact) (versions []string) {
	a, b := before.inOpenAPI(), after.inOpenAPI()
	for v, sum := range a {
		if b[v] != sum {
			versions = append(versions, v)
		}
	}
	for v := range b {
		if _, had := a[v]; !had {
			versions = append(versions, v)
		}
	}
	return versions
}

// ── the answer ───────────────────────────────────────────────────────────────

type openAPIDocument struct {
	mu    sync.Mutex // held while it is built: who comes meanwhile waits for the same one
	built string     // the digest of what raw was built from
	raw   []byte     // nil if that could not be built
}

var openAPIDocuments sync.Map // schema.GroupVersion -> *openAPIDocument

// OpenAPIDocument is /openapi/v3/apis/<group>/<version> as JSON, not to be changed.
// NotInstalled is the API server's 404: no CRD serves the version.
func OpenAPIDocument(ctx context.Context, gv schema.GroupVersion) ([]byte, InstallState) {
	rw := Global()
	if !rw.canAnswerDiscovery() || gv.Group == "" || gv.Group == apiServiceGVR.Group || gv.Version == "" {
		return nil, InstallUnknown
	}
	api, sound := rw.installFactOf(apiServiceGVR, gv.Version+"."+gv.Group)
	if !sound || api.otherServer() {
		return nil, InstallUnknown
	}
	crds, sound := rw.installFactsOf(crdGVR, func(name string) bool { return installGroupOf(name) == gv.Group })
	if !sound {
		return nil, InstallUnknown
	}
	return openAPIDocumentOf(ctx, gv, crds)
}

// openAPIDocumentOf is the document of gv made from crds, the CRDs of its group.
//
// THE COST: a change of one CRD builds the whole version anew, all its CRDs, at the first
// read after it (TestOpenAPIAnswer_WhatManyCRDsCost).
func openAPIDocumentOf(ctx context.Context, gv schema.GroupVersion, crds map[string]*installFact) ([]byte, InstallState) {
	var names []string
	for name, fact := range crds {
		if _, ok := fact.inOpenAPI()[gv.Version]; ok {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		openAPIDocuments.Delete(gv)
		return nil, NotInstalled
	}
	sort.Strings(names)
	sum := sha256.New()
	for _, name := range names {
		sum.Write([]byte(name))
		sum.Write([]byte(crds[name].openAPI[gv.Version]))
	}
	from := string(sum.Sum(nil))

	v, _ := openAPIDocuments.LoadOrStore(gv, &openAPIDocument{})
	doc := v.(*openAPIDocument)
	doc.mu.Lock()
	defer doc.mu.Unlock()
	if doc.built != from {
		raw, err := buildOpenAPI(gv, names, crds)
		if err != nil && !errors.Is(err, errors.ErrUnsupported) {
			slog.WarnContext(ctx, "cache.openapi_not_built",
				slog.String("subsystem", "cache"),
				slog.String("group_version", gv.String()),
				slog.String("effect", "the API server is asked at every read, and an answer that reads it is not stored"),
				redact.UpstreamErr(err))
		}
		doc.built, doc.raw = from, raw
	}
	if doc.raw == nil {
		return nil, InstallUnknown
	}
	return doc.raw, Installed
}

func buildOpenAPI(gv schema.GroupVersion, names []string, crds map[string]*installFact) ([]byte, error) {
	raws := make([][]byte, 0, len(names))
	for _, name := range names {
		u, ok := decodeBytesObject(crds[name].obj)
		if !ok || u == nil {
			return nil, errors.New("a stored CRD cannot be read")
		}
		raw, err := json.Marshal(u.Object)
		if err != nil {
			return nil, err
		}
		raws = append(raws, raw)
	}
	return crdopenapi.Document(raws, gv.Version)
}

// dropOpenAPI gives back the memory of a group's documents: of one version, or of all ("").
func dropOpenAPI(group, version string) {
	openAPIDocuments.Range(func(k, _ any) bool {
		if gv := k.(schema.GroupVersion); gv.Group == group && (version == "" || gv.Version == version) {
			openAPIDocuments.Delete(gv)
		}
		return true
	})
}

// ── what refreshes a page that read one ──────────────────────────────────────

// openAPIAnswerNS is the namespace under which a key depends on OpenAPI documents. As with
// installAnswerNS, no namespace can have this name. A key has two coordinates in it:
// <version>.<group>, its document, and <group>, for an event that cannot say which
// versions it changed.
const openAPIAnswerNS = "<openapi-answer>"

// RecordOpenAPI makes l1Key depend on the OpenAPI document of gv. Call it BEFORE
// OpenAPIDocument, so that a change after the read finds the key. It can find none all the
// same: a key that is not stored yet can lose its edges for a while (installAnswerMoved).
func (d *DepTracker) RecordOpenAPI(ctx context.Context, l1Key string, gv schema.GroupVersion) {
	if d == nil || l1Key == "" || Inert(ctx) {
		return
	}
	name := gv.Version + "." + gv.Group
	d.Record(ctx, l1Key, crdGVR, openAPIAnswerNS, name)
	d.Record(ctx, l1Key, crdGVR, openAPIAnswerNS, gv.Group)
	d.Record(ctx, l1Key, apiServiceGVR, installAnswerNS, name) // does another server answer?
}

// openAPIAsked reports a key that depends on an OpenAPI document of name's group.
func openAPIAsked(gvr schema.GroupVersionResource, name string) bool {
	if gvr != crdGVR {
		return false
	}
	_, asked := Deps().forward.Load(DepKey{GVR: crdGVR, Namespace: openAPIAnswerNS, Name: installGroupOf(name)})
	return asked
}

// openAPIVersionsMoved holds, for a CRD whose event waits for its marks, the versions that
// openAPIMoved stands for. They are noted before the event is queued. An event that finds
// none has nothing to do: an earlier one took them, after the change was in the store.
var openAPIVersionsMoved struct {
	sync.Mutex
	of map[string]map[string]struct{} // CRD name -> versions
}

func noteOpenAPIVersions(crd string, versions []string) {
	m := &openAPIVersionsMoved
	m.Lock()
	defer m.Unlock()
	if m.of == nil {
		m.of = map[string]map[string]struct{}{}
	}
	if m.of[crd] == nil {
		m.of[crd] = map[string]struct{}{}
	}
	for _, v := range versions {
		m.of[crd][v] = struct{}{}
	}
}

// takeOpenAPICoordinates returns the names under openAPIAnswerNS that moved has changed.
func takeOpenAPICoordinates(crd string, moved installChange) (names []string) {
	group := installGroupOf(crd)
	if moved&openAPIMoved != 0 {
		m := &openAPIVersionsMoved
		m.Lock()
		for v := range m.of[crd] {
			names = append(names, v+"."+group)
		}
		delete(m.of, crd)
		m.Unlock()
	}
	if moved&openAPIGroupMoved != 0 {
		names = append(names, group)
	}
	return names
}
