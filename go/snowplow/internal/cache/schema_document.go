// schema_document.go — the API server's schema document of a group's version,
// /openapi/v3/apis/<group>/<version>: may a page that read it be stored, and what
// refreshes that page.
//
// IT IS READ, NOT BUILT, unlike the discovery documents (discovery_answer.go). The code
// that builds it is public, but needs the API server's request handling, which would come
// into snowplow and its browser build.
//
// SO IT CAN BE TOO EARLY. The API server builds the document from its own watch of the
// CRDs, some time after the event, and each replica for itself (apiextensions-apiserver,
// pkg/controller/openapiv3/controller.go). A document read after a CRD's event can be the
// one from before it, and no later event would repair a page stored with it. Nothing in the
// document or its headers says which state of the CRDs it describes: its ETag is the hash
// of its text. What it says does: SchemaDocumentIsCurrent compares it with the CRDs that
// snowplow watches, and only a document that describes exactly them counts as current.
//
// WHAT IS COMPARED is everything the API server takes from a CRD for it
// (pkg/controller/openapi/builder/builder.go, the same rule from v0.35 to v0.37): the
// schema of each Established CRD that serves the version, its kinds, its selectable fields,
// and its paths (plural, scope, the status and scale subresources). The schema goes through
// the API server's own conversion (pkg/apiserver/schema). What the API server writes into
// every document alike is left out: apiVersion, kind and metadata of an object.
//
// IN DOUBT IT IS NOT CURRENT, and the page is computed at every read, as it always was:
//
//   - the API server has not built the document yet, or is ahead of snowplow's watch;
//   - it keeps a CRD's old part in the document of a version that CRD no longer serves, and
//     another CRD still serves it;
//   - an API server of another version that writes the schema in another way;
//   - a built-in group or an extension API server: nothing watched says what they have.
//
// WHAT REFRESHES A PAGE THAT READ ONE: a coordinate per group (schemaAnswerNS), which moves
// when a CRD of the group changes in what the document is made of. It is apart from
// groupAnswerNS, because a schema is no part of discovery. The comparison reads the watched
// CRDs after the document was fetched, so a change that comes later finds the dependency.

package cache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"reflect"
	"slices"
	"strings"

	"k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	structuralschema "k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// SchemaDocumentPath is the path of gv's schema document.
func SchemaDocumentPath(gv schema.GroupVersion) string { return schemaDocumentRoot + gv.String() }

// schemaDocumentRoot is the path before <group>/<version>.
const schemaDocumentRoot = "/openapi/v3/apis/"

// schemaFact is the hash of what the schema documents take from a CRD; the zero value for
// one that is not Established, which is in none of them. spec.conversion is no part of them:
// a certificate that is written into it refreshes nothing.
func schemaFact(u *unstructured.Unstructured, established bool) (sum [sha256.Size]byte) {
	if !established {
		return sum
	}
	spec, _ := u.Object["spec"].(map[string]any)
	raw, err := json.Marshal([]any{spec["names"], spec["scope"], spec["versions"]})
	if err != nil {
		return sum // no JSON from the API server does this
	}
	return sha256.Sum256(raw)
}

// inSchemas is what the schema documents take from the object; nothing for a nil fact.
func (f *installFact) inSchemas() (sum [sha256.Size]byte) {
	if f != nil {
		sum = f.schemas
	}
	return sum
}

// sayTheSameInSchemas is sayTheSame for the schema documents.
func sayTheSameInSchemas(a, b *installFact) bool { return a.inSchemas() == b.inSchemas() }

// schemaAnswerNS is groupAnswerNS for the schema documents: the name is the group of the
// CRDs. No namespace can have this name.
const schemaAnswerNS = "<schema-answer>"

// RecordSchemaDocument makes l1Key depend on the schema documents of group: on what its
// CRDs put into them, and on who serves the group's versions.
func (d *DepTracker) RecordSchemaDocument(ctx context.Context, l1Key, group string) {
	if d == nil || l1Key == "" || Inert(ctx) {
		return
	}
	d.Record(ctx, l1Key, apiServiceGVR, groupAnswerNS, group)
	d.Record(ctx, l1Key, crdGVR, schemaAnswerNS, group)
}

// schemaDocument is what is compared of one.
type schemaDocument struct {
	Paths      map[string]json.RawMessage `json:"paths"`
	Components struct {
		Schemas map[string]json.RawMessage `json:"schemas"`
	} `json:"components"`
}

// SchemaDocumentIsCurrent reports whether raw, the schema document of gv as the API server
// gave it, describes the CRDs that snowplow watches now. False whenever that is not certain.
func SchemaDocumentIsCurrent(gv schema.GroupVersion, raw []byte) bool {
	crds, known := Global().crdsOf(gv)
	return known && describesExactly(raw, gv, crds)
}

// describesExactly reports whether raw, a schema document of gv, is the one of these CRDs,
// which are those of gv's group.
func describesExactly(raw []byte, gv schema.GroupVersion, crds map[string]*installFact) bool {
	var doc schemaDocument
	if json.Unmarshal(raw, &doc) != nil {
		return false
	}
	// The name of a type in the document: the group backwards, the version, the kind.
	parts := strings.Split(gv.Group, ".")
	slices.Reverse(parts)
	prefix := strings.Join(parts, ".") + "." + gv.Version + "."
	types, paths := 0, 0
	for _, crd := range crds {
		if _, serves := crd.inDiscovery().resources[gv.Version]; !serves {
			continue
		}
		want, ok := describeType(crd, gv)
		if !ok {
			return false
		}
		if _, ok := doc.Components.Schemas[prefix+want.listKind]; !ok {
			return false
		}
		got, ok := decodeSchema(doc.Components.Schemas[prefix+want.kind])
		if !ok {
			return false
		}
		leaveOutKubernetesOwn(got, true)
		if !reflect.DeepEqual(got, want.schema) {
			return false
		}
		for _, p := range want.paths {
			if _, ok := doc.Paths[p]; !ok {
				return false
			}
		}
		types, paths = types+2, paths+len(want.paths)
	}
	// Nothing else: a CRD that is gone, or a path that is.
	for name := range doc.Components.Schemas {
		if strings.HasPrefix(name, prefix) {
			types--
		}
	}
	return types == 0 && paths > 0 && paths == len(doc.Paths)
}

// typeDescription is the part of a schema document that one CRD makes.
type typeDescription struct {
	kind, listKind string
	schema         map[string]any // without what leaveOutKubernetesOwn takes out
	paths          []string
}

// describeType is BuildOpenAPIV3 for what SchemaDocumentIsCurrent compares.
func describeType(crd *installFact, gv schema.GroupVersion) (d typeDescription, ok bool) {
	u, ok := decodeBytesObject(crd.obj)
	if !ok || u == nil {
		return d, false
	}
	str := func(fields ...string) string {
		s, _, _ := unstructured.NestedString(u.Object, fields...)
		return s
	}
	raw, _, _ := unstructured.NestedFieldNoCopy(u.Object, "spec", "versions")
	versions, _ := raw.([]any)
	var version map[string]any
	for _, v := range versions {
		if vm, _ := v.(map[string]any); vm != nil && vm["name"] == gv.Version {
			version = vm
		}
	}
	d.kind, d.listKind = str("spec", "names", "kind"), str("spec", "names", "listKind")
	if d.schema, ok = publishedSchema(version); !ok {
		return d, false
	}
	leaveOutKubernetesOwn(d.schema, true)
	d.schema["x-kubernetes-group-version-kind"] = []any{map[string]any{"group": gv.Group, "version": gv.Version, "kind": d.kind}}
	if fields, _ := version["selectableFields"].([]any); len(fields) > 0 {
		out := make([]any, len(fields))
		for i, f := range fields {
			fm, _ := f.(map[string]any)
			path, _ := fm["jsonPath"].(string)
			out[i] = map[string]any{"fieldPath": strings.TrimPrefix(path, ".")}
		}
		d.schema["x-kubernetes-selectable-fields"] = out
	}

	root, plural := "/apis/"+gv.String()+"/", str("spec", "names", "plural")
	if str("spec", "scope") == "Namespaced" {
		d.paths = append(d.paths, root+plural) // the list over all namespaces
		root += "namespaces/{namespace}/"
	}
	object := root + plural + "/{name}"
	d.paths = append(d.paths, root+plural, object)
	subs, _ := version["subresources"].(map[string]any)
	for _, sub := range []string{"status", "scale"} {
		if subs[sub] != nil {
			d.paths = append(d.paths, object+"/"+sub)
		}
	}
	return d, true
}

// publishedSchema is a CRD version's schema as the API server publishes it: by its own
// conversion, and no more than "an object" if the schema is missing or not structural.
func publishedSchema(version map[string]any) (map[string]any, bool) {
	given, _, _ := unstructured.NestedFieldNoCopy(version, "schema", "openAPIV3Schema")
	if given == nil {
		return map[string]any{"type": "object"}, true
	}
	raw, err := json.Marshal(given)
	if err != nil {
		return nil, false
	}
	v1, internal := apiextensionsv1.CustomResourceValidation{}, apiextensions.CustomResourceValidation{}
	if json.Unmarshal(raw, &v1.OpenAPIV3Schema) != nil ||
		apiextensionsv1.Convert_v1_CustomResourceValidation_To_apiextensions_CustomResourceValidation(&v1, &internal, nil) != nil {
		return nil, false
	}
	s, err := structuralschema.NewStructural(internal.OpenAPIV3Schema)
	if err != nil || len(structuralschema.ValidateStructural(nil, s)) > 0 {
		return map[string]any{"type": "object"}, true
	}
	if raw, err = json.Marshal(s.Unfold().ToKubeOpenAPI()); err != nil {
		return nil, false
	}
	return decodeSchema(raw)
}

// decodeSchema keeps a number as it is written: two large ones must not become one.
func decodeSchema(raw []byte) (out map[string]any, ok bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	ok = dec.Decode(&out) == nil && out != nil
	return out, ok
}

// leaveOutKubernetesOwn takes out of a schema what the API server writes over whatever the
// CRD says: apiVersion, kind and metadata of the object itself and of each resource embedded
// in it, and for an embedded one that the first two are required.
func leaveOutKubernetesOwn(node any, object bool) {
	s, ok := node.(map[string]any)
	if !ok {
		return
	}
	embedded := s["x-kubernetes-embedded-resource"] == true
	props, _ := s["properties"].(map[string]any)
	if object || embedded {
		for _, name := range []string{"apiVersion", "kind", "metadata"} {
			delete(props, name)
		}
		if len(props) == 0 {
			delete(s, "properties")
		}
	}
	if required, _ := s["required"].([]any); embedded && required != nil {
		var left []any
		for _, name := range required {
			if name != "apiVersion" && name != "kind" {
				left = append(left, name)
			}
		}
		if s["required"] = left; len(left) == 0 {
			delete(s, "required")
		}
	}
	for _, p := range props {
		leaveOutKubernetesOwn(p, false)
	}
	leaveOutKubernetesOwn(s["items"], false)
	leaveOutKubernetesOwn(s["additionalProperties"], false)
}
