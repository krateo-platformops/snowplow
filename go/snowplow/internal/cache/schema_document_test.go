package cache

// schema_document_test.go — when is the API server's schema document the one of the CRDs
// that snowplow watches? The documents are built by the API server's own code
// (testsupport/schemadoc); a real API server's are compared in
// restactions/api/issue1896_discovery_kind_test.go, and what a page sees is in
// handlers/dispatchers/schema_document_read_test.go.

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/testsupport/schemadoc"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var schemaDocGV = schema.GroupVersion{Group: "docs.example.com", Version: "v1"}

func TestSchemaDocument_WhichPathIsOne(t *testing.T) {
	for path, want := range map[string]string{
		"/openapi/v3/apis/docs.example.com/v1": "docs.example.com/v1", "/openapi/v3/apis/apps/v1": "apps/v1", "/openapi/v3/apis/apps/v1#x": "apps/v1",
		"/openapi/v3/apis/apps/v1?hash=ABC": "", "/openapi/v3/apis/apps/v1?": "", "/openapi/v3/apis/apps/v1/": "", "/openapi/v3/apis/apps/v1/x": "",
		"/openapi/v3/apis/apps": "", "/openapi/v3/apis//v1": "", "/openapi/v3/apis/apps/": "", "/openapi/v3": "", "/openapi/v2": "", "/openapi/v3/api/v1": "",
		"/openapi/v3/apis/${.group}/v1": "", "/openapi/v3/apis/apps/${.v}": "", "/openapi/v3/apis/a%2Fb/v1": "", "/openapi/v3/apis/../v1": "",
		"/apis/apps/v1": "", "https://example.com/openapi/v3/apis/apps/v1": "", "": "",
	} {
		gv, ok := ParseAPIServerSchemaPath(path)
		if got := gv.String(); ok != (want != "") || (ok && got != want) {
			t.Errorf("RED: %q is read as %q (%v), want %q", path, got, ok, want)
		}
		if ok && SchemaDocumentPath(gv) != strings.TrimSuffix(path, "#x") {
			t.Errorf("RED: %q is asked as %q", path, SchemaDocumentPath(gv))
		}
	}
}

// schemaDocCRD is an Established CRD of the group; versions are JSON.
func schemaDocCRD(t *testing.T, plural, kind, scope, versions string) *unstructured.Unstructured {
	t.Helper()
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON([]byte(`{"apiVersion":"apiextensions.k8s.io/v1","kind":"CustomResourceDefinition",
		"metadata":{"name":"` + plural + `.docs.example.com"},
		"spec":{"group":"docs.example.com","scope":"` + scope + `","versions":` + versions + `,
			"names":{"plural":"` + plural + `","singular":"one","kind":"` + kind + `","listKind":"` + kind + `List"}},
		"status":{"acceptedNames":{"plural":"` + plural + `","kind":"` + kind + `"},
			"conditions":[{"type":"NamesAccepted","status":"True"},{"type":"Established","status":"True"}]}}`)); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	return u
}

func schemaDocFacts(crds ...*unstructured.Unstructured) map[string]*installFact {
	out := map[string]*installFact{}
	for _, u := range crds {
		f := readInstallFact(crdGVR, u)
		f.obj = u
		out[u.GetName()] = f
	}
	return out
}

func schemaDocBuild(t *testing.T, crds ...*unstructured.Unstructured) []byte {
	t.Helper()
	raw, err := schemadoc.Build(schemaDocGV, crds...)
	if err != nil || len(raw) == 0 {
		t.Fatalf("SETUP: the API server's code builds no document: %v", err)
	}
	return raw
}

const schemaDocPlain = `[{"name":"v1","served":true,"storage":true,"schema":{"openAPIV3Schema":{"type":"object","properties":{"spec":{"type":"object","properties":{"size":{"type":"integer"}}}}}}}]`

// schemaDocRich has what a schema can have that the API server writes in another way than
// the CRD, or writes over.
const schemaDocRich = `[{"name":"v1","served":true,"storage":true,
	"subresources":{"status":{},"scale":{"specReplicasPath":".spec.replicas","statusReplicasPath":".status.replicas"}},
	"selectableFields":[{"jsonPath":".spec.color"},{"jsonPath":".spec.size"}],
	"schema":{"openAPIV3Schema":{"type":"object","description":"A thing.","required":["spec"],
		"x-kubernetes-validations":[{"rule":"self.spec.size > 0","message":"positive"}],
		"properties":{
			"apiVersion":{"type":"string","description":"the CRD's own words"},"kind":{"type":"string"},
			"metadata":{"type":"object","properties":{"name":{"type":"string","maxLength":20}}},
			"spec":{"type":"object","required":["color"],"properties":{
				"color":{"type":"string","enum":["red","blue"],"default":"red","pattern":"^[a-z]+$","nullable":true},
				"size":{"type":"integer","format":"int64","minimum":1,"maximum":9007199254740993,"default":3},
				"ratio":{"type":"number","maximum":1e21,"multipleOf":0.1,"exclusiveMinimum":true,"minimum":0},
				"port":{"x-kubernetes-int-or-string":true},
				"limit":{"x-kubernetes-int-or-string":true,"anyOf":[{"type":"integer"},{"type":"string"}],"pattern":"^.+$"},
				"free":{"type":"object","x-kubernetes-preserve-unknown-fields":true},
				"labels":{"type":"object","additionalProperties":{"type":"string"}},
				"open":{"type":"object","additionalProperties":true},
				"list":{"type":"array","maxItems":5,"x-kubernetes-list-type":"map","x-kubernetes-list-map-keys":["id"],
					"items":{"type":"object","required":["id"],"properties":{"id":{"type":"string"},"kind":{"type":"string"},"metadata":{"type":"string"}}}},
				"choice":{"type":"object","properties":{"a":{"type":"string"},"b":{"type":"string"}},
					"oneOf":[{"required":["a"]},{"required":["b"]}],"default":{"a":"x"}},
				"template":{"type":"object","x-kubernetes-embedded-resource":true,"x-kubernetes-preserve-unknown-fields":true},
				"templates":{"type":"array","items":{"type":"object","x-kubernetes-embedded-resource":true,"required":["kind","spec"],
					"properties":{"apiVersion":{"type":"string"},"kind":{"type":"string"},"metadata":{"type":"object"},"spec":{"type":"object","properties":{"kind":{"type":"string"}}}}}},
				"byName":{"type":"object","additionalProperties":{"type":"object","x-kubernetes-embedded-resource":true,"properties":{"x":{"type":"boolean"}}}}}},
			"status":{"type":"object","x-kubernetes-preserve-unknown-fields":true}}}}}]`

// Every way to write a CRD gives a document that is recognised. One that is not would be no
// mistake of the page's, but the page would be computed at every opening.
func TestSchemaDocument_TheAPIServersOwnIsCurrent(t *testing.T) {
	plain := schemaDocCRD(t, "plains", "Plain", "Namespaced", schemaDocPlain)
	rich := schemaDocCRD(t, "riches", "Rich", "Cluster", schemaDocRich)
	richNS := schemaDocCRD(t, "riches", "Rich", "Namespaced", schemaDocRich)
	none := schemaDocCRD(t, "nones", "None", "Namespaced", `[{"name":"v1","served":true,"storage":true}]`)
	notStructural := schemaDocCRD(t, "olds", "Old", "Namespaced", `[{"name":"v1","served":true,"storage":true,"schema":{"openAPIV3Schema":{"type":"object","properties":{"spec":{"description":"no type"}}}}}]`)
	onlyOwn := schemaDocCRD(t, "owns", "Own", "Namespaced", `[{"name":"v1","served":true,"storage":true,"schema":{"openAPIV3Schema":{"type":"object","properties":{"apiVersion":{"type":"string"},"kind":{"type":"string"},"metadata":{"type":"object"}}}}}]`)
	later := schemaDocCRD(t, "laters", "Later", "Namespaced", `[{"name":"v2","served":true,"storage":true,"schema":{"openAPIV3Schema":{"type":"object"}}},{"name":"v1","served":false,"storage":false,"schema":{"openAPIV3Schema":{"type":"object"}}}]`)
	refused := schemaDocCRD(t, "rivals", "Plain", "Namespaced", schemaDocPlain)
	refused.Object["status"] = map[string]any{"conditions": []any{map[string]any{"type": "NamesAccepted", "status": "False"}, map[string]any{"type": "Established", "status": "False"}}}
	for name, crds := range map[string][]*unstructured.Unstructured{
		"a plain one": {plain}, "everything a schema can have": {rich}, "the same, namespaced": {richNS}, "no schema": {none}, "not structural": {notStructural},
		"only Kubernetes' own fields": {onlyOwn}, "several CRDs": {plain, rich, none}, "one that serves another version": {plain, later}, "one whose names are refused": {plain, refused},
	} {
		if !describesExactly(schemaDocBuild(t, crds...), schemaDocGV, schemaDocFacts(crds...)) {
			t.Errorf("RED: %s: the API server's own document is not recognised as current", name)
		}
	}
}

// The document from before a change is not current, for every change that the document shows.
// The two that it does not show leave it current, and move no answer.
func TestSchemaDocument_AnOldOneIsNotCurrent(t *testing.T) {
	base := func() *unstructured.Unstructured {
		return schemaDocCRD(t, "riches", "Rich", "Namespaced", schemaDocRich)
	}
	plain := schemaDocCRD(t, "plains", "Plain", "Namespaced", schemaDocPlain)
	version := func(u *unstructured.Unstructured) map[string]any {
		return u.Object["spec"].(map[string]any)["versions"].([]any)[0].(map[string]any)
	}
	at := func(u *unstructured.Unstructured, path ...string) map[string]any {
		m := version(u)["schema"].(map[string]any)["openAPIV3Schema"].(map[string]any)
		for _, p := range path {
			m = m["properties"].(map[string]any)[p].(map[string]any)
		}
		return m
	}
	for _, tc := range []struct {
		what    string
		do      func(u *unstructured.Unstructured)
		current bool
	}{
		{"nothing", func(*unstructured.Unstructured) {}, true},
		{"a label", func(u *unstructured.Unstructured) { u.SetLabels(map[string]string{"a": "b"}) }, true},
		{"a certificate for the conversion", func(u *unstructured.Unstructured) {
			u.Object["spec"].(map[string]any)["conversion"] = map[string]any{"strategy": "Webhook"}
		}, true},
		{"a new field", func(u *unstructured.Unstructured) {
			at(u, "spec")["properties"].(map[string]any)["new"] = map[string]any{"type": "string"}
		}, false},
		{"a field less", func(u *unstructured.Unstructured) { delete(at(u, "spec")["properties"].(map[string]any), "port") }, false},
		{"another default", func(u *unstructured.Unstructured) { at(u, "spec", "size")["default"] = int64(4) }, false},
		{"a description", func(u *unstructured.Unstructured) { at(u, "spec", "size")["description"] = "how large" }, false},
		{"a field of an item that is called kind", func(u *unstructured.Unstructured) {
			at(u, "spec", "list")["items"].(map[string]any)["properties"].(map[string]any)["kind"] = map[string]any{"type": "integer"}
		}, false},
		{"a field deep in an embedded object", func(u *unstructured.Unstructured) {
			at(u, "spec", "byName")["additionalProperties"].(map[string]any)["properties"].(map[string]any)["x"] = map[string]any{"type": "string"}
		}, false},
		{"another field is required", func(u *unstructured.Unstructured) { at(u, "spec")["required"] = []any{"color", "size"} }, false},
		{"no scale any more", func(u *unstructured.Unstructured) { delete(version(u)["subresources"].(map[string]any), "scale") }, false},
		{"another selectable field", func(u *unstructured.Unstructured) {
			version(u)["selectableFields"] = []any{map[string]any{"jsonPath": ".spec.color"}}
		}, false},
		{"another kind", func(u *unstructured.Unstructured) {
			u.Object["spec"].(map[string]any)["names"].(map[string]any)["kind"] = "Richer"
		}, false},
		{"another list kind", func(u *unstructured.Unstructured) {
			u.Object["spec"].(map[string]any)["names"].(map[string]any)["listKind"] = "RichListing"
		}, false},
		{"the version is not served any more", func(u *unstructured.Unstructured) { version(u)["served"] = false }, false},
	} {
		old, now := base(), base()
		tc.do(now)
		doc := schemaDocBuild(t, old, plain)
		if got := describesExactly(doc, schemaDocGV, schemaDocFacts(now, plain)); got != tc.current {
			t.Errorf("RED: %s: the document from before it counts as current: %v, want %v", tc.what, got, tc.current)
		}
		a, b := readInstallFact(crdGVR, old), readInstallFact(crdGVR, now)
		if got := sayTheSameInSchemas(a, b); got != tc.current {
			t.Errorf("RED: %s: a page that read the document is left alone: %v, want %v", tc.what, got, tc.current)
		}
	}
	rich := base()
	if describesExactly(schemaDocBuild(t, rich), schemaDocGV, schemaDocFacts(rich, plain)) {
		t.Error("RED: a new CRD is not in the document, and it counts as current")
	}
	if describesExactly(schemaDocBuild(t, rich, plain), schemaDocGV, schemaDocFacts(rich)) {
		t.Error("RED: the document has a type whose CRD is gone, and it counts as current")
	}
}

// What is no document, or has more or less than one, is not current.
func TestSchemaDocument_WhatCannotBeCompared(t *testing.T) {
	u := schemaDocCRD(t, "plains", "Plain", "Namespaced", schemaDocPlain)
	facts, good := schemaDocFacts(u), schemaDocBuild(t, u)
	edit := func(f func(doc map[string]any)) []byte {
		var doc map[string]any
		if err := json.Unmarshal(good, &doc); err != nil {
			t.Fatal(err)
		}
		f(doc)
		raw, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	types := func(doc map[string]any) map[string]any {
		return doc["components"].(map[string]any)["schemas"].(map[string]any)
	}
	if !describesExactly(edit(func(map[string]any) {}), schemaDocGV, facts) {
		t.Fatal("SETUP: the document itself is current")
	}
	for what, raw := range map[string][]byte{
		"no JSON": []byte("404 page not found\n"), "an empty object": []byte("{}"), "null": []byte("null"), "half of it": good[:len(good)/2],
		"a path more": edit(func(doc map[string]any) {
			doc["paths"].(map[string]any)["/apis/docs.example.com/v1/others"] = map[string]any{}
		}),
		"a path less": edit(func(doc map[string]any) {
			delete(doc["paths"].(map[string]any), "/apis/docs.example.com/v1/plains")
		}),
		"a type more":          edit(func(doc map[string]any) { types(doc)["com.example.docs.v1.Other"] = map[string]any{} }),
		"the list type is off": edit(func(doc map[string]any) { delete(types(doc), "com.example.docs.v1.PlainList") }),
		"the type is null":     edit(func(doc map[string]any) { types(doc)["com.example.docs.v1.Plain"] = nil }),
	} {
		if describesExactly(raw, schemaDocGV, facts) {
			t.Errorf("RED: %s counts as the current document", what)
		}
	}
	if describesExactly([]byte("{}"), schemaDocGV, nil) {
		t.Error("RED: a document without a type counts as the one of no CRD")
	}
	if SchemaDocumentIsCurrent(schemaDocGV, good) {
		t.Error("RED: snowplow watches nothing and calls a document current")
	}
}

// A schema is an answer of its own: its change moves it alone, and it is not moved by what
// only discovery shows.
func TestSchemaDocument_AnAnswerOfItsOwn(t *testing.T) {
	d, _ := answer1882Reset(t)
	gvr := schemaDocGV.WithResource("plains")
	d.RecordInstall(t.Context(), "page", gvr)
	d.RecordDiscovery(t.Context(), "page", gvr.Group, true)
	d.RecordSchemaDocument(t.Context(), "page", gvr.Group)
	before := schemaDocCRD(t, "plains", "Plain", "Namespaced", schemaDocPlain)
	after := schemaDocCRD(t, "plains", "Plain", "Namespaced", strings.Replace(schemaDocPlain, `"integer"`, `"string"`, 1))
	if got := installAnswerMoved(crdGVR, before.GetName(), before, after); got != schemaAnswerMoved {
		t.Errorf("RED: another schema changed the answers %b, want %b", got, schemaAnswerMoved)
	}
	accepted := before.DeepCopy()
	accepted.Object["status"].(map[string]any)["acceptedNames"].(map[string]any)["shortNames"] = []any{"pl"}
	if got := installAnswerMoved(crdGVR, before.GetName(), before, accepted); got != groupAnswerMoved {
		t.Errorf("RED: a short name changed the answers %b, want %b", got, groupAnswerMoved)
	}
	d.RecordSchemaDocument(WithInert(t.Context()), "dry", gvr.Group)
	if edges := d.EdgesUnder("dry"); len(edges) != 0 {
		t.Errorf("RED: a dry run recorded %v", edges)
	}
}
