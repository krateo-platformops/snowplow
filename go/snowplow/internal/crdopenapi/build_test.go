//go:build !js

package crdopenapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

func crdOf(plural, kind string, fields int) []byte {
	props := map[string]any{}
	for i := range fields {
		props[fmt.Sprintf("%sField%d", plural, i)] = map[string]any{"type": "string", "description": strings.Repeat("what it is for ", 5), "default": "x"}
	}
	raw, _ := json.Marshal(map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition", "metadata": map[string]any{"name": plural + ".example.com"},
		"spec": map[string]any{"group": "example.com", "scope": "Namespaced",
			"names": map[string]any{"plural": plural, "singular": strings.ToLower(kind), "kind": kind, "listKind": kind + "List"},
			"versions": []any{map[string]any{"name": "v1", "served": true, "storage": true,
				"subresources": map[string]any{"status": map[string]any{}},
				"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "properties": map[string]any{
					"spec": map[string]any{"type": "object", "properties": props}}}}}}}})
	return raw
}

// What a page looks for: the schema of a kind, found by its group, version and kind.
func TestCRDOpenAPI_TheDocumentHasTheSchemasAndThePaths(t *testing.T) {
	raw, err := Document([][]byte{crdOf("gadgets", "Gadget", 2), crdOf("widgets", "Widget", 1)}, "v1")
	if err != nil {
		t.Fatalf("RED: %v", err)
	}
	var doc struct {
		OpenAPI    string         `json:"openapi"`
		Paths      map[string]any `json:"paths"`
		Components struct {
			Schemas map[string]struct {
				Properties map[string]struct {
					Properties map[string]any `json:"properties"`
				} `json:"properties"`
				GVK []map[string]string `json:"x-kubernetes-group-version-kind"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("RED: no JSON: %v", err)
	}
	for kind, fields := range map[string]int{"Gadget": 2, "Widget": 1} {
		s := doc.Components.Schemas["com.example.v1."+kind]
		if len(s.Properties["spec"].Properties) != fields || len(s.GVK) != 1 || s.GVK[0]["kind"] != kind || s.GVK[0]["group"] != "example.com" || s.GVK[0]["version"] != "v1" {
			t.Errorf("RED: %s: %d fields of %d, kinds %v", kind, len(s.Properties["spec"].Properties), fields, s.GVK)
		}
	}
	for _, p := range []string{"/apis/example.com/v1/gadgets", "/apis/example.com/v1/namespaces/{namespace}/gadgets/{name}/status", "/apis/example.com/v1/namespaces/{namespace}/widgets"} {
		if doc.Paths[p] == nil {
			t.Errorf("RED: the document has no %s", p)
		}
	}
	if doc.OpenAPI == "" {
		t.Error("RED: the document does not say which OpenAPI it is")
	}
}

// Requests build at the same time, and the builder keeps things of its own.
func TestCRDOpenAPI_ManyAtOnce(t *testing.T) {
	a, b := [][]byte{crdOf("gadgets", "Gadget", 5)}, [][]byte{crdOf("widgets", "Widget", 7)}
	wantA, errA := Document(a, "v1")
	wantB, errB := Document(b, "v1")
	if errA != nil || errB != nil {
		t.Fatal(errA, errB)
	}
	var wg sync.WaitGroup
	for i := range 16 {
		in, want := a, wantA
		if i%2 == 1 {
			in, want = b, wantB
		}
		wg.Go(func() {
			if got, err := Document(in, "v1"); err != nil || !bytes.Equal(got, want) {
				t.Errorf("RED: built at the same time it is another document (%v)", err)
			}
		})
	}
	wg.Wait()
}

// No verdict: what one costs, for the log of a run.
func TestCRDOpenAPI_WhatItCosts(t *testing.T) {
	for _, c := range []struct{ crds, fields int }{{1, 20}, {1, 500}, {50, 50}} {
		var in [][]byte
		size := 0
		for i := range c.crds {
			in = append(in, crdOf(fmt.Sprintf("things%d", i), fmt.Sprintf("Thing%d", i), c.fields))
			size += len(in[i])
		}
		began := time.Now()
		raw, err := Document(in, "v1")
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("RUN openapi cost: %d CRDs of %d fields (%d KiB): %d KiB in %s", c.crds, c.fields, size>>10, len(raw)>>10, time.Since(began).Round(100*time.Microsecond))
	}
}
