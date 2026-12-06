//go:build js && wasm

package fakeapiserver

// #1759: the `snowplow.read` line. Its contract is exact: the eleven keys below and no other, every
// value a string but callStatus (a number), one line per edge, and nothing at all for a call that
// read nothing. The strings are spelt as the request lines spell them: group "" for the core group,
// the plural resource, namespace "" for a cluster-scoped read, name "*" for a list.

import (
	"reflect"
	"testing"
)

func readLines(h *harness) []map[string]any {
	var out []map[string]any
	for _, l := range h.log() {
		if l["event"] == "snowplow.read" {
			out = append(out, l)
		}
	}
	return out
}

func TestObserveRead_OneFlatLinePerEdgeWithExactlyTheContractKeys(t *testing.T) {
	h, _ := servedHarness(t)
	call := ReadCall{Group: "widgets.templates.krateo.io", Resource: "buttons", Namespace: "krateo-system", Name: "b1", Status: 404}
	h.s.ObserveRead(call, []ReadEdge{
		{Group: "", Version: "v1", Resource: "namespaces", Namespace: "", Name: "team-a"}, // core group, cluster-scoped
		{Group: "composition.krateo.io", Version: "v1", Resource: "things", Namespace: "team-a", Name: "*"},
	})
	got := readLines(h)
	if len(got) != 2 {
		t.Fatalf("%d lines for 2 edges: %v", len(got), got)
	}
	want := []map[string]any{
		{"event": "snowplow.read", "group": "", "version": "v1", "resource": "namespaces", "namespace": "", "name": "team-a",
			"callGroup": "widgets.templates.krateo.io", "callResource": "buttons", "callNamespace": "krateo-system", "callName": "b1", "callStatus": 404},
		{"event": "snowplow.read", "group": "composition.krateo.io", "version": "v1", "resource": "things", "namespace": "team-a", "name": "*",
			"callGroup": "widgets.templates.krateo.io", "callResource": "buttons", "callNamespace": "krateo-system", "callName": "b1", "callStatus": 404},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("lines\n got %v\nwant %v", got, want)
	}
	for _, l := range got {
		if len(l) != len(readEventKeys) {
			t.Fatalf("a line with %d keys, the contract has %d: %v", len(l), len(readEventKeys), l)
		}
		for _, k := range readEventKeys {
			v, ok := l[k]
			if !ok {
				t.Fatalf("a line without %q: %v", k, l)
			}
			if _, isInt := v.(int); isInt != (k == "callStatus") {
				t.Fatalf("%q has type %T", k, v)
			}
		}
	}
	if bad := lineShapeErrors(got); len(bad) != 0 {
		t.Fatalf("the request-log shape check refuses it: %v", bad)
	}
}

func TestObserveRead_NoEdgesNoLine(t *testing.T) {
	h, _ := servedHarness(t)
	h.s.ObserveRead(ReadCall{Name: "x", Status: 200}, nil)
	if got := readLines(h); len(got) != 0 {
		t.Fatalf("a call with no edges wrote %v", got)
	}
}
