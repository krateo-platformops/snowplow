package cache

// issue1896_discovery_answer_test.go — #1896: the discovery documents built from CRDs and
// APIServices, without a cluster. That they are the API server's own is shown against a
// real one (restactions/api/issue1896_discovery_kind_test.go); what a page sees is in
// handlers/dispatchers/issue1896_discovery_answer_test.go.

import (
	"encoding/json"
	"reflect"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// The hashes every API server prints for these two types (kubectl get --raw /api/v1).
func TestIssue1896_TheHashIsTheAPIServers(t *testing.T) {
	for in, want := range map[[3]string]string{{"", "v1", "Pod"}: "xPOwRZ+Yhw8=", {"apps", "v1", "Deployment"}: "8aSe+NMegvE="} {
		if got := storageVersionHash(in[0], in[1], in[2]); got != want {
			t.Errorf("RED #1896: the hash of %v is %q, the API server's %q", in, got, want)
		}
	}
}

func TestIssue1896_WhichPathIsAGroup(t *testing.T) {
	for path, want := range map[string]string{
		"/apis/kagent.dev": "kagent.dev", "/apis/apps": "apps", "/apis/kagent.dev?timeout=5s": "kagent.dev", "/apis/kagent.dev#x": "kagent.dev",
		"/apis": "", "/apis/": "", "/api": "", "/api/v1": "", "/apis/kagent.dev/": "", "/apis/kagent.dev/v1": "", "/apis//v1": "",
		"/apis/${.group}": "", "/apis/a%2Fb": "", "/apis/..": "", "/healthz": "", "https://example.com/apis/kagent.dev": "", "": "",
	} {
		if got, ok := ParseAPIServerDiscoveryGroup(path); got != want || ok != (want != "") {
			t.Errorf("RED #1896: %q is read as the group %q (%v), want %q", path, got, ok, want)
		}
	}
}

func api1896(group, version string, groupPriority, versionPriority int64) *installFact {
	return readInstallFact(apiServiceGVR, &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": version + "." + group},
		"spec": map[string]any{"group": group, "version": version,
			"groupPriorityMinimum": groupPriority, "versionPriority": versionPriority}}})
}

// Groups by priority, then by the name of their first APIService; versions by priority,
// then as Kubernetes orders versions. One version of a group with a high group priority
// moves the whole group.
func TestIssue1896_TheOrderOfGroupsAndVersions(t *testing.T) {
	facts := map[string]*installFact{}
	add := func(group, version string, gp, vp int64) { facts[version+"."+group] = api1896(group, version, gp, vp) }
	add("", "v1", 18000, 1) // the core group is not in /apis
	add("b.example", "v1", 1000, 100)
	add("a.example", "v1", 1000, 100)
	add("z.example", "v1alpha1", 1000, 100)
	add("z.example", "v2", 2000, 100)
	add("z.example", "v10", 1000, 100)
	add("z.example", "v1", 1000, 200)
	got := map[string][]string{}
	var order []string
	for _, g := range groupDocuments(facts) {
		order = append(order, g.Name)
		for _, v := range g.Versions {
			got[g.Name] = append(got[g.Name], v.Version)
		}
		if g.PreferredVersion != g.Versions[0] {
			t.Errorf("RED #1896: %s prefers %v, its first version is %v", g.Name, g.PreferredVersion, g.Versions[0])
		}
	}
	if want := []string{"z.example", "a.example", "b.example"}; !reflect.DeepEqual(order, want) {
		t.Errorf("RED #1896: groups %v, want %v", order, want)
	}
	if want := []string{"v1", "v10", "v2", "v1alpha1"}; !reflect.DeepEqual(got["z.example"], want) {
		t.Errorf("RED #1896: versions %v, want %v", got["z.example"], want)
	}
}

func crd1896(conds ...string) *unstructured.Unstructured {
	var cs []any
	for _, c := range conds {
		cs = append(cs, map[string]any{"type": c, "status": "True"})
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "agents.kagent.dev"},
		"spec": map[string]any{"group": "kagent.dev", "scope": "Namespaced", "names": map[string]any{"plural": "agents", "kind": "Agent"},
			"versions": []any{
				map[string]any{"name": "v1", "served": true, "storage": false, "subresources": map[string]any{"status": map[string]any{}, "scale": map[string]any{"specReplicasPath": ".x"}}},
				map[string]any{"name": "v2", "served": true, "storage": true},
				map[string]any{"name": "v3", "served": false, "storage": false},
			}},
		"status": map[string]any{"conditions": cs,
			"acceptedNames": map[string]any{"plural": "agents", "singular": "agent", "kind": "Agent", "shortNames": []any{"ag"}, "categories": []any{"all"}}},
	}}
}

func TestIssue1896_WhatACRDLists(t *testing.T) {
	d := crdDiscoveryFact(crd1896("NamesAccepted", "Established"))
	raw, _ := json.Marshal(d.resources)
	hash := storageVersionHash("kagent.dev", "v2", "Agent")
	all := `"verbs":["delete","deletecollection","get","list","patch","create","update","watch"]`
	object := `{"name":"agents","singularName":"agent","namespaced":true,"kind":"Agent",` + all + `,"shortNames":["ag"],"categories":["all"],"storageVersionHash":"` + hash + `"}`
	sub := `"verbs":["get","patch","update"]}`
	want := `{"v1":[` + object +
		`,{"name":"agents/status","singularName":"","namespaced":true,"kind":"Agent",` + sub +
		`,{"name":"agents/scale","singularName":"","namespaced":true,"group":"autoscaling","version":"v1","kind":"Scale",` + sub +
		`],"v2":[` + object + `]}`
	if string(raw) != want {
		t.Errorf("RED #1896: the CRD lists\n%s\nwant\n%s", raw, want)
	}
	if d := crdDiscoveryFact(crd1896("NamesAccepted")); d.resources != nil {
		t.Error("RED #1896: a CRD that is not Established is not in discovery")
	}
	going := crdDiscoveryFact(crd1896("NamesAccepted", "Established", "Terminating"))
	if want := (metav1.Verbs{"delete", "deletecollection", "get", "list", "watch"}); !reflect.DeepEqual(going.resources["v2"][0].Verbs, want) {
		t.Errorf("RED #1896: a CRD that is being deleted lists the verbs %v, want %v", going.resources["v2"][0].Verbs, want)
	}
}

// The verdict for the group's documents and the one for the type are two: a change of one
// does not count for the other.
func TestIssue1896_TwoAnswersOnOneObject(t *testing.T) {
	d, crd := answer1882Reset(t)
	d.RecordInstall(t.Context(), "page", answer1882Type)
	d.RecordDiscovery(t.Context(), "page", answer1882Type.Group, true)
	d.RecordSchemaDocument(t.Context(), "page", answer1882Type.Group)
	base := crd1896("NamesAccepted", "Established")
	edit := func(f func(o map[string]any)) *unstructured.Unstructured {
		u := base.DeepCopy()
		f(u.Object)
		return u
	}
	for _, tc := range []struct {
		what  string
		after any
		want  installChange
	}{
		{"a label", edit(func(o map[string]any) { o["metadata"].(map[string]any)["labels"] = map[string]any{"a": "b"} }), 0},
		{"a short name", edit(func(o map[string]any) {
			o["status"].(map[string]any)["acceptedNames"].(map[string]any)["shortNames"] = []any{"ag", "agt"}
		}), groupAnswerMoved},
		{"another version is served", edit(func(o map[string]any) {
			o["spec"].(map[string]any)["versions"].([]any)[2].(map[string]any)["served"] = true
		}), allAnswersMoved},
		{"a delete", nil, allAnswersMoved},
	} {
		if got := installAnswerMoved(crdGVR, crd, base, tc.after); got != tc.want {
			t.Errorf("RED #1896: %s changed the answers %b, want %b", tc.what, got, tc.want)
		}
	}
}
