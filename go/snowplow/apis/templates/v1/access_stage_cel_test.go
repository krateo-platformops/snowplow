// access_stage_cel_test.go — #1730: the access stage kind in the committed CRD.
//
// Drives the apiserver's own CEL validator over whole RESTAction objects (as
// uaf_verb_cel_test.go does) so the schema AND the mutual-exclusion rule are
// exercised, not grepped.

package v1

import (
	"strings"
	"testing"
)

func accessRA(step map[string]any) map[string]any {
	step["name"] = "perm"
	return map[string]any{
		"apiVersion": "templates.krateo.io/v1",
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": "access-probe", "namespace": "krateo-system"},
		"spec":       map[string]any{"api": []any{step}},
	}
}

func TestIssue1730_AccessStage_AdmittedAlone(t *testing.T) {
	for name, access := range map[string]map[string]any{
		"minimal":   {"verb": "list", "resource": "compositions"},
		"namespace": {"verb": "get", "group": "composition.krateo.io", "resource": "x", "namespace": "ns", "name": "n"},
		"templated": {"verb": "${ . }", "resource": "${ .r }", "namespace": "${ .ns }"},
		"wildcard":  {"verb": "*", "group": "*", "resource": "*"},
	} {
		if got := validateCEL(t, accessRA(map[string]any{"access": access})); got != "" {
			t.Errorf("%s: a lone access stage must be admitted, rejected with:\n%s", name, got)
		}
	}
}

func TestIssue1730_AccessStage_MutuallyExclusiveWithCallFields(t *testing.T) {
	access := map[string]any{"verb": "list", "resource": "compositions"}
	for name, extra := range map[string]map[string]any{
		"path":             {"path": "/api/v1/pods"},
		"endpointRef":      {"endpointRef": map[string]any{"name": "e", "namespace": "n"}},
		"payload":          {"payload": "{}"},
		"userAccessFilter": {"userAccessFilter": map[string]any{"verb": "get", "resource": "pods", "namespaceFrom": ".metadata.namespace"}},
	} {
		step := map[string]any{"access": access}
		for k, v := range extra {
			step[k] = v
		}
		got := validateCEL(t, accessRA(step))
		if !strings.Contains(got, "access is a stage kind of its own") {
			t.Errorf("access + %s must be rejected by the exclusion rule, got:\n%q", name, got)
		}
	}
	// CONTROL: the same extras WITHOUT access are admitted (the rule only bites on access).
	if got := validateCEL(t, accessRA(map[string]any{"path": "/api/v1/pods"})); got != "" {
		t.Errorf("CONTROL: a plain path stage must be admitted, got:\n%s", got)
	}
}

func TestIssue1730_AccessStage_SchemaRequiresVerbAndResource(t *testing.T) {
	// The CEL validator does not run structural checks (required, minLength), so
	// read them off the committed schema: the apiserver enforces them at admission.
	_, structural := loadRESTActionCELValidator(t)
	api := structural.Properties["spec"].Properties["api"].Items
	access, ok := api.Properties["access"]
	if !ok {
		t.Fatal("the committed CRD carries no api[].access")
	}
	for _, f := range []string{"verb", "resource"} {
		if access.Properties[f].ValueValidation == nil || access.Properties[f].ValueValidation.MinLength == nil ||
			*access.Properties[f].ValueValidation.MinLength < 1 {
			t.Errorf("access.%s must have minLength >= 1", f)
		}
	}
}

func TestIssue1730_HasAccessStage(t *testing.T) {
	var nilRA *RESTAction
	if nilRA.HasAccessStage() {
		t.Fatal("nil receiver must be false")
	}
	ra := &RESTAction{Spec: RESTActionSpec{API: []*API{nil, {Name: "a", Path: "/x"}}}}
	if ra.HasAccessStage() {
		t.Fatal("a RESTAction with no access stage must be false")
	}
	ra.Spec.API = append(ra.Spec.API, &API{Name: "p", Access: &AccessSpec{Verb: "get", Resource: "pods"}})
	if !ra.HasAccessStage() {
		t.Fatal("a RESTAction with an access stage must be true")
	}
}
