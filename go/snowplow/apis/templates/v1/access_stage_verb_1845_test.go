// access_stage_verb_1845_test.go — #1845: the CRD refuses an HTTP `verb` on an
// access stage.
//
// The stage sends no request, so the verb means nothing there, but a write verb
// left behind (a converted `verb: POST` access review) made the whole RESTAction
// count as one that writes: answered, never cached, no error. The rule says so
// at admission. As in access_stage_cel_test.go the committed CRD runs through
// the apiserver's own code:
//
//	refusal    any verb beside access, whatever its value;
//	ratcheting an object stored before the rule keeps accepting updates that
//	           leave spec.api alone, and only those;
//	the CRD    the apiserver's CRD validation accepts it, the CEL cost estimate
//	           included, and the copy the snowplow-crds chart ships is the same.

package v1

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextensionsinstall "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/install"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsvalidation "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/validation"
	schemacel "k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel/model"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	celcommon "k8s.io/apiserver/pkg/cel/common"
	"sigs.k8s.io/yaml"
)

const accessVerbRefusal = "an access stage sends no request, so it takes no verb"

var (
	committedCRD = filepath.Join("..", "..", "..", "crds", "templates.krateo.io_restactions.yaml")
	chartCRD     = filepath.Join("..", "..", "..", "..", "..", "helm", "snowplow-crds", "templates", "templates.krateo.io_restactions.yaml")
)

func accessStep1845(verb ...string) map[string]any {
	step := map[string]any{"access": map[string]any{"verb": "create", "group": "core.krateo.io", "resource": "compositiondefinitions"}}
	for _, v := range verb {
		step["verb"] = v
	}
	return step
}

func TestIssue1845_AccessStageRefusesAnHTTPVerb(t *testing.T) {
	// GET and "" are refused like POST: no value of it means anything here.
	for _, verb := range []string{"POST", "GET", ""} {
		got := validateCEL(t, accessRA(accessStep1845(verb)))
		if !strings.Contains(got, accessVerbRefusal) || !strings.Contains(got, "access.verb") {
			t.Errorf("verb %q beside access must be refused with a message that names access.verb, got:\n%q", verb, got)
		}
	}
	// CONTROLS: each of the two alone is admitted.
	if got := validateCEL(t, accessRA(accessStep1845())); got != "" {
		t.Errorf("CONTROL: an access stage without a verb must be admitted, got:\n%s", got)
	}
	if got := validateCEL(t, accessRA(map[string]any{"path": "/api/v1/pods", "verb": "POST"})); got != "" {
		t.Errorf("CONTROL: a verb on a stage that sends a request must be admitted, got:\n%s", got)
	}
}

// The portal's blueprints-list-state as it is to be rewritten is admitted.
func TestIssue1845_ThePortalsRewrittenRESTActionIsAdmitted(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "internal", "handlers", "dispatchers", "testdata",
		"portal_blueprints_list_state_access", "blueprints_list_state.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	doc, _, found := bytes.Cut(raw, []byte("\n---\n"))
	obj := map[string]any{}
	if err := yaml.Unmarshal(doc, &obj); err != nil || !found || obj["kind"] != "RESTAction" {
		t.Fatalf("SETUP: the fixture's first document must be the RESTAction: kind=%v err=%v", obj["kind"], err)
	}
	if got := validateCEL(t, obj); got != "" {
		t.Errorf("the portal's RESTAction was refused:\n%s", got)
	}
}

// updateCEL is the CEL half of the apiserver's update validation
// (customresource/strategy.go ValidateUpdate), with ratcheting (GA and locked on
// since Kubernetes 1.33, on by default since 1.30) or without it (before 1.30).
func updateCEL(t *testing.T, old, updated map[string]any, ratcheting bool) string {
	t.Helper()
	validator, structural := loadRESTActionCELValidator(t)
	var opts []schemacel.Option
	if ratcheting {
		opts = append(opts, schemacel.WithRatcheting(
			celcommon.NewCorrelatedObject(updated, old, &model.Structural{Structural: structural})))
	}
	errs, _ := validator.Validate(context.Background(), field.NewPath(""), structural, updated, old, celCostBudget, opts...)
	msgs := make([]string, 0, len(errs))
	for _, e := range errs {
		msgs = append(msgs, e.Error())
	}
	return strings.Join(msgs, "\n")
}

func TestIssue1845_AnObjectStoredBeforeTheRuleKeepsAcceptingOtherUpdates(t *testing.T) {
	stage := func(o map[string]any) map[string]any {
		return o["spec"].(map[string]any)["api"].([]any)[0].(map[string]any)
	}
	for _, c := range []struct {
		what     string
		edit     func(map[string]any)
		admitted bool
	}{
		{"nothing changes", func(map[string]any) {}, true},
		{"a label is added", func(o map[string]any) {
			o["metadata"].(map[string]any)["labels"] = map[string]any{"team": "a"}
		}, true},
		{"spec.filter is added", func(o map[string]any) {
			o["spec"].(map[string]any)["filter"] = ".perm"
		}, true},
		{"the verb is removed", func(o map[string]any) { delete(stage(o), "verb") }, true},
		// spec.api is one atomic list: an edit anywhere in it is judged whole.
		{"the stage is edited and keeps the verb", func(o map[string]any) { stage(o)["errorKey"] = "permError" }, false},
		{"another stage is added", func(o map[string]any) {
			spec := o["spec"].(map[string]any)
			spec["api"] = append(spec["api"].([]any), map[string]any{"name": "pods", "path": "/api/v1/pods"})
		}, false},
	} {
		t.Run(c.what, func(t *testing.T) {
			old, updated := accessRA(accessStep1845("POST")), accessRA(accessStep1845("POST"))
			c.edit(updated)
			got := updateCEL(t, old, updated, true)
			if c.admitted && got != "" {
				t.Errorf("the update must be admitted, got:\n%s", got)
			}
			if !c.admitted && !strings.Contains(got, accessVerbRefusal) {
				t.Errorf("the update must be refused by the verb rule, got:\n%q", got)
			}
		})
	}
	// Without ratcheting even a label is refused until the verb goes: what
	// admits the updates above is ratcheting, not a rule that never fires.
	old, updated := accessRA(accessStep1845("POST")), accessRA(accessStep1845("POST"))
	updated["metadata"].(map[string]any)["labels"] = map[string]any{"team": "a"}
	if got := updateCEL(t, old, updated, false); !strings.Contains(got, accessVerbRefusal) {
		t.Errorf("CONTROL: without ratcheting the update must be refused, got:\n%q", got)
	}
}

// crdErrors is what the apiserver's CRD create validation says about crd.
func crdErrors(t *testing.T, crd *apiextensionsv1.CustomResourceDefinition) string {
	t.Helper()
	scheme := runtime.NewScheme()
	apiextensionsinstall.Install(scheme)
	scheme.Default(crd)
	var internal apiextensions.CustomResourceDefinition
	if err := scheme.Convert(crd, &internal, nil); err != nil {
		t.Fatal(err)
	}
	// As the create strategy's PrepareForCreate.
	for _, v := range internal.Spec.Versions {
		if v.Storage {
			internal.Status.StoredVersions = []string{v.Name}
		}
	}
	errs := apiextensionsvalidation.ValidateCustomResourceDefinition(context.Background(), &internal)
	if len(errs) == 0 {
		return ""
	}
	return errs.ToAggregate().Error()
}

func TestIssue1845_TheCRDIsAcceptedAndTheChartShipsIt(t *testing.T) {
	committed, err := os.ReadFile(committedCRD)
	if err != nil {
		t.Fatal(err)
	}
	shipped, err := os.ReadFile(chartCRD)
	if err != nil {
		t.Fatal(err)
	}
	// The generator writes crds/ only, and the CI drift guard compares what the
	// generator writes: nothing else notices a chart copy left behind.
	if !bytes.Equal(committed, shipped) {
		t.Errorf("helm/snowplow-crds ships another CRD than go/snowplow/crds: copy %s to %s", committedCRD, chartCRD)
	}
	load := func() *apiextensionsv1.CustomResourceDefinition {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := yaml.Unmarshal(shipped, crd); err != nil {
			t.Fatal(err)
		}
		return crd
	}
	if got := crdErrors(t, load()); got != "" {
		t.Errorf("the apiserver would refuse the CRD:\n%s", got)
	}

	// CONTROL: a rule over budget at the same place is refused for its cost, so
	// the acceptance above covers the cost estimate.
	costly := load()
	spec := costly.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
	items := spec.Properties["api"].Items.Schema
	items.XValidations = append(items.XValidations, apiextensionsv1.ValidationRule{
		Rule: "!has(self.headers) || self.headers.all(a, self.headers.all(b, a.contains(b)))", Message: "costly"})
	if got := crdErrors(t, costly); !strings.Contains(got, "estimated rule cost") {
		t.Errorf("CONTROL: an over-budget rule must be refused for its cost, got:\n%q", got)
	}
}
