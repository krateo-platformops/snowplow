package dispatchers

// seed_line_stage_1684_test.go: what the prewarm's seed lines say about a
// failure. An API server's answer, and the schema check's text, are a digest on
// the line, so the step that failed has a field of its own.

import (
	"context"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	crdschema "github.com/krateo-platformops/snowplow/internal/resolvers/crds/schema"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/workorigin"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

func oneSeedTarget(schema.GroupVersionResource, string) []cache.PrewarmTarget { return makeTargets(1) }

func TestSeedLines_NameTheFailedStepAndTheOrigin(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	const denied, failed, notServed = "prewarm.engine.seed.expected_deny", "prewarm.engine.seed.operational_failure", "prewarm.engine.seed.not_served"
	for _, c := range []struct {
		name, line, stage, apiRef string
		err                       error
	}{
		{"deny in the apiRef", denied, "apiref", "ns/ra-1", &cache.ResolveStageError{Stage: cache.ResolveStageApiRef, Prefix: "resolve apiRef", APIRef: "ns/ra-1", Err: deny403()}},
		{"deny outside the steps", denied, "none", "", deny403()},
		{"failure in the schema check", failed, "validate", "", cache.WrapResolveStage(cache.ResolveStageValidate, "validate status", opErr())},
		{"failure outside the steps", failed, "none", "", opErr()},
		{"type not served, in the apiRef", notServed, "apiref", "ns/ra-1", &cache.ResolveStageError{Stage: cache.ResolveStageApiRef, Prefix: "resolve apiRef", APIRef: "ns/ra-1", Err: &dynamic.NotServedError{GVR: engineSeedWidgetGVR}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			drainSingletonPending()
			// An engine of its own: not_served is logged once per unit and
			// discovery epoch of an engine, so a repeated run would find no line.
			e := newTestEngine()
			t.Cleanup(e.queue.ShutDown)
			ctx := withBootConvergenceState(workorigin.Stamp(context.Background(), workorigin.PrewarmReseed), newBootConvergenceState(e))
			res := runSeedScopeYieldingCtx(t, ctx,
				[]navWidgetEntry{makeWidgetEntry("ns", "w0")}, oneSeedTarget,
				func(context.Context, navWidgetEntry, string, seedScopeMode) error { return c.err })
			rec := findLogRecord(t, res.logText, c.line)
			if rec == nil {
				t.Fatalf("no %s line:\n%s", c.line, res.logText)
			}
			if rec["stage"] != c.stage {
				t.Errorf("RED: stage %v, want %q", rec["stage"], c.stage)
			}
			if rec["apiref"] != c.apiRef {
				t.Errorf("RED: apiref %v, want the RESTAction of the failed step, %q", rec["apiref"], c.apiRef)
			}
			if rec["work_origin"] != workorigin.PrewarmReseed {
				t.Errorf("RED: work_origin %v, want the one of the pass, %q", rec["work_origin"], workorigin.PrewarmReseed)
			}
		})
	}
}

// The log guard's allow-list trusts the schema check, whose text quotes a value
// of the widget. This is why it may: the REAL check refuses a value against the
// CRD, the REAL widget resolve makes a 400 Status of it, and the line gets the
// Status' digest.
func TestSeedLine_NamesTheStepAndNotTheQuotedValue(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	drainSingletonPending()
	const value = "zz-person-a"

	cache.ResetProcessSARestConfigForTest()
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	crdschema.InvalidateCRDSchemaMemo()
	t.Cleanup(crdschema.InvalidateCRDSchemaMemo)
	t.Cleanup(widgets.SetResolveApiRefForTest(func(context.Context, widgets.ResolveOptions) (map[string]any, error) {
		return map[string]any{}, nil
	}))

	k := f608Kinds[0]
	crd := f608CRD(k)
	version := crd["spec"].(map[string]any)["versions"].([]any)[0].(map[string]any)
	if err := unstructured.SetNestedStringSlice(version, []string{"open", "closed"}, "schema", "openAPIV3Schema",
		"properties", "spec", "properties", "widgetData", "properties", "title", "enum"); err != nil {
		t.Fatal(err)
	}
	srv := newF608APIServer(t)
	srv.mu.Lock()
	srv.objects["/apis/apiextensions.k8s.io/v1/customresourcedefinitions/"+k.crdName()] = crd
	srv.mu.Unlock()

	widget := f608Widget(k, "w0")
	widget["spec"].(map[string]any)["widgetData"].(map[string]any)["title"] = value
	ctx := w1795Ctx(t, "")
	var resolveErr error
	res := runSeedScopeYielding(t, []navWidgetEntry{makeWidgetEntry("ns", "w0")}, oneSeedTarget,
		func(context.Context, navWidgetEntry, string, seedScopeMode) error {
			_, resolveErr = widgets.Resolve(ctx, widgets.ResolveOptions{
				In: &unstructured.Unstructured{Object: widget}, RC: &rest.Config{Host: srv.URL}, PerPage: -1, Page: -1})
			return resolveErr
		})

	if !apierrors.IsBadRequest(resolveErr) || !strings.Contains(resolveErr.Error(), value) {
		t.Fatalf("SETUP: the schema check must refuse the value and quote it (400: %v)", apierrors.IsBadRequest(resolveErr))
	}
	rec := findLogRecord(t, res.logText, "prewarm.engine.seed.operational_failure")
	if rec == nil {
		t.Fatal("no operational_failure line")
	}
	if e, _ := rec["err"].(map[string]any); rec["stage"] != "validate" || e["status"] != float64(400) || e["msg_sha256"] == nil {
		t.Errorf("RED: want stage validate and a 400 with a digest, got stage %v and the keys of err %v", rec["stage"], e)
	}
	if strings.Contains(res.logText, value) {
		t.Error("RED: a line quotes the widget's value")
	}
}
