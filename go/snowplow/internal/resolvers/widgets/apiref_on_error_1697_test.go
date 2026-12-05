package widgets

// apiref_on_error_1697_test.go — #1697: krateo.io/api-ref-on-error: template.
// An opted-in widget whose apiRef fails renders its widgetDataTemplate from a
// fixed-class stand-in, sets no status.error, carries no upstream text, and its
// body is declined by the Put-gate so the next resolve retries the real apiRef.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"slices"
	"testing"

	"github.com/itchyny/gojq"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const canary1697 = "CANARY-1697-alice@corp.example-system:serviceaccount:krateo-system:snowplow"

// onErrorWidget1697 is a widget whose template has a "not available" branch.
func onErrorWidget1697(annotated bool) *unstructured.Unstructured {
	w := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "widgets.templates.krateo.io/v1beta1",
		"kind":       "Button",
		"metadata":   map[string]any{"name": "w", "namespace": "demo-system"},
		"spec": map[string]any{
			"widgetData": map[string]any{"label": "static", "reason": "static", "status": -1},
			"widgetDataTemplate": []any{
				map[string]any{"forPath": "label", "expression": `${ if .available == false then "unavailable" else "real:" + (.value // "") end }`},
				map[string]any{"forPath": "reason", "expression": `${ .reason // "none" }`},
				map[string]any{"forPath": "status", "expression": `${ .status // 0 }`},
				map[string]any{"forPath": "hasAvailable", "expression": `${ has("available") }`},
			},
		},
	}}
	if annotated {
		w.SetAnnotations(map[string]string{ApiRefOnErrorAnnotation: ApiRefOnErrorTemplate})
	}
	return w
}

func jqCompileErr1697(t *testing.T) error {
	t.Helper()
	_, perr := gojq.Parse(".a | (")
	require.Error(t, perr)
	return fmt.Errorf("unable to resolve filter: %w",
		fmt.Errorf("unable to compile jq query %q: %w", canary1697+" | (", perr))
}

func status1697(code int) error {
	return apierrors.NewGenericServerResponse(code, "get", schema.GroupResource{Group: "templates.krateo.io", Resource: "restactions"},
		"ra", canary1697, 0, false)
}

type sinks1697 struct {
	ctx       context.Context
	stage     *cache.StageErrorSink
	forbidden *cache.PerIdentityForbiddenSink
}

func (s sinks1697) verdict() cache.PutVerdict {
	return cache.PutGateVerdict(cache.PutGateSinksFromContext(s.ctx), "widgets")
}

func newSinks1697(t *testing.T) sinks1697 {
	t.Helper()
	ctx, stage := cache.WithStageErrorSink(hermeticCtx(t))
	ctx, forbidden := cache.WithPerIdentityForbiddenSink(ctx)
	ctx, _ = cache.WithExternalTouchedSink(ctx)
	return sinks1697{ctx: ctx, stage: stage, forbidden: forbidden}
}

func TestApiRefOnError1697_TemplateRunsWithFixedClassMarker(t *testing.T) {
	cases := []struct {
		name   string
		err    func(t *testing.T) error
		reason string
		status int
	}{
		{"jq compile error", jqCompileErr1697, ApiRefFailureJQCompile, 0},
		{"500", func(*testing.T) error { return status1697(http.StatusInternalServerError) }, ApiRefFailureUpstream5xx, 500},
		{"timeout (deadline)", func(*testing.T) error { return fmt.Errorf("%s: %w", canary1697, context.DeadlineExceeded) }, ApiRefFailureTimeout, 0},
		{"timeout (504)", func(*testing.T) error { return status1697(http.StatusGatewayTimeout) }, ApiRefFailureTimeout, 504},
		{"403", func(*testing.T) error { return status1697(http.StatusForbidden) }, ApiRefFailureForbidden, 403},
		{"404", func(*testing.T) error { return status1697(http.StatusNotFound) }, ApiRefFailureNotFound, 404},
		{"other status", func(*testing.T) error { return status1697(http.StatusTooManyRequests) }, ApiRefFailureUnavailable, 429},
		{"unclassified", func(*testing.T) error { return errors.New(canary1697) }, ApiRefFailureUnavailable, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			stubApiRef(t, nil, c.err(t))
			stubValidate(t, nil)
			s := newSinks1697(t)

			w := onErrorWidget1697(true)
			_, err := Resolve(s.ctx, ResolveOptions{In: w})
			require.NoError(t, err, "an opted-in widget does not fail on its apiRef")

			_, has, _ := unstructured.NestedString(w.Object, "status", "error")
			assert.False(t, has, "no status.error")
			wd, ok, _ := unstructured.NestedMap(w.Object, "status", "widgetData")
			require.True(t, ok)
			assert.Equal(t, "unavailable", wd["label"], "the template saw available:false")
			assert.Equal(t, c.reason, wd["reason"])
			assert.EqualValues(t, c.status, wd["status"])
			assert.True(t, slices.Contains(ApiRefFailureClasses, wd["reason"].(string)), "reason is from the fixed set")

			body, _ := json.Marshal(w.Object)
			assert.NotContains(t, string(body), "CANARY-1697", "no upstream text in the response body")
			assert.NotContains(t, string(body), "corp.example")

			// The body is declined by the Put-gate, as a transient decline.
			v := s.verdict()
			assert.False(t, v.Store(), "a body rendered from the marker is never stored")
			assert.False(t, v.Permanent(), "transient: the next resolve retries")
			assert.Equal(t, cache.PutReasonStageError, v.Reason())
		})
	}
}

// A 403 is recorded on the forbidden sink too, and a stage error that is only a
// per-identity forbidden is a denial-only STORE. The stand-in must not ride it.
func TestApiRefOnError1697_ForbiddenMarkerIsNotADenialOnlyStore(t *testing.T) {
	stubApiRef(t, nil, status1697(http.StatusForbidden))
	stubValidate(t, nil)
	s := newSinks1697(t)
	s.forbidden.BumpStage() // the apiRef denial recorded there: the marker bump alone makes 1 == 1

	_, err := Resolve(s.ctx, ResolveOptions{In: onErrorWidget1697(true)})
	require.NoError(t, err)
	v := s.verdict()
	assert.False(t, v.Store())
	assert.False(t, v.DenialOnly())
}

func TestApiRefOnError1697_NoAnnotationIsUnchanged(t *testing.T) {
	for _, mut := range []func(*unstructured.Unstructured){
		func(*unstructured.Unstructured) {},
		func(w *unstructured.Unstructured) {
			w.SetAnnotations(map[string]string{ApiRefOnErrorAnnotation: "Template"})
		},
		func(w *unstructured.Unstructured) {
			w.SetAnnotations(map[string]string{ApiRefOnErrorAnnotation: "true"})
		},
	} {
		sentinel := status1697(http.StatusInternalServerError)
		stubApiRef(t, nil, sentinel)
		stubValidate(t, nil)
		s := newSinks1697(t)
		w := onErrorWidget1697(false)
		mut(w)

		_, err := Resolve(s.ctx, ResolveOptions{In: w})
		require.Error(t, err)
		assert.ErrorIs(t, err, sentinel)
		se, has, _ := unstructured.NestedString(w.Object, "status", "error")
		assert.True(t, has, "status.error is set")
		assert.Equal(t, sentinel.Error(), se)
		_, wdSet, _ := unstructured.NestedMap(w.Object, "status", "widgetData")
		assert.False(t, wdSet, "the template did not run")
		assert.Zero(t, s.stage.Count(), "no degraded bump without the annotation")
	}
}

func TestApiRefOnError1697_CallerErrorsAreNotCovered(t *testing.T) {
	stubApiRef(t, nil, context.Canceled)
	stubValidate(t, nil)
	_, err := Resolve(newSinks1697(t).ctx, ResolveOptions{In: onErrorWidget1697(true)})
	require.ErrorIs(t, err, context.Canceled, "a cancelled requester is not an apiRef failure")
}

// After the apiRef recovers the next resolve serves real data, is storable, and
// the success body has no `available` key.
func TestApiRefOnError1697_RecoveryServesRealDataAndIsStorable(t *testing.T) {
	stubValidate(t, nil)
	fail := true
	orig := resolveApiRefFn
	resolveApiRefFn = func(_ context.Context, _ ResolveOptions) (map[string]any, error) {
		if fail {
			return nil, status1697(http.StatusInternalServerError)
		}
		return map[string]any{"value": "v1"}, nil
	}
	t.Cleanup(func() { resolveApiRefFn = orig })

	// Request 1: degraded, declined.
	s1 := newSinks1697(t)
	w1 := onErrorWidget1697(true)
	_, err := Resolve(s1.ctx, ResolveOptions{In: w1})
	require.NoError(t, err)
	assert.False(t, s1.verdict().Store())

	// Request 2, apiRef recovered: real data, storable, no stale degraded state.
	fail = false
	s2 := newSinks1697(t)
	w2 := onErrorWidget1697(true)
	_, err = Resolve(s2.ctx, ResolveOptions{In: w2})
	require.NoError(t, err)
	wd, _, _ := unstructured.NestedMap(w2.Object, "status", "widgetData")
	assert.Equal(t, "real:v1", wd["label"])
	assert.Equal(t, "none", wd["reason"])
	assert.Equal(t, false, wd["hasAvailable"], "a success adds no `available` key")
	assert.True(t, s2.verdict().Store(), "a real result is storable")
}

// Mutant guard: the marker's reason never derives from an error value. The
// behavioural arm above fails a reason built from err.Error() (the canary reaches
// the body and falls outside the closed set); this arm fails the build at the
// source if the classifier or the stand-in builder calls .Error() at all.
func TestApiRefOnError1697_ReasonNeverReadsErrorText(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "apiref_on_error.go", nil, 0)
	require.NoError(t, err)
	ast.Inspect(f, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Error" {
				t.Errorf("%s: apiref_on_error.go must not read error text (reason is a fixed class)", fset.Position(call.Pos()))
			}
		}
		return true
	})
}
