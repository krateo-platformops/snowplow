package api

// issue1730_access_stage_test.go — #1730 review fixes, driven through the real
// resolver with the evaluation seam (accessUserCanFn) stubbed:
//   - an empty iterator yields dict[stage] = [] (an empty list), not unset;
//   - a field render error fails like an iterator failure (errorKey entry, stage
//     error sink, no resolve failure, dict[stage] unset);
//   - an evaluation error is a stage error, never a stored allowed:false;
//   - the stage's filter runs over the list output;
//   - the stage's templated fields are read by the needs-request-extras analysis.

import (
	"context"
	"errors"
	"reflect"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
)

func a1730Stub(t *testing.T, fn func(context.Context, rbac.UserCanOptions) (bool, error)) {
	t.Helper()
	prev := accessUserCanFn
	accessUserCanFn = fn
	t.Cleanup(func() { accessUserCanFn = prev })
}

func a1730Run(t *testing.T, items ...*templates.API) (map[string]any, *StageFailure, *cache.StageErrorSink) {
	t.Helper()
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: "tenant"}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://sar.test", Token: "tenant"}))
	ctx, sink := cache.WithStageErrorSink(ctx)
	dict, failure := ResolveWithFailure(ctx, ResolveOptions{RC: &rest.Config{Host: "https://unused.test"}, Items: items})
	return dict, failure, sink
}

func a1730Iter(name, iterator string, spec templates.AccessSpec) *templates.API {
	return &templates.API{Name: name, Access: &spec,
		DependsOn: &templates.Dependency{Name: "src", Iterator: ptr.To(iterator)}}
}

func TestIssue1730_EmptyIteratorYieldsAnEmptyList(t *testing.T) {
	a1730Stub(t, func(context.Context, rbac.UserCanOptions) (bool, error) { return true, nil })
	dict, failure, sink := a1730Run(t,
		&templates.API{Name: "src", Access: &templates.AccessSpec{Verb: "get", Resource: "pods"}},
		a1730Iter("q", `[]`, templates.AccessSpec{Verb: "${ . }", Resource: "pods"}))
	if failure != nil || sink.Count() != 0 {
		t.Fatalf("an empty iterator is not a failure: failure=%v stageErrors=%d", failure, sink.Count())
	}
	got, present := dict["q"]
	if !present {
		t.Fatalf("an empty iterator must leave dict[q] = [] (the output is always a list), but the key is unset")
	}
	if l, ok := got.([]any); !ok || len(l) != 0 {
		t.Fatalf("dict[q] = %#v, want an empty list", got)
	}
}

func TestIssue1730_RenderErrorFailsLikeAnIteratorFailure(t *testing.T) {
	called := false
	a1730Stub(t, func(context.Context, rbac.UserCanOptions) (bool, error) { called = true; return true, nil })
	for name, spec := range map[string]templates.AccessSpec{
		"jq runtime error": {Verb: `${ error("boom") }`, Resource: "pods"},
		"empty verb":       {Verb: `${ "" }`, Resource: "pods"},
	} {
		t.Run(name, func(t *testing.T) {
			spec := spec
			dict, failure, sink := a1730Run(t, &templates.API{Name: "q", Access: &spec})
			if failure != nil {
				t.Fatalf("a render error must not fail the resolve (iterator-failure outcome), got %+v", failure)
			}
			if _, set := dict["q"]; set {
				t.Fatalf("a failed stage leaves dict[q] unset, got %#v", dict["q"])
			}
			if dict["error"] == nil {
				t.Fatalf("the message must land under the errorKey")
			}
			if sink.Count() == 0 {
				t.Fatalf("the stage-error sink must be bumped so every Put declines")
			}
			if called {
				t.Fatalf("nothing is evaluated after a render error")
			}
		})
	}
}

func TestIssue1730_EvaluationErrorIsAStageErrorNotADefiniteFalse(t *testing.T) {
	a1730Stub(t, func(context.Context, rbac.UserCanOptions) (bool, error) {
		return false, errors.New("rbac snapshot unavailable")
	})
	dict, failure, sink := a1730Run(t, &templates.API{Name: "q",
		Access: &templates.AccessSpec{Verb: "list", Resource: "pods"}})
	if failure != nil {
		t.Fatalf("an evaluation error is an iterator-failure outcome, not a resolve failure: %+v", failure)
	}
	if v, set := dict["q"]; set {
		t.Fatalf("an evaluation error must NOT produce an answer (a cached allowed:false), got %#v", v)
	}
	if dict["error"] == nil || sink.Count() == 0 {
		t.Fatalf("evaluation error must surface as a stage error: error=%v sink=%d", dict["error"], sink.Count())
	}
}

func TestIssue1730_FilterAppliesToTheListOutput(t *testing.T) {
	a1730Stub(t, func(_ context.Context, o rbac.UserCanOptions) (bool, error) { return o.Verb == "list", nil })
	st := &templates.API{Name: "q", Filter: ptr.To(`.q | map(select(.allowed)) | map(.verb)`),
		Access: &templates.AccessSpec{Verb: "list", Resource: "pods"}}
	dict, failure, sink := a1730Run(t, st)
	if failure != nil || sink.Count() != 0 {
		t.Fatalf("failure=%v stageErrors=%d", failure, sink.Count())
	}
	if want := []any{"list"}; !reflect.DeepEqual(dict["q"], want) {
		t.Fatalf("filtered output = %#v, want %#v", dict["q"], want)
	}

	bad := &templates.API{Name: "q", Filter: ptr.To(`.q | nope(`),
		Access: &templates.AccessSpec{Verb: "list", Resource: "pods"}}
	dict, failure, sink = a1730Run(t, bad)
	if _, set := dict["q"]; set || sink.Count() == 0 || failure != nil {
		t.Fatalf("a failing filter fails the stage like any stage's: set=%v sink=%d failure=%v", set, sink.Count(), failure)
	}
}

func TestIssue1730_NeedsRequestExtrasReadsTheAccessFields(t *testing.T) {
	access := func(spec templates.AccessSpec) *templates.API { return &templates.API{Name: "perm", Access: &spec} }
	// A later stage's endpointRef name reads perm's output.
	later := &templates.API{Name: "use", EndpointRef: &templates.Reference{Name: `${ .perm[0].namespace }`}}
	for field, spec := range map[string]templates.AccessSpec{
		"namespace": {Verb: "get", Resource: "pods", Namespace: `${ .tenant }`},
		"verb":      {Verb: `${ .v }`, Resource: "pods"},
		"resource":  {Verb: "get", Resource: `${ .r }`},
		"group":     {Verb: "get", Resource: "pods", Group: `${ .g }`},
		"name":      {Verb: "get", Resource: "pods", Name: `${ .n }`},
	} {
		if !NeedsRequestExtras([]*templates.API{access(spec), later}, nil) {
			t.Errorf("access.%s reads an uncarried extra: a resolve without it needs it", field)
		}
	}
	// CONTROL: literal fields, and carried extras, need nothing.
	lit := templates.AccessSpec{Verb: "get", Resource: "pods", Namespace: "ns"}
	if NeedsRequestExtras([]*templates.API{access(lit), later}, nil) {
		t.Errorf("CONTROL: literal access fields need no extra")
	}
	tmpl := templates.AccessSpec{Verb: "get", Resource: "pods", Namespace: `${ .tenant }`}
	if NeedsRequestExtras([]*templates.API{access(tmpl), later}, map[string]any{"tenant": "a"}) {
		t.Errorf("CONTROL: a carried extra is satisfied")
	}
}
