// narrow_1687_widget_test.go — #1687: the narrowing analysis sees the widget's
// own templates.
//
// The #603 shadow gate failed day 1 on one cell class: a widget whose
// widgetDataTemplate reads the clock. Its RESTAction chain is clean (the list
// edge reads none of the changed fields), but the cell's bytes also depend on
// `now`, an input no edge covers, so "this event cannot change the cell" was
// false. The widget's templates now join the chain (widgets.Resolve registers
// them on the key's scope; NarrowDecide analyses with them).
//
//	W1  a template that reads the clock keeps the edge: all;
//	W2  another unprovable builtin does the same (not a clock special case);
//	W3  templates that read only declared paths still narrow (precision kept);
//	W4  a resourcesRefsTemplate field with an unprovable construct widens too;
//	W5  the data source's pagination (slice.continue) is a widget read;
//	W6  every widget under the key counts (a nested resolve:true child).
//
// Each arm is paired with a control that narrows, so none passes vacuously.
package api

import (
	"context"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/client-go/rest"
)

// widgetFix is a widget's templates, built from fixtures (no widget kind).
type widgetFix struct {
	data []string // widgetDataTemplate expressions
	rrt  []templates.ResourceRefTemplate
}

// resolveWidget1687 resolves stage w under key with the widgets' templates
// registered on the key's scope first (what widgets.Resolve does), then commits
// the key, and returns the list edge's state.
func resolveWidget1687(t *testing.T, key string, specFilter *string, stage *templates.API, ws ...widgetFix) string {
	t.Helper()
	ctx := xcontext.BuildContext(cache.WithL1KeyContext(context.Background(), key),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: u375}))
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: "http://test.invalid"})
	for _, w := range ws {
		var wdt []templates.WidgetDataTemplate
		for i, e := range w.data {
			wdt = append(wdt, templates.WidgetDataTemplate{ForPath: "p" + string(rune('a'+i)), Expression: e})
		}
		cache.RegisterNarrowWidget(ctx, NarrowWidget(wdt, w.rrt))
	}
	dict := Resolve(ctx, ResolveOptions{
		RC: &rest.Config{}, Items: []*templates.API{stage}, SpecFilter: specFilter,
		RESTActionNamespace: "default", RESTActionName: "c1687",
	})
	cache.NarrowScopeFromContext(ctx, key).Commit() // the key's terminal Put
	if _, ok := dict["w"]; !ok {
		t.Fatalf("setup: stage w produced nothing: %v", dict)
	}
	return cache.ListInterestStateForTest(key, dk765())
}

// A button-like RESTAction: the chain reads metadata.name only.
func cleanStage1687() *templates.API {
	return stage765(`[.w.items[] | {name: .metadata.name}]`)
}

func TestNarrow1687_W1_ClockInWidgetTemplateKeepsTheMark(t *testing.T) {
	newWatcher375(t)
	// Control: the same chain with a widget that reads only a declared path.
	if got := resolveWidget1687(t, "n1687-w1-control", nil, cleanStage1687(),
		widgetFix{data: []string{`${ [.w[].name] }`}}); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("W1 control: a widget reading a declared path must narrow, got %q", got)
	}
	// #1687's top group: the clock in widgetDataTemplate.
	if got := resolveWidget1687(t, "n1687-w1", nil, cleanStage1687(),
		widgetFix{data: []string{`${ {restartedAt: (now | todate)} }`}}); got != "all" {
		t.Fatalf("W1 RED: a widgetDataTemplate that reads the clock must leave the edge all "+
			"(would_avoid must be 0 for the cell), got %q", got)
	}
}

func TestNarrow1687_W2_AnyUnprovableBuiltinInTheWidgetKeepsTheMark(t *testing.T) {
	newWatcher375(t)
	for i, expr := range []string{
		`${ input_line_number }`,
		`${ [.w[].name] + [input] }`,
		`${ .w | map(.name) | (if length > 0 then (now | floor) else 0 end) }`,
	} {
		key := "n1687-w2-" + string(rune('a'+i))
		if got := resolveWidget1687(t, key, nil, cleanStage1687(), widgetFix{data: []string{expr}}); got != "all" {
			t.Fatalf("W2 RED: %q must leave the edge all, got %q", expr, got)
		}
	}
}

func TestNarrow1687_W3_DeclaredPathsOnlyStillNarrows(t *testing.T) {
	newWatcher375(t)
	got := resolveWidget1687(t, "n1687-w3", nil, cleanStage1687(),
		widgetFix{data: []string{`${ [.w[].name] }`, `${ .w | length }`}})
	if !strings.HasPrefix(got, "narrowed:") || strings.Contains(got, "spec") {
		t.Fatalf("W3 RED: templates that read only declared paths must keep the narrowing, got %q", got)
	}
}

func TestNarrow1687_W4_ResourcesRefsTemplateIsAnalysed(t *testing.T) {
	newWatcher375(t)
	ok := widgetFix{rrt: []templates.ResourceRefTemplate{{
		Iterator: ptr.To(`${ .w }`),
		Template: templates.ResourceRef{ID: `${ .name }`, Name: `${ .name }`},
	}}}
	if got := resolveWidget1687(t, "n1687-w4-control", nil, cleanStage1687(), ok); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("W4 control: declared-path resourcesRefsTemplate must narrow, got %q", got)
	}
	bad := widgetFix{rrt: []templates.ResourceRefTemplate{{
		Iterator: ptr.To(`${ .w }`),
		Template: templates.ResourceRef{ID: `${ .name + (now | tostring) }`},
	}}}
	if got := resolveWidget1687(t, "n1687-w4", nil, cleanStage1687(), bad); got != "all" {
		t.Fatalf("W4 RED: a clock read in a resourcesRefsTemplate field must leave the edge all, got %q", got)
	}
}

// W5: widgets.Resolve reads slice.continue/slice.cursor of the data source
// outside its templates (cache.SourcePagination). A source that derives them
// from the list items makes those items an input of the widget.
func TestNarrow1687_W5_SourcePaginationIsAWidgetRead(t *testing.T) {
	newWatcher375(t)
	stage := stage765(`[.w.items[] | {name: .metadata.name, gen: .metadata.generation}]`)
	spec := ptr.To(`{list: [.w[] | {name}], slice: {continue: .w[0].gen}}`)
	got := resolveWidget1687(t, "n1687-w5", spec, stage, widgetFix{data: []string{`${ .list }`}})
	if !strings.HasPrefix(got, "narrowed:") || !strings.Contains(got, `whole ."metadata"."generation"`) {
		t.Fatalf("W5 RED: slice.continue derived from metadata.generation is read by the widget resolve; "+
			"the read set must include its VALUE (whole), got %q", got)
	}
}

func TestNarrow1687_W6_EveryWidgetUnderTheKeyCounts(t *testing.T) {
	newWatcher375(t)
	clean := widgetFix{data: []string{`${ [.w[].name] }`}}
	clock := widgetFix{data: []string{`${ {at: now} }`}}
	if got := resolveWidget1687(t, "n1687-w6-clean", nil, cleanStage1687(), clean, clean); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("W6 control: clean widgets must narrow, got %q", got)
	}
	if got := resolveWidget1687(t, "n1687-w6", nil, cleanStage1687(), clean, clock); got != "all" {
		t.Fatalf("W6 RED: a nested widget under the key that reads the clock must widen the key, got %q", got)
	}
}
