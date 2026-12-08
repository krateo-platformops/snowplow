package widgetdatatemplate

// clock_sites_1699_test.go — #1699: a widgetDataTemplate expression that calls
// now reports it to the resolve's Put-gate sink (the census in
// internal/support/jq requires this row).

import (
	"context"
	"testing"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestClockSite_widgetDataTemplate(t *testing.T) {
	run := func(expr string) bool {
		ctx, sink := cache.WithExternalTouchedSink(context.Background())
		if _, err := Resolve(ctx, ResolveOptions{
			Items:      []templates.WidgetDataTemplate{{ForPath: "t", Expression: expr}},
			DataSource: map[string]any{},
		}); err != nil {
			t.Fatal(err)
		}
		return sink.ReadsClock()
	}
	if run(`${ "x" }`) {
		t.Fatal("control: an expression without now marked the sink")
	}
	if !run(`${ (now|todate) }`) {
		t.Fatal("#1699 RED: a widgetDataTemplate expression that calls now did not report it to the resolve's sink")
	}
}
