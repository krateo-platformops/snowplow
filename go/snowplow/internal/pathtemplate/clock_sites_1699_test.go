package pathtemplate

// clock_sites_1699_test.go — #1699: a path template that calls now reports it
// to the resolve's Put-gate sink on every way to render one (Render on the ctx
// it is handed, RenderDetached on Background with the resolve's ctx for the
// report). The census in internal/support/jq requires a row.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestClockSite_pathtemplate(t *testing.T) {
	const clocked = `${ "/api/v1/namespaces/" + (now|tostring) + "/configmaps" }`
	const plain = `${ "/api/v1/namespaces/default/configmaps" }`
	renders := map[string]func(ctx context.Context, tmpl string) error{
		"Render":          func(ctx context.Context, tmpl string) error { _, err := Render(ctx, tmpl, nil); return err },
		"Template.Render": func(ctx context.Context, tmpl string) error { _, err := Compile(tmpl).Render(ctx, nil); return err },
		"RenderDetached":  func(ctx context.Context, tmpl string) error { _, err := Compile(tmpl).RenderDetached(ctx, nil); return err },
	}
	for name, render := range renders {
		ctx, sink := cache.WithExternalTouchedSink(context.Background())
		if err := render(ctx, plain); err != nil || sink.ReadsClock() {
			t.Fatalf("%s control: err=%v marked=%v", name, err, sink.ReadsClock())
		}
		if err := render(ctx, clocked); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !sink.ReadsClock() {
			t.Fatalf("#1699 RED: %s of a path template that calls now did not report it to the resolve's sink", name)
		}
	}
}
