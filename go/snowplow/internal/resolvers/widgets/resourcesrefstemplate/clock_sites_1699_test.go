package resourcesrefstemplate

// clock_sites_1699_test.go — #1699: both evaluators of a resourcesRefsTemplate
// (the iterator and the field templates) report a clock read to the resolve's
// Put-gate sink (the census in internal/support/jq requires a row each).

import (
	"context"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

func marked1699(t *testing.T, it *string, tmpl templates.ResourceRef) bool {
	t.Helper()
	ctx, sink := cache.WithExternalTouchedSink(context.Background())
	if _, err := Resolve(ctx, []templates.ResourceRefTemplate{{Iterator: it, Template: tmpl}}, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	return sink.ReadsClock()
}

func TestClockSite_resourcesRefsTemplate_iterator(t *testing.T) {
	plain := templates.ResourceRef{ID: "${ . }", Name: "n", Namespace: "ns", Resource: "r", APIVersion: "v1"}
	if marked1699(t, ptr.To(`${ [1] }`), plain) {
		t.Fatal("control: an iterator without now marked the sink")
	}
	if !marked1699(t, ptr.To(`${ [now|tostring] }`), plain) {
		t.Fatal("#1699 RED: a resourcesRefsTemplate iterator that calls now did not report it to the resolve's sink")
	}
}

func TestClockSite_resourcesRefsTemplate_fields(t *testing.T) {
	if marked1699(t, nil, templates.ResourceRef{ID: "id", Name: "n", Namespace: "ns", Resource: "r", APIVersion: "v1"}) {
		t.Fatal("control: fields without now marked the sink")
	}
	if !marked1699(t, nil, templates.ResourceRef{ID: "id", Name: `${ "n-" + (now|tostring) }`, Namespace: "ns", Resource: "r", APIVersion: "v1"}) {
		t.Fatal("#1699 RED: a resourcesRefsTemplate field that calls now did not report it to the resolve's sink")
	}
}
