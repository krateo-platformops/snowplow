package metrics

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
)

// #1793: the stripped-extras counter reaches OTLP with the `kind` attribute
// (apiVersion/Kind of the widget), and no other attribute.
func TestRequestExtrasStrippedOTLP_KindAttribute(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	widgets.ResetRequestExtrasStrippedForTest()
	t.Cleanup(widgets.ResetRequestExtrasStrippedForTest)
	widgets.AddRequestExtrasStrippedForTest("widgets.templates.krateo.io/v1beta1/Panel", 3)

	pts := pointsFor(flatten(collectViaRealCallback(t, "deadbeef")), "snowplow_widget_request_extras_stripped_total")
	if len(pts) != 1 {
		t.Fatalf("got %d points, want 1", len(pts))
	}
	p := pts[0]
	if p.value != 3 || p.attrs["kind"] != "widgets.templates.krateo.io/v1beta1/Panel" || len(p.attrs) != 1 {
		t.Fatalf("point %+v: want value 3 and the single attribute kind", p)
	}
}
