package restactions

// clock_sites_1699_test.go — #1699: the RESTAction spec.filter reports a clock
// read to the resolve that ran it (see internal/resolvers/restactions/api's
// clock_sites_1699_test.go for the rule and the census that requires a row).
// The filter runs on context.Background() (run 23); only the report goes to the
// resolve's ctx, and this test drives it through Resolve, the caller that hands
// the ctx over.

import (
	"context"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestClockSite_spec_filter(t *testing.T) {
	run := func(filter string) bool {
		ctx, sink := cache.WithExternalTouchedSink(context.Background())
		ra := &templates.RESTAction{
			ObjectMeta: metav1.ObjectMeta{Name: "ra-1699", Namespace: "ns"},
			Spec:       templates.RESTActionSpec{Filter: ptr.To(filter)},
		}
		if _, err := Resolve(ctx, ResolveOptions{In: ra}); err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		return sink.ReadsClock()
	}
	if run(`{at: 1}`) {
		t.Fatal("control: a filter without now marked the sink")
	}
	if !run(`{at: (now|todate)}`) {
		t.Fatal("#1699 RED: the spec.filter evaluated a program that calls now and did not report it to the resolve's sink (restactions.go resolve)")
	}
}
