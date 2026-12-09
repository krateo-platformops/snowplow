package api

// clock_sites_1699_test.go — #1699: every jq evaluation of the RESTAction
// resolver reports a clock read to the resolve that ran it. One test per site
// (TestClockSite_<row>); internal/support/jq's census test
// (TestClockSiteCensus_1699) derives the sites from the production tree and
// fails for one without a row here.
//
// Each test runs a program that calls `now` through the production function of
// its site, under a Put-gate sink, and asserts the sink was marked. The sites
// that evaluate on context.Background() (run 23: the one context the gojq fork
// does not poll) are exactly the ones a refactor can detach from the resolve:
// handing Background instead of the resolve's ctx leaves the sink unmarked, and
// these tests fail.

import (
	"context"
	"log/slog"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/pathtemplate"
)

// clockCtx1699 is a resolve context with its Put-gate sink.
func clockCtx1699(t *testing.T) (context.Context, *cache.ExternalTouchedSink) {
	t.Helper()
	ctx, sink := cache.WithExternalTouchedSink(context.Background())
	if sink.ReadsClock() {
		t.Fatal("PRECONDITION: a fresh sink reads the clock")
	}
	return ctx, sink
}

func wantClockMark1699(t *testing.T, sink *cache.ExternalTouchedSink, site string) {
	t.Helper()
	if !sink.ReadsClock() {
		t.Fatalf("#1699 RED: %s evaluated a program that calls now and did not report it to the resolve's sink — "+
			"a cell built from it would be stored with a frozen timestamp", site)
	}
}

func quietLog1699() *slog.Logger { return slog.New(slog.DiscardHandler) }

// the control: the same sites, no now, no mark (the assertion is not vacuous)
func TestClockSite_Control_NoNowNoMark(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	in := &templates.API{Name: "s", Path: `${ "/api/v1/namespaces/default/configmaps" }`, Payload: ptr.To(`${ "x" }`),
		Headers: []string{`${ "x" }`}, DependsOn: &templates.Dependency{Name: "u", Iterator: ptr.To(`[1]`)}}
	if _, err := stagePlanElements(ctx, quietLog1699(), in, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	createRequestOptionWith(ctx, in, pathtemplate.Compile(in.Path), map[string]any{}, true)
	if sink.ReadsClock() {
		t.Fatal("a program without now marked the sink")
	}
}

func TestClockSite_iterator(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	in := &templates.API{Name: "s", DependsOn: &templates.Dependency{Name: "u", Iterator: ptr.To(`[now]`)}}
	if _, err := stagePlanElements(ctx, quietLog1699(), in, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	wantClockMark1699(t, sink, "the stage iterator (setup.go stagePlanElements)")
}

func TestClockSite_stage_path(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	in := &templates.API{Name: "s", Path: `${ "/api/v1/namespaces/" + (now|tostring) + "/configmaps" }`}
	createRequestOptionWith(ctx, in, pathtemplate.Compile(in.Path), map[string]any{}, true)
	wantClockMark1699(t, sink, "the stage path render (setup.go createRequestOptionWith)")
}

func TestClockSite_stage_payload(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	in := &templates.API{Name: "s", Path: "/api/v1/namespaces/default/configmaps", Verb: ptr.To("POST"),
		Payload: ptr.To(`${ {restartedAt: (now|todate)} | tojson }`)}
	createRequestOptionWith(ctx, in, pathtemplate.Compile(in.Path), map[string]any{}, true)
	wantClockMark1699(t, sink, "the stage payload eval (setup.go evalJQE)")
}

func TestClockSite_stage_headers(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	in := &templates.API{Name: "s", Path: "/api/v1/namespaces/default/configmaps",
		Headers: []string{`X-At: ${ now|tostring }`}}
	createRequestOptionWith(ctx, in, pathtemplate.Compile(in.Path), map[string]any{}, true)
	wantClockMark1699(t, sink, "a stage header eval (setup.go evalJQE)")
}

func TestClockSite_endpointRef_name(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	r := &resolveRun{ctx: ctx, log: quietLog1699(), dict: map[string]any{}}
	r.evalEndpointRef(&templates.Reference{Name: `${ "ep-" + (now|tostring) }`, Namespace: "ns"})
	wantClockMark1699(t, sink, "the endpointRef name eval (resolve.go evalEndpointRef)")
}

func TestClockSite_access_field(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	out, err := renderAccessField(ctx, "name", `${ "cm-" + (now|tostring) }`, map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	if out == "" {
		t.Fatal("PRECONDITION: the access field rendered empty, the program did not run")
	}
	wantClockMark1699(t, sink, "an access field render (access_stage.go renderAccessField)")
}

func TestClockSite_stage_filter(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	out := map[string]any{}
	if err := jsonHandlerCore(ctx, jsonHandlerOptions{key: "s", out: out, filter: ptr.To(`{at: (now|todate)}`)},
		map[string]any{"ok": true}); err != nil {
		t.Fatal(err)
	}
	wantClockMark1699(t, sink, "the stage filter (handler.go jsonHandlerCore)")
}

func TestClockSite_cluster_list_iterator(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	api := &templates.API{Name: "s", Path: `${ "/apis/g.io/v1/namespaces/" + . + "/things" }`,
		DependsOn: &templates.Dependency{Name: "u", Iterator: ptr.To(`[now|tostring]`)}}
	deriveClusterListTarget(ctx, quietLog1699(), api, map[string]any{})
	wantClockMark1699(t, sink, "the cluster-list probe's iterator (cluster_list.go deriveClusterListTarget)")
}

func TestClockSite_cluster_list_path(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	api := &templates.API{Name: "s", Path: `${ "/apis/g.io/v1/namespaces/" + (now|tostring) + "/things" }`,
		DependsOn: &templates.Dependency{Name: "u", Iterator: ptr.To(`[1]`)}}
	deriveClusterListTarget(ctx, quietLog1699(), api, map[string]any{})
	wantClockMark1699(t, sink, "the cluster-list probe's path render (cluster_list.go clusterListElementTargetWith)")
}

func TestClockSite_uaf_namespaceFrom(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	_, code := compileNamespaceFrom(&templates.UserAccessFilterSpec{Verb: "get", Resource: "x", NamespaceFrom: `now|tostring`})
	if code == nil {
		t.Fatal("namespaceFrom did not compile")
	}
	code.eval(ctx, map[string]any{})
	wantClockMark1699(t, sink, "userAccessFilter.namespaceFrom (refilter_plainpath.go uafExpr.eval)")
}

func TestClockSite_uaf_nameFrom(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	_, code := compileNameFrom(&templates.UserAccessFilterSpec{Verb: "get", Resource: "x", NameFrom: `now|tostring`})
	if code == nil {
		t.Fatal("nameFrom did not compile")
	}
	code.eval(ctx, map[string]any{})
	wantClockMark1699(t, sink, "userAccessFilter.nameFrom (refilter_plainpath.go uafExpr.eval)")
}

func TestClockSite_uaf_resourcesFrom(t *testing.T) {
	ctx, sink := clockCtx1699(t)
	resolveUAFResources(ctx, quietLog1699(), &templates.UserAccessFilterSpec{Verb: "get", ResourcesFrom: `[now|tostring]`}, map[string]any{})
	wantClockMark1699(t, sink, "userAccessFilter.resourcesFrom (refilter.go uafResourceSet)")
}
