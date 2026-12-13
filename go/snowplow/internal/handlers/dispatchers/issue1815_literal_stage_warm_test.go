// issue1815_literal_stage_warm_test.go — #1815 S1: after the boot warm, the
// cluster-wide cell of a literal cluster-scope LIST stage is warm (an
// incremental list cell) before any customer request, even when the content
// pass cannot resolve the RESTAction that holds the stage.
//
// The boot warm here is the production one: runContentPrewarmPass over a
// harvester holding the RESTAction, the RESTAction read through
// backgroundRESTActionGetFn. Two RESTActions the full resolve cannot finish:
//
//	(s1x) the RESTAction also has a stage whose endpointRef reads a request
//	      extra (#1477): the content pass skips it whole.
//	(s1f) the literal stage depends on a stage that fails: the resolve stops at
//	      the failing stage.
//
// Each arm then checks what the customer gets: served from the warm cell with
// zero apiserver dials, and an ADD in another namespace within the bound.
package dispatchers

import (
	"context"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
)

// i1815ContentPassBoot runs the production content pass over ra alone.
func (h *i1815Harness) i1815ContentPassBoot(t *testing.T, ra *templates.RESTAction) {
	t.Helper()
	h.i1815ContentPassBootAll(context.Background(), t, ra)
}

// i1815ContentPassBootAll runs the production content pass over every ra
// (harvested, read through backgroundRESTActionGetFn) under ctx.
func (h *i1815Harness) i1815ContentPassBootAll(ctx context.Context, t *testing.T, ras ...*templates.RESTAction) {
	t.Helper()
	byKey := map[string]*unstructured.Unstructured{}
	hv := newContentPrewarmHarvester()
	for _, ra := range ras {
		obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(ra)
		if err != nil {
			t.Fatalf("RESTAction to unstructured: %v", err)
		}
		u := &unstructured.Unstructured{Object: obj}
		u.SetAPIVersion(restActionGVR.Group + "/" + restActionGVR.Version)
		u.SetKind("RESTAction")
		byKey[ra.Namespace+"/"+ra.Name] = u
		hv.refs[ra.Namespace+"/"+ra.Name] = templates.ObjectReference{
			Reference:  templates.Reference{Name: ra.Name, Namespace: ra.Namespace},
			APIVersion: restActionGVR.Group + "/" + restActionGVR.Version,
			Resource:   restActionGVR.Resource,
		}
	}
	orig := backgroundRESTActionGetFn
	t.Cleanup(func() { backgroundRESTActionGetFn = orig })
	backgroundRESTActionGetFn = func(_ context.Context, ref templates.ObjectReference) objects.Result {
		u, ok := byKey[ref.Namespace+"/"+ref.Name]
		if !ok {
			return objects.Result{}
		}
		return objects.Result{GVR: restActionGVR, Unstructured: u}
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	runContentPrewarmPass(ctx, hv, h.ep, &rest.Config{Host: h.srv.URL}, "default")
}

// i1815ThenFresh is the customer half of both arms.
func (h *i1815Harness) i1815ThenFresh(t *testing.T, arm string) {
	t.Helper()
	h.startRefresher(t)
	if got := h.resolve(t, i1815Broad, i1815DirectStage()); !i1815Has(got, "team-a/widget-a@10") {
		t.Fatalf("%s precondition: first answer %v lacks team-a/widget-a@10", arm, got)
	}
	h.noDials(t)
	h.create(t, "team-b", "widget-b", "20")
	h.awaitServed(t, arm+" ADD", i1815Broad, i1815DirectStage(), "team-b/widget-b@20")
	h.noDials(t)
}

// (s1x) — the RESTAction holds a literal cluster-scope LIST stage and a stage
// whose endpointRef reads the request extra `.name`.
func TestIssue1815_S1X_LiteralListInARESTActionThatNeedsExtrasIsWarmAtBoot(t *testing.T) {
	h := newI1815Harness(t)
	spoke := &templates.API{
		Name: "spoke", Verb: ptr.To("GET"), Path: "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
		EndpointRef: &templates.Reference{Name: `${ .name + "-endpoint" }`, Namespace: "default"},
	}
	ra := i1815RA(i1815DirectStage(), spoke)
	if !restactionNeedsRequestExtras(ra, nil) {
		t.Fatalf("precondition: the RESTAction must need a request extra (#1477)")
	}
	h.i1815ContentPassBoot(t, ra)
	i1815AssertClusterCellIncremental(t, "(s1x) needs-extras RESTAction")
	h.bootDialsAreDiscoveryOnly(t)
	h.i1815ThenFresh(t, "(s1x)")
}

// (s1f) — the literal cluster-scope LIST stage depends on a stage that fails
// (its literal endpointRef names a Secret that does not exist): the full
// resolve stops before the literal stage.
func TestIssue1815_S1F_LiteralListAfterAFailingStageIsWarmAtBoot(t *testing.T) {
	h := newI1815Harness(t)
	gate := &templates.API{
		Name: "gate", Verb: ptr.To("GET"), Path: "/apis/apiextensions.k8s.io/v1/customresourcedefinitions",
		EndpointRef: &templates.Reference{Name: "i1815-missing-endpoint", Namespace: "default"},
	}
	all := i1815DirectStage()
	all.DependsOn = &templates.Dependency{Name: "gate"}
	h.i1815ContentPassBoot(t, i1815RA(gate, all))
	i1815AssertClusterCellIncremental(t, "(s1f) stage after a failing stage")
	// The failing stage's endpoint read may reach the apiserver: not judged.
	h.dialMu.Lock()
	h.dialLog = nil
	h.dials.Store(0)
	h.dialMu.Unlock()
	h.i1815ThenFresh(t, "(s1f)")
}
