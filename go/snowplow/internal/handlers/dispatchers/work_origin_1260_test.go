package dispatchers

// work_origin_1260_test.go — #1260: each driver root's REAL context builder
// yields log lines that carry its work origin, and a real /call request's
// resolve-path failure line carries "customer".
//
// The builders are the production functions (refresherResolveCtx,
// engineBootRewalkCtx, withCohortSeedContext, withContentPrewarmSAContext,
// withPhase1SAContext), not copies: a root that stops stamping goes RED here.
// The D2 roots are in restactions/api (work_origin_1260_test.go there).

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/tracing"
	"github.com/krateo-platformops/snowplow/internal/workorigin"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestWorkOrigin1260_EachBackgroundRootsLinesCarryItsOrigin(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(tracing.NewTraceCorrelationHandler(slog.NewJSONHandler(&buf, nil)))
	ep := endpoints.Endpoint{ServerURL: "http://127.0.0.1:1", Token: "t"}
	bg := context.Background()

	bootCtx, _ := engineBootRewalkCtx(bg, rePrewarmDeps{})
	rows := []struct {
		root string
		ctx  context.Context
		want string
	}{
		{"refresher (resolveOnceProd)", refresherResolveCtx(bg), workorigin.Refresher},
		{"prewarm engine boot", bootCtx, workorigin.PrewarmEngineBoot},
		{"cohort seed", withCohortSeedContext(bg, seedTarget{Username: "u"}, ep, nil), workorigin.CohortSeed},
		{"cohort seed under the boot ctx it inherits (innermost driver wins)", withCohortSeedContext(bootCtx, seedTarget{Username: "u"}, ep, nil), workorigin.CohortSeed},
		{"content prewarm", withContentPrewarmSAContext(bg, ep, nil), workorigin.PrewarmPath},
		{"discovery walk", withPhase1SAContext(bg, ep, nil), workorigin.PrewarmPath},
	}
	for _, r := range rows {
		buf.Reset()
		log.WarnContext(r.ctx, "a line on the shared resolve path")
		var rec map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
			t.Fatalf("%s: %v: %s", r.root, err, buf.String())
		}
		if rec["work_origin"] != r.want {
			t.Errorf("%s: work_origin=%v, want %s", r.root, rec["work_origin"], r.want)
		}
	}
}

// A real /call request: the failing stage's ERROR line (the issue's own
// example, "api call response failure") carries work_origin=customer, stamped
// once by the dispatcher, not at the call site.
func TestWorkOrigin1260_ARequestsResolveFailureLineSaysCustomer(t *testing.T) {
	ra := in443RA("origin-1260", i729Filter, map[string]any{"name": "crd", "verb": "GET", "path": i1184Path})
	f := in443Setup(t, &unstructured.Unstructured{Object: ra})
	f.mu.Lock()
	f.extra["GET "+i1184Path] = func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"kind":"Status","status":"Failure","code":500}`))
	}
	f.mu.Unlock()

	_, buf := i1184Serve(t, f, ra, "/call")
	recs := i1184Records(t, buf, "api call response failure")
	if len(recs) == 0 {
		t.Fatalf("PRECONDITION: no failure line:\n%s", buf.String())
	}
	for _, rec := range recs {
		if rec["work_origin"] != workorigin.Customer {
			t.Fatalf("a request's line carries work_origin=%v, want customer", rec["work_origin"])
		}
	}
}
