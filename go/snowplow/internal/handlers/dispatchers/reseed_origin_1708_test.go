package dispatchers

// reseed_origin_1708_test.go — #1708: the prewarm engine's reseed pass names its
// driver. prewarm.engine.reseed.target_error was logged on the engine's pass
// ctx, which no root stamps, so it read work_origin=unknown. reseedTargets
// stamps workorigin.PrewarmReseed at its start, so every line the pass itself logs
// carries it (the seed it drives keeps its own, cohort-seed).

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/tracing"
	"github.com/krateo-platformops/snowplow/internal/workorigin"
)

func TestReseedOrigin1708_TargetErrorLineCarriesPrewarmReseed(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(tracing.NewTraceCorrelationHandler(slog.NewJSONHandler(&buf, nil))))
	t.Cleanup(func() { slog.SetDefault(prev) })

	origSeed := seedOneWidgetFn
	t.Cleanup(func() { seedOneWidgetFn = origSeed })
	var seedSaw string
	seedOneWidgetFn = func(ctx context.Context, _ navWidgetEntry, _ string, _ seedScopeMode) error {
		seedSaw = workorigin.From(ctx)
		return errors.New("seed refused for a reason of its own")
	}

	req := reseedRequest{identity: seedTarget{Username: "u"}, isWidget: true, widget: reseedWidgetEntry()}
	// The callers' pass ctx carries no origin (prewarm_rbac_shift.go,
	// learned_identity_seed.go).
	_ = reseedTargets(context.Background(), rePrewarmDeps{}, []reseedRequest{req})

	var found bool
	for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil || rec["msg"] != "prewarm.engine.reseed.target_error" {
			continue
		}
		found = true
		if rec["work_origin"] != workorigin.PrewarmReseed {
			t.Errorf("target_error carries work_origin=%v, want %s: %s", rec["work_origin"], workorigin.PrewarmReseed, line)
		}
	}
	if !found {
		t.Fatalf("PRECONDITION: no prewarm.engine.reseed.target_error line:\n%s", buf.String())
	}
	// The seed the pass drives stamps its own driver (the cohort seed); named
	// drivers share one rank, so the innermost wins and the seed's lines keep
	// reading cohort-seed. The pass's own lines are the ones that read
	// prewarm-reseed.
	if seedSaw != workorigin.CohortSeed {
		t.Errorf("the seed the pass drives ran under work origin %q, want %s (innermost driver wins)", seedSaw, workorigin.CohortSeed)
	}
}
