package api

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
)

// An answer that was made from an old part is computed again outside any request. What that asks
// about rights is written to the process's log, and only if that log's level lets it through.
//
// Fault: the work has no log in its context.
func TestStaleReplace_ItsQuestionsAboutRightsGoToTheProcessLog(t *testing.T) {
	f := newD2Fixture(t)
	const key = "dep-log"
	_, sink := cache.WithStaleServeSink(cache.WithL1KeyContext(r1Ctx(), key), key, "restactions", "")
	if sink == nil {
		t.Fatal("SETUP: no sink")
	}
	f.store.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{
		RawJSON:      []byte(`{"fresh":false}`),
		Inputs:       &cache.ResolvedKeyInputs{CacheEntryClass: "restactions", Namespace: "d2", Name: key},
		StaleDerived: true,
	})
	asked, debug := 0, false
	cache.RegisterRefreshFunc("restactions", func(ctx context.Context, _ string, _ cache.ResolvedKeyInputs) error {
		asked++
		debug = xcontext.Logger(ctx).Enabled(ctx, slog.LevelDebug)
		allowed, _, err := rbac.EvaluateRBAC(ctx, rbac.ObjectCheck(r1User, nil, "get",
			rbac.ObjectTarget{Group: r1FsaGVR.Group, Resource: r1FsaGVR.Resource, Namespace: r1Ns, Name: "fsa-00000"}))
		if err != nil || !allowed {
			t.Errorf("SETUP: the question is answered %v (%v), want yes", allowed, err)
		}
		return errors.New("failed by the test") // the answer stays, for the next round
	})
	was := slog.Default()
	t.Cleanup(func() { slog.SetDefault(was) })
	replaceAt := func(level slog.Level) string {
		t.Helper()
		var mu sync.Mutex
		var out strings.Builder
		slog.SetDefault(slog.New(slog.NewJSONHandler(&lockingWriter{mu: &mu, b: &out}, &slog.HandlerOptions{Level: level})))
		asked = 0
		if replaceStaleDependentOnce(sink) || asked != 1 {
			t.Fatalf("SETUP: the answer was computed %d times, want once, and it had to fail", asked)
		}
		mu.Lock()
		defer mu.Unlock()
		return out.String()
	}
	if log := replaceAt(slog.LevelWarn); debug || strings.Contains(log, `"rbac.evaluate"`) {
		t.Errorf("RED: at log level WARN computing it again logs what it asks about rights: %s", log)
	}
	if log := replaceAt(slog.LevelDebug); strings.Count(log, `"rbac.evaluate"`) != 1 {
		t.Errorf("RED: at log level DEBUG what it asks about rights is not in the process's log: %s", log)
	}
}
