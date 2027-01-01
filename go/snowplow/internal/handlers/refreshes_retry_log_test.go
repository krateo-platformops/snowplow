package handlers

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
)

// A retry of a failed refresh runs outside any request. What it asks about rights is written to
// the process's log, and only if that log's level lets it through.
//
// Fault: the retry has no log in its context.
func TestRefreshRetry_ItsQuestionsAboutRightsGoToTheProcessLog(t *testing.T) {
	e := frSetup(t, "retry-log")
	page := cache.SubscribeRefreshStream(map[string]struct{}{e.key: {}})
	t.Cleanup(page.Unsub)
	e.refused(t)
	asked, debug := 0, false
	// A retry runs on the goroutine that moves the clock: this one.
	cache.RegisterRefreshFunc("widgets", func(ctx context.Context, _ string, _ cache.ResolvedKeyInputs) error {
		asked++
		debug = xcontext.Logger(ctx).Enabled(ctx, slog.LevelDebug)
		allowed, _, err := rbac.EvaluateRBAC(ctx, rbac.ObjectCheck("userA", []string{"devs"}, "get",
			rbac.ObjectTarget{Group: panelGVR.Group, Resource: panelGVR.Resource, Namespace: evictTestNS, Name: e.name}))
		if err != nil || !allowed {
			t.Errorf("SETUP: the question is answered %v (%v), want yes", allowed, err)
		}
		return apierrors.NewForbidden(schema.GroupResource{Resource: "panels"}, e.name, errors.New("refused by the test"))
	})
	was := slog.Default()
	t.Cleanup(func() { slog.SetDefault(was) })
	retryAt := func(level slog.Level) string {
		t.Helper()
		out := &syncBuffer1333{}
		slog.SetDefault(slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: level})))
		asked = 0
		e.clock.FireNext()
		if asked != 1 {
			t.Fatalf("SETUP: the retry asked %d times, want once", asked)
		}
		e.awaitRetry(t, "the next retry")
		return out.String()
	}
	if log := retryAt(slog.LevelWarn); debug || strings.Contains(log, `"rbac.evaluate"`) {
		t.Errorf("RED: at log level WARN a retry logs what it asks about rights: %s", log)
	}
	if log := retryAt(slog.LevelDebug); strings.Count(log, `"rbac.evaluate"`) != 1 {
		t.Errorf("RED: at log level DEBUG what a retry asks about rights is not in the process's log: %s", log)
	}
}
