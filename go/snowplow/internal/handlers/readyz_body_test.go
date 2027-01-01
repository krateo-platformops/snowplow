package handlers

// readyz_body_test.go: /readyz answers everybody with its state and no more, and
// what the pod waits for is in its log, once per change, and in /debug/vars. Real
// watcher, real handlers.

import (
	"encoding/json"
	"expvar"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
)

func TestReadyz_SaysItsStateAndTheLogSaysWhy(t *testing.T) {
	logs := &syncBuffer1333{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	release := x1231Watcher(t, "roles")
	for deadline := time.Now().Add(time.Minute); len(cache.UnsyncedRBACInformers()) != 1; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("SETUP: want only roles to be missing: %v", cache.UnsyncedRBACInformers())
		}
	}

	h := ReadyCheck()
	probe := func() (int, string) {
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		return rec.Code, rec.Body.String()
	}
	keys := func(body string) []string {
		var m map[string]any
		if err := json.Unmarshal([]byte(body), &m); err != nil {
			t.Fatalf("SETUP: %v: %s", err, body)
		}
		return slices.Sorted(maps.Keys(m))
	}
	states := func() (lines []string) {
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.Contains(line, `"msg":"readyz.state"`) {
				lines = append(lines, line)
			}
		}
		return lines
	}

	for range 3 {
		code, body := probe()
		if want := `{"status":"warming","phase1Done":true,"rbacSnapshotComplete":false,"reason":"warming"}`; code != http.StatusServiceUnavailable || strings.TrimSpace(body) != want {
			t.Errorf("RED: the answer of a pod that waits: %d %s, want 503 %s", code, body, want)
		}
	}
	if got := states(); len(got) != 1 || !strings.Contains(got[0], `"level":"WARN"`) ||
		!strings.Contains(got[0], `"reason":"`+ReasonRBACSnapshotIncomplete+`"`) || !strings.Contains(got[0], `"unsynced_rbac_informers":"roles"`) {
		t.Fatalf("RED: 3 equal answers left %d lines in the log, want one WARN that names roles:\n%s", len(got), strings.Join(got, "\n"))
	}

	release("roles")
	code, body := probe()
	for deadline := time.Now().Add(2 * time.Minute); code != http.StatusOK; code, body = probe() {
		if time.Now().After(deadline) {
			t.Fatalf("SETUP: not ready 2 minutes after the last list: %d %s", code, body)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got, want := keys(body), []string{"elapsed_ms", "outcome", "phase1Done", "rbacSnapshotComplete", "status"}; !slices.Equal(got, want) {
		t.Errorf("RED: a ready pod answers the fields %v, want %v", got, want)
	}
	n := len(states())
	probe()
	// Between the two there may be one line for the publish that is still pending.
	if got := states(); len(got) != n || n < 2 || n > 3 || !strings.Contains(got[n-1], `"status":"ready"`) {
		t.Errorf("RED: want one line per change and the last one ready:\n%s", strings.Join(got, "\n"))
	}
}

// With LOG_LEVEL=warn, the default of the chart, the log has no stage of phase 1.
func TestReadyz_TheStageIsInDebugVarsWhileThePodStarts(t *testing.T) {
	logs := &syncBuffer1333{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	release := x1231Watcher(t, "roles")
	// x1231Watcher ends phase 1: back to a pod that starts.
	cache.ResetPhase1DoneForTest()
	dispatchers.ResetPhase1ReadinessExitForTest()
	missing := func(n int) {
		t.Helper()
		for deadline := time.Now().Add(2 * time.Minute); len(cache.UnsyncedRBACInformers()) != n; time.Sleep(10 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("SETUP: want %d missing: %v", n, cache.UnsyncedRBACInformers())
			}
		}
	}
	vars := func() map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		expvar.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/vars", nil))
		var all map[string]json.RawMessage
		if err := json.Unmarshal(rec.Body.Bytes(), &all); err != nil {
			t.Fatalf("SETUP: %v", err)
		}
		var m map[string]any
		if err := json.Unmarshal(all["snowplow_phase1_readiness_exit"], &m); err != nil {
			t.Fatalf("SETUP: %v", err)
		}
		return m
	}
	h := ReadyCheck()
	check := func(stage string, unsynced ...any) {
		t.Helper()
		dispatchers.SetPhase1StageForTest(stage)
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code != http.StatusServiceUnavailable || strings.Contains(rec.Body.String(), stage) {
			t.Errorf("RED: the answer in the stage %s: %d %s", stage, rec.Code, rec.Body.String())
		}
		m := vars()
		got, _ := m["unsynced_rbac_informers"].([]any)
		if _, exited := m["outcome"]; exited || m["reason"] != stage || !slices.Equal(got, unsynced) {
			t.Errorf("RED: /debug/vars in the stage %s: %v, want that reason, %v and no outcome", stage, m, unsynced)
		}
	}

	missing(1)
	check("informer_sync", "roles")
	release("roles")
	missing(0)
	check("content_prewarm")
	if strings.Contains(logs.String(), "readyz.state") {
		t.Errorf("SETUP: the log has the stage at the level warn:\n%s", logs.String())
	}

	dispatchers.RecordPhase1ReadinessExitNoSeed()
	if m := vars(); m["outcome"] == nil || m["reason"] != nil {
		t.Errorf("RED: /debug/vars after the start: %v, want the outcome and no stage", m)
	}
}
