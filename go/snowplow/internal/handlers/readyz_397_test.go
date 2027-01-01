// readyz_397_test.go — #397: a warming /readyz knows WHERE phase 1 is, for the log
// (readiness), and answers the word warming; the ready body says HOW readiness was
// released (`outcome`) and how long the start took (`elapsed_ms`).

package handlers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
)

func readyzRaw(t *testing.T) (int, map[string]any) {
	t.Helper()
	rec := httptest.NewRecorder()
	ReadyCheck()(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	var m map[string]any
	if err := json.NewDecoder(rec.Body).Decode(&m); err != nil {
		t.Fatalf("decode /readyz body: %v", err)
	}
	return rec.Code, m
}

func TestIssue397_Readyz_WarmingKnowsTheStage_ReadyCarriesOutcome(t *testing.T) {
	cache.ResetPhase1DoneForTest()
	dispatchers.ResetPhase1ReadinessExitForTest()
	t.Cleanup(func() {
		cache.ResetPhase1DoneForTest()
		dispatchers.ResetPhase1ReadinessExitForTest()
	})

	// Before Phase1Warmup reaches its first step.
	code, body := readyzRaw(t)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("warming /readyz returned %d, want 503 (status code must be unchanged)", code)
	}
	if body["status"] != "warming" || body["phase1Done"] != false {
		t.Fatalf("pre-#397 fields changed: %v", body)
	}
	if _, why := readiness(); body["reason"] != readyzWarming || why.reason != "phase1_not_started" {
		t.Fatalf("#397 RED: reason = %v, want warming; logged %q, want phase1_not_started", body["reason"], why.reason)
	}
	if _, has := body["outcome"]; has {
		t.Fatalf("warming body must not carry an outcome yet; body=%v", body)
	}

	// During the boot seed.
	dispatchers.SetPhase1StageForTest("boot_seed_in_progress")
	code, body = readyzRaw(t)
	if _, why := readiness(); code != http.StatusServiceUnavailable || body["reason"] != readyzWarming || why.reason != "boot_seed_in_progress" {
		t.Fatalf("#397: during the seed want 503 warming, logged boot_seed_in_progress; got %d %v, %q", code, body, why.reason)
	}

	// Ready: the exit is recorded first, then the flip (the production order).
	dispatchers.RecordPhase1ReadinessExitNoSeed()
	cache.MarkPhase1Done()
	code, body = readyzRaw(t)
	if code != http.StatusOK {
		t.Fatalf("ready /readyz returned %d, want 200", code)
	}
	if body["status"] != "ready" || body["phase1Done"] != true {
		t.Fatalf("pre-#397 ready fields changed: %v", body)
	}
	if body["outcome"] != "none-configured" {
		t.Fatalf("#397: ready body outcome = %v, want none-configured; body=%v", body["outcome"], body)
	}
	if _, has := body["reason"]; has {
		t.Fatalf("ready body must not carry a warming reason; body=%v", body)
	}
}

// TestIssue407_Readyz_ReadyBodyCarriesElapsed — #407: the ready body carries the
// elapsed_ms of the readiness-exit record, the warming body does not. The times of
// the single steps are in snowplow_phase1_readiness_exit only.
func TestIssue407_Readyz_ReadyBodyCarriesElapsed(t *testing.T) {
	cache.ResetPhase1DoneForTest()
	dispatchers.ResetPhase1ReadinessExitForTest()
	t.Cleanup(func() {
		cache.ResetPhase1DoneForTest()
		dispatchers.ResetPhase1ReadinessExitForTest()
	})
	timingKeys := []string{"elapsed_ms", "walk_ms", "sync_wait_ms", "content_prewarm_ms", "seed_ms"}

	code, body := readyzRaw(t)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("warming /readyz returned %d, want 503", code)
	}
	for _, k := range timingKeys {
		if _, has := body[k]; has {
			t.Fatalf("warming body must not carry %s; body=%v", k, body)
		}
	}

	dispatchers.RecordPhase1ReadinessExitForTest("latch",
		9500*time.Millisecond, 1100*time.Millisecond, 2200*time.Millisecond,
		3300*time.Millisecond, 2460*time.Millisecond)
	cache.MarkPhase1Done()
	code, body = readyzRaw(t)
	if code != http.StatusOK || body["status"] != "ready" || body["phase1Done"] != true || body["outcome"] != "latch" {
		t.Fatalf("ready body/status changed: %d %v", code, body)
	}
	if got, ok := body["elapsed_ms"].(float64); !ok || got != 9500 {
		t.Errorf("#407 RED: ready body elapsed_ms = %v, want 9500; body=%v", body["elapsed_ms"], body)
	}
	for _, k := range timingKeys[1:] {
		if _, has := body[k]; has {
			t.Errorf("RED: the ready body carries %s; body=%v", k, body)
		}
	}
	if _, has := body["reason"]; has {
		t.Fatalf("ready body must not carry a warming reason; body=%v", body)
	}
}
