package handlers

import (
	"encoding/json"
	"net/http"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
)

// readyzInfo is the JSON body returned by /readyz.
type readyzInfo struct {
	// Status is "ready" on 200, "warming" on 503.
	Status string `json:"status"`
	// Phase1Done mirrors cache.IsPhase1Done() — the Tag B startup
	// informer-warmup signal.
	Phase1Done bool `json:"phase1Done"`
	// RBACSnapshotComplete (#1231) is cache.RBACReadiness: the RBAC snapshot the
	// evaluator reads is complete. Ready needs it as well as Phase1Done.
	RBACSnapshotComplete bool `json:"rbacSnapshotComplete"`
	// UnsyncedRBACInformers (#1231, warming only) names the RBAC informers that
	// have not finished their initial LIST, by resource.
	UnsyncedRBACInformers []string `json:"unsyncedRBACInformers,omitempty"`
	// RBACRebuildPanics (#1231, with ReasonRBACInitialPublishPending only) is
	// how many RBAC snapshot rebuilds have panicked (#691): the usual reason a
	// publish stays pending once every informer has synced.
	RBACRebuildPanics uint64 `json:"rbacRebuildPanics,omitempty"`
	// Reason (#397, warming only) is the phase-1 stage the pod is in, from a
	// closed code-defined set (e.g. "informer_sync", "boot_seed_in_progress"),
	// or, once Phase 1 is done, ReasonRBACSnapshotIncomplete (#1231).
	Reason string `json:"reason,omitempty"`
	// ElapsedS (#397, warming only) is the whole seconds since process start.
	ElapsedS *int64 `json:"elapsed_s,omitempty"`
	// Outcome (#397, ready only) is how readiness was released: "latch",
	// "deadline", "boot_error", "boot_aborted", "seed_panic", "seed_returned" or
	// "none-configured" — the prewarm.phase1.readiness_exit outcome. Omitted
	// when no exit was recorded.
	Outcome string `json:"outcome,omitempty"`
	// #407 (ready only): the readiness-exit record's timings — elapsed_ms
	// (Phase1Warmup start to flip) and the per-step walk / sync_wait /
	// content_prewarm (of which literal_stages and literal_stages_retry, #1815) / cluster_list_prewarm /
	// seed wall-clock in ms (-1 = the step did not run). The same values as snowplow_phase1_readiness_exit.
	// Omitted when no exit was recorded.
	ElapsedMs            *int64 `json:"elapsed_ms,omitempty"`
	WalkMs               *int64 `json:"walk_ms,omitempty"`
	SyncWaitMs           *int64 `json:"sync_wait_ms,omitempty"`
	ContentPrewarmMs     *int64 `json:"content_prewarm_ms,omitempty"`
	LiteralStagesMs      *int64 `json:"literal_stages_ms,omitempty"`
	LiteralStagesRetryMs *int64 `json:"literal_stages_retry_ms,omitempty"`
	ClusterListPrewarmMs *int64 `json:"cluster_list_prewarm_ms,omitempty"`
	SeedMs               *int64 `json:"seed_ms,omitempty"`
}

// The warming reasons once Phase 1 is done and readiness's RBAC half does not
// hold yet (#1231).
const (
	// ReasonRBACSnapshotIncomplete: an RBAC informer has not finished its
	// initial LIST; the body names it.
	ReasonRBACSnapshotIncomplete = "rbac_snapshot_incomplete"
	// ReasonRBACInitialPublishPending: every RBAC informer has synced and the
	// initial publish has not completed; the body carries the rebuild panics.
	ReasonRBACInitialPublishPending = "rbac_initial_publish_pending"
)

// ReadyCheck is the 0.30.102 Tag B probe-gated readiness endpoint.
//
// It returns 200 iff both hold:
//   - cache.IsPhase1Done(): the Phase 1 SA-credentialed resolution walk has
//     finished and every registered informer (including the CRD-watch-spawned
//     composition informers present at boot) has reached HasSynced;
//   - cache.RBACReadiness() (#1231): the RBAC snapshot the evaluator reads is
//     complete, built after all four RBAC informers synced. No timer decides
//     it: a pod whose RBAC LISTs never complete stays 503, naming them.
//
// Until then it returns 503 so the readinessProbe withholds traffic from a pod
// that cannot yet answer correctly.
//
// Behavior-neutral under cache-off: when the cache subsystem is OFF
// (CACHE_ENABLED unset/false), prewarm is implicit-off (#57 — prewarm is
// implicit-on-cache), so the startup sequence calls cache.MarkPhase1Done()
// immediately — there is nothing to warm — so /readyz returns 200 from
// the first probe and the gate is a no-op. The informer pivot is likewise
// implicit-on-cache (#57); the cold-vs-warm bench toggles them all via the
// single CACHE_ENABLED gate.
//
// /readyz is distinct from /health: /health is liveness-only (process
// alive — a still-warming pod is alive and must NOT be restarted).
// /readyz is readiness-only (safe to receive traffic). The chart wires
// the livenessProbe to /health and the readinessProbe + startupProbe to
// /readyz.
//
// @Summary Readiness Endpoint
// @Description Returns 200 once the Tag B startup informer-warmup (Phase 1) has completed; 503 while warming.
// @ID readyz
// @Produce  json
// @Success 200 {object} readyzInfo
// @Failure 503 {object} readyzInfo
// @Router /readyz [get]
func ReadyCheck() http.HandlerFunc {
	return func(wri http.ResponseWriter, req *http.Request) {
		done := cache.IsPhase1Done()
		rbac := cache.RBACReadiness()

		body := readyzInfo{Phase1Done: done, RBACSnapshotComplete: rbac.Complete}
		code := http.StatusServiceUnavailable
		body.Status = "warming"
		if done && rbac.Complete {
			code = http.StatusOK
			body.Status = "ready"
			body.Outcome = dispatchers.Phase1ReadinessExitOutcome()
			if tm, ok := dispatchers.Phase1ReadinessExitTimings(); ok {
				body.ElapsedMs, body.WalkMs, body.SyncWaitMs = &tm.ElapsedMs, &tm.WalkMs, &tm.SyncWaitMs
				body.ContentPrewarmMs, body.ClusterListPrewarmMs, body.SeedMs = &tm.ContentPrewarmMs, &tm.ClusterListPrewarmMs, &tm.SeedMs
				body.LiteralStagesMs, body.LiteralStagesRetryMs = &tm.LiteralStagesMs, &tm.LiteralStagesRetryMs
			}
		} else {
			body.Reason = dispatchers.Phase1WarmingReason()
			switch {
			case done && rbac.PublishPending:
				body.Reason = ReasonRBACInitialPublishPending
				body.RBACRebuildPanics = cache.RBACRebuildPanicsTotal()
			case done:
				body.Reason = ReasonRBACSnapshotIncomplete
			}
			body.UnsyncedRBACInformers = rbac.Unsynced
			elapsed := int64(dispatchers.Phase1SinceProcessStart().Seconds())
			body.ElapsedS = &elapsed
		}

		wri.Header().Set("Content-Type", "application/json")
		wri.WriteHeader(code)
		_ = json.NewEncoder(wri).Encode(body)
	}
}
