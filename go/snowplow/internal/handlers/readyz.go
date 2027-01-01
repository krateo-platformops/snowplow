package handlers

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
)

// readyzInfo is the JSON body returned by /readyz. Everybody gets the same one,
// because the kubelet has no sign-in and a check of one could make a probe slow or
// fail. So it says the state and no more: what the pod waits for, and for which
// types, is in the log (readyzWhy) and, for who is signed in, in /debug/vars:
// snowplow_phase1_readiness_exit and snowplow_rbac_snapshot_complete.
type readyzInfo struct {
	// Status is "ready" on 200, "warming" on 503.
	Status string `json:"status"`
	// Phase1Done says that the work at the start of the pod is done.
	Phase1Done bool `json:"phase1Done"`
	// RBACSnapshotComplete says that the rights are read.
	RBACSnapshotComplete bool `json:"rbacSnapshotComplete"`
	// Reason is the word warming on 503.
	Reason string `json:"reason,omitempty"`
	// Outcome is how readiness was released, on 200.
	Outcome string `json:"outcome,omitempty"`
	// ElapsedMs is how long the start took, on 200.
	ElapsedMs *int64 `json:"elapsed_ms,omitempty"`
}

// readyzWarming is the status and the reason of every 503.
const readyzWarming = "warming"

// readyzWhy is why the pod is not ready: for the log, never for the answer.
type readyzWhy struct {
	// reason is the phase-1 stage (#397, a closed code-defined set such as
	// "informer_sync"), or once Phase 1 is done one of the two below (#1231).
	// Empty when the pod is ready.
	reason string
	// unsynced names the RBAC informers that have not finished their initial
	// LIST, by resource (#1231).
	unsynced []string
	// panics is how many RBAC snapshot rebuilds have panicked (#691), with
	// ReasonRBACInitialPublishPending only: the usual reason a publish stays
	// pending once every informer has synced.
	panics uint64
}

// readiness is what /readyz decides by. It reads only what is in memory.
func readiness() (readyzInfo, readyzWhy) {
	done := cache.IsPhase1Done()
	rbac := cache.RBACReadiness()
	body := readyzInfo{Phase1Done: done, RBACSnapshotComplete: rbac.Complete}
	if done && rbac.Complete {
		body.Status = "ready"
		body.Outcome = dispatchers.Phase1ReadinessExitOutcome()
		if tm, ok := dispatchers.Phase1ReadinessExitTimings(); ok {
			body.ElapsedMs = &tm.ElapsedMs
		}
		return body, readyzWhy{}
	}
	body.Status = readyzWarming
	body.Reason = readyzWarming
	why := readyzWhy{reason: dispatchers.Phase1WarmingReason(), unsynced: rbac.Unsynced}
	switch {
	case done && rbac.PublishPending:
		why.reason = ReasonRBACInitialPublishPending
		why.panics = cache.RBACRebuildPanicsTotal()
	case done:
		why.reason = ReasonRBACSnapshotIncomplete
	}
	return body, why
}

// readyzLog writes why the pod is not ready, and that it is, once per change. A
// count that only grows is no change. Waiting for RBAC once Phase 1 is done is a
// WARN, because Phase 1 itself waits for it: an ordinary start does not get there.
// The stages of Phase 1 are INFO; with LOG_LEVEL=warn they are in /debug/vars only.
type readyzLog struct{ last atomic.Value }

func (l *readyzLog) note(req *http.Request, body readyzInfo, why readyzWhy) {
	state := body.Status + " " + why.reason + " " + strings.Join(why.unsynced, ",")
	if old, _ := l.last.Swap(state).(string); old == state {
		return
	}
	level := slog.LevelInfo
	if why.reason == ReasonRBACSnapshotIncomplete || why.reason == ReasonRBACInitialPublishPending {
		level = slog.LevelWarn
	}
	slog.Default().Log(req.Context(), level, "readyz.state",
		slog.String("subsystem", "cache"),
		slog.String("status", body.Status),
		slog.String("reason", why.reason),
		slog.String("unsynced_rbac_informers", strings.Join(why.unsynced, ",")),
		slog.Uint64("rbac_rebuild_panics", why.panics),
		slog.Int64("elapsed_s", int64(dispatchers.Phase1SinceProcessStart().Seconds())))
}

// The warming reasons once Phase 1 is done and readiness's RBAC half does not
// hold yet (#1231).
const (
	// ReasonRBACSnapshotIncomplete: an RBAC informer has not finished its
	// initial LIST; the log line names it.
	ReasonRBACSnapshotIncomplete = "rbac_snapshot_incomplete"
	// ReasonRBACInitialPublishPending: every RBAC informer has synced and the
	// initial publish has not completed; the log line carries the rebuild panics.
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
//     it: a pod whose RBAC LISTs never complete stays 503, and its log names them.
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
// @Tags probes
// @Router /readyz [get]
func ReadyCheck() http.HandlerFunc {
	var states readyzLog
	return func(wri http.ResponseWriter, req *http.Request) {
		body, why := readiness()
		code := http.StatusServiceUnavailable
		if body.Status == "ready" {
			code = http.StatusOK
		}
		wri.Header().Set("Content-Type", "application/json")
		wri.WriteHeader(code)
		_ = json.NewEncoder(wri).Encode(body)
		states.note(req, body, why)
	}
}
