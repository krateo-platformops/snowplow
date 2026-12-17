package handlers

import (
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

// shadowParityBody is the JSON body both shadow-parity routes return: the one
// boolean that is the whole of the toggle's observable state. No per-identity
// data, no cache bodies — the toggle gates a dark measurement, nothing keyed.
type shadowParityBody struct {
	Enabled bool `json:"enabled"`
}

// DebugShadowParityGet is the read half of the v7 Step-2 shadow-parity toggle
// surface (#272).
//
// GET /debug/shadow-parity → 200 {"enabled": <rbac.ShadowParityEnabled()>}
//
// PURE READ. One atomic Load, no mutation, no request body, no per-identity
// data. It works cache-on AND cache-off: the toggle is a process-local flag in
// package rbac with no cache dependency, so this reports its state regardless of
// the cache subsystem flag (unlike /debug/store, it has nothing to read from the
// informer store).
//
// PROCESS-LOCAL (per-pod). The toggle it reports is a process-local atomic
// (rbac/shadow_hook.go): each pod carries its own state. A restart resets it to
// its BOOT value — default-off, or on if SHADOW_PARITY_ENABLED is set for the pod
// (#367). A measurement that FLIPS this at runtime via the POST sibling MUST
// therefore pin to a single pod — a multi-pod Deployment would report and flip
// whichever replica the request happened to land on (#272 acceptance C4); the env
// backing, by contrast, applies uniformly to every replica at boot. The effective
// state + source is published on /debug/vars (snowplow_v7_shadow_parity{enabled,
// source}) so a latency-acceptance window can ASSERT enabled==0 instead of trusting
// the default (#367).
//
// GATE. Mounted behind the SAME /debug gate as its siblings (debug_routes.go:
// middleware.RefreshAuth, then since #1362 middleware.DebugAuthz). Reading it
// needs `get` on its path, and flipping it via the POST sibling needs `post`
// (nonResourceURLs ["/debug/*"]). Any holder of that grant may flip it. That is a
// deliberate, accepted blast radius: the shadow-parity hook is read-only and
// panic-isolated and changes no verdict, no served byte and no cache key
// (rbac/shadow_hook.go), so flipping it perturbs no served traffic — it only
// turns the dark parity MEASUREMENT on or off.
//
// @Summary Read the v7 shadow-parity toggle
// @Description Read-only report of the process-local, default-off shadow-parity observability toggle. Pure atomic read; mutates nothing; works cache-on and cache-off. The toggle is per-pod, so a measurement that flips it must pin to one pod.
// @ID debug-shadow-parity-get
// @Produce json
// @Success 200 {object} shadowParityBody
// @Tags debug
// @Security Bearer
// @Failure 401 {object} response.Status "no valid token (Authorization header or session cookie)"
// @Failure 403 {object} response.Status "the caller holds no RBAC grant for this path (nonResourceURLs /debug/*, the request's verb)"
// @Failure 503 {object} response.Status "the authorization cannot be decided yet (RBAC snapshot not built, review unavailable) or authn's keys cannot be fetched"
// @Router /debug/shadow-parity [get]
func DebugShadowParityGet() http.HandlerFunc {
	return func(wri http.ResponseWriter, _ *http.Request) {
		wri.Header().Set("Content-Type", "application/json")
		wri.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(wri).Encode(shadowParityBody{Enabled: rbac.ShadowParityEnabled()})
	}
}

// DebugShadowParitySet is the write half of the shadow-parity toggle surface
// (#272).
//
// POST /debug/shadow-parity?enabled=true|false → 200 {"enabled": <live state>}
//
// The `enabled` query parameter is parsed with strconv.ParseBool. An ABSENT or
// UNPARSEABLE value is a 400, never a silent guess — the same "a diagnostic that
// answers about a different thing than the one asked for is worse than an error"
// convention debug_store.go's parseGVRParam applies. There is no request body.
//
// HONEST COMMITTED-STATE REPORT. After the write, the handler reads the toggle
// BACK and returns the LIVE state, not an echo of the input, so the response is
// what the process actually committed. (The two agree in the normal case; the
// read-back is the contract, not an optimisation.)
//
// PROCESS-LOCAL and AUTHN-ONLY: see DebugShadowParityGet — the same per-pod
// scoping (C4) and the same accepted authn-only blast radius apply. Flipping the
// toggle changes no served verdict/byte/key; it only enables or disables the
// dark parity measurement, whose on-cluster arm runs in a cache-ON window (the
// parity counters are cache-only expvars) (#272 acceptance C5).
//
// @Summary Flip the v7 shadow-parity toggle
// @Description Turn the process-local, default-off shadow-parity observability toggle on or off. `enabled` is parsed with strconv.ParseBool; absent or unparseable is a 400. Returns the committed live state read back after the write, not an echo. Per-pod; changes no served verdict/byte/key.
// @ID debug-shadow-parity-set
// @Produce json
// @Param enabled query string true "true|false (strconv.ParseBool)"
// @Success 200 {object} shadowParityBody
// @Failure 400 {string} string "missing or unparseable enabled"
// @Tags debug
// @Security Bearer
// @Failure 401 {object} response.Status "no valid token (Authorization header or session cookie)"
// @Failure 403 {object} response.Status "the caller holds no RBAC grant for this path (nonResourceURLs /debug/*, the request's verb)"
// @Failure 503 {object} response.Status "the authorization cannot be decided yet (RBAC snapshot not built, review unavailable) or authn's keys cannot be fetched"
// @Router /debug/shadow-parity [post]
func DebugShadowParitySet() http.HandlerFunc {
	return func(wri http.ResponseWriter, req *http.Request) {
		// #909 — the toggle is a state change, so every request is recorded
		// (AUDIT-4): a flip as a success, an unparseable value as snowplow's
		// own refusal (denied, invalid_request, no status code).
		ev := ShadowParityRoute().Asked(req)
		v, err := strconv.ParseBool(req.URL.Query().Get("enabled"))
		if err != nil {
			http.Error(wri, "enabled must be a boolean (true|false)", http.StatusBadRequest)
			ev.Outcome, ev.DenialReason, ev.Message = audit.OutcomeDenied, audit.DenialInvalidRequest, shadowParityRefused
			audit.EmitRoute(req.Context(), ev)
			return
		}
		rbac.SetShadowParityEnabled(v)
		enabled := rbac.ShadowParityEnabled()
		ev.Outcome, ev.StatusCode, ev.Message = audit.OutcomeSuccess, http.StatusOK, "enabled="+strconv.FormatBool(enabled)
		audit.EmitRoute(req.Context(), ev)
		wri.Header().Set("Content-Type", "application/json")
		wri.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(wri).Encode(shadowParityBody{Enabled: enabled})
	}
}

// ShadowParityPath is the toggle's route path: the record's url.path, the
// request writer's non-resource target (audit v0.12.0). The route's own path,
// never the URL received (a gateway may have rewritten its prefix; the
// received URI is krateo.request.uri).
const ShadowParityPath = "/debug/shadow-parity"

// shadowParityAction is the toggle's krateo.action (#909, the lead's ruling:
// camelCase, as call.dryRun).
const shadowParityAction = "debug.shadowParity"

// shadowParityRefused is the body of a refused toggle: the rule, never the
// value the caller sent.
const shadowParityRefused = "refused: enabled must be a boolean"

// ShadowParityRoute is the audit descriptor of POST /debug/shadow-parity: every
// request asks to flip the toggle, a state change, so every one is recorded.
// The target is the route's path (url.path): the toggle is a per-process flag,
// no Kubernetes object and no external endpoint. Verb post (the apiserver's
// non-resource rule), method POST; a write, so dry_run=false.
func ShadowParityRoute() audit.Route {
	return audit.Route{Asked: func(*http.Request) audit.Event {
		return audit.Event{
			Action:     shadowParityAction,
			Verb:       audit.MethodVerb(http.MethodPost),
			HTTPMethod: http.MethodPost,
			URLPath:    ShadowParityPath,
		}
	}}
}
