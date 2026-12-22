// Package dispatchers maps each handled GVR (restactions and widgets) to its
// HTTP handler and drives the resolve-and-serve path behind /call,
// including the L1 resolved-output cache lookup, refresh registration, and
// in-process nested-call seam. It also hosts the prewarm engine and the
// phase-1 walker that replays frontend navigation at boot (and on CRUD) to
// populate the caches ahead of real traffic.
package dispatchers

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	idynamic "github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

func All() map[string]http.Handler {
	return map[string]http.Handler{
		restActionsHandlerKey: RESTAction(),
		widgetsHandlerKey:     Widgets(),
	}
}

// The keys of All(): the handler HandlerKey routes a /call to.
const (
	restActionsHandlerKey = "restactions.templates.krateo.io"
	widgetsHandlerKey     = "widgets.templates.krateo.io"
)

// HandlerKey is THE routing of a /call: the key of All() whose handler serves a
// request for (gv, resource). The /call dispatcher (handlers.Dispatcher) looks
// the handler up with it, and the prewarm walk classifies a declared child with
// it (#1850), so the two cannot disagree on what serves a path. A key All() does
// not hold means no resolve handler: the request falls through to the raw
// apiserver passthrough.
func HandlerKey(gv schema.GroupVersion, resource string) string {
	if resource == "restactions" {
		return "restactions." + gv.Group
	}
	return gv.Group
}

// RegisterRefreshHandlers wires the L1 resolved-output cache refresher
// callbacks for every refreshable handler kind — "restactions",
// "widgets", and (Ship 0.30.117) "apistage". MUST be called AFTER
// ResolvedCache() is built (so the cache singleton exists) and BEFORE
// cache.StartRefresher (so the worker pool sees populated handlers on
// first dequeue). A kind missing from this registry is silently
// TTL-only — the refresher counts skippedNoHandler and never re-resolves
// it (the 0.30.116 -> 0.30.117 AC-E3 defect).
//
// Ship C (0.30.112): the handlers are REAL — each delegates to the
// shared resolveAndPopulateL1, which re-resolves the entry from its own
// ResolvedKeyInputs under the entry's own identity and Put()s the fresh
// bytes back into L1. resolveAndPopulateL1 installs WithL1KeyContext
// internally so the resolver re-records dep edges (the inner object set
// may have changed since the original resolve). It only ever Put()s —
// never evicts — so the stale-while-revalidate contract
// (feedback_l1_invalidation_delete_only.md) holds.
//
// Ship 0.30.113 Part B: the refresh runs as a BACKGROUND task with no
// live per-user bearer token, so resolveAndPopulateL1 needs the snowplow
// ServiceAccount endpoint + *rest.Config as the re-resolve TRANSPORT
// (the widget resolver reads xcontext.UserConfig directly). saRC is the
// in-cluster *rest.Config main.go already built from rest.InClusterConfig;
// the SA endpoint is obtained here once via idynamic.ServiceAccountEndpoint
// (the SAME singleton Phase 1 uses) and captured in the closure — never
// rebuilt per refresh. The re-resolve still runs under the entry's OWN
// Username+Groups identity for RBAC correctness; the SA pair only carries
// the apiserver client-config — no per-user token is stored. When the SA
// endpoint is unavailable (unit test / outside-cluster) the refresh runs
// identity-only exactly as before — graceful degradation.
//
// A non-nil error from resolveAndPopulateL1 propagates to the refresher,
// which requeues the key with bounded exponential backoff (capped — see
// refresher.go Part A). A legacy nil-Inputs entry never reaches here —
// the refresher skips it before dispatching a handler.
func RegisterRefreshHandlers(saRC *rest.Config) {
	var saEP *endpoints.Endpoint
	if ep, err := idynamic.ServiceAccountEndpoint(); err != nil {
		// log-ctx-waiver: boot: main wires the refresher once at start
		slog.Warn("refresher.no_sa_transport",
			slog.String("subsystem", "cache"),
			redact.UpstreamErr(err),
			slog.String("effect", "background refresh runs identity-only; widget-kind re-resolves that read xcontext.UserConfig will fail and drop to TTL after the requeue cap"),
		)
	} else {
		saEP = ep
	}
	if saRC == nil {
		// log-ctx-waiver: boot: main wires the refresher once at start
		slog.Warn("refresher.no_sa_rest_config",
			slog.String("subsystem", "cache"),
			slog.String("effect", "background refresh has no SA *rest.Config; object-fetch sites fall back to the per-user kubeconfig path which fails for a synthetic identity"),
		)
	}
	refreshFunc := func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		// resolveAndPopulateL1 computes the canonical key from `in`,
		// installs WithL1KeyContext, builds the entry's own identity
		// context (plus the SA transport), re-resolves, re-checks
		// liveness, and Put()s. The `key` argument is redundant with
		// ComputeKey(in) — the shared path recomputes it so prewarm
		// (Ship F) can reuse the body without a pre-known key.
		return resolveAndPopulateL1(ctx, in, saEP, saRC)
	}
	cache.RegisterRefreshFunc("restactions", refreshFunc)
	cache.RegisterRefreshFunc("widgets", refreshFunc)
	// Ship 0.30.117 — AC-E3 fix. Ship E (0.30.116) added the "apistage"
	// L1 entry kind but RegisterRefreshHandlers never registered a
	// handler for it, so an apistage entry off the refresher queue hit a
	// nil handler -> skippedNoHandler -> silently TTL-only, never
	// refreshed (the dep-scoped refresh AC-E3 promised). The SAME
	// refreshFunc closure serves it: the resolve-once seam already routes
	// CacheEntryClassApistage (resolve_populate.go re-resolves the owning
	// RESTAction, whose in-loop key-swap re-Puts the stage entry).
	cache.RegisterRefreshFunc(cache.CacheEntryClassApistage, refreshFunc)
	// Ship G (0.30.16x) — AC-G.5: the same refresher serves the identity-
	// free widget content layer. resolveOnceFn dispatches by
	// inputs.CacheEntryClass; resolveOnceProd routes
	// CacheEntryClassWidgetContent to resolveWidgetForRefresh (the same
	// path the per-user "widgets" entries take, since BOTH classes re-
	// resolve via widgets.Resolve and the F2 walker's Put site uses the
	// EXACT same Resolve call). The class-aware identity-free key
	// composition lives in ComputeKey, so the re-Put lands under the
	// content key correctly.
	cache.RegisterRefreshFunc(cache.CacheEntryClassWidgetContent, refreshFunc)
	// Ship 4a (0.30.198) — register the refresher for the page-independent
	// RAFullList cell. The SAME refreshFunc closure serves it: resolveOnceFn
	// routes CacheEntryClassRAFullList to resolveRAFullListForRefresh (an
	// UNPAGINATED RA re-resolve returning the Status map, byte-identical to
	// the apiref serve-path Put). resolveAndPopulateL1 PRESERVES the
	// resident pin on the re-Put so a dirty-mark never demotes a prewarmed
	// expensive cell to the transient LRU. Without this registration a
	// RAFullList entry off the queue would hit a nil handler → skippedNoHandler
	// → silently TTL-only (the 0.30.116 AC-E3 defect class).
	cache.RegisterRefreshFunc(cache.CacheEntryClassRAFullList, refreshFunc)
}
