// nondial_jq_error_metrics.go — #341 observability for the NON-dial evalJQ
// site cleaned up as the #302 sibling: the templated endpointRef.name render
// (evalEndpointRef). It does not DIAL the rendered value — a jq error there
// fails SAFE (a name-miss 404) — so pre-#341 the error was SILENTLY swallowed
// by evalJQ (masqueraded as a garbage name). #341 routes it through evalJQE
// and SURFACES the error: behaviour is byte-identical (still a miss), but a
// mis-authored RA is now observable via a bounded DEBUG line at the site AND
// this per-site counter, instead of invisible.
//
// #1815 — the second site, the cluster-list collapse's GVR-derivation probe
// (cluster_list_gvr_probe), is gone with the collapse.
//
// This is CLEANLINESS/OBSERVABILITY, not a garbage-dial fix — the dial-class
// (payload/header) was #302.
//
// NOTE (#311-class): /debug/vars-only — there is no expvar→OTLP bridge, so these
// reasons are visible at /debug/vars, not ClickStack. OTLP wiring is out of
// #341 scope, tracked with the rest of the family.

package api

import (
	"expvar"
	"sync"
	"sync/atomic"
)

// #341 per-site reason key — the stable metric label value (also the DEBUG
// site tag):
//   - endpoint_ref_name (evalEndpointRef) — a jq error in a templated
//     endpointRef.name → a downstream Secret miss (honest-error posture).
const (
	nondialEndpointRefName = "endpoint_ref_name"
)

// nondialJQError counts jq eval errors surfaced at the NON-dial sites, per
// site. Package-level atomics — safe to Add/Load without external locking.
var nondialJQError struct {
	endpointRefName atomic.Uint64
}

// bumpNondialJQError increments the per-site counter. An unknown reason is a
// no-op (bounded, compile-time key set — no per-input cardinality).
func bumpNondialJQError(reason string) {
	switch reason {
	case nondialEndpointRefName:
		nondialJQError.endpointRefName.Add(1)
	}
}

// NondialJQErrorByReason returns the process-wide count for one site. Exported
// so the #341 falsifier can assert the error is COUNTED (surfaced), not just
// logged (feedback_measurement_use_expvar_not_log_tails).
func NondialJQErrorByReason(reason string) uint64 {
	switch reason {
	case nondialEndpointRefName:
		return nondialJQError.endpointRefName.Load()
	}
	return 0
}

// NondialJQErrorTotal returns the process-wide total across the sites.
func NondialJQErrorTotal() uint64 {
	return nondialJQError.endpointRefName.Load()
}

var nondialJQErrorExpvarOnce sync.Once

func init() { registerNondialJQErrorExpvar() }

// registerNondialJQErrorExpvar publishes snowplow_nondial_jq_error_total to
// /debug/vars as a PER-SITE object {endpoint_ref_name}.
// NOT gated on cache mode — the site runs on every RA resolve (cache on or
// off), so the counter must always be observable; it is therefore listed in the
// CFG-1 nonCacheInitPublishers exception (cfg1_structural_test.go). Idempotent
// (sync.Once).
func registerNondialJQErrorExpvar() {
	nondialJQErrorExpvarOnce.Do(func() {
		expvar.Publish("snowplow_nondial_jq_error_total", expvar.Func(func() any {
			return map[string]uint64{
				nondialEndpointRefName: nondialJQError.endpointRefName.Load(),
			}
		}))
	})
}
