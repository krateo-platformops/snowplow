// Package absence is the ONE decision about a GET of an object a servable
// informer does not hold (#1668): when the in-process evaluator says the caller
// may `get` those exact coordinates, the object's absence is answered 404 from
// the informer, without the apiserver round trip the miss used to pay. The
// caller may read the object, so learning that it does not exist leaks nothing.
//
// A DENY is never answered here. The apiserver also authorizes through a
// webhook (GKE's IAM authorizer) that snowplow's in-process RBAC cannot see, so
// a local deny can be a spurious 403 for an IAM-granted caller; and a local 403
// for a missing object, beside the apiserver's answer for an existing one, would
// tell the caller which exists by timing alone. A denied read, missing or
// existing alike, and any read this cannot decide, goes to the apiserver, with
// the same path, timing and body.
//
// Both read sites call Decide and adapt only its output: objects.Get (a 404
// status) and the RESTAction stage resolver (an errorKey value and item error).
// The servable check, the authorization, every fall-through condition and the
// metric live here and nowhere else.
//
// The package sits below both callers (it imports cache, rbac and dynamic only),
// so neither gains an import edge on the other.
package absence

import (
	"context"
	"log/slog"
	"sync/atomic"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Verdict is what Decide concluded.
type Verdict int

const (
	// Undecided: the read goes on to the apiserver exactly as before.
	Undecided Verdict = iota
	// NotFound: the caller may `get` the object and the informer does not hold it.
	NotFound
)

// Counter outcomes (the closed label set of snowplow_objects_informer_absence_total).
const (
	OutcomeNotFound = "not_found"
	// OutcomeDeniedDeferred counts a missing object whose caller the in-process
	// evaluator denies: sent to the apiserver, which answers (and may allow it
	// through a webhook authorizer snowplow cannot see).
	OutcomeDeniedDeferred = "denied_deferred"
)

// Outcomes is the closed outcome set.
var Outcomes = []string{OutcomeNotFound, OutcomeDeniedDeferred}

var counts = map[string]*atomic.Uint64{
	OutcomeNotFound:       new(atomic.Uint64),
	OutcomeDeniedDeferred: new(atomic.Uint64),
}

// Snapshot returns the answered-absence counts by outcome.
func Snapshot() map[string]uint64 {
	out := make(map[string]uint64, len(counts))
	for k, v := range counts {
		out[k] = v.Load()
	}
	return out
}

// ResetForTest zeroes the counters. TEST-ONLY.
func ResetForTest() {
	for _, v := range counts {
		v.Store(0)
	}
}

// RecordForTest moves a counter the way an answered absence does. TEST-ONLY.
func RecordForTest(outcome string) {
	if c, ok := counts[outcome]; ok {
		c.Add(1)
	}
}

// ScopeFn resolves whether a GVR is namespaced, through the process-wide
// ServiceAccount discovery singleton (shape metadata only). A seam only so the
// hermetic arms can answer without a cluster; production never reassigns it.
var ScopeFn = dynamic.SharedSAScopeForGVR

// Decision is Decide's answer, with the coordinates it was made for.
type Decision struct {
	Verdict   Verdict
	GVR       schema.GroupVersionResource
	Namespace string
	Name      string
}

// NotFoundError is the NotFound the apiserver answers for the coordinates.
func (d Decision) NotFoundError() error {
	return apierrors.NewNotFound(d.GVR.GroupResource(), d.Name)
}

// EvaluateGet is the in-process evaluation of the ctx identity's `get` of
// (gvr, namespace, name) (resourceNames honoured; the verdict never depends on
// the object's content). decided is false when no verdict was reached: no
// identity on ctx (noIdentity), or an evaluator error (err). It is the single
// evaluation both an object in hand (objects.filterGetByRBAC) and an absent one
// (Decide) read.
func EvaluateGet(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) (allowed, decided, noIdentity bool, err error) {
	user, uerr := xcontext.UserInfo(ctx)
	if uerr != nil {
		return false, false, true, uerr
	}
	opts := rbac.ObjectCheck(user.Username, user.Groups, "get", rbac.TargetOf(gvr, namespace, name))
	// The caller discards matchedBindingUID: skip the CRB/RB stable-sort.
	opts.SkipBindingUID = true
	allowed, _, err = rbac.EvaluateRBAC(ctx, opts)
	if err != nil {
		return false, false, false, err
	}
	return allowed, true, false, nil
}

// Decide answers whether a GET of (gvr, namespace, name) is settled by the
// informer alone: NotFound, or Undecided, which means "ask the apiserver, as
// before". It is Undecided whenever any of these holds: the cache is off,
// passthrough or metadata-only; the GVR's informer is not servable (not
// registered, not synced, watch broken, type unconfirmed); the informer HOLDS
// the object (the caller serves it); there is no identity or the evaluator
// errored (no published RBAC snapshot included); a namespaced GVR is read with
// no namespace (never authorized cluster-wide here); or the in-process evaluator
// DENIES the caller (counted as denied_deferred, never answered here). Generic
// over every GVR.
//
// Allowed and absent: NotFound, counted once (no identity, GVR or name on the
// counter).
func Decide(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) Decision {
	d := Decision{GVR: gvr, Namespace: namespace, Name: name}
	if cache.Disabled() {
		return d
	}
	rw := cache.Global()
	if rw == nil || rw.IsPassthrough() || rw.IsMetadataOnly(gvr) || !rw.IsServable(gvr) {
		return d
	}
	if _, hit := rw.GetObject(ctx, gvr, namespace, name); hit {
		return d
	}
	if namespace == "" {
		if namespaced, err := ScopeFn(gvr); err != nil || namespaced {
			return d
		}
	}
	allowed, decided, noIdentity, err := EvaluateGet(ctx, gvr, namespace, name)
	if !decided {
		// The apiserver answers; this is not a failure of the read.
		xcontext.Logger(ctx).Debug("absence.undecided",
			slog.String("gvr", gvr.String()), slog.String("namespace", namespace), slog.String("name", name),
			slog.Bool("no_identity", noIdentity), slog.Bool("evaluator_error", err != nil && !noIdentity))
		return d
	}
	if !allowed {
		counts[OutcomeDeniedDeferred].Add(1)
		return d
	}
	counts[OutcomeNotFound].Add(1)
	d.Verdict = NotFound
	return d
}
