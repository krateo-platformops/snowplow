// Package absence is the ONE decision about a GET of an object a servable
// informer does not hold (#1668): authorize the caller's `get` on those exact
// coordinates with the in-process evaluator, then answer 404 (allowed) or 403
// (denied) without the apiserver round trip the miss used to pay. It is the
// apiserver's own order, so a caller without access never learns whether the
// object exists.
//
// Both read sites call Decide and adapt only the output shape: objects.Get
// (a response status) and the RESTAction stage resolver (an errorKey value and
// item error). The servable check, the authorization, every fall-through
// condition and the metric live here and nowhere else.
//
// The package sits below both callers (it imports cache, rbac and dynamic only),
// so neither gains an import edge on the other.
package absence

import (
	"context"
	"errors"
	"fmt"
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
	// Forbidden: the caller may not `get` it (whether or not it exists).
	Forbidden
)

// Counter outcomes (the closed label set of snowplow_objects_informer_absence_total).
const (
	OutcomeNotFound  = "not_found"
	OutcomeForbidden = "forbidden"
)

// Outcomes is the closed outcome set.
var Outcomes = []string{OutcomeNotFound, OutcomeForbidden}

var counts = map[string]*atomic.Uint64{
	OutcomeNotFound:  new(atomic.Uint64),
	OutcomeForbidden: new(atomic.Uint64),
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
	// Username is the requester the 403's apiserver wording names (to that
	// requester only; never logged, never a label).
	Username string
}

// NotFoundError is the NotFound the apiserver answers for the coordinates.
func (d Decision) NotFoundError() error {
	return apierrors.NewNotFound(d.GVR.GroupResource(), d.Name)
}

// ForbiddenError is the Forbidden the apiserver's RBAC authorizer answers a
// caller with no `get` grant on the coordinates.
func (d Decision) ForbiddenError() error {
	msg := fmt.Sprintf("User %q cannot get resource %q in API group %q", d.Username, d.GVR.Resource, d.GVR.Group)
	if d.Namespace == "" {
		msg += " at the cluster scope"
	} else {
		msg += fmt.Sprintf(" in the namespace %q", d.Namespace)
	}
	return apierrors.NewForbidden(d.GVR.GroupResource(), d.Name, errors.New(msg))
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

// snapshotUnpublished is #677's RC1 signal: the RBAC snapshot the evaluator
// reads is not published yet. With the cache off the evaluator asks the
// apiserver, so it never applies.
func snapshotUnpublished() bool {
	if cache.Disabled() {
		return false
	}
	return cache.Global() == nil || cache.LiveRBACSnapshot() == nil
}

// Decide answers whether a GET of (gvr, namespace, name) is settled by the
// informer alone. Verdict Undecided means "ask the apiserver, as before", and
// is the answer whenever any of these holds: the cache is off, passthrough or
// metadata-only; the GVR's informer is not servable (not registered, not
// synced, watch broken, type unconfirmed); the informer HOLDS the object (the
// caller serves it); there is no identity or the evaluator errored; a namespaced
// GVR is read with no namespace (never authorized cluster-wide here); or the
// verdict is a deny while no RBAC snapshot is published. Generic over every GVR.
//
// Allowed and absent: NotFound. Denied: Forbidden, the same whether or not the
// object exists. Each answered absence is counted once (no identity, GVR or name
// on the counter).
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
	if allowed {
		counts[OutcomeNotFound].Add(1)
		d.Verdict = NotFound
		return d
	}
	if snapshotUnpublished() {
		return d
	}
	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		return d
	}
	counts[OutcomeForbidden].Add(1)
	d.Verdict = Forbidden
	d.Username = user.Username
	return d
}
