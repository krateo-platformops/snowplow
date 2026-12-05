// internal_dispatch_predial.go — #677 (1): branch C's authorize-before-dial
// step for a per-identity GET-by-name, and the typed re-gate Forbidden that both
// branch C deny points return.
//
// See the call site in dispatchViaInternalRESTConfig for the why. This file
// holds the pieces that have to be shared or seamed:
//
//   - preDialAuthzNamespace decides WHICH namespace the pre-dial evaluation
//     runs against, and refuses to decide when it cannot be sure: a namespaced
//     GVR whose ref carries no namespace is never authorized cluster-wide, and a
//     scope lookup that fails falls back to the post-fetch path.
//   - newRegateForbidden / isRegateDenied: a per-identity re-gate deny is a
//     *apierrors.StatusError Forbidden (byte-identical message to the pre-#677
//     post-fetch deny, the #681 canonical identity-free text) wrapped in a
//     marker type, so resolve.go classifies it as a per-identity forbidden (F1)
//     without parsing text.
//   - snowplow_internal_dispatch_predial_total{outcome}: a closed set.

package api

import (
	"context"
	"errors"
	"expvar"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// preDialScopeFn resolves whether a GVR is namespaced, through the process-wide
// SA discovery singleton (shape metadata only). A seam ONLY so the hermetic arms
// can answer without a cluster; production never reassigns it.
var preDialScopeFn = dynamic.SharedSAScopeForGVR

// postFetchRegateFn is the post-fetch re-gate. A seam ONLY so the P3-m mutation
// arm can remove it and prove it is load-bearing; production never reassigns it.
var postFetchRegateFn = filterGetByRBAC

// preDialAuthzNamespace returns the namespace the pre-dial `get` evaluation runs
// against, and ok=false when the pre-dial step must NOT decide (fall back to the
// post-fetch path, which judges the object the apiserver returns):
//
//   - a non-empty ref namespace is used as is (a namespaced GET);
//   - an empty ref namespace is a cluster-wide evaluation ONLY when discovery
//     says the GVR is cluster-scoped. A namespaced GVR with an empty namespace,
//     or a scope that cannot be resolved, falls back.
func preDialAuthzNamespace(gvr schema.GroupVersionResource, namespace string) (string, bool) {
	if namespace != "" {
		return namespace, true
	}
	namespaced, err := preDialScopeFn(gvr)
	if err != nil || namespaced {
		return "", false
	}
	return "", true
}

// regateDeniedError marks a branch C per-identity re-gate deny. It unwraps to the
// Forbidden *StatusError, so apierrors.IsForbidden and the error text are
// exactly the pre-#677 ones.
type regateDeniedError struct{ status *apierrors.StatusError }

func (e *regateDeniedError) Error() string { return e.status.Error() }
func (e *regateDeniedError) Unwrap() error { return e.status }

// SnowplowDecided makes the deny a redact.SnowplowDecider: snowplow decided it
// from RBAC, so a log line that reports it carries err.deny_by=snowplow (#1708),
// whatever the call site.
func (e *regateDeniedError) SnowplowDecided() bool { return true }

// newRegateForbidden builds the deny both branch C GET deny points return. Its
// text IS the #681 canonical identity-free message (canonicalForbiddenMessage).
func newRegateForbidden(gvr schema.GroupVersionResource, namespace, name string) error {
	return newRegateForbiddenVerb(gvr, namespace, name, "get")
}

// newRegateForbiddenVerb is the per-identity deny of verb on (gvr, namespace,
// name) that snowplow decides from RBAC, for a GET-by-name ("get") or a LIST
// ("list", name "", newListForbidden). canonicalForbiddenMessage is its text,
// so the deny and the apiserver's own 403 for the same path are recorded with
// one body.
func newRegateForbiddenVerb(gvr schema.GroupVersionResource, namespace, name, verb string) error {
	return &regateDeniedError{status: apierrors.NewForbidden(gvr.GroupResource(), name,
		errors.New(forbiddenReason(verb, namespace, name)))}
}

// forbiddenReason is the identity-free reason of a deny. A named object keeps
// the "<ns>/<name>" form the GET deny has always carried (objects.Get shares
// it); a collection names its scope the way the apiserver does — "at the
// cluster scope" or "in the namespace "<ns>"" — never a dangling "/".
func forbiddenReason(verb, namespace, name string) string {
	switch {
	case name != "":
		return fmt.Sprintf("user not authorized to %s %s/%s", verb, namespace, name)
	case namespace == "":
		return fmt.Sprintf("user not authorized to %s at the cluster scope", verb)
	default:
		return fmt.Sprintf("user not authorized to %s in the namespace %q", verb, namespace)
	}
}

// isRegateDenied reports whether err is a per-identity deny snowplow decided
// from RBAC: a branch C re-gate deny, or a served LIST's deny (#961).
func isRegateDenied(err error) bool {
	var e *regateDeniedError
	return errors.As(err, &e)
}

// authorizedNotFoundError marks a branch C NotFound on a GET-by-name whose
// per-identity pre-dial authorization ALLOWED the read (#1080 N2): the
// identity may `get` the object and it does not exist. It unwraps to the
// apiserver's error, so apierrors.IsNotFound and the error text are unchanged.
type authorizedNotFoundError struct{ err error }

func (e *authorizedNotFoundError) Error() string { return e.err.Error() }
func (e *authorizedNotFoundError) Unwrap() error { return e.err }

func newAuthorizedNotFound(err error) error { return &authorizedNotFoundError{err: err} }

// isAuthorizedNotFound reports whether err is a branch C NotFound returned
// after the per-identity pre-dial authorization allowed the read.
func isAuthorizedNotFound(err error) bool {
	var e *authorizedNotFoundError
	return errors.As(err, &e)
}

// --- snowplow_internal_dispatch_predial_total{outcome} -----------------------

const (
	preDialAllowed       = "allowed"
	preDialDenied        = "denied"
	preDialScopeFallback = "scope_fallback"
)

// PreDialOutcomes is the closed outcome set, in emit order.
var PreDialOutcomes = []string{preDialAllowed, preDialDenied, preDialScopeFallback}

var preDialCounts [3]atomic.Uint64

func recordPreDial(outcome string) {
	for i, o := range PreDialOutcomes {
		if o == outcome {
			preDialCounts[i].Add(1)
			return
		}
	}
}

// PreDialCount is one {outcome} cell.
type PreDialCount struct {
	Outcome string
	Count   uint64
}

// PreDialSnapshot returns every outcome cell, zeros included.
func PreDialSnapshot() []PreDialCount {
	out := make([]PreDialCount, len(PreDialOutcomes))
	for i, o := range PreDialOutcomes {
		out[i] = PreDialCount{Outcome: o, Count: preDialCounts[i].Load()}
	}
	return out
}

// RecordPreDialForTest moves one outcome cell through the production counter.
// Tests only.
func RecordPreDialForTest(outcome string) { recordPreDial(outcome) }

var preDialExpvarOnce sync.Once

// CFG-1: the same Disabled() gate as every other cache-side publisher in this
// package.
func init() {
	if cache.Disabled() {
		return
	}
	preDialExpvarOnce.Do(func() {
		expvar.Publish("snowplow_internal_dispatch_predial_total", expvar.Func(func() any {
			m := map[string]uint64{}
			for _, c := range PreDialSnapshot() {
				m[c.Outcome] = c.Count
			}
			return m
		}))
	})
}

// compile-time: the seam keeps filterGetByRBAC's signature.
var _ func(context.Context, schema.GroupVersionResource, *unstructured.Unstructured) bool = postFetchRegateFn
