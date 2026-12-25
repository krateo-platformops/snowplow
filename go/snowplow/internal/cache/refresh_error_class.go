// refresh_error_class.go — #608: a refresh failure is never `unknown` again.
//
// THE DEFECT THIS NAMES. On krateo-057 50,189 refreshes failed with the text
// `resolveAndPopulateL1 widgets/<name>: resolve widget: unknown`. The inner
// error was a 403 Forbidden on the discovery request in front of the CRD GET
// (client-go cannot decode a Status body on .Raw(), so its message is the
// literal "unknown"), and widgets.Resolve then relabelled it as a 400. Nothing
// in the log said which hop failed, on which object, or what kind of failure
// it was, so the cause took a day of tracing.
//
// Two pieces close it:
//
//   - ResolveStageError: every failing stage of a widget resolve wraps its
//     error with a fixed prefix naming the stage and the object, and keeps
//     the chain intact (%w semantics), so errors.As still reaches the real
//     *apierrors.StatusError underneath.
//   - ClassifyRefreshError: a CLOSED set of failure classes computed from the
//     apimachinery reason/code, plus the stage. The refresher stamps both on
//     refresher.refresh_failed and counts them, so a regression of this shape
//     reads as `forbidden` at `validate` the moment it happens.
package cache

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/statusdetails"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/discovery"
)

// Resolve stages of a widget resolve, in pipeline order. Closed set.
const (
	ResolveStageApiRef        = "apiref"
	ResolveStageWidgetData    = "widget_data"
	ResolveStageResourcesRefs = "resources_refs"
	ResolveStageValidate      = "validate"
	// ResolveStageRefetch is the refresher's re-fetch of the cell's OWN CR
	// (objects.Get in resolveOnceProd), before any resolver runs (#630).
	ResolveStageRefetch = "refetch"
	// ResolveStageNone is the stage of an error that did not come out of a
	// staged hop (an encode failure, a decline, a TOCTOU drift).
	ResolveStageNone = "none"
)

// refreshStages is the closed stage set, in counter-index order.
var refreshStages = [...]string{
	ResolveStageNone, ResolveStageApiRef, ResolveStageWidgetData,
	ResolveStageResourcesRefs, ResolveStageValidate, ResolveStageRefetch,
}

// Refresh failure classes. Closed set — a new class is a code change, never a
// free-form string, so the counter's cardinality is bounded by construction.
const (
	RefreshErrForbidden     = "forbidden"
	RefreshErrUnauthorized  = "unauthorized"
	RefreshErrNotFound      = "not_found"
	RefreshErrTimeout       = "timeout"
	RefreshErrUnavailable   = "unavailable"
	RefreshErrSchemaInvalid = "schema_invalid"
	RefreshErrDiscovery     = "discovery"
	RefreshErrJQ            = "jq"
	RefreshErrUnclassified  = "unclassified"
	// RefreshErrDestinationRefused (#1131): the destination policy refused the
	// address a stage's endpoint resolved to. Nothing was sent.
	RefreshErrDestinationRefused = "destination_refused"
	// RefreshErrTypeNotInstalled (#1414): a read's type is not served by the
	// apiserver (objects.Get's 424). Not a not_found: no object was deleted,
	// so it never takes the self-gone eviction, which is for a definite 404
	// alone. It keeps the requeue budget (a CRD re-registration clears inside
	// it) and at the drop point the cell stays resident and known-stale.
	RefreshErrTypeNotInstalled = "type_not_installed"
	// RefreshErrRedirectRefused (#1481): snowplow refused to follow a redirect
	// the stage's upstream answered (#729), reported as a 502 with snowplow's
	// own reason RedirectRefused. Deterministic, yet it keeps the requeue
	// budget as before (IsNonRetryableRefreshError is unchanged).
	RefreshErrRedirectRefused = "redirect_refused"
	// RefreshErrBadGateway (#1481): any other 502. A gateway in front of the
	// upstream failed. Read from the code: a 502 carries no Kubernetes reason
	// (credhttp/reason.go), and InternalError, which client-go and plumbing
	// give it, is a 500's reason.
	RefreshErrBadGateway = "bad_gateway"
	// RefreshErrServerError (#1481): a 5xx other than 500, 502, 503 and 504
	// (501, 505, 507, 508, 599, ...), read from the code for the same reason.
	RefreshErrServerError = "server_error"
)

// refreshClasses is the closed class set, in counter-index order.
var refreshClasses = [...]string{
	RefreshErrForbidden, RefreshErrUnauthorized, RefreshErrNotFound,
	RefreshErrTimeout, RefreshErrUnavailable, RefreshErrSchemaInvalid,
	RefreshErrDiscovery, RefreshErrJQ, RefreshErrDestinationRefused, RefreshErrTypeNotInstalled,
	RefreshErrRedirectRefused, RefreshErrBadGateway, RefreshErrServerError,
	RefreshErrUnclassified,
}

// ResolveStageError carries the failing stage of a resolve and a fixed prefix
// naming it and the object, wrapping the original error.
type ResolveStageError struct {
	Stage  string
	Prefix string
	// APIRef is the RESTAction the failed step resolved, "<namespace>/<name>",
	// "" when the step has none.
	APIRef string
	Err    error
}

func (e *ResolveStageError) Error() string { return e.Prefix + ": " + e.Err.Error() }
func (e *ResolveStageError) Unwrap() error { return e.Err }

// WrapResolveStage wraps err with its stage and prefix; nil stays nil.
func WrapResolveStage(stage, prefix string, err error) error {
	if err == nil {
		return nil
	}
	return &ResolveStageError{Stage: stage, Prefix: prefix, Err: err}
}

// ResolveStageOf returns the innermost-wrapping stage of err, or
// ResolveStageNone.
func ResolveStageOf(err error) string {
	var se *ResolveStageError
	if errors.As(err, &se) {
		return se.Stage
	}
	return ResolveStageNone
}

// ResolveAPIRefOf returns the RESTAction of the stage that ResolveStageOf names,
// "" when that stage has none.
func ResolveAPIRefOf(err error) string {
	var se *ResolveStageError
	if errors.As(err, &se) {
		return se.APIRef
	}
	return ""
}

// ClassifyRefreshError maps a refresh error onto the closed class set and its
// resolve stage. Order matters: a context deadline that wraps an apierror is a
// timeout; a typed apiserver status beats any heuristic below it.
func ClassifyRefreshError(err error) (class, stage string) {
	stage = ResolveStageOf(err)
	if err == nil {
		return RefreshErrUnclassified, stage
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return RefreshErrTimeout, stage
	}
	switch {
	case apierrors.IsForbidden(err):
		return RefreshErrForbidden, stage
	case apierrors.IsUnauthorized(err):
		return RefreshErrUnauthorized, stage
	case apierrors.IsNotFound(err):
		return RefreshErrNotFound, stage
	case destinationRefused(err):
		return RefreshErrDestinationRefused, stage
	case typeNotInstalled(err):
		return RefreshErrTypeNotInstalled, stage
	case redirectRefused(err):
		return RefreshErrRedirectRefused, stage
	// #1481 — the code decides before any reason does: a 502 or another 5xx
	// without a reason of its own code is read as what its code says, never
	// as the InternalError (a 500's reason) client-go or plumbing gives it.
	case statusCodeOf(err) == http.StatusBadGateway:
		return RefreshErrBadGateway, stage
	case serverErrorCode(statusCodeOf(err)):
		return RefreshErrServerError, stage
	case apierrors.IsTimeout(err), apierrors.IsServerTimeout(err):
		return RefreshErrTimeout, stage
	case apierrors.IsServiceUnavailable(err), apierrors.IsInternalError(err),
		apierrors.IsTooManyRequests(err):
		return RefreshErrUnavailable, stage
	case apierrors.IsBadRequest(err) && stage == ResolveStageValidate:
		// widgets.Resolve emits a 400 at validate ONLY for a genuine
		// schema-validation failure (#608); every other validate error keeps
		// its own status.
		return RefreshErrSchemaInvalid, stage
	}
	if discovery.IsGroupDiscoveryFailedError(err) || meta.IsNoMatchError(err) {
		return RefreshErrDiscovery, stage
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return RefreshErrTimeout, stage
	}
	if stage == ResolveStageWidgetData {
		// The widgetData stage is a pure jq evaluation over the apiRef
		// result; a non-apiserver error there is the template.
		return RefreshErrJQ, stage
	}
	return RefreshErrUnclassified, stage
}

// IsNonRetryableRefreshError reports a refresh failure that cannot clear
// inside the requeue budget, so the refresher sends it to the drop point on
// the first attempt (#608 Q2 ruling). A 403 is the apiserver's authorization
// decision for this identity: the same request is refused again at every
// backoff step (on 057, 89% of a burst's failures were retries that could not
// succeed). The drop point does NOT evict it: one 403 is not a determinism
// proof, and an eviction is a cold navigation (#547 ruling). The entry stays
// resident and served; the next dirty mark retries it.
//
// #1131 — a refused destination cannot clear either: the policy gives the same
// answer until the endpoint's address changes, and each requeue is a whole
// resolve. Same drop point, same known-stale entry, same retry on the next dirty
// mark, which is also what picks up a corrected endpoint.
func IsNonRetryableRefreshError(err error) bool {
	return err != nil && (apierrors.IsForbidden(err) || destinationRefused(err))
}

// typeNotInstalled reports snowplow's own decision that a read's type is not
// installed (#1414): the Go type objects.Get alone creates. Never a status's
// code (#1426 F2) and never its details (#1429): a status an upstream's body
// shaped to look like it is not this.
func typeNotInstalled(err error) bool {
	var tni *statusdetails.TypeNotInstalledError
	return errors.As(err, &tni)
}

// redirectRefused reports a stage failure whose reason is snowplow's refusal of
// a redirect (#729). Only snowplow records that reason: trustedReason drops it
// from an upstream answer (#714).
func redirectRefused(err error) bool {
	return apierrors.ReasonForError(err) == metav1.StatusReason(credhttp.RedirectRefusedReason)
}

// statusCodeOf is the HTTP code of the apiserver status err carries, 0 if none.
func statusCodeOf(err error) int {
	var s apierrors.APIStatus
	if !errors.As(err, &s) {
		return 0
	}
	return int(s.Status().Code)
}

// serverErrorCode reports a 5xx that is not 500, 502, 503 or 504: the codes
// with no class of their own (#1481, RefreshErrServerError).
func serverErrorCode(code int) bool {
	switch code {
	case http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return false
	}
	return code >= 500 && code <= 599
}

// destinationRefused reports a stage failure whose reason is the destination
// policy's. Only snowplow records that reason: trustedReason drops it from an
// upstream answer (#714).
func destinationRefused(err error) bool {
	return apierrors.ReasonForError(err) == metav1.StatusReason(credhttp.DestinationRefusedReason)
}

// refreshFailedByClass counts refresh failures per (class, stage). Fixed-size,
// lock-free, bounded cardinality.
var refreshFailedByClass [len(refreshClasses)][len(refreshStages)]atomic.Uint64

func classIndex(class string) int {
	for i, c := range refreshClasses {
		if c == class {
			return i
		}
	}
	return len(refreshClasses) - 1 // unclassified
}

func stageIndex(stage string) int {
	for i, s := range refreshStages {
		if s == stage {
			return i
		}
	}
	return 0 // none
}

func recordRefreshFailedClass(class, stage string) {
	refreshFailedByClass[classIndex(class)][stageIndex(stage)].Add(1)
}

// RefreshFailedClassCount is one non-zero (class, stage) cell.
type RefreshFailedClassCount struct {
	Class string
	Stage string
	N     uint64
}

// RefreshFailedByClassSnapshot returns every non-zero (class, stage) count,
// for the expvar and OTLP publishers.
func RefreshFailedByClassSnapshot() []RefreshFailedClassCount {
	var out []RefreshFailedClassCount
	for ci, c := range refreshClasses {
		for si, s := range refreshStages {
			if n := refreshFailedByClass[ci][si].Load(); n > 0 {
				out = append(out, RefreshFailedClassCount{Class: c, Stage: s, N: n})
			}
		}
	}
	return out
}

// ResetRefreshFailedByClassForTest zeroes the per-class counters. TEST-ONLY.
func ResetRefreshFailedByClassForTest() {
	for ci := range refreshFailedByClass {
		for si := range refreshFailedByClass[ci] {
			refreshFailedByClass[ci][si].Store(0)
		}
	}
}
