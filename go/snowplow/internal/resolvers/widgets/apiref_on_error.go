// apiref_on_error.go — #1697: a widget that opts in renders its template when its
// apiRef fails.
//
// THE CONTRACT. A Widget carrying the annotation
//
//	krateo.io/api-ref-on-error: template
//
// is rendered, when its apiRef cannot be resolved, from a stand-in for the apiRef
// result, `{"available": false, "reason": "<class>", "status": <code or 0>}`, and
// the resolve does not set status.error. The widget's own widgetDataTemplate
// decides what "not available" looks like. Absent, or any other value: nothing
// changes, the apiRef failure is the widget's error.
//
// `reason` is one of the closed set ApiRefFailure* below, chosen from the TYPE of
// the failure (a Status code, a deadline, a jq phase), never from its text: the
// stand-in is a response body, and an upstream message, a jq message or an
// identity must not reach one (#1682/#1688/#1692). `status` is the Status code
// the failure carries, else 0.
//
// A body rendered from the stand-in is never stored. The resolve bumps the
// stage-error sink as degraded (cache.StageErrorSink.BumpDegraded), the same
// Put-gate input a failed resourcesRef gives (resourcesrefs.failedRef): the
// verdict declines the Put as transient (put_verdict.go), so the next request or
// refresh resolves the real apiRef again. Cache keys and identity handling are
// untouched: the stand-in carries nothing of the requester.
//
// Not covered by the opt-in: a reserved-extras refusal (the caller's error) and a
// cancelled context (the requester left): neither is an apiRef failure.

package widgets

import (
	"context"
	"errors"
	"net"
	"net/http"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ApiRefOnErrorAnnotation is the opt-in annotation; ApiRefOnErrorTemplate is
// its only value that changes behaviour.
const (
	ApiRefOnErrorAnnotation = "krateo.io/api-ref-on-error"
	ApiRefOnErrorTemplate   = "template"
)

// The closed set of `reason` values of the stand-in.
const (
	ApiRefFailureForbidden   = "Forbidden"
	ApiRefFailureNotFound    = "NotFound"
	ApiRefFailureTimeout     = "Timeout"
	ApiRefFailureJQCompile   = "JQCompile"
	ApiRefFailureJQRuntime   = "JQRuntime"
	ApiRefFailureUpstream5xx = "Upstream5xx"
	ApiRefFailureUnavailable = "Unavailable"
)

// ApiRefFailureClasses is the closed set, in doc order.
var ApiRefFailureClasses = []string{
	ApiRefFailureForbidden, ApiRefFailureNotFound, ApiRefFailureTimeout,
	ApiRefFailureJQCompile, ApiRefFailureJQRuntime, ApiRefFailureUpstream5xx,
	ApiRefFailureUnavailable,
}

// apiRefOnErrorTemplate reports whether w opted in.
func apiRefOnErrorTemplate(w *Widget) bool {
	return w.GetAnnotations()[ApiRefOnErrorAnnotation] == ApiRefOnErrorTemplate
}

// apiRefStandIn is the stand-in for a failed apiRef result, or ok false when err
// is not one the opt-in covers.
func apiRefStandIn(err error) (ds map[string]any, reason string, ok bool) {
	if _, refused := api.AsReservedExtrasError(err); refused || errors.Is(err, context.Canceled) {
		return nil, "", false
	}
	reason, code := classifyApiRefFailure(err)
	return map[string]any{"available": false, "reason": reason, "status": code}, reason, true
}

// classifyApiRefFailure is the failure's class and Status code (0 when it
// carries none). It reads types and codes only, never a message.
func classifyApiRefFailure(err error) (reason string, code int) {
	var st interface{ Status() metav1.Status }
	if errors.As(err, &st) {
		s := st.Status()
		code = int(s.Code)
		switch {
		case code == http.StatusForbidden:
			return ApiRefFailureForbidden, code
		case code == http.StatusNotFound:
			return ApiRefFailureNotFound, code
		case code == http.StatusRequestTimeout || code == http.StatusGatewayTimeout ||
			s.Reason == metav1.StatusReasonTimeout || s.Reason == metav1.StatusReasonServerTimeout:
			return ApiRefFailureTimeout, code
		case code >= 500:
			return ApiRefFailureUpstream5xx, code
		}
		return ApiRefFailureUnavailable, code
	}
	var ne net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
		return ApiRefFailureTimeout, 0
	}
	if phase, ok := jqsupport.PhaseIn(err); ok {
		if phase == jqsupport.FaultRuntime {
			return ApiRefFailureJQRuntime, 0
		}
		return ApiRefFailureJQCompile, 0
	}
	return ApiRefFailureUnavailable, 0
}

// markApiRefDegraded makes the Put-gate decline the body rendered from the
// stand-in.
func markApiRefDegraded(ctx context.Context, reason string) {
	cache.StageErrorSinkFromContext(ctx).BumpDegraded("apiRef", "apiRef failed; rendered from the error marker: "+reason)
}
