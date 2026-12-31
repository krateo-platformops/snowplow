// stage_failure.go — #709: keep the upstream status of a stage that failed
// WITHOUT continueOnError, so the RESTAction resolver can report it.
//
// THE DEFECT. Since #313 C-A a per-item stage failure never truncates the
// resolve: the error is recorded under the stage's errorKey and the remaining
// items and stages run. The Go error the worker builds for a stage without
// continueOnError (itemErrs[i]) was only ever logged at Debug and dropped, so
// api.Resolve returned a dict and nothing else. When the RESTAction's own
// filter then could not produce a value from that dict (it reads the failed
// stage, finds nothing, and yields no output — jq `empty`), the resolver
// handed "" to the JSON decoder and the request failed as
// `500 InternalError: unexpected end of JSON input`. The apiserver had said
// 404 NotFound, naming the missing object; that answer was gone.
//
// WHAT THIS KEEPS. recordItemError wraps a non-continueOnError item error into
// a *stageItemFailure that carries the status the stage recorded (code,
// reason, message). After each stage, the first such failure in item order —
// and across stages, the first failing stage in topological order — becomes
// the resolve's StageFailure. Deterministic whatever order concurrent items
// finish in.
//
// WHERE THE CODE AND REASON COME FROM, in order:
//  1. the value recorded under errorKey, when it is a Status map with a code —
//     the external fetch's upstream Status, the #681 canonical forbidden body;
//  2. a typed *apierrors.StatusError in the item error's chain (the
//     internal-rest-config dial, which records a plain string);
//  3. otherwise 500 InternalError.
//
// THE MESSAGE NEVER COMES FROM THE UPSTREAM (identity, #681 S1 generalised).
// An upstream message can name the requester for ANY status, not only a 403:
// the apiserver's Forbidden text ("User \"alice\" cannot …"), an endpointRef
// host echoing the caller in a 404 or a 429, a dial error naming the
// requester's <user>-clientconfig Secret or a certificate CN. So the message
// is composed only from the status code and the request's own coordinates —
// the stage's path as the RESTAction wrote it, after templating — exactly as
// the canonical forbidden body is (per_identity_forbidden.go):
//   - an apiserver path: the apiserver's own phrasing rebuilt from (resource,
//     namespace, name): `<resource> "<name>" not found` for a 404, the
//     canonical forbidden text for a 403, otherwise the coordinates plus the
//     code and its status text;
//   - any other path: the code and its status text only — never the URL,
//     which can carry credentials (#523).
// Two failures have no upstream to quote, and say so instead of "upstream
// answered": a page budget that ended the exchange (#1115) and a destination
// the policy refused (#1131), whose text is snowplow's own.
// The upstream's full message is still recorded under the stage's errorKey
// and logged at the dispatch site, exactly as before.
//
// WHAT IT DOES NOT CHANGE. The dict, the errorKey values, the stage outcomes,
// the stage-error sink bumps and every Put gate are exactly as before: the
// failure is an additional return, read only by restactions.Resolve, and only
// when the RESTAction's filter cannot produce a value (see restactions.go).

package api

import (
	"errors"
	"fmt"
	"net/http"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/statusdetails"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// StageFailure is the first stage of a resolve that failed without
// continueOnError: the stage name and the upstream status it recorded.
type StageFailure struct {
	Stage   string
	Code    int
	Reason  string
	Message string

	// redirect is the upstream's 3xx when Code was mapped to 502 (#729).
	redirect int
	// budget (#1115) is the page-budget exhaustion that ended the stage's
	// exchange: snowplow cut it, so the message says so, never "upstream
	// answered".
	budget *pagebudget.ExhaustedError
	// refusal is snowplow's own text for a call it did not send, so nothing
	// answered: the destination policy's (#1131: the address and its range, never
	// the URL), or that the work has no caller (#1870). Or for an answer it did not
	// use: too large, or with an alias (answer_size.go).
	refusal string
	// notInstalled (#1429) is snowplow's own decision that the type of the
	// object a `resolve: true` stage resolves in-process is not installed
	// (objects.Get's error, from the nested call). No upstream answered: the
	// failure is reported as that decision (Err), never rebuilt from its code.
	notInstalled *statusdetails.TypeNotInstalledError
	// notServed (#1858, not_served.go) is the not-served candidates of the
	// resolve, set (finalFailure) only when every failure that can fail it is
	// one. Err keeps them on the error it rebuilds, so the seed can ask
	// discovery whether the types are served; the code, reason and message
	// are the apiserver's 404 as before.
	notServed []*notServedCandidate
	// perIdentity (#1476) is set when the stage's item failed with an expected
	// per-identity deny (IsPerIdentityDenied: a re-gate deny, the caller's own
	// Forbidden). Err marks its error as one, so the site that reports the
	// failed resolve (a widget's apiRef) classifies it by type.
	perIdentity bool
	// snowplowDecided (#1708) is set, at record time and from the item's error,
	// when the refusal that failed the stage was snowplow's own decision (a
	// re-gate deny, redact.DenyBy). Err rebuilds a StatusError from Code, which
	// carries no origin, so the decider is recorded here and put back on the
	// error, and a line that reports it says deny_by=snowplow.
	snowplowDecided bool
}

// Err is the failure as the error a caller reports: snowplow's own
// type-not-installed decision when that is what failed the stage (#1429), so
// the answer names the missing type; else StatusError.
func (f *StageFailure) Err(raNamespace, raName string) error {
	if f == nil {
		return nil
	}
	if f.notInstalled != nil {
		return fmt.Errorf("restaction %s/%s stage %q failed: %w", raNamespace, raName, f.Stage, f.notInstalled)
	}
	var err error = f.StatusError(raNamespace, raName)
	if f.perIdentity {
		err = MarkPerIdentityDenied(err)
	}
	if f.snowplowDecided {
		err = redact.SnowplowDeny(err) // #1708
	}
	return withCandidates(err, f.notServed) // #1858
}

// StatusError renders the failure as a typed apiserver status, so every
// caller that maps errors.As(*apierrors.StatusError) to an HTTP answer (the
// widget and RESTAction /call handlers) and every classifier that reads
// apierrors.Is* (the refresher, the seed) sees the upstream code and reason.
// The message names the RESTAction and the stage, then the canonical message
// (canonicalStageMessage) — never the upstream's own text.
func (f *StageFailure) StatusError(raNamespace, raName string) *apierrors.StatusError {
	if f == nil {
		return nil
	}
	return &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Code:    int32(f.Code),
		Reason:  metav1.StatusReason(f.Reason),
		Message: fmt.Sprintf("restaction %s/%s stage %q failed: %s", raNamespace, raName, f.Stage, f.Message),
	}}
}

// stageItemFailure is the item error of a stage without continueOnError. It
// keeps the text the worker built (Error) and its cause chain (Unwrap) so the
// Debug join line is unchanged, and adds the recorded status.
type stageItemFailure struct {
	err     error
	failure StageFailure
}

func (e *stageItemFailure) Error() string { return e.err.Error() }
func (e *stageItemFailure) Unwrap() error { return e.err }

// itemErrorValue (#1115) is the errorKey value of a stage item that failed
// with err on a branch that records the error's text (in-process resolve,
// content serve, internal rest config, discovery): the page budget's 504
// Timeout Status when the budget ended it — the value branch E records, so
// every branch's stage outcome reads Timeout — else err's text, as before.
func itemErrorValue(err error) any {
	if st, ok := credhttp.BudgetStatus(err); ok {
		if m, merr := response.AsMap(st); merr == nil {
			return m
		}
	}
	return err.Error()
}

// causedItemError is a branch-E item error whose fetch failed in a way the stage
// must report as itself: the page budget ended it (#1115) or the destination
// policy refused it (#1131). The worker's text, unchanged, with the fetch's
// error as its cause, so newStageItemFailure can read it.
type causedItemError struct {
	text  string
	cause error
}

func (e *causedItemError) Error() string { return e.text }
func (e *causedItemError) Unwrap() error { return e.cause }

// newStageItemFailure derives the stage's code and reason from what
// recordItemError recorded (accumVal) and the worker's item error.
func newStageItemFailure(stage string, accumVal any, itemErr error) *stageItemFailure {
	f := StageFailure{Stage: stage}
	if m, ok := accumVal.(map[string]any); ok {
		if code := statusCodeOf(m["code"]); code > 0 {
			f.Code = code
			f.Reason, _ = m["reason"].(string)
		}
	}
	if f.Code == 0 {
		var se *apierrors.StatusError
		if errors.As(itemErr, &se) {
			f.Code = int(se.ErrStatus.Code)
			f.Reason = string(se.ErrStatus.Reason)
		}
	}
	// #1115 — an exchange the request's page budget ended (a client-go read
	// records a plain string, so the chain is what carries it): 504 Timeout.
	var be *pagebudget.ExhaustedError
	if errors.As(itemErr, &be) {
		f.budget = be
		if f.Code == 0 {
			f.Code = http.StatusGatewayTimeout
			f.Reason = credhttp.BudgetStatusReason
		}
	}
	// #1429 — the in-process resolve's target is of a type that is not
	// installed: the error chain carries objects.Get's own error.
	errors.As(itemErr, &f.notInstalled)
	// #1476 — an expected per-identity deny, by type.
	f.perIdentity = IsPerIdentityDenied(itemErr)
	// #1708 — who decided it, from the original error, before it is rebuilt.
	f.snowplowDecided = redact.DenyBy(itemErr) == redact.DenyBySnowplow
	// #1131 — the destination policy refused the dial: the error chain, never a
	// recorded value, says so. Or snowplow refused the answer for its size.
	st, ok := credhttp.DestinationStatus(itemErr)
	if !ok {
		st, ok = answerRefusalStatus(itemErr)
	}
	if ok {
		f.refusal = st.Message
		if f.Code == 0 {
			f.Code = int(st.Code)
			f.Reason = string(st.Reason)
		}
	}
	// #1870 — the stage needs a caller's token and there is no caller.
	var nc *noCallerError
	if errors.As(itemErr, &nc) {
		f.refusal = "not sent: " + nc.why
	}
	// The same for a stage that got no token for its target (target_token.go).
	if nt := (*targetTokenError)(nil); errors.As(itemErr, &nt) {
		f.refusal = nt.Error()
	}
	if f.Code == 0 {
		f.Code = http.StatusInternalServerError
	}
	// #729 — a 3xx is not an answer a client can act on. A credentialed dial
	// never follows a redirect (#723/#724, internal/credhttp), so a stage that
	// got one failed because the upstream misbehaved (or is an attack): report
	// 502 Bad Gateway, never a bare 302 with no Location. The 3xx itself stays
	// in the canonical message and under the stage's errorKey. #1481: with
	// snowplow's own reason, RedirectRefused, so the refresher classes the
	// deterministic refusal as itself (redirect_refused).
	if f.Code >= 300 && f.Code < 400 {
		f.redirect = f.Code
		f.Code = http.StatusBadGateway
		f.Reason = credhttp.RedirectRefusedReason
	}
	// #1481 — the reason never names another code than f.Code
	// (credhttp/reason.go): an upstream's 502, or client-go's (its
	// NewGenericServerResponse says InternalError for any 5xx body that is not
	// a Status), carries no reason, so no classifier reads it as InternalError.
	// A reason that agrees, or is not a Kubernetes one (DestinationRefused,
	// RedirectRefused), is kept; a missing one is derived from the code.
	f.Reason = credhttp.ReasonAgreeing(f.Reason, f.Code)
	if f.Reason == "" {
		f.Reason = string(credhttp.ReasonForCode(f.Code))
	}
	return &stageItemFailure{err: itemErr, failure: f}
}

// canonicalStageMessage is the identity-free message for a stage that failed
// with code on call: built from the code and the call's own coordinates only.
func canonicalStageMessage(code int, call httpcall.RequestOptions) string {
	return stageMessage(code, fmt.Sprintf("upstream answered %d %s", code, http.StatusText(code)), call)
}

// canonicalRedirectMessage is canonicalStageMessage for a stage whose
// upstream answered a redirect (#729): reported as 502, it names the 3xx.
func canonicalRedirectMessage(redirect int, call httpcall.RequestOptions) string {
	return stageMessage(http.StatusBadGateway, redirectAnswer(redirect), call)
}

// redirectAnswer says that the upstream answered a redirect, without where to.
func redirectAnswer(code int) string {
	return fmt.Sprintf("upstream answered %d %s, a redirect snowplow does not follow", code, http.StatusText(code))
}

// stageMessage builds the identity-free message from code, the "answered"
// clause and the call's own coordinates.
func stageMessage(code int, answered string, call httpcall.RequestOptions) string {
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(call.Path)
	if !ok {
		return answered
	}
	gr := gvr.GroupResource()
	verb := ptr.Deref(call.Verb, http.MethodGet)
	switch {
	case code == http.StatusNotFound && name != "":
		return apierrors.NewNotFound(gr, name).Error()
	case code == http.StatusForbidden:
		return canonicalForbiddenMessage(gvr, ns, name, rbacVerbOf(verb, name))
	}
	target := gr.String()
	if name != "" {
		target = fmt.Sprintf("%s %q", target, name)
	}
	if ns != "" {
		target += fmt.Sprintf(" in namespace %q", ns)
	}
	return target + ": " + answered
}

// rbacVerbOf is the RBAC verb of an HTTP verb on the parsed coordinate.
func rbacVerbOf(verb, name string) string {
	switch verb {
	case http.MethodPost:
		return "create"
	case http.MethodPut:
		return "update"
	case http.MethodPatch:
		return "patch"
	case http.MethodDelete:
		return "delete"
	}
	return readVerbFor(name)
}

// statusCodeOf reads a Status map's code: a json.Unmarshal'd float64 or the
// int response.AsMap produces.
func statusCodeOf(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case float64:
		return int(n)
	}
	return 0
}

// firstStageFailure returns the failure of the lowest-index item that failed
// without continueOnError, with its identity-free message built from that
// item's call, or nil. itemErrs[i] is calls[i]'s slot.
func firstStageFailure(itemErrs []error, calls []httpcall.RequestOptions) *StageFailure {
	for i, err := range itemErrs {
		var sf *stageItemFailure
		if errors.As(err, &sf) {
			f := sf.failure
			var call httpcall.RequestOptions
			if i < len(calls) {
				call = calls[i]
			}
			switch {
			case f.notInstalled != nil:
				// #1429 — snowplow's own sentence: the type, and nothing else.
				f.Message = f.notInstalled.Message
			case f.budget != nil:
				// #1115 — the ExhaustedError's text is identity-free by
				// construction (phase, cause, attempts; no host).
				f.Message = stageMessage(f.Code, f.budget.Error(), call)
			case f.refusal != "":
				// #1131, #1870 — nothing was sent, so nothing answered; or the answer
				// was not used (answer_size.go). All are snowplow's own text.
				f.Message = stageMessage(f.Code, f.refusal, call)
			case f.redirect != 0:
				f.Message = canonicalRedirectMessage(f.redirect, call)
			default:
				f.Message = canonicalStageMessage(f.Code, call)
			}
			return &f
		}
	}
	return nil
}
