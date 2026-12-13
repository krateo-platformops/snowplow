package api

// unserved_answer.go — #1817: the stage resolver's read site of the absent-
// group answer (cache.AnswerUnservedGroup). A stage path on a resource whose
// API group the apiserver does not serve used to be dialled on every resolve
// and its 404 recorded as a stage error, which the Put-gate declines: nothing
// remembered the answer, so every seed unit of every seed pass dialled it
// again. The apiserver's answer for such a path is final until the group is
// served, so it is recorded without a dial, as a definite answer the cell may
// hold (the same Put-gate admission #1080's definite NotFound has), and the
// cell is dirty-marked when discovery serves the group (cache side).
//
// WHOSE ANSWER. The answer is the one the skipped dial would have carried:
//
//   - Branch C (the ServiceAccount rest.Config of an internal driver: the
//     seed, the refresher): the dial is the ServiceAccount's, so the answer is
//     the ServiceAccount's 404. A GET-by-name keeps branch C's own order: the
//     per-identity pre-dial authorization (#677) runs first and its deny is
//     still the 403 it always was. internal_dispatch.go returns
//     errUnservedResource there.
//   - The requester's own dial (answerUnservedForRequester): the apiserver
//     authorizes before it routes, so an RBAC-denied requester is answered 403
//     even for a path nothing serves. So the requester is authorized first, as
//     #1668 does: an in-process allow is answered the 404 with no dial; a deny
//     or an undecided verdict (no identity, no published snapshot, an
//     evaluator error) is dialled, and the apiserver answers — it may also
//     allow through a webhook authorizer snowplow cannot see.
//
// Discovery uncertainty is never absence: AnswerUnservedGroup holds only on a
// successful ServerGroups that lacks the group (#119's three-state rule).

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	xcontext "github.com/krateo-platformops/plumbing/context"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// unservedMessage is the apiserver's message for a path no API it serves
// handles (genericapiserver's NotFound handler), verbatim.
const unservedMessage = "the server could not find the requested resource"

// unservedResourceError is branch C's answer for a resource whose group the
// apiserver does not serve: the apiserver's own 404 Status, not dialled.
type unservedResourceError struct{ status *apierrors.StatusError }

func (e *unservedResourceError) Error() string { return e.status.Error() }
func (e *unservedResourceError) Unwrap() error { return e.status }

// errUnservedResource builds the answer.
func errUnservedResource() error {
	return &unservedResourceError{status: &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Message: unservedMessage,
		Reason:  metav1.StatusReasonNotFound,
		Details: &metav1.StatusDetails{},
		Code:    http.StatusNotFound,
	}}}
}

// isUnservedResource reports whether err is branch C's not-served answer.
func isUnservedResource(err error) bool {
	var e *unservedResourceError
	return errors.As(err, &e)
}

// answerUnservedForRequester answers a read on the requester's own dial (the
// branches after branch C) when the resource's group is not served and the
// requester may read it; it reports whether the item was answered. Only a
// plain GET of a parseable apiserver path on this cluster is considered.
func (r *resolveRun) answerUnservedForRequester(ctx context.Context, dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions) bool {
	if !isPlainGet(call.Verb) || !targetsOwnCluster(ctx) {
		return false
	}
	gvr, namespace, name, ok := cache.ParseAPIServerPathToDep(call.Path)
	if !ok || !cache.AnswerUnservedGroup(ctx, gvr) {
		return false
	}
	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		return false // no identity: the apiserver answers
	}
	opts := rbac.ObjectCheck(user.Username, user.Groups, readVerbFor(name), rbac.TargetOf(gvr, namespace, name))
	opts.SkipBindingUID = true
	allowed, _, err := rbac.EvaluateRBAC(ctx, opts)
	if err != nil || !allowed {
		return false // denied or undecided: the apiserver answers
	}
	r.recordUnservedAnswer(dictMu, itemErrs, id, i, call, "unserved-requester")
	return true
}

// recordUnservedAnswer records the apiserver's not-served 404 for this item:
// the failure line (an unchanged repeat in the cell's round logs at DEBUG,
// failure_log.go), the canonical 404 Status under errorKey, the item error a
// stage without continueOnError carries, the NotFound stage outcome, and a
// bump of the definite-answer sink at the same site as the stage-error bump —
// so the Put-gate admits the cell (DenialOnly) and the answer is held until
// the group is served. Not external: nothing was dialled.
func (r *resolveRun) recordUnservedAnswer(dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions, dispatch string) {
	r.log.Log(r.ctx, FailureLogLevel(r.ctx, slog.LevelWarn, stageFailureTarget(id, call.Path), failureClassOfCode(http.StatusNotFound)),
		"api call response failure", slog.String("name", id),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName),
		redact.PathAttr("path", call.Path),
		slog.String("dispatch", dispatch),
		redact.UpstreamStatus(http.StatusNotFound, string(metav1.StatusReasonNotFound), unservedMessage))
	var itemErr error
	if !call.ContinueOnError {
		itemErr = fmt.Errorf("api %s item %d failed: %s", id, i, unservedMessage)
	}
	r.recordItemError(dictMu, itemErrs, id, i, call.ErrorKey, canonicalNotFoundBody(unservedMessage),
		statusSample(http.StatusNotFound, string(metav1.StatusReasonNotFound), unservedMessage), itemErr)
	notePerIdentityForbidden(r.ctx, false)
}
