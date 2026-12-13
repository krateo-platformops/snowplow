package api

// unserved_answer.go — #1817: the stage resolver's read site of the absent-
// group answer (cache.AnswerUnservedGroup). A stage path on a resource at an
// API group/version the apiserver does not serve used to be dialled on every
// resolve and its 404 recorded as a stage error, which the Put-gate declines:
// nothing remembered the answer, so every seed unit of every seed pass dialled
// it again. The apiserver's answer for such a path is final until the
// group/version is served, so it is recorded without a dial, as a definite
// answer the cell may hold (the same Put-gate admission #1080's definite
// NotFound has), and the cell is dirty-marked when discovery serves the
// group/version (cache side).
//
// WHOSE ANSWER. The apiserver authorizes a request before it routes it, from
// the request's attributes alone (RequestInfoFactory): for a path nothing
// serves, a requester without the grant is answered 403, never 404. So the
// answer is given only for a read the requester may make, decided on the
// apiserver's own attributes (authorizeUnservedRead): the verb (get, list, or
// watch for ?watch=true), the group and resource, the namespace and name the
// URL carries — no scope lookup, which the apiserver cannot do for a resource
// it does not serve either. A subresource is never answered (branch C's own
// subresource gate; the requester's path is dialled).
//
//   - Branch C (the ServiceAccount rest.Config of an internal driver: the
//     seed, the refresher): an identity-free read (rbac.ServesUnnarrowed) is
//     the ServiceAccount's own 404. Any other identity — a cohort
//     representative — is authorized first: allowed → the 404; denied → the
//     typed re-gate 403 (#961's answer for the same caller), never a stored
//     404; undecided → the dial, as before. internal_dispatch.go.
//   - The requester's own dial (answerUnservedForRequester), in the #1668
//     shape: an in-process allow is answered the 404 with no dial; a deny or
//     an undecided verdict is dialled, and the apiserver answers — it may also
//     allow through a webhook authorizer snowplow cannot see.
//
// Only a recorded answer is registered for the re-resolve
// (cache.NoteUnservedAnswer, in recordUnservedAnswer), and not an identity-free
// one (#1819 review N3): branch C's answer to the snowplow ServiceAccount's own
// read (rbac.ServesUnnarrowed: the Phase-1 walk, the content prewarm, the
// refresher's identity-free class, an identity-free populate) feeds an
// identity-free cell, and #681's DenialOnly never admits a stage error into an
// identity-free class: that cell never holds the answer, so there is nothing
// to re-resolve. The read is still answered with no dial. The requester path
// applies the same predicate (#1819 review round 5 N-b).
//
// Discovery uncertainty is never absence: AnswerUnservedGroup holds only on a
// fresh, successful discovery list that reports its failed versions, does not
// serve the group/version, and has no failed version in the group.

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
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// unservedMessage is the apiserver's message for a path no API it serves
// handles (genericapiserver's NotFound handler), verbatim.
const unservedMessage = "the server could not find the requested resource"

// unservedResourceError is branch C's answer for a resource the apiserver
// does not serve: the apiserver's own 404 Status, not dialled. gvr is the
// resource answered, for the registration; identityFree marks the snowplow
// ServiceAccount's own read, which is not registered.
type unservedResourceError struct {
	status       *apierrors.StatusError
	gvr          schema.GroupVersionResource
	identityFree bool
}

func (e *unservedResourceError) Error() string { return e.status.Error() }
func (e *unservedResourceError) Unwrap() error { return e.status }

// errUnservedResource builds the answer for gvr; identityFree is branch C's
// serveUnnarrowed.
func errUnservedResource(gvr schema.GroupVersionResource, identityFree bool) error {
	return &unservedResourceError{gvr: gvr, identityFree: identityFree, status: &apierrors.StatusError{ErrStatus: metav1.Status{
		Status:  metav1.StatusFailure,
		Message: unservedMessage,
		Reason:  metav1.StatusReasonNotFound,
		Details: &metav1.StatusDetails{},
		Code:    http.StatusNotFound,
	}}}
}

// unservedResourceOf reports whether err is branch C's not-served answer, the
// resource it answered, and whether the answer is identity-free.
func unservedResourceOf(err error) (gvr schema.GroupVersionResource, identityFree, ok bool) {
	var e *unservedResourceError
	if errors.As(err, &e) {
		return e.gvr, e.identityFree, true
	}
	return schema.GroupVersionResource{}, false, false
}

// unservedVerdict is the in-process authorization of a read of an unserved
// path for the identity on the ctx.
type unservedVerdict int

const (
	unservedUndecided unservedVerdict = iota // dial: the apiserver answers
	unservedAllowed                          // the 404, with no dial
	unservedDenied                           // the 403
)

// authorizeUnservedRead evaluates, for the identity on ctx, the request the
// apiserver authorizes for a GET of path (path and query, as dialled): the
// apiserver's own RequestInfoFactory reads its attributes
// (audit.KubernetesObject), and the check is built from them with
// rbac.ObjectCheck (get) or rbac.CollectionCheck (list, watch: the verb and a
// metadata.name fieldSelector from the query). It returns the verdict and the
// verb. Undecided: no identity, an evaluator error, a subresource, or
// attributes that are not the parsed (gvr, namespace, name) — the dial
// answers.
func authorizeUnservedRead(ctx context.Context, path string, gvr schema.GroupVersionResource, namespace, name string) (unservedVerdict, string) {
	info, ok := audit.KubernetesObject(http.MethodGet, path)
	if !ok || info.Subresource != "" || info.APIGroup != gvr.Group || info.APIVersion != gvr.Version ||
		info.Resource != gvr.Resource || info.Namespace != namespace {
		return unservedUndecided, ""
	}
	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		return unservedUndecided, ""
	}
	var opts rbac.EvaluateOptions
	switch info.Verb {
	case "get":
		if info.Name != name {
			return unservedUndecided, ""
		}
		opts = rbac.ObjectCheck(user.Username, user.Groups, "get", rbac.TargetOf(gvr, namespace, name))
	case "list", "watch":
		if name != "" {
			return unservedUndecided, ""
		}
		_, rawQuery, _ := splitPathQuery(path)
		opts = rbac.CollectionCheck(user.Username, user.Groups, gvr, namespace, rawQuery)
	default:
		return unservedUndecided, ""
	}
	opts.SkipBindingUID = true
	allowed, _, err := rbac.EvaluateRBAC(ctx, opts)
	switch {
	case err != nil:
		return unservedUndecided, opts.Verb
	case allowed:
		return unservedAllowed, opts.Verb
	default:
		return unservedDenied, opts.Verb
	}
}

// internalUnservedVerdict is branch C's verdict for a read of an unserved
// path: an identity-free read (serveUnnarrowed) is the ServiceAccount's own
// read, allowed; any other identity is authorized as the apiserver would.
func internalUnservedVerdict(ctx context.Context, path string, gvr schema.GroupVersionResource, namespace, name string, serveUnnarrowed bool) (unservedVerdict, string) {
	if serveUnnarrowed {
		return unservedAllowed, readVerbFor(name)
	}
	return authorizeUnservedRead(ctx, path, gvr, namespace, name)
}

// answerUnservedForRequester answers a read on the requester's own dial (the
// branches after branch C) when the resource's group/version is not served and
// the requester may read it; it reports whether the item was answered. Only a
// plain GET of a parseable apiserver path on this cluster is considered.
func (r *resolveRun) answerUnservedForRequester(ctx context.Context, dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions) bool {
	if !isPlainGet(call.Verb) || !targetsOwnCluster(ctx) {
		return false
	}
	gvr, namespace, name, ok := cache.ParseAPIServerPathToDep(call.Path)
	if !ok || !cache.AnswerUnservedGroup(ctx, gvr) {
		return false
	}
	if v, _ := authorizeUnservedRead(ctx, call.Path, gvr, namespace, name); v != unservedAllowed {
		return false // denied or undecided: the apiserver answers
	}
	// #1819 review round 5 N-b: registered only for a ctx that is not
	// identity-free, on branch C's own predicate (rbac.ServesUnnarrowed, N3).
	// A ctx with no user never gets here (it is undecided above), but the
	// predicate is also true for a content resolve and for the snowplow
	// ServiceAccount's own identity, both of which carry a user the
	// in-process evaluator may allow. Such a read feeds an identity-free
	// cell, which never stores a stage error (#681 DenialOnly), so there is
	// nothing to re-resolve.
	r.recordUnservedAnswer(ctx, gvr, !rbac.ServesUnnarrowed(ctx), dictMu, itemErrs, id, i, call, "unserved-requester")
	return true
}

// recordUnservedAnswer records the apiserver's not-served 404 for this item:
// the failure line (DEBUG, like #1080's definite NotFound: an unserved group is
// a normal state of a supported installation), the canonical 404 Status under
// errorKey, the item error a stage without continueOnError carries, the
// NotFound stage outcome, and a bump of the definite-answer sink at the same
// site as the stage-error bump — so the Put-gate admits the cell (DenialOnly)
// and the answer is held until the group/version is served. With register it
// then registers the answer for that re-resolve (cache.NoteUnservedAnswer);
// an identity-free answer is not registered (its cell never stores it). Not
// external: nothing was dialled.
func (r *resolveRun) recordUnservedAnswer(ctx context.Context, gvr schema.GroupVersionResource, register bool, dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions, dispatch string) {
	r.log.Log(r.ctx, slog.LevelDebug, "api call response failure", slog.String("name", id),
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
	if register {
		cache.NoteUnservedAnswer(ctx, gvr)
	}
}
