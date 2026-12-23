// not_installed.go — #1882: a stage that reads a type this cluster doesn't have gets an
// answer, not an error.
//
// THE DEFECT. A page may name a type that is optional: a feature's CRD that is not
// installed. The apiserver's 404 was recorded as a failure like any other, so the whole
// answer was never stored: every visit asked again, every prewarm pass asked again, and
// each time an ERROR was logged for a cluster that is as it should be.
//
// THE ANSWER. cache.InstallStateOf says from two watched objects whether the type is
// installed. "Not installed" is answered here, without a request, with a 404 under
// errorKey; for a read of one object it names the object (notInstalledAnswer). A stage
// that declares continueOnError has declared what a missing type means to it: the answer
// is a definite one, like a watched object's absence (#1080), and it is stored under the
// same rule (cache.DenialOnly: only for a key that names the requester's rights). The
// cell depends on the CRD, the APIService and the type itself, so an install refreshes
// it, and every object after that.
//
// ASKED ONLY WHEN THE TYPE'S OWN INFORMER CANNOT ANSWER. A healthy informer proves that
// the type is there, whatever the reason for which this call went past it (a query
// snowplow leaves to the apiserver, for example).
//
// NOBODY LEARNS WHAT THEY ARE NOT TOLD TODAY. The apiserver authorizes a request before
// it looks for the type. So does this, for whoever's credentials would send the request:
//
//   - snowplow's own (a stored stage with userAccessFilter; a resolve under snowplow's
//     own identity): the 404 is what every requester of that stage gets today;
//   - the requester's: only if RBAC allows them the read. If not, the request is sent, as
//     for a missing object (#1668), because the apiserver may have another authorizer. A
//     draft sent in the request body is its author's request, userAccessFilter or not;
//   - snowplow's account on behalf of a requester, in the background: there, "send it as
//     the requester" does not exist, and snowplow records its own refusal, as it does for
//     a named object (#677).
//
// UNKNOWN IS AS BEFORE: the request is sent, a 404 stays a failure, and nothing is
// stored. Such a 404 also starts the two informers; once both have loaded, it is known.
//
// ANOTHER ANSWER OF THIS KIND EXISTS and stays: a direct read of an object (a widget's own,
// a `resolve: true` stage's) reports statusdetails.TypeNotInstalledError, from discovery
// (#1414).

package api

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	xcontext "github.com/krateo-platformops/plumbing/context"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/statusdetails"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// notInstalledMessage is the apiserver's text for a resource nothing serves.
const notInstalledMessage = "the server could not find the requested resource"

// readOfOwnType returns the type of a plain read of this cluster's objects that the
// type's own informer cannot answer; ok is false for every other call.
func readOfOwnType(ctx context.Context, call httpcall.RequestOptions) (gvr schema.GroupVersionResource, ns, name string, ok bool) {
	if cache.Disabled() || !isPlainGet(call.Verb) || hasSubresourceSuffix(call.Path) || !targetsOwnCluster(ctx) {
		return gvr, "", "", false
	}
	gvr, ns, name, ok = cache.ParseAPIServerPathToDep(call.Path)
	return gvr, ns, name, ok && !cache.Global().IsServable(gvr)
}

// answerNotInstalled reports whether this item's read is settled without a request: its
// type is not installed (the 404), or a background resolve knows that the requester may
// not even ask (the refusal).
func (r *resolveRun) answerNotInstalled(ctx context.Context, apiCall *templates.API, dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions) bool {
	gvr, ns, name, ok := readOfOwnType(ctx, call)
	if !ok {
		return false
	}
	if cache.InstallStateOf(gvr) != cache.NotInstalled {
		cache.Global().RegisterIfInstalled(r.ctx, gvr)
		return false
	}
	switch r.mayAskFor(ctx, apiCall, call) {
	case askUndecided:
		return false
	case askRefused:
		r.recordServedListDeny(dictMu, itemErrs, id, i, call, newRegateForbiddenVerb(gvr, ns, name, readVerbFor(name)), "not-installed")
		return true
	}
	cache.Deps().RecordInstall(r.ctx, cache.L1KeyFromContext(r.ctx), gvr)
	r.noteInstallCovers(gvr)

	body := canonicalNotFoundBody(notInstalledAnswer(gvr, name))
	level := slog.LevelDebug
	var itemErr error
	if !call.ContinueOnError {
		// The stage says that it cannot do without: a failure, whose cause is known.
		itemErr = withCandidates(fmt.Errorf("api %s item %d failed: %s", id, i, notInstalledMessage), []*notServedCandidate{knownNotServed(gvr)})
		own := slog.LevelError
		if notServedConsumed(r.ctx) {
			own = slog.LevelInfo // the prewarm seed reads the cause (#1858)
		}
		level = FailureLogLevel(r.ctx, own, stageFailureTarget(id, call.Path), failureClassOfCode(http.StatusNotFound))
	}
	r.log.Log(r.ctx, level, "api call response failure", slog.String("name", id),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName),
		redact.PathAttr("path", call.Path),
		slog.String("dispatch", "not-installed"),
		slog.String("err", notInstalledMessage))
	r.recordItemErrorAs(StageReasonNotInstalled, dictMu, itemErrs, id, i, call.ErrorKey, body, ownSample(notInstalledMessage), itemErr)
	if itemErr == nil {
		notePerIdentityForbidden(r.ctx, false)
	}
	return true
}

// notInstalledAnswer is the answer for a read of gvr. A read of one object names it, from
// the request's own coordinates, as a missing object's answer does
// (canonicalNotFoundAnswer): a page that reads several objects, one per item, can then
// say which of them is missing. A list names nothing, as before #1882. The requester is never
// in it: the answer is shared by everybody with the same rights.
func notInstalledAnswer(gvr schema.GroupVersionResource, name string) canonicalAnswer {
	a := canonicalAnswer{msg: notInstalledMessage}
	if name != "" {
		a.details = statusdetails.ObjectAt(gvr.GroupResource(), name)
	}
	return a
}

type askVerdict uint8

const (
	askUndecided askVerdict = iota // send the request
	askAllowed
	askRefused
)

// mayAskFor decides, for whoever's credentials would send call, whether the apiserver
// would get as far as looking for the type.
func (r *resolveRun) mayAskFor(ctx context.Context, apiCall *templates.API, call httpcall.RequestOptions) askVerdict {
	if apiCall.UserAccessFilter != nil && r.opts.Provenance != ProvenanceCallerSupplied {
		return askAllowed // sent by snowplow, and narrowed to the requester afterwards
	}
	_, bySnowplow := cache.InternalRESTConfigFromContext(ctx)
	if bySnowplow && internalDispatchServesUnnarrowed(ctx) {
		return askAllowed // snowplow's own read
	}
	allowed, decided := requesterMayRead(ctx, call)
	switch {
	case allowed:
		return askAllowed
	case decided && bySnowplow && !internalDispatchRBACSnapshotUnpublished():
		return askRefused
	}
	return askUndecided
}

// requesterMayRead is snowplow's RBAC evaluation of call for the identity on ctx, on the
// attributes the apiserver authorizes. decided is false when there is no verdict.
func requesterMayRead(ctx context.Context, call httpcall.RequestOptions) (allowed, decided bool) {
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(call.Path)
	if !ok {
		return false, false
	}
	user, err := xcontext.UserInfo(ctx)
	if err != nil {
		return false, false
	}
	var check rbac.EvaluateOptions
	if name == "" {
		_, rawQuery, _ := splitPathQuery(call.Path)
		check = rbac.CollectionCheck(user.Username, user.Groups, gvr, ns, rawQuery)
	} else {
		check = rbac.ObjectCheck(user.Username, user.Groups, "get", rbac.TargetOf(gvr, ns, name))
	}
	check.SkipBindingUID = true
	allowed, _, err = rbac.EvaluateRBAC(ctx, check)
	return err == nil && allowed, err == nil
}

// noteNotFoundErr is noteUnexplainedNotFound for a read client-go made.
func noteNotFoundErr(ctx context.Context, call httpcall.RequestOptions, err error) {
	if apierrors.IsNotFound(err) {
		noteUnexplainedNotFound(ctx, call)
	}
}

// noteUnexplainedNotFound starts to watch CRDs and APIServices after a 404 for a type of
// this cluster that snowplow cannot tell from a missing object. It never waits. A core
// type is always there: its 404 is a missing object.
func noteUnexplainedNotFound(ctx context.Context, call httpcall.RequestOptions) {
	gvr, _, _, ok := readOfOwnType(ctx, call)
	if ok && gvr.Group != "" && cache.InstallStateOf(gvr) == cache.InstallUnknown {
		cache.Global().WatchInstalls(ctx)
	}
}
