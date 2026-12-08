// access_stage.go — #1730: the access stage kind.
//
// A stage carrying `access: {verb, group, resource, namespace?, name?}` asks
// "may the CALLER do this?" and dials nothing. Its output, dict[stageName], is
// ALWAYS a list of {verb, group, resource, namespace, name, allowed}, one
// element per planned item (one when the stage has no iterator), in iterator
// order.
//
// IDENTITY. The verdict is rbac.UserCan under the identity on the resolve's
// context: the same function a widget's resourcesRefs `allowed` flag uses
// (resourcesrefs/resolve.go). Never the ServiceAccount's: UserCan reads
// xcontext.UserInfo(ctx), which is the requester (or, for a background driver,
// the identity that driver runs as, as for every other per-identity work).
//
// CACHE. No key input is added. A RESTAction cell is always identity-bound
// (cache.IsIdentityFreeClass), its key folds the caller's binding set and
// RBACSubGen, and a UserCan verdict is a function of exactly that: an RBAC
// change rotates the key, which is the invalidation. The only cell that would
// serve one caller's verdict to others is an identity-free one, so the stage
// bumps the access observed-sink (cache.BumpAccessTouched) and every
// identity-free Put declines on it. It is deliberately NOT the UAF sink: that
// one also drives the UAF short TTL, and a time cap here would be a TTL
// backstop for a window the key rotation already closes.
//
// "*" is the literal RBAC wildcard REQUEST (rbac stringSliceMatches): true only
// when a rule grants "*". Per-kind grants alone answer false for "*".
//
// namespace "" or absent is CLUSTER scope; a namespaced grant does not satisfy
// it.
//
// RBAC objects only: webhook and other authorizers are not seen.
//
// The stage's `filter` is applied to the list output like any stage's filter.
//
// An RBAC evaluation error is a stage error (the Put declines), never a cached
// allowed:false; see rbac.UserCanE.

package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"k8s.io/apimachinery/pkg/runtime/schema"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

// accessUserCanFn is the seam over rbac.UserCanE the mutant arm swaps for an
// evaluation as the ServiceAccount. UserCanE, not UserCan: UserCan folds an
// evaluation error into false (a definite "no"), and a verdict cached from a
// transient failure would be wrong until the key next rotates.
var accessUserCanFn = rbac.UserCanE

// renderAccessField renders one access field over the element. A field with no
// template returns as written.
func renderAccessField(ctx context.Context, field, value string, ds any) (string, error) {
	out, err := evalJQE(ctx, value, ds)
	if err != nil {
		return "", fmt.Errorf("access.%s: %w", field, err)
	}
	return out, nil
}

// accessQuestion is one rendered access question.
type accessQuestion struct {
	verb, group, resource, namespace, name string
}

func renderAccessQuestion(ctx context.Context, spec *templates.AccessSpec, ds any) (q accessQuestion, err error) {
	for _, f := range []struct {
		field, in string
		out       *string
	}{
		{"verb", spec.Verb, &q.verb},
		{"group", spec.Group, &q.group},
		{"resource", spec.Resource, &q.resource},
		{"namespace", spec.Namespace, &q.namespace},
		{"name", spec.Name, &q.name},
	} {
		if *f.out, err = renderAccessField(ctx, f.field, f.in, ds); err != nil {
			return accessQuestion{}, err
		}
	}
	if q.verb == "" || q.resource == "" {
		return accessQuestion{}, errors.New("access.verb and access.resource must not render empty")
	}
	return q, nil
}

// runAccessStage runs one access stage on the stage-loop goroutine: it plans
// like any stage (planStage: iterator expansion, iterator errors, the empty
// plan, client cancel), answers each element, and folds the list into the dict.
// It returns stop=true only on a caller cancellation, like runStage's top guard.
func (r *resolveRun) runAccessStage(id string, apiCall *templates.API) (stop bool) {
	spanCtx, st := r.beginStageTrace(id)
	done := false
	defer func() { st.end(stop || !done, false, r.outcomes.reasonOf(id)) }()
	defer func() { done = true }()

	if err := r.ctx.Err(); err != nil {
		r.log.Debug("api.Resolve: caller context cancelled; aborting remaining stages",
			slog.String("name", id), redact.UpstreamErr(err))
		return true
	}
	elems, planned, empty := r.planStageKind(spanCtx, id, apiCall)
	out := make([]any, 0, len(elems))
	switch {
	case planned:
	case empty:
		// An iterator that yielded nothing asked no question: the answer is the
		// empty list, never an unset key (the output is always a list, so a
		// consumer's `.stage | map(.allowed)` is [] and not null). The body still
		// holds a caller-specific shape, so the sink is bumped below as usual.
	default:
		// An iterator failure (recorded by planStage) or a client cancel.
		return false
	}
	for _, ds := range elems {
		q, err := renderAccessQuestion(r.ctx, apiCall.Access, ds)
		if err != nil {
			r.failAccessStage(id, apiCall, err)
			return false
		}
		allowed, err := accessUserCanFn(r.ctx, rbac.UserCanOptions{
			Verb:          q.verb,
			GroupResource: schema.GroupResource{Group: q.group, Resource: q.resource},
			Namespace:     q.namespace,
			Name:          q.name,
		})
		if err != nil {
			// An evaluation that could not be answered is not a "no": it is a
			// stage error, so every L1 Put declines and nothing stores it.
			r.failAccessStage(id, apiCall, fmt.Errorf("access evaluation failed: %w", err))
			return false
		}
		out = append(out, map[string]any{
			"verb":      q.verb,
			"group":     q.group,
			"resource":  q.resource,
			"namespace": q.namespace,
			"name":      q.name,
			"allowed":   allowed,
		})
	}
	// The body now holds the caller's verdict: no identity-free cell may store
	// it (cache.DeclineAccessPut).
	cache.BumpAccessTouched(r.ctx)
	if apiCall.Filter == nil {
		r.dict[id] = out
		return false
	}
	// The stage's filter runs over the stage's list output exactly as another
	// stage's filter runs over its response (jsonHandlerCore): the same input
	// shape ({<stage>: <list>, extras, slice}), single-value rule and error path.
	if err := jsonHandlerCore(r.ctx, jsonHandlerOptions{
		key:         id,
		out:         r.dict,
		dict:        r.dict,
		filter:      apiCall.Filter,
		apiCallName: apiCall.Name,
		extras:      r.opts.Extras,
		raNamespace: r.opts.RESTActionNamespace,
		raName:      r.opts.RESTActionName,
	}, out); err != nil {
		r.failAccessStage(id, apiCall, err)
	}
	return false
}

// failAccessStage records a stage that could not be answered: exactly the
// outcome of an iterator failure (recordStageFailure: errorKey entry, stage-error
// sink so every Put declines, Error outcome), with dict[id] unset. It does not
// set the resolve's failure: like an iterator failure, the other stages still
// run and the response is served with the errorKey entry. The error names the
// field and the jq class, never data.
func (r *resolveRun) failAccessStage(id string, apiCall *templates.API, err error) {
	msg := fmt.Sprintf("stage %q access was not evaluated: %s", id, err.Error())
	r.recordStageFailure(id, apiCall, msg, err)
	r.log.Log(r.ctx, FailureLevelOf(r.ctx, slog.LevelWarn, "stage.access\x00"+id, err),
		"stage access not evaluated",
		slog.String("name", id),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName),
		redact.UpstreamErr(err))
}
