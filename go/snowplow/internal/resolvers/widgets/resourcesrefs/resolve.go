// Package resourcesrefs resolves a widget's static resourcesRefs. For each
// reference it fetches the named resource (or lists it, per the ref's verb),
// applies RBAC filtering, and returns the per-reference results the widget
// embeds in its status.
package resourcesrefs

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	xcontext "github.com/krateo-platformops/plumbing/context"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/viewercontext"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

func Resolve(ctx context.Context, items []templatesv1.ResourceRef) ([]templatesv1.ResourceRefResult, error) {
	ep, err := xcontext.UserConfig(ctx)
	if err != nil {
		return nil, err
	}

	// 0.30.103: ClientConfigFor returns the context-injected
	// internal-dispatch *rest.Config when an internal/startup driver
	// (Phase 1's SA-credentialed walk) is in flight, else delegates to
	// the unchanged kubeconfig.NewClientConfig per-user path — see
	// cache.WithInternalRESTConfig.
	rc, err := cache.ClientConfigFor(ctx, ep)
	if err != nil {
		return nil, err
	}

	// #1564 — a ref that fails to resolve is NEVER dropped. Before, its error
	// was joined into a value nothing read, so the ref vanished from
	// status.resourcesRefs while the widget answered 200, with no log: a reader
	// could not tell "this child failed" from "this widget has no such child".
	// Now each failure is a failure entry in status (failedRef), a log line and
	// a count, and the other refs resolve exactly as before.
	results := []templatesv1.ResourceRefResult{}
	for _, el := range items {
		res, err2 := resolveOne(ctx, rc, &el)
		if err2 != nil {
			results = append(results, failedRef(ctx, &el, err2)...)
			continue
		}

		results = append(results, res...)
	}

	return results, nil
}

func resolveOne(ctx context.Context, rc *rest.Config, in *templatesv1.ResourceRef) ([]templatesv1.ResourceRefResult, error) {
	all := []templatesv1.ResourceRefResult{}
	if in == nil {
		return all, nil
	}

	log := xcontext.Logger(ctx)

	// #1792 — a ref's extras may not name `slice` or a viewer-context key: a
	// failure entry, before anything is looked up.
	if keys := refusedExtraKeys(in.Extras); len(keys) > 0 {
		return all, &refError{class: FailedRefExtrasReserved, keys: keys,
			err: errors.New("extras name reserved keys: " + strings.Join(keys, ","))}
	}

	gv, err := schema.ParseGroupVersion(in.APIVersion)
	if err != nil {
		return all, &refError{class: FailedRefAPIVersionInvalid, err: err}
	}
	gvr := gv.WithResource(in.Resource)

	// Ship 2 (production-aim cleanup 2026-06-01) — resolve the Kind
	// through cache.KindForGVR. Built-in scheme arm + permanent
	// pluralsKindReverseStore serve the vast majority of widget
	// resourceRefs without an apiserver hop; CRD-backed kinds fall
	// through to one discovery hop per process lifetime (already
	// counted by ReasonPluralsDiscoveryHop inside KindForGVR).
	//
	// Counter attribution: ReasonResolverPluralsHit fires when the
	// in-process arms serve the lookup; ReasonResolverPluralsMiss
	// fires when discovery is required. We detect the hit/miss arm by
	// consulting the permanent reverse store BEFORE the call — the
	// builtin map is constant + the reverse store is monotonically
	// populated, so the pre-check is race-free w.r.t. attribution
	// (worst case: a concurrent KindForGVR populates the store
	// between our check and our call, and we record a "miss" the
	// next caller would record as "hit" — the per-cell counter still
	// rises monotonically and the attribution stabilises after the
	// first miss per (gvr) tuple). Replaces Ship D's
	// ReasonRestmapperKindFor + the dynamic.KindFor cold-restmapper
	// build per call (the helper was deleted in Ship 2).
	if cache.IsResolverPluralsHit(gvr) {
		cache.RecordResolverPluralsHit(ctx, gvr.String())
	} else {
		cache.RecordResolverPluralsMiss(ctx, gvr.String())
	}
	kindStr, err := cache.KindForGVR(ctx, gvr, rc)
	if err != nil {
		// #1564 — discovery said the type is not served (a typed answer), or
		// discovery could not answer at all (unreachable, refused, the
		// caller's credential): two different failures, told apart by type.
		class := FailedRefDiscoveryFailed
		var notServed *cache.KindNotServedError
		if errors.As(err, &notServed) {
			class = FailedRefTypeNotInstalled
		}
		return all, &refError{class: class, gvr: gvr, err: err}
	}
	gvk := gvr.GroupVersion().WithKind(kindStr)

	log.Info("resolving resource ref",
		slog.String("id", in.ID),
		slog.String("group", gvr.Group),
		slog.String("name", in.Name),
		slog.String("namespace", in.Namespace),
	)

	verbs := mapVerbs(in.Verb)
	for _, verb := range verbs {
		el := templatesv1.ResourceRefResult{
			ID:   in.ID,
			Verb: kubeToREST[verb],
			// #72: carry the source ref's Inline flag through to the dispatcher
			// inline-walk (it consumes it post-resolve; not re-read off spec).
			Inline: in.Inline,
			// #1792 — the evaluated extras ride next to path, never in it.
			Extras: resultExtras(in.Extras),
		}

		// #1046 — the ref is about the object it names: a resourceNames-scoped
		// grant on in.Name is honoured for a name-specific verb (UserCan builds
		// the check through rbac.ObjectCheck, cache on and off alike).
		el.Allowed = rbac.UserCan(ctx, rbac.UserCanOptions{
			Verb:          verb,
			GroupResource: gvr.GroupResource(),
			Namespace:     in.Namespace,
			Name:          in.Name,
		})
		if !el.Allowed {
			// #214: a resourceRef RBAC denial is EXPECTED on the prewarm walk
			// (the per-user login-cohort seed resolves write-verb refs the user
			// may not hold) — Debug + count it there instead of WARN-spamming
			// (546 lines/12h on 057). A SERVE-path denial STILL WARNs: it may be
			// a real access problem and must stay visible. Log-only — el.Allowed
			// and the emitted result are untouched, so prewarm and serve stay
			// byte-identical.
			//
			// #563: #214 recognised ONE of the two markers that mean "not a
			// customer", so the refresher — which stamps WithBackgroundResolve
			// and never WithPrewarmPath — kept WARNing: 17,578 of 21,283 log
			// lines (83%) in 161 min on 057, flat at ~109/min, all write verbs.
			// cache.RefDenialOrigin answers "who is resolving" ONCE: the counter
			// cell and the log level both come from it, so a background driver
			// can no longer be de-WARNed without being attributed, nor
			// attributed without being de-WARNed. Every non-customer origin
			// Debugs; only the serve origin WARNs.
			origin := cache.RefDenialOrigin(ctx)
			cache.RecordRefDenied(origin)
			if origin == cache.RefDenialOriginServe {
				// #563 — the one denial that may be a REAL access problem. WHO
				// was denied is on the audit record, not here (#1192): the
				// line's traceId joins the two.
				log.WarnContext(ctx, "resource ref action not allowed",
					slog.String("id", in.ID),
					slog.String("verb", verb),
					slog.String("group", gvr.Group),
					slog.String("resource", gvr.Resource),
					slog.String("namespace", in.Namespace))
			} else {
				log.Debug("resource ref action not allowed",
					slog.String("id", in.ID),
					slog.String("verb", verb),
					slog.String("group", gvr.Group),
					slog.String("resource", gvr.Resource),
					slog.String("namespace", in.Namespace),
					slog.String("origin", origin))
			}
		}

		el.Path = buildPath(gvr, in)

		if el.Verb == http.MethodPost || el.Verb == http.MethodPut || el.Verb == http.MethodPatch {
			el.Payload = &templatesv1.ResourceRefPayload{
				Kind:       gvk.Kind,
				APIVersion: in.APIVersion,
				MetaData: &templatesv1.Reference{
					Name:      in.Name,
					Namespace: in.Namespace,
				},
			}
		}

		all = append(all, el)

		log.Info("resource ref successfully resolved",
			slog.String("id", in.ID),
			slog.String("group", gvr.Group),
			slog.String("name", in.Name),
			slog.String("namespace", in.Namespace),
			slog.String("verb", verb),
			redact.PathAttr("path", el.Path),
			slog.Bool("allowed", el.Allowed),
		)
	}

	return all, nil
}

// resultExtras is the ref's extras as the result carries them: a copy (the
// ref is the caller's), nil for none so the field stays omitted.
func resultExtras(in map[string]string) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// refusedExtraKeys returns, sorted, the keys of a ref's extras that no child
// resolve may receive from a ref: `slice` (the pagination block the resolver
// writes itself, restactions/api.ReservedDictKeys) and the viewer-context keys
// (the server's own view of the caller, viewercontext.IsKey). A key that
// collides with a stage name of the child's RESTAction cannot be seen from
// here; the child answers 400 as it does for any request (#1116).
func refusedExtraKeys(extras map[string]string) []string {
	var bad []string
	for k := range extras {
		if k == "slice" || viewercontext.IsKey(k) {
			bad = append(bad, k)
		}
	}
	sort.Strings(bad)
	return bad
}

func buildPath(gvr schema.GroupVersionResource, in *templatesv1.ResourceRef) string {
	u := url.URL{
		Path: "/call",
	}

	q := url.Values{}
	q.Set("resource", gvr.Resource)
	q.Set("apiVersion", gvr.GroupVersion().String())
	q.Set("namespace", in.Namespace)

	if in.Name != "" {
		q.Set("name", in.Name)
	}

	// The child's declared window, in its CANONICAL form (#966): the shape the
	// dispatcher's paginationInfo normalizes a request to. A slice that declares
	// only perPage means page 1 (normalizePagination's rule), so the path says
	// page=1, not page=0: the browser requests exactly this URL, and the prewarm
	// walk derives the pagination it resolves and keys the child with from it
	// (dispatchers.prewarmPaginationFor), so the two must read the same window.
	// A slice with no positive perPage windows nothing and emits no pagination.
	if slice := in.Slice; slice != nil && slice.PerPage > 0 {
		page := slice.Page
		if page <= 0 {
			page = 1
		}
		q.Set("page", strconv.Itoa(page))
		q.Set("perPage", strconv.Itoa(slice.PerPage))
	}

	u.RawQuery = q.Encode()
	return u.String()
}
