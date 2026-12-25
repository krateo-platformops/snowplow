package handlers

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/redact"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// @Summary List resources by category in a specified namespace.
// @Description Resources List
// @ID list
// @Param  category         query   string  true  "Resource category"
// @Param  ns               query   string  false  "Namespace"
// @Produce  json
// @Success 200 {array} map[string]any "The objects, of every resource in the category; an empty array when there are none"
// @Failure 400 {object} response.Status
// @Failure 401 {object} response.Status
// @Failure 403 {object} response.Status "the apiserver refused the caller's discovery or list"
// @Failure 404 {object} response.Status "the apiserver answered the discovery with a 404"
// @Failure 429 {object} response.Status "the apiserver answered the discovery with a 429"
// @Failure 500 {object} response.Status
// @Failure 503 {object} response.Status "authn's keys cannot be fetched, or the public identity cannot be served"
// @Failure 504 {object} response.Status "the time budget of the request ended before the upstream had answered in full"
// @Tags list
// @Security Bearer
// @Router /list [get]
func List() http.HandlerFunc {
	return func(wri http.ResponseWriter, req *http.Request) {
		cat := req.URL.Query().Get("category")
		ns := req.URL.Query().Get("ns")

		if len(cat) == 0 {
			response.BadRequest(wri, fmt.Errorf("missing 'category' params"))
			return
		}

		log := xcontext.Logger(req.Context())

		start := time.Now()

		ep, err := xcontext.UserConfig(req.Context())
		if err != nil {
			log.ErrorContext(req.Context(), "unable to get user endpoint", redact.UpstreamErr(err))
			response.Unauthorized(wri, err)
			return
		}

		log.Debug("user config succesfully loaded", endpointLogAttr(&ep)) // #453: never the struct

		// #1334 — cache.ClientConfigFor, not credhttp.NewClientConfig: for a
		// caller whose only credential is an impersonating config (the public
		// identity) that config, so the apiserver decides as that identity. A
		// live authenticated request carries none and gets its clientconfig,
		// exactly as before.
		rc, err := cache.ClientConfigFor(req.Context(), ep)
		if err != nil {
			log.ErrorContext(req.Context(), "unable to create user client config", redact.UpstreamErr(err))
			response.InternalError(wri, err)
			return
		}

		// Ship D (0.30.141) — F-9: /list issues a per-user dynamic
		// client + Discover + per-GVR ListObjects; the cache-gate
		// stub at dynamic/list.go:19-33 today falls through to
		// apiserver. Record BEFORE client build (AC-D.3 ordering).
		// #988 — the per-GVR LISTs below are sent with the returned ctx, so
		// they are labelled with this reason on snowplow_resolve_collection_lists.
		lctx := cache.RecordApiserverFallthrough(req.Context(), cache.ReasonClientBuild, "")
		// #1115 — this request's client: its discovery runs on client-go's own
		// context.TODO(), so the page budget is bound to the client.
		cli, err := dynamic.NewClient(credhttp.BindRequestBudget(req.Context(), rc))
		if err != nil {
			log.ErrorContext(lctx, "cannot create dynamic client", redact.UpstreamErr(err))
			response.InternalError(wri, err)
			return
		}

		log.Debug("performing discovery", slog.String("category", cat))
		// #1115 — the request's ctx: the discovery reads carry its page budget.
		res, err := cli.Discover(req.Context(), cat)
		if err != nil {
			if credhttp.WriteBudgetError(wri, err) {
				log.WarnContext(lctx, "discovery ended by the page budget", slog.String("category", cat))
				return
			}
			// #517 — A PARTIAL DISCOVERY IS DEGRADED, NOT FATAL. One stale
			// aggregated APIService must not break /list for every category:
			// Discover hands back the healthy groups' resources next to a
			// *PartialDiscoveryError, so serve those and report the
			// degradation. An apiserver 4xx is its answer to the caller and is
			// relayed as such below. Anything else (a transport failure, an
			// apiserver 5xx, or a group failure that left NOTHING healthy) is
			// still a 500 — that is the whole point of discriminating.
			pd, partial := dynamic.AsPartialDiscovery(err)
			if !partial {
				log.ErrorContext(lctx, "discovery failed", redact.UpstreamErr(err))
				// A caller the apiserver refuses discovery (the public identity,
				// unless the install grants it) gets that code, with the status
				// text only (credhttp/upstream_refusal.go).
				if credhttp.WriteRefusal(wri, err) {
					return
				}
				response.InternalError(wri, err)
				return
			}
			// WARN, because some group/versions genuinely failed: the names are
			// the actionable datum (they identify the stale APIService), and the
			// response below is a SHORTER list than the cluster really has.
			log.WarnContext(lctx, "discovery is DEGRADED: serving the healthy API groups only",
				slog.String("category", cat),
				slog.Any("failedGroups", pd.FailedGroupVersions()),
				redact.UpstreamErr(pd))
		}
		log.Debug(fmt.Sprintf("discovery terminated (found: %d)", len(res)))

		rt := []unstructured.Unstructured{}

		for _, gvr := range res {
			opts := dynamic.Options{
				Namespace: ns,
				GVR:       gvr,
			}

			obj, err := dynamic.ListObjects(lctx, cli, opts)
			if err != nil {
				log.ErrorContext(lctx, "cannot list resources",
					// #1684: the apiserver's StatusError text is never logged.
					slog.String("gvr", gvr.String()), redact.UpstreamErr(err))
				// #1115 — the page budget ran out: a clear 504, never a list
				// silently missing the GVRs it could not read.
				if credhttp.WriteBudgetError(wri, err) {
					return
				}
				if apierrors.IsForbidden(err) {
					response.Forbidden(wri, err)
					return
				}
				continue
			}

			for _, x := range obj.Items {
				unstructured.RemoveNestedField(
					x.UnstructuredContent(), "metadata", "managedFields")
				rt = append(rt, x)
			}
		}

		log.Info("resources successfully listed",
			slog.String("category", cat),
			slog.String("namespace", ns),
			slog.String("duration", util.ETA(start)),
		)

		wri.Header().Set("Content-Type", "application/json")
		wri.WriteHeader(http.StatusOK)
		enc := json.NewEncoder(wri)
		enc.SetIndent("", "  ")
		enc.Encode(rt)
	}
}
