package dispatchers

// used_pagination.go — #1334: the pagination an answer is keyed AND computed with.
//
// An object whose result is the same for every page has one cell, whatever page and
// perPage a request names; one whose result depends on them has a cell for each.
// usedPagination is the one place that decides: they count when
// the object's own spec, or that of the RESTAction it names, can read them
// (widgets.OwnTextsReadPaging, restactionsapi.RESTActionReadsPaging), and are the
// pagination of a request without them when not. As with request extras (#1793), what is
// left out of the key is left out of the calculation: every caller resolves with the
// value it keys with. The answer about an object is kept with the object in memory
// (cache/spec_answer.go), so a request for a stored answer reads no template.

import (
	"context"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// usedPagination is pg when it pages (both numbers above zero: a page alone windows
// nothing) and readsPaging says that the result can depend on it; else the pagination of
// a request without any.
func usedPagination(pg prewarmPagination, readsPaging func() bool) prewarmPagination {
	if !pg.paginated() || !readsPaging() {
		return unpaginatedPrewarm
	}
	return pg
}

// widgetPagination is usedPagination for the stored widget obj of type gvr.
func widgetPagination(ctx context.Context, gvr schema.GroupVersionResource, obj map[string]any, pg prewarmPagination) prewarmPagination {
	return usedPagination(pg, func() bool {
		return cache.Global().SpecAnswerOf(ctx, cache.WidgetPages, gvr, obj, widgets.OwnTextsReadPaging) ||
			widgets.RESTActionReadsPaging(obj, func(ref templatesv1.ObjectReference) bool {
				gv, err := schema.ParseGroupVersion(ref.APIVersion)
				return err != nil || heldRESTActionPages(ctx, gv.WithResource(ref.Resource), ref.Namespace, ref.Name)
			})
	})
}

// restActionPagination is usedPagination for the stored RESTAction obj of type gvr.
func restActionPagination(ctx context.Context, gvr schema.GroupVersionResource, obj map[string]any, pg prewarmPagination) prewarmPagination {
	return usedPagination(pg, func() bool {
		return cache.Global().SpecAnswerOf(ctx, cache.RESTActionPages, gvr, obj, restactionsapi.RESTActionReadsPaging)
	})
}

// restActionPaginationByName is restActionPagination for a caller that derives a key
// before it reads the RESTAction, or without reading it. One that isn't held in memory
// keeps pg.
func restActionPaginationByName(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string, pg prewarmPagination) prewarmPagination {
	return usedPagination(pg, func() bool { return heldRESTActionPages(ctx, gvr, namespace, name) })
}

// heldRESTActionPages is asked of the RESTAction as the watcher holds it now, never of
// the apiserver; yes when it isn't there. Its spec is read to choose a key: nothing of
// it is served, so no right is asked for.
func heldRESTActionPages(ctx context.Context, gvr schema.GroupVersionResource, namespace, name string) bool {
	yes, held := cache.Global().HeldSpecAnswer(ctx, cache.RESTActionPages, gvr, namespace, name, restactionsapi.RESTActionReadsPaging)
	return !held || yes
}
