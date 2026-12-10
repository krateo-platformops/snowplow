package dispatchers

// owner_api_1794_test.go — helpers the #1794 ownership tests share.

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func harvestOwned(h *navWidgetHarvester, w *unstructured.Unstructured, gvr schema.GroupVersionResource, pg prewarmPagination, extras map[string]any, o walkOwner) {
	h.harvestNavWidget(w, gvr, pg, extras, o)
}

func pruneOwned(h *navWidgetHarvester, o walkOwner, listed map[string]struct{}) {
	h.pruneExtrasChildren(o, listed)
}

// ownersResolve: every owner on every entry names a live entry.
func ownersResolve(h *navWidgetHarvester) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for k, e := range h.entries {
		for o := range e.Owners {
			if _, live := h.entries[o.base]; !live {
				return fmt.Errorf("the entry %q carries an owner that resolves to no live entry", k)
			}
		}
	}
	return nil
}
