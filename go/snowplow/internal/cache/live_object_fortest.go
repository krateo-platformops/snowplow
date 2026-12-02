// live_object_fortest.go — #859 test seam: a servable ResourceWatcher whose
// informer indexer the test populates by hand with whatever object shapes it
// needs (an unstripped Unstructured, which the production transform never
// stores), so cross-package arms (internal/objects) can prove what
// GetFromInformer does with the store's own object. Production MUST NOT call
// it; same convention as the other *ForTest seams outside _test.go.

package cache

import (
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/informers"
	clientcache "k8s.io/client-go/tools/cache"
)

// heldInformerSeam is an informer that is never run: it reports synced and
// serves a hand-filled indexer. Only Informer().HasSynced and GetIndexer are
// read by the servable gate and LiveObject.
type heldInformerSeam struct {
	clientcache.SharedIndexInformer // nil: any other method panics, by design
	idx                             clientcache.Indexer
}

func (h *heldInformerSeam) HasSynced() bool                 { return true }
func (h *heldInformerSeam) GetIndexer() clientcache.Indexer { return h.idx }

type genericInformerSeam struct{ inf *heldInformerSeam }

func (g *genericInformerSeam) Informer() clientcache.SharedIndexInformer { return g.inf }
func (g *genericInformerSeam) Lister() clientcache.GenericLister         { return nil }

var _ informers.GenericInformer = (*genericInformerSeam)(nil)

// NewServableWatcherHoldingForTest returns an informer-mode watcher whose only
// GVR is servable (synced, not broken) and whose indexer holds objs AS GIVEN,
// i.e. as plain *unstructured.Unstructured store items sharing the caller's
// pointers.
func NewServableWatcherHoldingForTest(gvr schema.GroupVersionResource, objs ...*unstructured.Unstructured) (*ResourceWatcher, error) {
	idx := clientcache.NewIndexer(clientcache.MetaNamespaceKeyFunc,
		clientcache.Indexers{clientcache.NamespaceIndex: clientcache.MetaNamespaceIndexFunc})
	for _, o := range objs {
		if err := idx.Add(o); err != nil {
			return nil, err
		}
	}
	return &ResourceWatcher{
		mode:      modeInformer,
		informers: map[schema.GroupVersionResource]informers.GenericInformer{gvr: &genericInformerSeam{inf: &heldInformerSeam{idx: idx}}},
	}, nil
}
