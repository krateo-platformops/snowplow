// apistage_content_key_scope_test.go — the content key separates a
// cluster-scope LIST from a namespaced one (AC-D5.3, kept from the removed
// cluster_list_test.go: #1815 deleted the collapse; the key property is the
// content layer's own).

package api

import (
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestApistageContentKey_ClusterScopeDistinctFromNamespaced(t *testing.T) {
	nsKey := cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           "composition.krateo.io",
		Version:         "v1-2-2",
		Resource:        "githubscaffoldingwithcompositionpages",
		Namespace:       "bench-ns-01",
		Name:            "",
	})
	clusterKey := cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           "composition.krateo.io",
		Version:         "v1-2-2",
		Resource:        "githubscaffoldingwithcompositionpages",
		Namespace:       "",
		Name:            "",
	})
	if nsKey == clusterKey {
		t.Fatalf("cluster-scope key MUST differ from namespaced key:\n ns=%q\n cluster=%q",
			nsKey, clusterKey)
	}
	// Sanity — two cluster-scope keys for the same GVR collapse to the
	// same cell (identity-free property the cluster-list dispatch
	// relies on for the cross-user share).
	clusterKey2 := cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage,
		Group:           "composition.krateo.io",
		Version:         "v1-2-2",
		Resource:        "githubscaffoldingwithcompositionpages",
		Namespace:       "",
		Name:            "",
	})
	if clusterKey != clusterKey2 {
		t.Fatalf("cluster-scope key must be deterministic across calls; got %q != %q",
			clusterKey, clusterKey2)
	}
}
