package api

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// putCopy1928 stores e as the content copy of (gvr, ns, name) the way a fill does: the
// store records when the resolve that read it began. Readers take only such a copy (#1928).
func putCopy1928(store *cache.ResolvedCacheStore, gvr schema.GroupVersionResource, ns, name string, e *cache.ResolvedEntry) bool {
	key := cache.ComputeKey(contentKeyInputs(gvr, ns, name))
	ctx := cache.WithContentDepGenSink(context.Background(), gvr, ns, name)
	return store.PutResolvedIfGen(ctx, fixtureStoreVerdict, key, e, store.CaptureGen(key))
}
