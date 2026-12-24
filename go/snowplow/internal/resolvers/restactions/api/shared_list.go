// shared_list.go — #2018: the elements of an iterator that each LIST one namespace of a
// type are served from ONE read of the type's list in all namespaces, each its own part.
//
// The elements stay the stage's calls. Every one goes through the stage's filter, the
// userAccessFilter and the merge as if it had read its list itself, and records the
// dependency on its own namespace (recordReadEdge). So the answer has the content, the
// shape and the order of separate lists by construction: also for a namespace that is
// named twice, is empty, or does not exist (yet). Only the read is shared.
//
// The parts live as long as the stage. The content store holds the whole list under its
// own key, as before, and never a part of it.

package api

import (
	"context"
	"sync"

	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/listenvelope"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// sharedList is one stage's shared read. call is the list in all namespaces that
// attemptClusterListCollapse decided on; the stage's first worker makes it. The fields
// below once are written by load only.
type sharedList struct {
	call httpcall.RequestOptions
	once sync.Once

	read             *cache.SharedListRead
	parts            map[string][]any // the objects by namespace, in the order of the list
	apiVersion, kind string

	// The outcome of apistageContentServe for call.
	served, ok bool
	reason     cache.FallthroughReason
	err        error
}

// serve is apistageContentServe for one element's call, which lists gvr in namespace. A
// nil sharedList is a stage whose elements read on their own.
func (l *sharedList) serve(ctx context.Context, store *cache.ResolvedCacheStore, call httpcall.RequestOptions,
	gvr schema.GroupVersionResource, namespace string, uafActive bool,
) (value any, served bool, ok bool, fallCtx context.Context, err error) {
	if l == nil {
		return apistageContentServe(ctx, store, call, uafActive)
	}
	l.once.Do(func() { l.load(ctx, store, call.Endpoint, uafActive) })
	if isRegateDenied(l.err) {
		// The right to list in all namespaces went away after the decision. It says
		// nothing about this element's namespace.
		return apistageContentServe(ctx, store, call, uafActive)
	}
	l.read.NoteFor(ctx, gvr, namespace)
	if l.err != nil || !l.ok || !l.served {
		return nil, false, l.ok, cache.WithFallthroughReason(ctx, l.reason), l.err
	}
	return l.namespacePart(namespace), true, true, ctx, nil
}

// namespacePart is the list of one namespace. Its items are a slice of its own: the
// userAccessFilter narrows them in place, and another element may name the same namespace.
func (l *sharedList) namespacePart(namespace string) map[string]any {
	return listenvelope.New(l.apiVersion, l.kind, append([]any{}, l.parts[namespace]...))
}

func (l *sharedList) load(ctx context.Context, store *cache.ResolvedCacheStore, ep *endpoints.Endpoint, uafActive bool) {
	call := l.call
	call.Endpoint = ep
	readCtx, read := cache.BeginSharedListRead(ctx)
	l.read = read
	value, served, ok, fallCtx, err := apistageContentServe(readCtx, store, call, uafActive)
	l.ok, l.reason, l.err = ok, cache.FallthroughReasonOf(fallCtx), err
	// What is no list is not served: every element asks the apiserver for its own.
	l.served = served && err == nil && l.split(value)
}

// split sorts the objects of the list into parts. false: value is no list.
func (l *sharedList) split(value any) bool {
	envelope, _ := value.(map[string]any)
	items, isList := envelope[listenvelope.Items].([]any)
	if !isList {
		return false
	}
	l.apiVersion, _ = envelope[listenvelope.APIVersion].(string)
	l.kind, _ = envelope[listenvelope.Kind].(string)
	l.parts = map[string][]any{}
	for _, it := range items {
		obj, _ := it.(map[string]any)
		meta, _ := obj["metadata"].(map[string]any)
		ns, _ := meta["namespace"].(string)
		l.parts[ns] = append(l.parts[ns], it)
	}
	return true
}
