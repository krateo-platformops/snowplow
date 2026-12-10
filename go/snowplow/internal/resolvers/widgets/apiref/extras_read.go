package apiref

// extras_read.go — #1793: the request extras a widget's apiRef RESTAction can
// read, for the widget lookup's undeclared-extras rule.

import (
	"context"
	"sync"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

type extrasReadEntry struct {
	rv   string
	read api.ExtrasRead
}

// extrasReadMemo holds ONE entry per RESTAction (namespace/name), replaced when
// its resourceVersion moves: bounded by the number of RESTActions, and the
// analysis runs once per RESTAction version, not per request.
var extrasReadMemo sync.Map // "ns/name" -> extrasReadEntry

// ExtrasRead is the set of request extras the RESTAction ref names can read on a
// resolve. It reads the RESTAction from the informer ONLY (the lookup is the hot
// path: it never becomes an apiserver GET), and answers All, the conservative
// answer, whenever it cannot: the RESTAction is not served, cannot be read for
// this identity or cannot be decoded. The analysis is memoised per RESTAction
// resourceVersion; an object with no resourceVersion is analysed every call.
func ExtrasRead(ctx context.Context, ref templatesv1.ObjectReference) api.ExtrasRead {
	all := api.ExtrasRead{All: true}
	if ref.Name == "" || ref.Namespace == "" {
		return all
	}
	res := objects.Get(cache.WithInformerOnlyReads(ctx), ref)
	if res.Err != nil || res.Unstructured == nil {
		return all
	}
	key := ref.APIVersion + "|" + ref.Resource + "|" + ref.Namespace + "/" + ref.Name
	rv := res.Unstructured.GetResourceVersion()
	if rv != "" {
		if v, ok := extrasReadMemo.Load(key); ok {
			if e := v.(extrasReadEntry); e.rv == rv {
				return e.read
			}
		}
	}
	ra, err := convertToRESTAction(res.Unstructured.Object)
	if err != nil {
		return all
	}
	read := api.RESTActionExtrasRead(ra.Spec.API, ra.Spec.Filter)
	if rv != "" {
		extrasReadMemo.Store(key, extrasReadEntry{rv: rv, read: read})
	}
	return read
}

// ResetExtrasReadMemoForTest drops the memo.
func ResetExtrasReadMemoForTest() {
	extrasReadMemo.Range(func(k, _ any) bool { extrasReadMemo.Delete(k); return true })
}
