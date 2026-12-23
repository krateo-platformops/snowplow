// Package builtinkind answers one question: is this a kind Kubernetes itself
// defines? It is a leaf (it imports nothing of snowplow's), so the discovery
// path (internal/cache) and the audit trail (internal/support/audit) read the
// same answer.
package builtinkind

import (
	"sync"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kscheme "k8s.io/client-go/kubernetes/scheme"
)

// Is reports whether gvk, matched on group, version and kind, is a kind of the
// Kubernetes release snowplow is built with: client-go's scheme (core/v1,
// apps/v1, rbac/v1, authorization/v1, ...) plus apiextensions/v1. A kind served
// from a CustomResourceDefinition or by an aggregated API server of its own
// group is not, and neither is a kind of a newer Kubernetes release.
//
// The scheme also holds kinds that are only a subresource's body or answer
// (Eviction, Scale) and the unversioned ones (Status): Is says who defines a
// kind, never that it is a resource of its own.
func Is(gvk schema.GroupVersionKind) bool {
	_, ok := kinds()[gvk]
	return ok
}

// kinds is computed once: AllKnownTypes copies the whole scheme.
var kinds = sync.OnceValue(func() map[schema.GroupVersionKind]struct{} {
	out := make(map[schema.GroupVersionKind]struct{})
	for gvk := range kscheme.Scheme.AllKnownTypes() {
		out[gvk] = struct{}{}
	}
	// apiextensions/v1 is not in client-go's scheme. It is added so that the
	// discovery hop never re-spawns the CRD informer (the v6 invariant), and
	// from a private scheme, so client-go's global one stays as it is.
	ext := runtime.NewScheme()
	_ = apiextensionsv1.AddToScheme(ext)
	for gvk := range ext.AllKnownTypes() {
		out[gvk] = struct{}{}
	}
	return out
})
