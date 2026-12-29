package audit

// object_scope.go: whether the type of a record's object is cluster-wide or
// lives in namespaces.
//
// The type decides, never the namespace of the request: one may be missing for
// a namespaced type (a refused request), and a Namespace object is cluster-wide
// although its own name can stand in the namespace. The answer comes from the
// discovery the process already holds. When that does not know the type at this
// moment, no request is made for it: the shared writer then says "namespaced"
// for a record that names a namespace, and nothing for one that does not. It
// also leaves out a cluster-wide type that a request put into a namespace.

import (
	"sync/atomic"

	krateoaudit "github.com/krateo-platformops/audit"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ScopeReader says from memory whether a type is namespaced; known is false
// when the process does not hold the type. It never asks the API server.
type ScopeReader func(gvr schema.GroupVersionResource) (namespaced, known bool)

var scopeReader atomic.Pointer[ScopeReader]

// SetScopeReader installs the process-wide reader (main). With none, or nil, the
// scope is not known.
func SetScopeReader(r ScopeReader) {
	if r == nil {
		scopeReader.Store(nil)
		return
	}
	scopeReader.Store(&r)
}

func scopeOf(ev Event) string {
	r := scopeReader.Load()
	if r == nil || ev.Resource == "" {
		return ""
	}
	switch namespaced, known := (*r)(schema.GroupVersionResource{Group: ev.Group, Version: ev.Version, Resource: ev.Resource}); {
	case !known:
		return ""
	case namespaced:
		return krateoaudit.ObjectScopeNamespaced
	}
	return krateoaudit.ObjectScopeCluster
}
