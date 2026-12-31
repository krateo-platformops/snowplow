// counted_type.go — a counter names a type only if the type is the cluster's.
//
// A caller's request can name any type, and a counter's cell stays for the
// process's life. So the type label of a cell that a request (ForRequester)
// would add is the name of a type that is watched or that discovery has listed,
// as far as this process knows, under the cluster's own spelling. Every other
// name counts under one word, UnlistedGVR. The number of cells is then bounded
// by the types the cluster serves and never by what callers write.
//
// Nothing is asked. What this process knows is every answer discovery gave it:
// the registration's, just before the read, the last one the names were read from,
// and the one a request read itself and lists the types of (WithDiscoveredTypes).
// What is left counts as unlisted although it exists: a type the caller may not
// read, before discovery has named it to anybody here. The totals are the same.
//
// Snowplow's own work names what stored objects name and is counted as before.
package cache

import (
	"context"
	"strings"
	"sync/atomic"

	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// UnlistedGVR is the type label of what a caller's request did with a type that
// this process doesn't know. OtherGVR is another thing: the cells an export
// leaves out.
const UnlistedGVR = "__unlisted__"

func init() { credhttp.SetTypeLabel(CountedType) }

var servedTypeName atomic.Pointer[func(schema.GroupVersionResource) (schema.GroupVersionResource, bool)]

type discoveredTypesKey struct{}

// WithDiscoveredTypes marks ctx as work on types that discovery has just named to
// the request itself, not the caller: their names are the cluster's.
func WithDiscoveredTypes(ctx context.Context) context.Context {
	return context.WithValue(ctx, discoveredTypesKey{}, true)
}

// SetServedTypeName installs discovery's last answer, from memory: the type a name
// stands for, and whether discovery listed it. The dynamic package installs it;
// this package can't import it. nil removes it.
func SetServedTypeName(fn func(schema.GroupVersionResource) (schema.GroupVersionResource, bool)) {
	if fn == nil {
		servedTypeName.Store(nil)
		return
	}
	servedTypeName.Store(&fn)
}

// CountedType is the type label under which a counter counts label, a GVR's or
// a GVK's String. An empty label stays empty.
func CountedType(ctx context.Context, label string) string {
	if label == "" || !ForRequester(ctx) || ctx.Value(discoveredTypesKey{}) != nil {
		return label
	}
	if gv, resource, ok := cutLabel(label, ", Resource="); ok {
		gvr := gv.WithResource(resource)
		if Global().IsRegistered(gvr) || IsResolverPluralsHit(gvr) {
			return label
		}
		if byName, held := heldResourceVerbs(groupVersionString(gvr)); held {
			if _, listed := byName[resource]; listed {
				return label
			}
		}
		if fn := servedTypeName.Load(); fn != nil {
			if as, listed := (*fn)(gvr); listed {
				return as.String()
			}
		}
		return UnlistedGVR
	}
	if gv, kind, ok := cutLabel(label, ", Kind="); ok && IsResolverGVRHit(gv.WithKind(kind)) {
		return label
	}
	return UnlistedGVR
}

func cutLabel(label, sep string) (gv schema.GroupVersion, name string, ok bool) {
	head, name, ok := strings.Cut(label, sep)
	if !ok {
		return gv, "", false
	}
	gv, err := schema.ParseGroupVersion(head)
	return gv, name, err == nil
}
