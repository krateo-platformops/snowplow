// phase1_walk_extras.go — #1792: the prewarm walk reaches a child with the
// extras its ref carries.
//
// A resourcesRefs item can carry its own extras (ResourceRef.Extras); the
// reader then requests the child at /call?...&extras=<them>. A child that
// declares each such key in spec.keyExtras has one cell per value (the key
// folds effectiveKeyExtras), so the walk must reach the child once PER VALUE:
// resolve with the item's extras, key the cell with them, harvest the seed
// entry with them, and dedupe on them. Walked with nil extras, every per-item
// cell would be a cold first navigation.
//
// The extras a child is reached with are INNER OVER OUTER: the extras its
// parent was walked with, with the ref's own laid over them (the same rule as
// an inline child, mergeRefExtras, and the frontend's nested context), then
// narrowed to the keys the child declares in spec.keyExtras — the only keys
// that can change its cell. A child that declares none of them is reached as
// any child without extras: once, with none.
//
// The cache key is not touched here: the cell comes from the child's existing
// effectiveKeyExtras, fed those extras the way the dispatcher feeds it the
// request's.

package dispatchers

import (
	"context"
	"encoding/json"
	"sort"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// extrasFingerprint is a canonical string of extras: encoding/json writes map
// keys sorted, so equal maps give equal strings. "" for none. It carries
// VALUES: it is a map key, never a log attribute (extrasKeyNames is).
func extrasFingerprint(extras map[string]any) string {
	if len(extras) == 0 {
		return ""
	}
	b, err := json.Marshal(extras)
	if err != nil {
		// Extras are JSON values decoded from a resolved widget; a value that
		// cannot be encoded cannot be a request extra either.
		return "!unencodable"
	}
	return string(b)
}

// extrasKeyNames is what a log line says about extras: the sorted key names,
// never a value (the values come from the data a widget resolved).
func extrasKeyNames(extras map[string]any) []string {
	if len(extras) == 0 {
		return nil
	}
	out := make([]string, 0, len(extras))
	for k := range extras {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// walkVisitKey is the walk's dedupe key for a child reached with extras: the
// endpoint, plus the extras when there are any. N items to one child with N
// different extras are N visits; the same extras twice is one.
func walkVisitKey(ref templatesv1.ObjectReference, extras map[string]any) string {
	k := navWidgetEndpointKey(ref)
	if fp := extrasFingerprint(extras); fp != "" {
		k += "|" + fp
	}
	return k
}

// childWalkExtras is the extras the walk resolves the fetched child with: the
// subset of the merged extras (inherited, then the ref's own over them) whose
// keys the child declares in spec.keyExtras. nil when it declares none of them.
func childWalkExtras(cr map[string]any, merged map[string]any) map[string]any {
	if len(merged) == 0 {
		return nil
	}
	var out map[string]any
	for _, k := range widgets.GetKeyExtras(cr) {
		if v, ok := merged[k]; ok {
			if out == nil {
				out = map[string]any{}
			}
			out[k] = v
		}
	}
	return out
}

// declaresEachExtra reports whether the widget cr declares every one of extras in
// spec.keyExtras: whether a resolve with them would drop none
// (widgets.StripRequestExtras, the rule Resolve and the key share, #1793). A seed
// unit or a drain job was collected with extras its widget declared then; when the
// live widget no longer declares each of them there is no cell per value to warm.
func declaresEachExtra(cr map[string]any, extras map[string]any) bool {
	_, dropped := widgets.StripRequestExtras(cr, extras)
	return dropped == 0
}

// walkKeyExtras is the extras a walked or seeded cell's key folds: the child's
// effectiveKeyExtras for the extras it is walked with. nil for none, which is
// the key the walk has always used (it resolves with no request extras).
func walkKeyExtras(ctx context.Context, cr map[string]any, extras map[string]any) map[string]any {
	if len(extras) == 0 {
		return nil
	}
	return effectiveKeyExtras(ctx, cr, extras)
}

// walkContentL1Key is the identity-free content cell of a widget the walk (or its
// deep-page drain) resolves with extras: the key it installs on the resolve ctx
// and the key and inputs its Put stores, one derivation. The inputs carry the
// request part of the key on its own (RequestExtras, #1793), as the dispatcher's
// do: it is what a refresh resolves with, so a refresh of a per-value cell renders
// that value again.
func walkContentL1Key(ctx context.Context, gvr schema.GroupVersionResource, in *unstructured.Unstructured, perPage, page int, extras map[string]any) (string, *cache.ResolvedKeyInputs) {
	key, inputs := widgetContentL1Key(gvr, in.GetNamespace(), in.GetName(), perPage, page, walkKeyExtras(ctx, in.Object, extras))
	if inputs != nil {
		inputs.RequestExtras = widgets.FilterDeclaredKeyExtras(in.Object, extras)
	}
	return key, inputs
}
