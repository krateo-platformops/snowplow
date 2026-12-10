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
// The cache key is not touched here: the cell comes from the child's existing
// effectiveKeyExtras, fed the item's extras the way the dispatcher feeds it
// the request's.

package dispatchers

import (
	"context"
	"encoding/json"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

// extrasFingerprint is a canonical string of extras: encoding/json writes map
// keys sorted, so equal maps give equal strings. "" for none.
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
// item's extras when the child declares every one of them (so each value is
// its own cell), else nil. A child that does not declare a key has no cell per
// value — the dispatcher declines its Put (requestExtrasFullyDeclared) — so
// the walk reaches it as it reaches any child without extras, and does not
// warm a cell under a key the extras never entered.
func childWalkExtras(cr map[string]any, item map[string]any) map[string]any {
	if len(item) == 0 || !requestExtrasFullyDeclared(cr, item) {
		return nil
	}
	return item
}

// walkKeyExtras is the extras a walked or seeded cell's key folds: the child's
// effectiveKeyExtras for the item's extras. nil for none, which is the key the
// walk has always used (it resolves with no request extras).
func walkKeyExtras(ctx context.Context, cr map[string]any, extras map[string]any) map[string]any {
	if len(extras) == 0 {
		return nil
	}
	return effectiveKeyExtras(ctx, cr, extras)
}
