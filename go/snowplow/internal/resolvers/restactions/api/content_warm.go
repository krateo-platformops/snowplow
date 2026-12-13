package api

import (
	"context"
	"net/http"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

// ContentWarmOutcome is what WarmContentCall did with one call.
type ContentWarmOutcome int

const (
	// ContentWarmed: the call's content cell is resident (filled now, or
	// already warm). For a LIST of a servable GVR it is an incremental list
	// cell.
	ContentWarmed ContentWarmOutcome = iota
	// ContentNotServable: the content layer cannot answer the call from the
	// informer (GVR not servable, sensitive, metadata-only, a query or a
	// representation the informer cannot reproduce, a subresource, not an
	// apiserver path, cache off). Nothing is stored and nothing is dialled.
	ContentNotServable
	// ContentWarmError: the content fill failed (e.g. not admitted before its
	// deadline). Nothing is stored.
	ContentWarmError
)

// String is the outcome's log/metric label.
func (o ContentWarmOutcome) String() string {
	switch o {
	case ContentWarmed:
		return "warmed"
	case ContentNotServable:
		return "not_servable"
	default:
		return "error"
	}
}

// WarmContentCall fills the identity-free content cell of ONE own-cluster GET
// call, written in full (path and headers), through the same content fill a
// customer's resolve runs (apistageContentServe): the cell is keyed, stored,
// anchored and edged exactly as that resolve would store it. #1815 S1 (second
// review).
//
// It is NOT a resolve: no stage, no filter, no nested resolve (resolve:true is
// a resolver concern; the nested object's own stages are warmed by its own
// harvested entry), no discovery hop, and — the point — NO apiserver dial. When
// the content layer cannot answer the call from the informer, the call is
// dropped (ContentNotServable): a resolve would fall through to the apiserver
// and store nothing; a warm exists only to fill cells, so it never dials.
//
// ctx must be a background-driver ctx without a requester (the content pass's
// withContentPrewarmSAContext: WithApistagePrewarm makes the fill skip the
// per-requester gate and only populate the cell).
func WarmContentCall(ctx context.Context, path string, headers []string) (ContentWarmOutcome, error) {
	if !resolverUseInformer() || !cache.ApistageL1Enabled() {
		return ContentNotServable, nil
	}
	store := cache.ResolvedCache()
	if store == nil {
		return ContentNotServable, nil
	}
	call := httpcall.RequestOptions{RequestInfo: httpcall.RequestInfo{
		Path:    path,
		Verb:    ptr.To(http.MethodGet),
		Headers: headers,
	}}
	_, _, ok, _, err := apistageContentServe(ctx, store, call, false)
	switch {
	case err != nil:
		return ContentWarmError, err
	case !ok:
		return ContentNotServable, nil
	}
	return ContentWarmed, nil
}
