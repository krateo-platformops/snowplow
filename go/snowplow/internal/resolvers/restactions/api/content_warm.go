package api

import (
	"context"
	"net/http"
	"strings"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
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
	// apiserver path, cache off). Nothing is stored and the call is not sent
	// to the apiserver.
	ContentNotServable
	// ContentWarmError: the content fill failed (e.g. not admitted before its
	// deadline). Nothing is stored.
	ContentWarmError
	// ContentNotSynced: the call's type is informer-served and has an
	// informer that has not synced yet — typically this very call registered
	// it (the first read of a type nothing else had registered). A type whose
	// registration was refused has no informer and is ContentNotServable. Nothing is stored and the
	// call is not sent to the apiserver. WarmContentCall returns the type's
	// GVR with it, so the caller can wait for that informer to sync
	// (cache.ResourceWatcher.WaitForGVRSync) and warm the call again (#1815).
	ContentNotSynced
)

// String is the outcome's log/metric label.
func (o ContentWarmOutcome) String() string {
	switch o {
	case ContentWarmed:
		return "warmed"
	case ContentNotServable:
		return "not_servable"
	case ContentNotSynced:
		return "not_synced"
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
// harvested entry). It never sends the call itself to the apiserver: when the
// content layer cannot answer the call from the informer, the call is dropped
// (ContentNotServable, or ContentNotSynced for an informer that has not synced
// yet). A resolve would fall through to the apiserver and store nothing; a
// warm exists only to fill cells. Like a customer's first read of the type, it
// may start the type's informer (its LIST and WATCH, plus one discovery
// confirm for a LIST). The sensitive-resource gate (informer_dispatch.go,
// cache.IsSensitiveResource) comes before that registration, so a Secret
// call never starts an informer.
//
// The GVR returned is the call path's (cache.ParseAPIServerPathToDep), zero
// when the path is not an apiserver path; it is what a ContentNotSynced caller
// waits on.
//
// ctx must be a background-driver ctx without a requester (the content pass's
// withContentPrewarmSAContext: WithApistagePrewarm makes the fill skip the
// per-requester gate and only populate the cell; WithFallthroughScope marks it
// as a resolve's, so the fill's fall-through reason is readable).
func WarmContentCall(ctx context.Context, path string, headers []string) (ContentWarmOutcome, schema.GroupVersionResource, error) {
	gvr, _, _, _ := cache.ParseAPIServerPathToDep(path)
	if !resolverUseInformer() || !cache.ApistageL1Enabled() {
		return ContentNotServable, gvr, nil
	}
	store := cache.ResolvedCache()
	if store == nil {
		return ContentNotServable, gvr, nil
	}
	call := httpcall.RequestOptions{RequestInfo: httpcall.RequestInfo{
		Path:    path,
		Verb:    ptr.To(http.MethodGet),
		Headers: headers,
	}}
	// The content fill stamps why it fell through (cache.FallthroughReasonOf)
	// on the ctx it RETURNS, never on ctx itself, so the reason read below is
	// this call's. It stamps it only on a resolve-marked ctx: the content
	// pass's is (cache.WithFallthroughScope, the marker's one writer, #988).
	// On an unmarked ctx a not-synced fall-through reads as not servable.
	_, _, ok, fallCtx, err := apistageContentServe(ctx, store, call, false)
	switch {
	case err != nil:
		return ContentWarmError, gvr, err
	case ok:
		return ContentWarmed, gvr, nil
	case fallCtx != nil && cache.FallthroughReasonOf(fallCtx) == cache.ReasonInformerNotSynced:
		// The dispatch reports not-synced both for an informer still syncing
		// and for a type whose registration was REFUSED (a version the CRD
		// retired, #807; a group or resource discovery says cannot be
		// watched, the A2 gate): its read registered nothing. Only the first
		// can sync, so only it is not-synced. A refused type is not servable.
		if !cache.Global().ServabilitySnapshotFor(gvr).Registered {
			return ContentNotServable, gvr, nil
		}
		return ContentNotSynced, gvr, nil
	}
	return ContentNotServable, gvr, nil
}

// ContentWarmKey identifies the content a GET of path with headers reads, for
// a caller that warms each distinct content once (#1815 N-3): the content key
// (GVR, namespace, name and the CANONICAL query, so two spellings of one
// selector are one call) plus whether the call asks for a non-default
// representation, the one header property the content layer's answer depends
// on. A path that is not an apiserver path, or a query the informer cannot
// reproduce, keys on the raw path and headers.
func ContentWarmKey(path string, headers []string) string {
	if gvr, ns, name, ok := cache.ParseAPIServerPathToDep(path); ok {
		if q := planListQuery(path, name == "", ns != ""); q.applicable {
			rep := "default"
			if wantsNonDefaultRepresentation(headers) {
				rep = "other"
			}
			return cache.ComputeKey(contentKeyInputsQ(gvr, ns, name, q.canon)) + "\x00" + rep
		}
	}
	return http.MethodGet + "\x00" + path + "\x00" + strings.Join(headers, "\x00")
}
