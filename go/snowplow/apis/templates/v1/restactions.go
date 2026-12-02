package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// RESTActionSpec defines the api handler specifications.
type RESTActionSpec struct {
	//+listType=atomic
	API    []*API  `json:"api,omitempty"`
	Filter *string `json:"filter,omitempty"`
}

// +kubebuilder:object:root=true
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="AGE",type="date",JSONPath=".metadata.creationTimestamp"
// +kubebuilder:resource:scope=Namespaced,shortName=ra,categories={krateo,rest,actions}

// RESTAction allows users to declaratively define calls to APIs that may in turn depend on other calls.
type RESTAction struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata"`

	Spec   RESTActionSpec        `json:"spec"`
	Status *runtime.RawExtension `json:"status,omitempty"`
}

// HasUserAccessFilterStage reports whether ANY api-step of this RESTAction
// declares a userAccessFilter — i.e. whether the RA's resolved output is
// PER-REQUESTER NARROWED by the per-object RBAC refilter.
//
// SINGLE SOURCE OF TRUTH (#118 / A-1). The resolved-cache key folds only the
// dispatch-authorizing BindingUID (+ the per-subject RBACSubGen); it does NOT
// fold the per-object UAF narrowing scope. So two users who share the
// first-match binding for `get restactions` derive the SAME key while their
// UAF-narrowed bodies legitimately DIFFER — one user's rows would be served to
// the other from the shared cell. The 1.12.3 A-1 mitigation declines the L1 Put
// (and bypasses the raFullList cell) for any RA this predicate reports true for.
//
// The predicate lives on the API type — not in a consumer package — because it
// is consulted from THREE packages (internal/handlers/dispatchers for the three
// restactions Put sites, internal/resolvers/widgets/apiref for the raFullList
// bypass, and the tests): one derivation, so the sites cannot drift (#64
// anti-shadow-drift). It keys on the presence of the UAF CONTRACT itself,
// uniform across every RA — never on a resource/name/path literal
// (feedback_no_special_cases). Nil receiver, nil api-step elements and a nil
// UserAccessFilter are all guarded.
func (in *RESTAction) HasUserAccessFilterStage() bool {
	if in == nil {
		return false
	}
	for _, step := range in.Spec.API {
		if step != nil && step.UserAccessFilter != nil {
			return true
		}
	}
	return false
}

// HasAccessStage reports whether ANY api-step of this RESTAction is an access
// stage (#1730): a stage whose output is the CALLER's RBAC verdict. Like
// HasUserAccessFilterStage it keys on the presence of the contract itself,
// never on a name or path literal. Nil receiver and nil steps are guarded.
//
// It feeds the access observed-sink (cache.BumpAccessTouched), NOT the UAF
// sink or the UAF short-TTL cap: an RBAC change rotates the identity-bound
// cell's key, which is the invalidation; a time cap would be a TTL backstop.
func (in *RESTAction) HasAccessStage() bool {
	if in == nil {
		return false
	}
	for _, step := range in.Spec.API {
		if step != nil && step.Access != nil {
			return true
		}
	}
	return false
}

// UserAccessFilterOnNonReadVerb reports whether this api-step carries a
// userAccessFilter on a verb the CRD's first stage rule (core.go, on API)
// rejects: anything but an absent or empty verb, GET, HEAD, get or head. It is
// that CEL rule in Go, verb for verb (TestUAFNonReadVerb_MatchesTheCRDRule
// drives both over the same verbs), so admission and the resolver refuse the
// same stages.
//
// WHY THE RESOLVER ASKS TOO (#1281). userAccessFilter switches the stage's
// credential to snowplow's ServiceAccount. The CEL rule is checked only when a
// RESTAction is created or updated, so a RESTAction stored before the rule
// existed, or admitted while it was absent or relaxed, could still carry one
// on a POST: sent, that write would be the ServiceAccount's, not the user's.
// The resolver refuses such a stage before anything is sent, whatever the
// RESTAction's provenance (restactions/api uaf_non_read.go).
//
// Nil receiver guarded.
func (in *API) UserAccessFilterOnNonReadVerb() bool {
	if in == nil || in.UserAccessFilter == nil || in.Verb == nil {
		return false
	}
	switch *in.Verb {
	case "", "GET", "HEAD", "get", "head":
		return false
	}
	return true
}

// HasExternalEndpointStage reports that at least one api[] stage dispatches
// against a named EndpointRef — i.e. an endpoint OUTSIDE the apiserver, reached
// over HTTP (#594). It is the structural cost class of a resolve, not a
// property of any particular endpoint: no host, name or resource literal
// appears here (feedback_no_special_cases).
//
// WHY THE SEED CARES. An external stage is the expensive half of the boot seed
// and the least valuable half to have warm, and both halves of that follow from
// the same fact — the data does not live in an informer:
//
//   - COST. The fetch is a real HTTP round trip, bounded on the readiness path
//     by externalSeedFetchCtx (RESOLVER_SEED_EXTERNAL_FETCH_TIMEOUT_MS, 5s
//     default). A slow endpoint spends that whole budget per (widget × cohort)
//     unit, and seedFailOperational RE-ENQUEUES, so a timeout is paid twice.
//   - VALUE. An external-backed cell has no dep edges, so nothing can ever
//     dirty it and no publish can ever fire for it — which is exactly why
//     setRefreshKeyHeaderUnlessExternal already withholds its refresh-key
//     header. It also carries the bounded external TTL, so a cell warmed at
//     boot expires long before most of the units behind it are navigated to.
//
// The same "has an endpointRef ⇒ not apiserver-backed" reading is already made
// structurally in cache/inventory.go, which skips these stages when collecting
// GVRs to register informers for. This accessor is the typed one derivation the
// seed consults, so the two cannot drift (#64 anti-shadow-drift).
//
// Nil receiver and nil api-step elements are guarded, exactly as the sibling
// predicate above guards them.
func (in *RESTAction) HasExternalEndpointStage() bool {
	if in == nil {
		return false
	}
	for _, step := range in.Spec.API {
		if step != nil && step.EndpointRef != nil {
			return true
		}
	}
	return false
}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// RESTActionList contains a list of RESTAction
type RESTActionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata"`
	Items           []RESTAction `json:"items"`
}
