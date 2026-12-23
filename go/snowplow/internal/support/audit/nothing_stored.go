// nothing_stored.go — #1304: a create the Kubernetes apiserver only evaluated
// (an access review, a token review) changed nothing, so it is not a write.
//
// THE PROOF IS THE ANSWER. The apiserver gives every object it stores a uid and
// a resourceVersion, and a create is answered with the object it stored. A
// create answered with its own kind and neither of the two stored nothing. No
// discovery is read: a resource whose only verb is create can still act
// (v1 bindings assigns a pod to a node), so its verbs prove nothing.
//
// WHY ONLY KUBERNETES' OWN KINDS. An aggregated API server may act on a create
// and answer with the bare object it was sent (one changes a password, one
// imports an image). For the kinds Kubernetes defines the create handlers are
// known: of those served as a resource of their own, only the reviews of
// authentication.k8s.io and authorization.k8s.io answer without a uid, and
// bindings, which acts, answers with a Status.
//
// WHEN IN DOUBT, RECORD. Every condition below fails towards a record: a
// record too many is noise, a write missing from the trail is a gap.
package audit

import (
	"encoding/json"
	"expvar"

	"github.com/krateo-platformops/snowplow/internal/builtinkind"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// NothingStored reports whether ev is a create the Kubernetes apiserver
// answered without storing anything. response is the body it answered with. It
// has no side effect, and is true only if all of this holds:
//
//   - ev is a successful create (a 2xx) of a top-level resource, not of a
//     subresource, and not a dry run: a dry run is recorded as one;
//   - response is a single object of the kind ev's resource holds, in ev's
//     group and version, with neither a uid nor a resourceVersion;
//   - Kubernetes itself defines that kind.
//
// ev names a group, version and resource only when it was sent to the cluster's
// own apiserver (a RESTAction stage with no endpointRef). An event that names a
// host instead has none to match, so it is never true for one.
//
// THE CALLER MUST HAVE CHECKED THE PATH. ev's target has to be what the
// apiserver acted on. ".../services/s%2Fproxy" reads as a top-level service
// here, and the apiserver would decode it and proxy the request to that
// service, whose own forged answer, a bare Service, passes this rule. A
// RESTAction stage is safe because validInterpolatedPath
// (resolvers/restactions/api, setup.go) refuses, before anything is sent, a
// path the apiserver would read differently: a percent-escape, a dot segment,
// an empty segment. A direct /call (#1953) may use this rule only behind the
// same guard.
func NothingStored(ev Event, response []byte) bool {
	if ev.Outcome != OutcomeSuccess || ev.Verb != "create" || ev.Subresource != "" || ev.DryRun {
		return false
	}
	var r writtenObjectResponse
	if err := json.Unmarshal(response, &r); err != nil {
		return false // no body, a list, not JSON: it proves nothing
	}
	if r.Metadata.UID != "" || r.Metadata.ResourceVersion != "" {
		return false
	}
	// The resource of the kind that came back, by Kubernetes' naming rule. A
	// kind the rule does not fit matches no resource, and is recorded.
	kind := schema.FromAPIVersionAndKind(r.APIVersion, r.Kind)
	answered, _ := meta.UnsafeGuessKindToResource(kind)
	asked := schema.GroupVersionResource{Group: ev.Group, Version: ev.Version, Resource: ev.Resource}
	return answered == asked && builtinkind.Is(kind)
}

// StageSkippedVar is the /debug/vars name of the count of sent RESTAction
// write stages that got no record, by reason. The same count is on OTLP under
// the same name (internal/metrics). A reason is of the closed set
// StageSkippedReasons and names no person, object or RESTAction.
const StageSkippedVar = "snowplow_audit_stage_skipped_total"

// SkippedNothingStored is the reason of a stage NothingStored holds for.
const SkippedNothingStored = "nothing_stored"

// StageSkippedReasons is the closed set of StageSkippedVar's reasons.
var StageSkippedReasons = []string{SkippedNothingStored}

var stageSkipped = new(expvar.Map)

func init() {
	for _, r := range StageSkippedReasons {
		stageSkipped.Add(r, 0) // a 0 is a reading
	}
	expvar.Publish("snowplow_audit_stage_skipped_total", stageSkipped)
}

// CountStageSkipped counts one sent write stage that got no record.
func CountStageSkipped(reason string) { stageSkipped.Add(reason, 1) }

// StageSkippedCount is the count of StageSkippedVar's reason.
func StageSkippedCount(reason string) int64 {
	if v, ok := stageSkipped.Get(reason).(*expvar.Int); ok {
		return v.Value()
	}
	return 0
}
