package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// The reason tokens of an Unresolved stage (#1619). They are a closed, stable
// set a client may switch on: a token is never reworded, never parsed from the
// message, and a new cause gets a new token. Message carries the prose, which
// may change.
//
// Each token is one cause of "this stage cannot be enumerated without
// dispatching". They are documented for clients in
// docs/restaction-rbac-endpoint-design.md (section 4) and on the GET /rbac
// swagger comment (internal/handlers/rbac.go); the canonical, machine-readable
// list is api/rbac/unresolved-reasons.json, generated from UnresolvedReasons and
// UnresolvedReasonInfo (go generate ./internal/resolvers/restactions/api) and
// pinned to them by inspect_reasons_contract_test.go. Adding a token means: the
// const, UnresolvedReasons, UnresolvedReasonInfo, the enums tag on
// Unresolved.Reason, then go generate.
const (
	// ReasonStageDataInResourcesFrom: a userAccessFilter's resourcesFrom reads
	// the output of an upstream stage, which does not exist before dispatch.
	ReasonStageDataInResourcesFrom = "stageDataInResourcesFrom"
	// ReasonResourceNotServed: the apiserver serves no such resource (or group,
	// or version); the stage would 404 at /call.
	ReasonResourceNotServed = "resourceNotServed"
	// ReasonDiscoveryFailed: the apiserver's discovery could not be read, so the
	// resource could not be validated. Retryable; says nothing about the stage.
	ReasonDiscoveryFailed = "discoveryFailed"
	// ReasonNoRequestPath: the stage plans no request at all (an iterator that
	// yields nothing, with nothing refused).
	ReasonNoRequestPath = "noRequestPath"
	// ReasonUnrenderedTemplate: a literal ${...} survived rendering (#293), so
	// the coordinate is not determinable.
	ReasonUnrenderedTemplate = "unrenderedTemplate"
	// ReasonPathNotAsServed: the rendered path is one the apiserver would read as
	// a different path (#1137): a path with no leading "/", an empty segment a
	// dial would clean away, or more than one ${...} embedded in one path (which
	// does not render as a path).
	ReasonPathNotAsServed = "pathNotAsServed"
	// ReasonPathValueRefused: a value spliced into the path could not be one
	// segment or one query value, the path has a '.'/'..' segment, or an
	// apiserver path carries a percent-escape (#1123).
	ReasonPathValueRefused = "pathValueRefused"
	// ReasonJQPathError, ReasonJQPayloadError, ReasonJQHeaderError: the stage's
	// path, payload or header jq expression errored when rendered.
	ReasonJQPathError    = "jqPathError"
	ReasonJQPayloadError = "jqPayloadError"
	ReasonJQHeaderError  = "jqHeaderError"
	// ReasonTemplatedResource: the resource segment of the path is an expression,
	// so what is read is undetermined (#504 ruling 3).
	ReasonTemplatedResource = "templatedResource"
	// ReasonNoStaticResource: the path template has no static (group, version,
	// resource) to enumerate from.
	ReasonNoStaticResource = "noStaticResource"
	// ReasonNotEnumerablePath: the rendered path is not an in-cluster apiserver
	// resource path (a residual template, upstream-dependent, or non-kube).
	ReasonNotEnumerablePath = "notEnumerablePath"
	// ReasonUnknownDependency: the stage's dependsOn names a stage the
	// RESTAction does not declare. The RESTAction is invalid; the other stages
	// are still enumerated.
	ReasonUnknownDependency = "unknownDependency"
	// ReasonCyclicDependency: the stage is on a dependsOn cycle, or depends on a
	// stage that is.
	ReasonCyclicDependency = "cyclicDependency"
)

// UnresolvedReasons is every token, in the order above: the closed set.
var UnresolvedReasons = []string{
	ReasonStageDataInResourcesFrom,
	ReasonResourceNotServed,
	ReasonDiscoveryFailed,
	ReasonNoRequestPath,
	ReasonUnrenderedTemplate,
	ReasonPathNotAsServed,
	ReasonPathValueRefused,
	ReasonJQPathError,
	ReasonJQPayloadError,
	ReasonJQHeaderError,
	ReasonTemplatedResource,
	ReasonNoStaticResource,
	ReasonNotEnumerablePath,
	ReasonUnknownDependency,
	ReasonCyclicDependency,
}

// UnresolvedReasonMeaning is what a client is told about one token: a one-line
// meaning and whether retrying the same request can succeed. Retryable is true
// only when the cause is transient and independent of the RESTAction and of the
// cluster's configuration (decided from each const's comment above): that is
// discoveryFailed alone, which "says nothing about the stage". Every other
// token is a property of the RESTAction (or of what the apiserver serves), so
// the same request fails the same way until one of them changes.
type UnresolvedReasonMeaning struct {
	Meaning   string
	Retryable bool
}

// UnresolvedReasonInfo has exactly one entry per UnresolvedReasons token
// (inspect_reasons_contract_test.go fails on a missing or an extra one).
var UnresolvedReasonInfo = map[string]UnresolvedReasonMeaning{
	ReasonStageDataInResourcesFrom: {"A userAccessFilter's resourcesFrom reads the output of an upstream stage, which does not exist before dispatch.", false},
	ReasonResourceNotServed:        {"The apiserver serves no such resource, group or version; the stage would 404 at /call.", false},
	ReasonDiscoveryFailed:          {"The apiserver's discovery could not be read, so the resource could not be validated; says nothing about the stage.", true},
	ReasonNoRequestPath:            {"The stage plans no request at all (an iterator that yields nothing, with nothing refused).", false},
	ReasonUnrenderedTemplate:       {"A literal ${...} survived rendering, so the coordinate is not determinable.", false},
	ReasonPathNotAsServed:          {"The rendered path is one the apiserver would read as a different path: no leading slash, an empty segment, or more than one ${...} embedded in one path.", false},
	ReasonPathValueRefused:         {"A value spliced into the path could not be one segment or one query value, the path has a '.' or '..' segment, or an apiserver path carries a percent-escape.", false},
	ReasonJQPathError:              {"The stage's path jq expression errored when rendered.", false},
	ReasonJQPayloadError:           {"The stage's payload jq expression errored when rendered.", false},
	ReasonJQHeaderError:            {"The stage's header jq expression errored when rendered.", false},
	ReasonTemplatedResource:        {"The resource segment of the path is an expression, so what is read is undetermined.", false},
	ReasonNoStaticResource:         {"The path template has no static (group, version, resource) to enumerate from.", false},
	ReasonNotEnumerablePath:        {"The rendered path is not an in-cluster apiserver resource path (a residual template, upstream-dependent, or non-kube).", false},
	ReasonUnknownDependency:        {"The stage's dependsOn names a stage the RESTAction does not declare; the RESTAction is invalid and the other stages are still enumerated.", false},
	ReasonCyclicDependency:         {"The stage is on a dependsOn cycle, or depends on a stage that is.", false},
}

// unresolvedReasonsContractComment is the file's only prose: how a client uses it.
const unresolvedReasonsContractComment = "Closed set of the reason tokens in the unresolved[] entries of the GET /rbac 422 body. " +
	"Generated from UnresolvedReasons (go generate ./internal/resolvers/restactions/api); do not edit. " +
	"The file carries no version field: pin it by snowplow tag (the file at that tag is the set that release can emit); " +
	"a token added in a later release appears only at a later tag. " +
	"retryable is true when the same request can succeed later with no change to the RESTAction."

// UnresolvedReasonsContractJSON renders api/rbac/unresolved-reasons.json: the
// generator writes it and the guard test compares the file to it byte for byte.
func UnresolvedReasonsContractJSON() ([]byte, error) {
	type entry struct {
		Reason    string `json:"reason"`
		Meaning   string `json:"meaning"`
		Retryable bool   `json:"retryable"`
	}
	doc := struct {
		Comment string  `json:"$comment"`
		Reasons []entry `json:"reasons"`
	}{Comment: unresolvedReasonsContractComment}
	for _, r := range UnresolvedReasons {
		m := UnresolvedReasonInfo[r]
		doc.Reasons = append(doc.Reasons, entry{r, m.Meaning, m.Retryable})
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

//go:generate go run gen_unresolved_reasons.go

// unresolvedError is an enumeration failure that carries its token. It is what
// the inspect helpers return, so the token is chosen where the cause is known and
// never recovered from the message.
type unresolvedError struct {
	reason string
	msg    string
}

func (e *unresolvedError) Error() string { return e.msg }

func unresolvedf(reason, format string, args ...any) error {
	return &unresolvedError{reason: reason, msg: fmt.Sprintf(format, args...)}
}

// unresolvedOf is the Unresolved entry for a stage whose enumeration failed with
// err. An error that carries no token is a stage that cannot be enumerated for a
// reason no helper named: ReasonNotEnumerablePath, the general one.
func unresolvedOf(stage string, err error) Unresolved {
	var ue *unresolvedError
	if errors.As(err, &ue) {
		return Unresolved{Stage: stage, Reason: ue.reason, Message: err.Error()}
	}
	return Unresolved{Stage: stage, Reason: ReasonNotEnumerablePath, Message: err.Error()}
}

// discoveryErr types a failure of the discovery read: the resource is not served
// (the apiserver answered NotFound for its group/version) or discovery itself
// failed.
func discoveryErr(err error) error {
	if apierrors.IsNotFound(err) {
		return &unresolvedError{reason: ReasonResourceNotServed, msg: err.Error()}
	}
	return &unresolvedError{reason: ReasonDiscoveryFailed, msg: err.Error()}
}

// skipToken is the token of a path the plan refused to dial (a skipReason class
// other than the collapsed-segment one, which is enumerated from the skeleton).
func skipToken(class string) string {
	switch class {
	case reasonUnrenderedTemplate:
		return ReasonUnrenderedTemplate
	case reasonPathNotAsServed:
		return ReasonPathNotAsServed
	case reasonPathValueRefused:
		return ReasonPathValueRefused
	case reasonJQPathError:
		return ReasonJQPathError
	case reasonJQPayloadError:
		return ReasonJQPayloadError
	case reasonJQHeaderError:
		return ReasonJQHeaderError
	}
	return ReasonNotEnumerablePath
}
