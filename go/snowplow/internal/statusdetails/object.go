package statusdetails

// object.go — #1811: the object a failed read was about, kept on the Status
// snowplow builds for it.
//
// A failed read is rebuilt as plumbing's response.Status with response.New,
// which never sets Details. So when the error was a typed apiserver Status
// (apierrors.APIStatus: client-go's StatusError, or snowplow's own re-gate
// Forbidden), the object it named was lost, and a client reading a list of
// failures (a RESTAction stage's errorKey entries) could not tell which child a
// 403 belongs to. WithObject puts it back, through this one helper for every
// such site.
//
// WHAT IS KEPT: name, group, kind and uid, the object's coordinates. Nothing
// else: causes carry free text (message, field), the same class as a Status
// message that can name the requesting user, and retryAfterSeconds is not the
// object's.
//
// WHAT IS NEVER KEPT: coordinates that are themselves an identity. A per-user
// credential Secret is named after its user (credsecret.IsPerUserName), and a
// users, groups, serviceaccounts, uids or userextras object is a subject, in
// whatever group (the apiserver's impersonation resources live in the core and
// authentication.k8s.io groups; an aggregated or custom API may serve its own).
// For those the Status carries no details at all.
//
// ONLY TYPED ERRORS. An upstream's body is decoded by credhttp.
// DecodeUpstreamStatus (#1429, #1681), never here: WithObject reads an error's
// typed Status, never a body, so an endpoint cannot choose what it says.
//
// A Status whose error has no details, or none of the four, is returned as it
// was, so it encodes byte for byte as before.

import (
	"errors"
	"strings"

	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// WithObject sets st's Details to the object coordinates err's typed apiserver
// Status carries (ObjectOf), unless st already has Details or there are none to
// keep. It returns st.
func WithObject(st *response.Status, err error) *response.Status {
	if st == nil || st.Details != nil {
		return st
	}
	st.Details = ObjectOf(err)
	return st
}

// ObjectOf returns the name, group, kind and uid of the object err's typed
// apiserver Status names, or nil: err carries no apierrors.APIStatus, its
// Status has no details or none of the four, or the coordinates are an
// identity (identityCoordinates).
func ObjectOf(err error) *response.StatusDetails {
	var as apierrors.APIStatus
	if err == nil || !errors.As(err, &as) {
		return nil
	}
	d := as.Status().Details
	if d == nil {
		return nil
	}
	out := &response.StatusDetails{Name: d.Name, Group: d.Group, Kind: d.Kind, UID: string(d.UID)}
	if out.Name == "" && out.Group == "" && out.Kind == "" && out.UID == "" {
		return nil
	}
	if identityCoordinates(out.Kind, out.Name) {
		return nil
	}
	return out
}

// identityKinds are the resources whose object IS a subject: the apiserver's
// impersonation resources (users, groups, uids, userextras/<key>) and
// serviceaccounts. Matched in any group.
var identityKinds = map[string]struct{}{
	"users":           {},
	"groups":          {},
	"uids":            {},
	"serviceaccounts": {},
}

// identityCoordinates reports whether (group, kind, name) names a subject or a
// subject's credential rather than an object. The group is not consulted.
func identityCoordinates(kind, name string) bool {
	if credsecret.IsPerUserName(name) {
		return true
	}
	if _, ok := identityKinds[kind]; ok {
		return true
	}
	return kind == "userextras" || strings.HasPrefix(kind, "userextras/")
}
