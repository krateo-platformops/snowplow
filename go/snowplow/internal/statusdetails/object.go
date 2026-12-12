package statusdetails

// object.go — #1811: the object a failed read was about, kept on the Status
// snowplow builds for it.
//
// A failed read is rebuilt as plumbing's response.Status with response.New,
// which never sets Details, so a client reading a list of failures (a
// RESTAction stage's errorKey entries) could not tell which child a 403
// belongs to. WithObjectAt (a request's coordinates) and WithObject (an error
// snowplow built from them) put the object back, through this one helper for
// every such site.
//
// WHAT IS KEPT: name, group, kind and, for snowplow's own typed error, uid: the
// object's coordinates. Nothing else: causes carry free text (message, field),
// the same class as a Status message that can name the requesting user, and
// retryAfterSeconds is not the object's.
//
// WHAT IS NEVER KEPT: coordinates that are themselves an identity. A per-user
// credential Secret is named after its user (credsecret.IsPerUserName), and a
// users, groups, serviceaccounts, uids or userextras object (or a User, Group,
// ServiceAccount, UID or UserExtra kind, any case) is a subject, in
// whatever group (the apiserver's impersonation resources live in the core and
// authentication.k8s.io groups; an aggregated or custom API may serve its own).
// For those the Status carries no details at all.
//
// NEVER AN UPSTREAM'S BODY. An upstream's body is decoded by credhttp.
// DecodeUpstreamStatus (#1429, #1681), which drops its name, group, kind and
// uid, and nothing here may read them back: client-go's StatusError from a
// failed read IS the apiserver's (or an aggregated API's, or a conversion
// webhook's) decoded body, so an endpoint would choose what it says. A Status
// built for a request's failure names the object the REQUEST addressed
// (WithObjectAt: its group, resource and name). WithObject / ObjectOf read a
// typed error and are for the errors snowplow constructs itself from a
// request's coordinates (the re-gate Forbidden, a definite NotFound) only.
//
// A Status whose error has no details, or none of the four, is returned as it
// was, so it encodes byte for byte as before.

import (
	"errors"
	"strings"

	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// WithObjectAt sets st's Details to the object a request addressed (ObjectAt:
// gr's group, gr's resource as kind, name, no uid), unless st already has
// Details or the coordinates are an identity or empty. It returns st. Nothing
// in it comes from the failure's error or any response body.
func WithObjectAt(st *response.Status, gr schema.GroupResource, name string) *response.Status {
	if st == nil || st.Details != nil {
		return st
	}
	st.Details = ObjectAt(gr, name)
	return st
}

// ObjectAt returns the details of the object a request addressed, as
// apierrors' own constructors (NewForbidden, NewNotFound) shape them: name,
// group, and the resource as kind; never a uid, which a request does not
// carry. nil when all are empty or the coordinates are an identity
// (identityCoordinates).
func ObjectAt(gr schema.GroupResource, name string) *response.StatusDetails {
	out := &response.StatusDetails{Name: name, Group: gr.Group, Kind: gr.Resource}
	if out.Name == "" && out.Group == "" && out.Kind == "" {
		return nil
	}
	if identityCoordinates(out.Kind, out.Name) {
		return nil
	}
	return out
}

// WithObject sets st's Details to the object coordinates err's typed apiserver
// Status carries (ObjectOf), unless st already has Details or there are none to
// keep. It returns st. err must be an error snowplow constructed itself from
// the request's coordinates, never one decoded from an upstream's body (use
// WithObjectAt for a request's failure).
func WithObject(st *response.Status, err error) *response.Status {
	if st == nil || st.Details != nil {
		return st
	}
	st.Details = ObjectOf(err)
	return st
}

// ObjectOf returns the name, group, kind and uid of the object err's typed
// apiserver Status names (err snowplow's own, see WithObject), or nil: err carries no apierrors.APIStatus, its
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

// identityKinds are the resources, and the kinds, whose object IS a subject:
// the apiserver's impersonation resources (users, groups, uids,
// userextras/<key>) and serviceaccounts, and their kinds (User, Group, UID,
// UserExtra, ServiceAccount). Matched lower-cased, in any group: a kind and a
// resource are both possible in a Status's kind field, and an aggregated or
// custom API may serve either under its own group.
var identityKinds = map[string]struct{}{
	"user":            {},
	"users":           {},
	"group":           {},
	"groups":          {},
	"uid":             {},
	"uids":            {},
	"serviceaccount":  {},
	"serviceaccounts": {},
	"userextra":       {},
	"userextras":      {},
}

// identityCoordinates reports whether (kind, name) names a subject or a
// subject's credential rather than an object. The group is not consulted; the
// kind is compared case-insensitively, without a "/<subresource>" suffix
// (userextras/<key>).
func identityCoordinates(kind, name string) bool {
	if credsecret.IsPerUserName(name) {
		return true
	}
	k := strings.ToLower(kind)
	if i := strings.IndexByte(k, '/'); i >= 0 {
		k = k[:i]
	}
	_, ok := identityKinds[k]
	return ok
}
