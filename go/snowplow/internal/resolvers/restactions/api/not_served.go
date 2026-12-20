// not_served.go — #1858 (item 1a): a stage read whose RESOURCE TYPE the
// apiserver does not serve carries a typed "not served" answer, decided by
// discovery, beside the apiserver's NotFound.
//
// THE DEFECT. A LIST (or GET) of a group/version the cluster does not serve is
// answered by the apiserver with a plain 404, the same status as a missing
// object of a served type. The seed classified both as an operational failure
// (phase1_seed_classify.go's fail-loud default): it was re-queued, re-dialled
// and logged at ERROR on every pass of every kind, although nothing can change
// the answer until the type is installed (#1843, #1858).
//
// THE SIGNAL. On a NotFound from branch C (the internal rest config, the dial
// every background driver uses) the type's own discovery document is read: the
// group/version's APIResourceList, through the same CA-bearing config. It is
// AUTHORITATIVE only in two shapes, exactly those cache.groupVersionServed and
// dynamic.servedResource treat as authoritative:
//   - the document is a 404 / 410: the group/version is not served;
//   - the document is read and does not list the resource.
// Either way the error gains a *dynamic.NotServedError (the existing typed
// "the apiserver does not serve this resource" answer). Anything else — the
// document lists the resource (the OBJECT is missing: it may appear later), or
// discovery could not be read — leaves the error exactly as it was. Never
// inferred from the 404's body, message or details.
//
// WHAT IT DOES NOT CHANGE. The wrapped error renders the same text and unwraps
// to the same apiserver StatusError, so every status mapping, errorKey value,
// failure class, sink bump and Put gate reads it as before. Only a reader that
// asks for the type (errors.As *dynamic.NotServedError) sees the difference:
// the stage's failure line (an answer, logged below ERROR) and the seed's
// classifier (a permanent class, never re-queued).

package api

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/dynamic"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// notServedReadError is a stage read's apiserver error together with
// discovery's verdict that the read's resource type is not served. Its text is
// the read's error, unchanged; it unwraps to both.
type notServedReadError struct {
	err       error
	notServed *dynamic.NotServedError
}

func (e *notServedReadError) Error() string { return e.err.Error() }

// Unwrap keeps the read's own error FIRST, so an errors.As for an APIStatus
// finds the apiserver's status before anything else, as it did before.
func (e *notServedReadError) Unwrap() []error { return []error{e.err, e.notServed} }

// withNotServed returns err carrying the typed not-served answer for gvr, or
// err unchanged when it is nil or ns is nil.
func withNotServed(err error, ns *dynamic.NotServedError) error {
	if err == nil || ns == nil {
		return err
	}
	return &notServedReadError{err: err, notServed: ns}
}

// notServedOf returns readErr unchanged unless it is an apiserver NotFound for
// a read of gvr AND discovery authoritatively says gvr is not served; then the
// same error carrying a *dynamic.NotServedError. See the file header for the
// two authoritative shapes. One discovery read, only on a NotFound.
func notServedOf(ctx context.Context, rc *rest.Config, gvr schema.GroupVersionResource, readErr error) error {
	if !apierrors.IsNotFound(readErr) || rc == nil || gvr.Version == "" || gvr.Resource == "" {
		return readErr
	}
	cli, err := discoveryClientFor(rc)
	if err != nil {
		return readErr // no discovery: an unknown is never "not served"
	}
	list, err := serverResourcesForGroupVersion(ctx, cli, gvr.GroupVersion().String())
	switch {
	case apierrors.IsNotFound(err) || apierrors.IsGone(err):
		// The group/version's document is absent: not served.
	case err != nil || list == nil:
		return readErr // discovery could not answer: unknown
	case pluralServed(list, gvr.Resource):
		return readErr // the type is served: the OBJECT is missing
	}
	return withNotServed(readErr, &dynamic.NotServedError{GVR: gvr})
}
