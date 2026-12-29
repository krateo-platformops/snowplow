// server_dry_run.go: whether the API server took a write as a dry run, by the
// API server's own rules, for a caller that may send a body with any method.
package audit

import (
	"mime"
	"net/http"

	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	policyv1 "k8s.io/api/policy/v1"
	metav1scheme "k8s.io/apimachinery/pkg/apis/meta/internalversion/scheme"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// MessageDryRunUnknown is the body of the record of an accepted deletion whose
// options snowplow could not read: it may have been a dry run. The record still says
// which role and whose, from the copy.
const MessageDryRunUnknown = "accepted; not known whether it was a dry run: the options in its body could not be read"

// ServerDryRun reports whether ev's write is a dry run, and whether that is
// known. query is what its query asks for.
//
//   - A DELETE with a body takes its options from the body ALONE: what the query
//     says does not count (k8s.io/apiserver, endpoints/handlers/delete.go, of one
//     object and of a collection).
//   - The eviction of a pod is one when either says so (kubernetes,
//     registry/core/pod/storage/eviction.go).
//   - Any other write reads the query alone (create.go, update.go, patch.go).
//
// The API server refuses a body it cannot read, so one that was accepted and is
// not known here is in a form only the server reads, or longer than what is read
// for a record (yamlbody.Fits). unread says that there is a body, which is not given
// here: what it would decide is not known.
func ServerDryRun(ev Event, query bool, contentType string, body []byte, unread bool) (dry, known bool) {
	switch {
	case !unread && len(body) == 0:
		return query, true
	case ev.HTTPMethod == http.MethodDelete:
		if unread {
			return false, false
		}
		return deleteOptionsDryRun(contentType, body)
	case ev.HTTPMethod == http.MethodPost && !query && ev.Group == "" && ev.Resource == "pods" && ev.Subresource == "eviction":
		raw, ok := requestJSON(ev.HTTPMethod, contentType, body) // false too when it is not given
		if !ok {
			return false, false
		}
		e, ok := decodeObject[policyv1.Eviction](raw)
		return ok && e.DeleteOptions != nil && len(e.DeleteOptions.DryRun) > 0, ok
	}
	return query, true
}

// deleteOptionsDryRun reads the body as the API server does, with its decoder. One that
// is not read for a record is not known.
func deleteOptionsDryRun(contentType string, body []byte) (dry, known bool) {
	media := runtime.ContentTypeJSON
	if contentType != "" {
		var err error
		if media, _, err = mime.ParseMediaType(contentType); err != nil {
			return false, false
		}
	}
	info, ok := runtime.SerializerInfoForMediaType(metav1scheme.Codecs.SupportedMediaTypes(), media)
	isRead := yamlbody.Fits
	if media == runtime.ContentTypeYAML {
		isRead = yamlbody.Readable
	}
	if !ok || !isRead(body) {
		return false, false
	}
	kind := metav1.SchemeGroupVersion.WithKind("DeleteOptions")
	options := &metav1.DeleteOptions{}
	read, _, err := metav1scheme.Codecs.DecoderToVersion(info.Serializer, kind.GroupVersion()).Decode(body, &kind, options)
	if err != nil || read != runtime.Object(options) {
		return false, false
	}
	return len(options.DryRun) > 0, true
}
