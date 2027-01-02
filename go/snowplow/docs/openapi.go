// Package docs holds the OpenAPI document of snowplow, swagger.json as
// scripts/swag-init.sh generates it, and serves it at /swagger/doc.json.
package docs

import (
	_ "embed"
	"errors"
	"net/http"

	"github.com/krateo-platformops/plumbing/http/response"
)

// document is served as it is. It names no host and no scheme, so a client takes
// those it read the document from, whatever the address of the install. The Go
// file swag can generate isn't used: its template writes the host also when there
// is none, and an empty host isn't valid.
//
//go:embed swagger.json
var document []byte

var errOnlyTheDocument = errors.New("snowplow serves the OpenAPI document only, at /swagger/doc.json")

// ServeOpenAPI answers GET /swagger/: the document at /swagger/doc.json, and 404
// for every other path. It has no page that shows the document: any OpenAPI
// viewer can. A HEAD, which a GET route takes too, is refused.
func ServeOpenAPI(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/swagger/doc.json" {
		_ = response.NotFound(w, errOnlyTheDocument)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_, _ = w.Write(document)
}
