// Package docs holds the OpenAPI document that snowplow serves at
// /swagger/doc.json: swagger.json, as scripts/swag-init.sh generates it.
package docs

import (
	_ "embed"

	"github.com/swaggo/swag"
)

//go:embed swagger.json
var document string

type openAPI struct{}

// ReadDoc returns the generated document as it is. It names no host and no
// scheme, so a client takes those it read the document from, whatever the
// address of the install. The Go file swag can generate isn't used: its template
// writes the host also when there is none, and an empty host isn't valid.
func (openAPI) ReadDoc() string { return document }

func init() { swag.Register(swag.Name, openAPI{}) }
