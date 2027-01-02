// openapi_answer.go: a stage that reads /openapi/v3/apis/<group>/<version> gets the document
// from the CRDs snowplow watches (cache/openapi_answer.go). Its page is stored, and
// refreshed when a schema in the document changes.
//
// WHO MAY KNOW IT. As for /apis/<group> (discovery_answer.go): only somebody whom RBAC
// allows this path. Anybody else's request is sent, and the API server refuses it,
// or allows it by another authorizer.
//
// READ FROM THE API SERVER as the caller: a built-in group, an extension API server, the
// index /openapi/v3, any address with a query (?hash=), and a form other than JSON. So is a
// person's read while a watch is broken; a renewal waits then (not_known_now.go).

package api

import (
	"context"
	"net/http"
	"strings"
	"sync"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/munnerz/goautoneg"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// openAPIReadOf returns the group and version whose OpenAPI document call reads as JSON.
func openAPIReadOf(ctx context.Context, call httpcall.RequestOptions) (gv schema.GroupVersion, ok bool) {
	if cache.Disabled() || !isPlainGet(call.Verb) || !targetsOwnCluster(ctx) || !getsJSON(call.Headers) {
		return gv, false
	}
	return cache.ParseAPIServerOpenAPIPath(call.Path)
}

// getsJSON reports that the API server would send a request with these headers the JSON
// form. A stage that names no form asks for JSON first and then YAML (headerAcceptJSON),
// which the API server does not have for this document.
func getsJSON(headers []string) bool {
	for _, h := range headers {
		name, value, _ := strings.Cut(h, ":")
		if strings.EqualFold(strings.TrimSpace(name), "Accept") && !picksJSON(strings.TrimSpace(value)) {
			return false
		}
	}
	return true
}

// picksJSON chooses as the API server does (kube-openapi, handler3.HandleGroupVersion): the
// first form named that it has, JSON or protobuf.
func picksJSON(accept string) bool {
	for _, form := range goautoneg.ParseAccept(accept) {
		if form.Type != "application" && form.Type != "*" {
			continue
		}
		switch form.SubType {
		case "json", "*":
			return true
		case "com.github.proto-openapi.spec.v3.v1.0+protobuf", "com.github.proto-openapi.spec.v3@v1.0+protobuf":
			return false
		}
	}
	return false
}

// noOpenAPIText is the failure of the API server's 404, which has no body.
const noOpenAPIText = "upstream answered 404 Not Found with an empty body"

// answerOpenAPI returns the document, or records that there is none (done). With neither,
// the request is sent.
func (r *resolveRun) answerOpenAPI(ctx context.Context, apiCall *templates.API, dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions, gv schema.GroupVersion) (raw []byte, done bool) {
	if r.mayAskFor(ctx, apiCall, call) != askAllowed {
		return nil, false
	}
	cache.Deps().RecordOpenAPI(r.ctx, cache.L1KeyFromContext(r.ctx), gv) // before the read
	interrupted := cache.InstallsInterrupted()
	raw, state := cache.OpenAPIDocument(r.ctx, gv)
	switch state {
	case cache.Installed:
		return raw, false
	case cache.InstallUnknown:
		if renewalMustWait(ctx, interrupted) {
			r.recordNotKnownNow(ctx, dictMu, itemErrs, id, i, call)
			return nil, true
		}
		cache.Global().WatchInstalls(ctx)
		return nil, false
	}
	// The value is the one the request's failure leaves.
	value := any(noOpenAPIText)
	if m, err := response.AsMap(nonOKStatus(http.StatusNotFound, nil)); err == nil && len(m) > 0 {
		value = m
	}
	r.recordNotInstalled(ctx, dictMu, itemErrs, id, i, call, value, noOpenAPIText, nil)
	return nil, true
}
