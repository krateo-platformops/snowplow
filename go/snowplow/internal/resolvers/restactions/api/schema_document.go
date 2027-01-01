// schema_document.go — a stage that reads /openapi/v3/apis/<group>/<version>, the schemas of
// a group's types.
//
// THE DEFECT. The read went out as the requester, like a call to any other server, and
// counted as one, so a page with it was never stored. But the document describes the
// installed types, as /apis/<group>/<version> does, and the same watched objects say when it
// changes.
//
// NOW the document is read from the API server with snowplow's own account and compared with
// the CRDs that snowplow watches (cache/schema_document.go). If it describes them, the page
// may be stored and depends on them. If it doesn't (the API server publishes a change some
// time after the CRD's event), the answer is used and counts as an external one, as before:
// not stored, and a stored one from before the change goes.
//
// WHO MAY READ IT. Every signed-in person may by Kubernetes' own default (system:discovery),
// and the document is the same for all of them. But RBAC can say otherwise, so it is read
// this way only for one whom RBAC allows the path (mayAskFor), like /apis/<group>. Anybody
// else's request is sent as before.
//
// AS BEFORE, everything else: a built-in group, an extension API server, a version nobody
// serves, the index /openapi/v3, /openapi/v2, a path with a query (?hash=: the API server may
// answer with a redirect), another form than JSON, and any moment at which snowplow does not
// watch CRDs and APIServices soundly. Such a moment starts the two informers.

package api

import (
	"context"
	"strings"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func schemaReadOf(ctx context.Context, call httpcall.RequestOptions) (gv schema.GroupVersion, ok bool) {
	if cache.Disabled() || !isPlainGet(call.Verb) || !targetsOwnCluster(ctx) || !acceptsJSON(call.Headers) {
		return gv, false
	}
	return cache.ParseAPIServerSchemaPath(call.Path)
}

// acceptsJSON reports that the API server answers these headers with JSON. It has the schema
// documents in JSON and in protobuf, and passes over any other form: the YAML in the header
// of a stage that sets none (headerAcceptJSON) changes nothing.
func acceptsJSON(headers []string) bool {
	for _, h := range headers {
		name, value, _ := strings.Cut(h, ":")
		if !strings.EqualFold(strings.TrimSpace(name), "Accept") {
			continue
		}
		asked := false
		for _, form := range strings.Split(value, ",") {
			form, _, _ = strings.Cut(form, ";")
			form = strings.ToLower(strings.TrimSpace(form))
			if strings.HasSuffix(form, "protobuf") {
				return false
			}
			asked = asked || form == "application/json" || form == "*/*"
		}
		if !asked {
			return false
		}
	}
	return true
}

// readSchemaDocument returns the schema document call reads; nil if the request is to be sent
// as any other.
func (r *resolveRun) readSchemaDocument(ctx context.Context, apiCall *templates.API, call httpcall.RequestOptions) []byte {
	gv, ok := schemaReadOf(ctx, call)
	if !ok {
		return nil
	}
	switch _, state := cache.DiscoveryResources(gv); state {
	case cache.InstallUnknown:
		cache.Global().WatchInstalls(ctx)
		return nil
	case cache.NotInstalled:
		return nil
	}
	if r.mayAskFor(ctx, apiCall, call) != askAllowed {
		return nil
	}
	rc, err := saRESTConfigForDiscoveryFn()
	if err != nil {
		return nil
	}
	cli, err := discoveryClientFor(rc)
	if err != nil {
		return nil
	}
	cache.Deps().RecordSchemaDocument(r.ctx, cache.L1KeyFromContext(r.ctx), gv.Group)
	dctx, dial := slowcall.StartDial(ctx, slowcall.BranchDiscovery, "get", "")
	raw, err := cli.RESTClient().Get().AbsPath(cache.SchemaDocumentPath(gv)).SetHeader("Accept", "application/json").DoRaw(dctx)
	dial.EndErr(ctx, err)
	if err != nil || len(raw) == 0 {
		return nil
	}
	if !cache.SchemaDocumentIsCurrent(gv, raw) {
		cache.ExternalTouchedSinkFromContext(ctx).Bump()
	}
	return raw
}
