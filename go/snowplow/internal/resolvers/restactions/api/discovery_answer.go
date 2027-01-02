// discovery_answer.go — #1896: a stage that reads a discovery document gets it from what
// snowplow watches, and the page is refreshed when the document changes.
//
// WHICH DOCUMENTS: /apis, /apis/<group>, and /apis/<group>/<version> of a group of CRDs
// (cache/discovery_answer.go says how they are built and what refreshes them). Before,
// /apis/<group> went out as the requester on every visit and the page was never stored;
// the other two were stored, and nothing refreshed them.
//
// AS BEFORE, everything snowplow can't know: a version of a built-in group or of an
// extension API server, /api and /api/v1 are asked with snowplow's own account and stored,
// and NOTHING REFRESHES THEM WHEN THEIR TYPES CHANGE: that part of #1896 stays open, for
// the conditional reads of #1825. A read that can't be answered also starts the two
// informers (WatchInstalls), and nobody waits for them; a page stored until then is
// refreshed once they have loaded (#1787).
//
// WHO MAY KNOW IT. /apis/<group> goes out as the requester, so it is answered only to one
// whom RBAC allows that path (mayAskFor), like a type that is not installed. Anybody else's
// request is sent as before, and the apiserver refuses it, or allows it by another
// authorizer. The other two documents were always read with snowplow's own account, for
// every requester, and still are.
//
// ANOTHER REPRESENTATION (an Accept header with "as=": the aggregated
// APIGroupDiscoveryList, a Table) is never answered from here.

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// noSuchGroupText is what the apiserver answers, as a text, for a group it doesn't have.
const noSuchGroupText = "404 page not found\n"

// discoveryRead is a plain read of one of the documents. Both names are empty for /apis.
type discoveryRead struct{ group, version string }

func discoveryReadOf(ctx context.Context, call httpcall.RequestOptions) (d discoveryRead, ok bool) {
	if cache.Disabled() || !isPlainGet(call.Verb) || !targetsOwnCluster(ctx) || wantsNonDefaultRepresentation(call.Headers) {
		return d, false
	}
	if root, ok := cache.ParseAPIServerDiscoveryRoot(call.Path); ok {
		return d, root == "/apis"
	}
	if group, ok := cache.ParseAPIServerDiscoveryGroup(call.Path); ok {
		return discoveryRead{group: group}, true
	}
	if gv, ok := cache.ParseAPIServerDiscoveryPath(call.Path); ok {
		p, err := schema.ParseGroupVersion(gv)
		return discoveryRead{group: p.Group, version: p.Version}, err == nil && p.Group != ""
	}
	return d, false
}

// document is what snowplow knows of d.
func (d discoveryRead) document() (doc any, state cache.InstallState) {
	switch {
	case d.group == "":
		return cache.DiscoveryGroups()
	case d.version == "":
		return cache.DiscoveryGroup(d.group)
	}
	return cache.DiscoveryResources(schema.GroupVersion{Group: d.group, Version: d.version})
}

// answerDiscovery returns the document call reads, or records that there is none (done).
// With neither, the request is sent.
func (r *resolveRun) answerDiscovery(ctx context.Context, apiCall *templates.API, dictMu *sync.Mutex, itemErrs *stageSlots, id string, i int, call httpcall.RequestOptions) (raw []byte, done bool) {
	if gv, ok := openAPIReadOf(ctx, call); ok {
		return r.answerOpenAPI(ctx, apiCall, dictMu, itemErrs, id, i, call, gv)
	}
	d, ok := discoveryReadOf(ctx, call)
	if !ok {
		return nil, false
	}
	interrupted := cache.InstallsInterrupted()
	doc, state := d.document()
	page := cache.L1KeyFromContext(r.ctx)
	if state == cache.InstallUnknown {
		if d.group == "" || d.version != "" {
			// What the API server says now is stored. The dependency makes the page read
			// again once snowplow watches both types and can say it.
			cache.Deps().RecordDiscovery(r.ctx, page, d.group, d.version != "")
		} else if renewalMustWait(ctx, interrupted) && r.mayAskFor(ctx, apiCall, call) == askAllowed {
			r.recordNotKnownNow(ctx, dictMu, itemErrs, id, i, call) // the stored answer stays
			return nil, true
		}
		cache.Global().WatchInstalls(ctx)
		return nil, false
	}
	if d.group != "" && d.version == "" && r.mayAskFor(ctx, apiCall, call) != askAllowed {
		return nil, false
	}
	if state == cache.Installed {
		var err error
		if raw, err = json.Marshal(doc); err != nil {
			return nil, false
		}
	}
	cache.Deps().RecordDiscovery(r.ctx, page, d.group, d.version != "")
	if state == cache.Installed {
		return raw, false
	}
	// The value under errorKey is the one the request's failure has always left there.
	value, text := any(notInstalledMessage), notInstalledMessage
	if d.version == "" {
		text = noSuchGroupText
		value = text
		if m, err := response.AsMap(nonOKStatus(http.StatusNotFound, []byte(noSuchGroupText))); err == nil && len(m) > 0 {
			value = m
		}
	}
	r.recordNotInstalled(ctx, dictMu, itemErrs, id, i, call, value, text, nil)
	return nil, true
}
