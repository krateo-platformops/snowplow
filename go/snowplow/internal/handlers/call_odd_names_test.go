package handlers

import (
	"net/http"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Without a namespace /call asks first whether the type has one, which can be a
// question to the apiserver. A name that Kubernetes can't take is refused before.
func TestOddNames_TheScopeIsNotAskedFor(t *testing.T) {
	api, ep := newFakeAPI443(t)
	asked := 0
	h := CallWithScopeResolver(func(schema.GroupVersionResource) (bool, error) { asked++; return false, nil })
	const roles = "/call?apiVersion=rbac.authorization.k8s.io/v1&resource=clusterroles&name="
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		rec := serve443(h, ep, method, roles+"a%2Fb", "")
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), `\"name\" query parameter: may not contain '/'`) {
			t.Errorf("RED: %s: answered %d %s, want the 400 that names the parameter", method, rec.Code, rec.Body.String())
		}
	}
	if n := len(api.requests()); asked != 0 || n != 0 {
		t.Errorf("RED: the scope was asked for %d times and %d requests were sent, want none", asked, n)
	}

	rec := serve443(h, ep, http.MethodGet, roles+"system:node", "")
	reqs := api.requests()
	if rec.Code != http.StatusOK || asked != 1 || len(reqs) != 1 || reqs[0].path != "/apis/rbac.authorization.k8s.io/v1/clusterroles/system:node" {
		t.Errorf("RED: system:node: answered %d, scope asked %d times, sent %+v", rec.Code, asked, reqs)
	}
}
