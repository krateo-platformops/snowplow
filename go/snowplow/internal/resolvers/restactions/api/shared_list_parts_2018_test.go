package api

// shared_list_parts_2018_test.go — #2018: the shared read itself. shared_list_2018_test.go
// has the behaviour of the stages, in terms that also compile without the shared read.

import (
	"net/http"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

// The userAccessFilter narrows the items of an element's list in place.
func TestIssue2018_P_EveryElementHasItsOwnItems(t *testing.T) {
	l := &sharedList{parts: map[string][]any{"team-a": {"one", "two"}}}
	first, _ := l.namespacePart("team-a")["items"].([]any)
	first[0] = "narrowed"
	if again := jsonOf(t, l.namespacePart("team-a")["items"]); again != `["one","two"]` {
		t.Errorf("RED: two elements share the items one of them narrows: %s", again)
	}
}

// A gate the shared read cannot pass is no answer for the elements: each reads its own.
func TestIssue2018_A_ARefusedSharedReadIsNoRefusalOfTheElements(t *testing.T) {
	w := newWorld1883(t)
	warm2018(t, w)
	ctx := ownClusterCtx(cache.WithL1KeyContext(ctxWithUser(u1883Team), "L1_2018_refused"))
	call := func(path string) httpcall.RequestOptions {
		return httpcall.RequestOptions{RequestInfo: httpcall.RequestInfo{Path: path, Verb: ptr.To(http.MethodGet)}, Endpoint: &endpoints.Endpoint{}}
	}
	l := &sharedList{call: call(p1883Widgets)}
	v, served, ok, _, err := l.serve(ctx, cache.ResolvedCache(), call(p1883WidgetsA), f1WidgetsGVR, "team-a", false)
	if !isRegateDenied(l.err) {
		t.Fatalf("PRE: the shared read was not refused: %v", l.err)
	}
	if err != nil || !ok || !served || !strings.Contains(jsonOf(t, v), "widget-team-a") {
		t.Errorf("RED: the element that may be read got %s (served %v, %v, err %v)", jsonOf(t, v), served, ok, err)
	}
	if _, _, _, _, err = l.serve(ctx, cache.ResolvedCache(), call(p1883WidgetsB), f1WidgetsGVR, "team-b", false); !isRegateDenied(err) {
		t.Errorf("RED: the element that may not be read got the error %v", err)
	}
}
