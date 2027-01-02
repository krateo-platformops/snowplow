package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// now() inside a query for a database is a word in a string: the part does not read the
// clock, the database does. Such a part keeps its marks because no event covers the call.
func TestRightsCount_AQueryThatSaysNowIsKeptAsUntracked(t *testing.T) {
	newWatcher375(t)
	srv := ext603Server(t)
	cache.ResetSecretsSnapshotForTest()
	t.Cleanup(cache.ResetSecretsSnapshotForTest)
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		"rows-ext": {ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "rows-ext"},
			Data: map[string][]byte{"server-url": []byte(srv.URL), "token": []byte("t")}},
	}})
	cache.ForceSecretsCacheReadyForTest("default")
	t.Cleanup(SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: "http://test.invalid", Token: "sa"}, nil
	}))
	query := func(path string) *templates.API {
		return &templates.API{Name: "rows", Path: path, Verb: ptr.To(http.MethodGet), Filter: ptr.To(".rows"),
			EndpointRef: &templates.Reference{Name: "rows-ext", Namespace: "default"}, DependsOn: &templates.Dependency{Name: "w"}}
	}
	for _, c := range []struct {
		name, key string
		outside   *templates.API
		want      string
	}{
		{"the list alone", "L1_outside_none", nil, ""},
		{"a query that says now()", "L1_outside_sql", query(`${ "/q?query=" + ("SELECT * FROM t WHERE Timestamp > now() - INTERVAL 1 DAY" | @uri) }`), "+untracked"},
		{"a query that is given the time", "L1_outside_jq", query(`${ "/q?since=" + ((now - 86400) | floor | tostring) }`), "+untracked+clock"},
	} {
		list := stage375("w", f1WidgetsGVR)
		list.Filter = nil // the whole objects: the rights are asked of their metadata
		list.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "get", Group: f1WidgetsGVR.Group, Resource: "widgets"}
		stages := []*templates.API{list}
		if c.outside != nil {
			stages = append(stages, c.outside)
		}
		resolve603(t, context.Background(), c.key, srv.URL, stages...)
		edge := cache.RightsEdgeForTest(c.key, dk765())
		filter, state, _ := strings.Cut(edge, "+")
		if state != "" {
			state = "+" + state
		}
		if !strings.HasPrefix(filter, "filtered:get|"+f1WidgetsGVR.Group+"|widgets") || state != c.want {
			t.Errorf("RED: %s: the filtered list says %q, want %q behind its filter", c.name, edge, c.want)
		}
	}
}
