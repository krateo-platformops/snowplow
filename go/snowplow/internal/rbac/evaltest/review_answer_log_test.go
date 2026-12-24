package evaltest

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	authv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// An access review's answer explains itself: `RBAC: allowed by RoleBinding "x" of
// Role "y" to User "z"`. The verdict is logged, the explanation only as a digest.
func TestAccessReview_ItsExplanationIsNotLogged(t *testing.T) {
	const reason = `RBAC: allowed by RoleBinding "zz-grant/team-a" of Role "zz-role-c" to User "zz-person-a"`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(authv1.SelfSubjectAccessReview{Status: authv1.SubjectAccessReviewStatus{
			Allowed: true, Reason: reason, EvaluationError: `role "zz-role-c" not found`}})
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(rbac.SetSARClientsetForTest(func(_ context.Context, _ endpoints.Endpoint) (kubernetes.Interface, error) {
		return credhttp.Kubernetes(&rest.Config{Host: srv.URL})
	}))
	t.Setenv("CACHE_ENABLED", "false")
	t.Setenv("TEST_MODE", "true")

	var logs bytes.Buffer
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: "zz-person-a"}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srv.URL, Token: "t"}))
	if !rbac.UserCan(ctx, rbac.UserCanOptions{Verb: "get", GroupResource: schema.GroupResource{Resource: "configmaps"}, Namespace: "team-a", Name: "x"}) {
		t.Fatal("SETUP: the review was not answered with yes")
	}
	out := logs.String()
	if !strings.Contains(out, `"allowed":true`) || !strings.Contains(out, `"reason_digest":"`) || !strings.Contains(out, `"namespace":"team-a"`) {
		t.Errorf("RED: want the verdict, the namespace and a digest of the reason: %s", out)
	}
	for _, s := range []string{"zz-person-a", "zz-role-c", "zz-grant"} {
		if strings.Contains(out, s) {
			t.Errorf("RED: a line carries %q: %s", s, out)
		}
	}
}
