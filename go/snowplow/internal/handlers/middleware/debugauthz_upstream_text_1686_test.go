package middleware_test

// debugauthz_upstream_text_1686_test.go — #1686: the "debug.authz.unavailable"
// line logs the error of EvaluateRBAC. On the cache=off path that error wraps
// the SelfSubjectAccessReview's apiserver answer (rbac.ErrReviewUnavailable +
// %w), and a conversion webhook or an aggregated API answers with free text
// that can name the user unquoted. The line now carries the Status as status,
// reason, digest and service accounts, never the text; the 503 answer is the
// named reason, as before.

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type syncBuf1686 struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf1686) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf1686) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestDebugAuthzUnavailable1686_NoUpstreamText(t *testing.T) {
	const who = "alice-1686@corp.example"
	const sa = "system:serviceaccount:krateo-system:snowplow"
	t.Setenv("CACHE_ENABLED", "false")
	msg := `aggregated API refused: requested by ` + who + `; denied for ` + sa
	t.Cleanup(rbac.SetSARClientsetForTest(func(context.Context, endpoints.Endpoint) (kubernetes.Interface, error) {
		cs := k8sfake.NewSimpleClientset()
		cs.PrependReactor("create", "selfsubjectaccessreviews", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, &apierrors.StatusError{ErrStatus: metav1.Status{
				Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden, Message: msg}}
		})
		return cs, nil
	}))

	var buf syncBuf1686
	lg := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	req := httptest.NewRequest(http.MethodGet, "/debug/vars", nil)
	req = req.WithContext(xcontext.BuildContext(req.Context(),
		xcontext.WithLogger(lg),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: who, Groups: []string{"devs"}}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://sar.test", Token: "t"}),
	))
	rec := httptest.NewRecorder()
	middleware.DebugAuthz()(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("next must not run when the review is unavailable")
	})).ServeHTTP(rec, req)

	// the response is unchanged: 503 with the named reason, no upstream text
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if body := rec.Body.String(); !strings.Contains(body, middleware.DebugAuthzReasonReviewUnavailable) ||
		strings.Contains(body, who) || strings.Contains(body, "refused") {
		t.Errorf("503 body changed or leaks: %s", body)
	}

	out := buf.String()
	if !strings.Contains(out, "debug.authz.unavailable") {
		t.Fatalf("SETUP: the line was not logged: %s", out)
	}
	for _, frag := range []string{who, "alice-1686", "requested by", "aggregated API refused"} {
		if strings.Contains(out, frag) {
			t.Errorf("RED #1686: a log line carries upstream text %q:\n%s", frag, out)
		}
	}
	if !strings.Contains(out, `"service_accounts"`) || !strings.Contains(out, sa) {
		t.Errorf("the service account the message names is not extracted:\n%s", out)
	}
	if !strings.Contains(out, `"reason":"Forbidden"`) {
		t.Errorf("the Status reason is missing:\n%s", out)
	}
}
