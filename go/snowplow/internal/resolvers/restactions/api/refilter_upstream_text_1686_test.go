// refilter_upstream_text_1686_test.go — #1686: the userAccessFilter's
// "EvaluateRBAC error; treating resource as denied" line logs the error of
// EvaluateRBAC. Cache=off, that error wraps the SelfSubjectAccessReview's
// apiserver answer, which can carry free text naming the user unquoted. The
// line carries status, reason, digest and the service accounts the message
// names, never the text. The verdict (fail-closed, every item dropped) is
// unchanged.

package api

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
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

func TestRefilterEvaluateError1686_NoUpstreamText(t *testing.T) {
	const who = "alice-1686@corp.example"
	const sa = "system:serviceaccount:krateo-system:snowplow"
	t.Setenv("CACHE_ENABLED", "false")
	msg := `conversion webhook "conv.corp" failed: user ` + who + ` may not read; denied for ` + sa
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
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithLogger(lg),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: who, Groups: []string{"devs"}}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://sar.test", Token: "t"}),
	)

	items := i1362Items([]string{"team-a"}, 3)
	kept, dropped, _ := refilterSlice(ctx, lg, who, []string{"devs"},
		memoUAFList("widgets"), []string{"widgets"}, items)

	// the verdict is unchanged: fail-closed
	if len(kept) != 0 || dropped != len(items) {
		t.Fatalf("an unanswerable review must fail closed: kept %d, dropped %d of %d", len(kept), dropped, len(items))
	}
	out := buf.String()
	if !strings.Contains(out, "EvaluateRBAC error") {
		t.Fatalf("SETUP: the line was not logged: %s", out)
	}
	for _, frag := range []string{who, "alice-1686", "may not read", "conversion webhook"} {
		if strings.Contains(out, frag) {
			t.Errorf("RED #1686: a log line carries upstream text %q:\n%s", frag, out)
		}
	}
	if !strings.Contains(out, `"service_accounts"`) || !strings.Contains(out, sa) {
		t.Errorf("the service account the message names is not extracted:\n%s", out)
	}
}
