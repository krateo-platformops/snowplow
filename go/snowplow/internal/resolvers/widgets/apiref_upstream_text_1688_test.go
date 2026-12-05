package widgets

// apiref_upstream_text_1688_test.go — #1688: the widget's "unable to resolve api
// reference" line logs the error of apiref.Resolve, which rebuilds the
// apiserver's Status as a StatusError carrying its message verbatim and reaches
// the logging site through a func value (resolveApiRefFn). The line now carries
// the Status as err.status, err.reason, err.msg_sha256 and err.service_accounts,
// never the text; the error the caller gets is unchanged.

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
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/snowplow/internal/cache"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"
)

type syncBuf1688 struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf1688) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf1688) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestWidgetApiRefFailure1688_NoUpstreamText(t *testing.T) {
	const who = "alice-1688@corp.example"
	const sa = "system:serviceaccount:krateo-system:snowplow"
	msg := "conversion webhook failed: user " + who + " may not read; denied for " + sa
	prev := xenv.TestMode()
	xenv.SetTestMode(true)
	t.Cleanup(func() { xenv.SetTestMode(prev) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api":
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case "/apis":
			_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"templates.krateo.io","versions":[{"groupVersion":"templates.krateo.io/v1","version":"v1"}],` +
				`"preferredVersion":{"groupVersion":"templates.krateo.io/v1","version":"v1"}}]}`))
		case "/apis/templates.krateo.io/v1":
			_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"templates.krateo.io/v1","resources":[` +
				`{"name":"restactions","singularName":"restaction","namespaced":true,"kind":"RESTAction","verbs":["get","list"]}]}`))
		case "/apis/templates.krateo.io/v1/namespaces/ns1476/restactions/nav":
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,` +
				`"details":{"name":"nav","group":"templates.krateo.io","kind":"restactions"},"message":"` + msg + `"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	var buf syncBuf1688
	lg := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srv.URL, Token: "t"}),
		xcontext.WithLogger(lg))
	ctx = cache.WithL1KeyContext(ctx, "widget-cell-1688")
	_, err := Resolve(ctx, ResolveOptions{In: widget1476(), RC: &rest.Config{Host: srv.URL}})

	// the caller's error is unchanged: the apiserver's 403 with its message
	if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), "may not read") {
		t.Fatalf("PRECONDITION / response changed: %v", err)
	}
	out := buf.String()
	if !strings.Contains(out, "unable to resolve api reference") {
		t.Fatalf("SETUP: the line was not logged: %s", out)
	}
	for _, frag := range []string{who, "alice-1688", "may not read", "conversion webhook"} {
		if strings.Contains(out, frag) {
			t.Errorf("RED #1688: a log line carries upstream text %q:\n%s", frag, out)
		}
	}
	if !strings.Contains(out, `"err":{"status":403,"reason":"Forbidden","msg_sha256":"`) || !strings.Contains(out, `"service_accounts":"`+sa+`"`) {
		t.Errorf("the err group (status, reason, digest, service account) is missing:\n%s", out)
	}
}
