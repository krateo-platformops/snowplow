package objects

// get_upstream_text_1684_test.go — #1684: the "unable to get resource" line of
// getFromAPIServer carries an apiserver StatusError (a conversion webhook or an
// aggregated API answers with free text too). It logs status, reason, digest
// and service accounts, never the text; the caller's Err is unchanged.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/http/response"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/client-go/rest"
)

type syncBuf1684 struct {
	mu sync.Mutex
	sb strings.Builder
}

func (b *syncBuf1684) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sb.Write(p)
}

func (b *syncBuf1684) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sb.String()
}

const sa1684 = "system:serviceaccount:krateo-system:snowplow"

// upstreamTextCases1684 are the shapes ScrubLogAttr (quoted forms only) cannot
// take out, plus the quoted RBAC form and a message naming a service account.
func upstreamTextCases1684() []struct{ name, msg, leak string } {
	const who = "alice-1684@corp.example"
	return []struct{ name, msg, leak string }{
		{"unquoted user", `conversion webhook "conv.corp" failed: user ` + who + ` may not read this`, who},
		{"requested by", `aggregated API refused: requested by ` + who, who},
		{"username=", `denied: username=alice-1684 is not allowed`, "alice-1684"},
		{"user and service account", `denied for ` + sa1684 + `; requested by ` + who, who},
		{"quoted RBAC", `configmaps "refused" is forbidden: User "` + who + `" cannot get resource "configmaps"`, who},
	}
}

func TestGetFromAPIServer1684_FailureLogCarriesNoUpstreamText(t *testing.T) {
	prev := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prev) })
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	for _, c := range upstreamTextCases1684() {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api":
					_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
				case "/apis":
					_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[]}`))
				case "/api/v1":
					_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"v1","resources":[` +
						`{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list"]}]}`))
				case "/api/v1/namespaces/ns/configmaps/refused":
					st, _ := json.Marshal(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure",
						"reason": "Forbidden", "message": c.msg, "code": 403})
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write(st)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(srv.Close)

			logs := &syncBuf1684{}
			ctx := xcontext.BuildContext(cache.WithInternalRESTConfig(t.Context(), &rest.Config{Host: srv.URL}),
				xcontext.WithLogger(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))),
				xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srv.URL, Token: "t"}))
			res := getFromAPIServer(ctx, templatesv1.ObjectReference{
				Reference:  templatesv1.Reference{Name: "refused", Namespace: "ns"},
				APIVersion: "v1", Resource: "configmaps",
			})

			// The caller's Err is unchanged: the message verbatim.
			if res.Err == nil || res.Err.Code != http.StatusForbidden || res.Err.Message != c.msg {
				t.Fatalf("the caller's Err changed: %+v", res.Err)
			}
			out := logs.String()
			if !strings.Contains(out, "unable to get resource") {
				t.Fatalf("SETUP: the failure line was not captured: %s", out)
			}
			assertNoUpstreamText1684(t, out, c.msg, c.leak)
		})
	}
}

// assertNoUpstreamText1684 is the per-site contract: no fragment of the
// message nor the identity on any line, the digest, status and reason present,
// the service account present exactly when the message names one.
func assertNoUpstreamText1684(t *testing.T, out, msg, leak string) {
	t.Helper()
	for _, frag := range []string{leak, msg, "may not read", "requested by", "is not allowed"} {
		if strings.Contains(out, frag) {
			t.Errorf("RED #1684: a log line carries upstream text %q:\n%s", frag, out)
		}
	}
	sum := sha256.Sum256([]byte(msg))
	if want := hex.EncodeToString(sum[:])[:12]; !strings.Contains(out, `"msg_sha256":"`+want+`"`) {
		t.Errorf("the digest is missing or wrong, want msg_sha256=%s:\n%s", want, out)
	}
	for _, want := range []string{`"status":403`, `"reason":"Forbidden"`} {
		if !strings.Contains(out, want) {
			t.Errorf("the line lacks %s:\n%s", want, out)
		}
	}
	hasSA := strings.Contains(out, `"service_accounts":"`+sa1684+`"`)
	if strings.Contains(msg, "system:serviceaccount:") != hasSA {
		t.Errorf("service_accounts (#1199): present=%v for message %q:\n%s", hasSA, msg, out)
	}
}

// ErrAttr (the dispatchers' phase-1 failure lines) is the same projection of a
// Get result's response.Status.
func TestErrAttr1684_StatusIsProjectedNeverLogged(t *testing.T) {
	for _, c := range upstreamTextCases1684() {
		t.Run(c.name, func(t *testing.T) {
			logs := &syncBuf1684{}
			st := &response.Status{Code: http.StatusForbidden, Reason: response.StatusReasonForbidden, Message: c.msg}
			slog.New(slog.NewJSONHandler(logs, nil)).Warn("phase1.roots.root_fetch_failed", ErrAttr(Result{Err: st}))
			assertNoUpstreamText1684(t, logs.String(), c.msg, c.leak)
		})
	}
	logs := &syncBuf1684{}
	slog.New(slog.NewJSONHandler(logs, nil)).Warn("m", ErrAttr(Result{}))
	if !strings.Contains(logs.String(), `"err":""`) {
		t.Errorf("a nil Err must not panic or invent a status: %s", logs.String())
	}
}
