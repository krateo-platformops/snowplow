// list_upstream_text_1684_test.go — #1684: the "cannot list resources" line of
// GET /list logs the apiserver's StatusError (a conversion webhook or an
// aggregated API answers with free text too) as status, reason, digest and
// service accounts, never as text. The caller's 403 body is unchanged.
package handlers_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/handlers"
)

func TestList1684_FailureLogCarriesNoUpstreamText(t *testing.T) {
	const (
		who = "alice-1684@corp.example"
		sa  = "system:serviceaccount:krateo-system:snowplow"
	)
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	for _, c := range []struct{ name, msg, leak string }{
		{"unquoted user", `conversion webhook "conv.corp" failed: user ` + who + ` may not read this`, who},
		{"requested by", `aggregated API refused: requested by ` + who, who},
		{"username=", `denied: username=alice-1684 is not allowed`, "alice-1684"},
		{"user and service account", `denied for ` + sa + `; requested by ` + who, who},
		{"quoted RBAC", `configmaps is forbidden: User "` + who + `" cannot list resource "configmaps"`, who},
	} {
		t.Run(c.name, func(t *testing.T) {
			prev := xenv.TestMode()
			xenv.SetTestMode(true)
			t.Cleanup(func() { xenv.SetTestMode(prev) })
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api":
					_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
				case "/apis":
					_, _ = w.Write([]byte(`{"kind":"APIGroupList","apiVersion":"v1","groups":[]}`))
				case "/api/v1":
					_, _ = w.Write([]byte(`{"kind":"APIResourceList","groupVersion":"v1","resources":[` +
						`{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap",` +
						`"verbs":["get","list"],"categories":["krateo1684"]}]}`))
				case "/api/v1/namespaces/demo1684/configmaps":
					st, _ := json.Marshal(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure",
						"reason": "Forbidden", "message": c.msg, "code": 403})
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write(st)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(srv.Close)

			var logs bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			req := httptest.NewRequest("GET", "/list?category=krateo1684&ns=demo1684", nil)
			req = req.WithContext(xcontext.BuildContext(req.Context(),
				xcontext.WithLogger(log),
				xcontext.WithAccessToken("test-token-1684"),
				xcontext.WithUserInfo(jwtutil.UserInfo{Username: "alice", Groups: []string{"devs"}}),
				xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srv.URL}),
			))
			rec := httptest.NewRecorder()
			handlers.List().ServeHTTP(rec, req)

			// The caller's response is unchanged: a 403 carrying the message.
			var got response.Status
			if rec.Code != http.StatusForbidden || json.Unmarshal(rec.Body.Bytes(), &got) != nil || got.Message != c.msg {
				t.Fatalf("the caller's response changed: %d %s", rec.Code, rec.Body.String())
			}
			out := logs.String()
			if !strings.Contains(out, "cannot list resources") {
				t.Fatalf("SETUP: the failure line was not captured: %s", out)
			}
			for _, frag := range []string{c.leak, c.msg, "may not read", "requested by", "is not allowed"} {
				if strings.Contains(out, frag) {
					t.Errorf("RED #1684: a log line carries upstream text %q:\n%s", frag, out)
				}
			}
			sum := sha256.Sum256([]byte(c.msg))
			if want := hex.EncodeToString(sum[:])[:12]; !strings.Contains(out, `"msg_sha256":"`+want+`"`) {
				t.Errorf("the digest is missing or wrong, want %s:\n%s", want, out)
			}
			for _, want := range []string{`"status":403`, `"reason":"Forbidden"`} {
				if !strings.Contains(out, want) {
					t.Errorf("the line lacks %s:\n%s", want, out)
				}
			}
			hasSA := strings.Contains(out, `"service_accounts":"`+sa+`"`)
			if strings.Contains(c.msg, "system:serviceaccount:") != hasSA {
				t.Errorf("service_accounts (#1199): present=%v:\n%s", hasSA, out)
			}
		})
	}
}
