package handlers

// call_upstream_text_1682_test.go — #1682: the /call failure log never writes
// the apiserver's message. An admission message can name the requesting user in
// shapes no scrub pattern lists, so the line carries the status, the reason and
// a digest of the message, and the caller's response carries the message
// verbatim. The logger here is a plain JSON handler with NO redact scrub, so the
// test proves the code never emits the text, not that a scrub took it out.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
)

func TestCall1682_FailureLogCarriesNoUpstreamText(t *testing.T) {
	const who = "alice-1682@corp.example"
	for _, c := range []struct{ name, msg, leak string }{
		{"unquoted user", `admission webhook "policy.corp" denied the request: user ` + who + ` may not create this`, who},
		{"requested by", `denied: requested by ` + who, who},
		{"username=", `denied: username=alice-1682 is not allowed`, "alice-1682"},
		{"user and service account", `User "` + who + `" and system:serviceaccount:krateo-system:snowplow cannot create; requested by ` + who, who},
		{"quoted RBAC", `configmaps "cm-x" is forbidden: User "` + who + `" cannot create resource "configmaps" in API group "" in the namespace "default"`, who},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("CLIENT_MAX_RETRIES", "0")
			api, ep := newFakeAPI443(t)
			st, _ := json.Marshal(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure",
				"reason": "Forbidden", "message": c.msg, "code": 403})
			api.respond(http.StatusForbidden, string(st))

			logs := &syncBuffer1333{}
			ch := Call().(*callHandler)
			h := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				ctx := xcontext.BuildContext(req.Context(), xcontext.WithLogger(slog.New(
					slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
				ch.ServeHTTP(w, req.WithContext(ctx))
			})
			w := serve443(h, ep, http.MethodPost, "/call?"+cmQuery443, cmCreate443)

			// The caller still receives the message verbatim.
			if w.Code != http.StatusForbidden {
				t.Fatalf("caller got %d: %s", w.Code, w.Body.String())
			}
			var got response.Status
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || got.Message != c.msg {
				t.Fatalf("the caller's message changed: %v: %q", err, got.Message)
			}

			// SETUP: the failure line was captured.
			out := logs.String()
			if !strings.Contains(out, "unable to call endpoint") {
				t.Fatalf("SETUP: the failure line was not captured: %s", out)
			}
			// RED #1682: no fragment of the message, nor the identity, on ANY line.
			for _, frag := range []string{c.leak, c.msg, "may not create", "requested by", "is not allowed"} {
				if strings.Contains(out, frag) {
					t.Errorf("RED #1682: a log line carries upstream text %q:\n%s", frag, out)
				}
			}
			sum := sha256.Sum256([]byte(c.msg))
			if want := hex.EncodeToString(sum[:])[:12]; !strings.Contains(out, `"err":{"status":403,"reason":"Forbidden","msg_sha256":"`+want+`"`) {
				t.Errorf("the digest attr is missing or wrong, want msg_sha256=%s:\n%s", want, out)
			}
			if strings.Contains(c.msg, "system:serviceaccount:") && !strings.Contains(out, `"service_accounts":"system:serviceaccount:krateo-system:snowplow"`) {
				t.Errorf("the service account (#1199) is missing from the failure line:\n%s", out)
			}
			if !strings.Contains(c.msg, "system:serviceaccount:") && strings.Contains(out, "service_accounts") {
				t.Errorf("service_accounts on a message naming none:\n%s", out)
			}
			// #1688: one shape, the err group; never top-level
			if strings.Contains(out, `"msg_sha256":"`) && !strings.Contains(out, `"err":{`) {
				t.Errorf("status/msg_sha256 outside the err group:\n%s", out)
			}
		})
	}
}
