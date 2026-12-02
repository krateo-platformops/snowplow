package objects

// get_deny_by_1708_test.go — #1708: a Result whose Err is the 403 snowplow
// decided (the ServiceAccount read re-gated for the ctx identity,
// regateForbidden) says so on every log line and error built from it; the
// apiserver's own 403 says apiserver.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/http/response"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func denyByOf1708(t *testing.T, a slog.Attr) any {
	t.Helper()
	var b bytes.Buffer
	slog.New(slog.NewJSONHandler(&b, nil)).Warn("m", a)
	var rec map[string]any
	if err := json.Unmarshal(b.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	g, _ := rec["err"].(map[string]any)
	return g[redact.DenyByKey]
}

func TestGetDenyBy1708_RegateForbiddenIsSnowplow_ApiserverForbiddenIsApiserver(t *testing.T) {
	gvr := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

	regate := Result{Err: regateForbidden(gvr, "ns", "x"), SnowplowDenied: true}
	if got := denyByOf1708(t, ErrAttr(regate)); got != redact.DenyBySnowplow {
		t.Fatalf("a re-gated read: err.deny_by=%v, want snowplow", got)
	}
	// The conversion of the Result into an error (apiRef, the seed's classifier)
	// keeps who decided it.
	base := errors.New("rebuilt from the Status")
	if got := redact.DenyBy(regate.AsError(base)); got != redact.DenyBySnowplow {
		t.Fatalf("AsError of a re-gated read: DenyBy=%s, want snowplow", got)
	}

	// The apiserver's own 403 on the same read: the same Status shape, not decided here.
	apiserver := Result{Err: response.New(http.StatusForbidden, errors.New("forbidden")), PerIdentityDenied: true}
	if got := denyByOf1708(t, ErrAttr(apiserver)); got != redact.DenyByApiserver {
		t.Fatalf("an apiserver 403: err.deny_by=%v, want apiserver", got)
	}
	if got := redact.DenyBy(apiserver.AsError(base)); got != redact.DenyByApiserver {
		t.Fatalf("AsError of an apiserver 403: DenyBy=%s, want apiserver", got)
	}
	if apiserver.AsError(nil) != nil {
		t.Fatal("AsError must keep a nil error nil")
	}
}

// B2 — the 401 snowplow builds when the caller has no user endpoint is its own
// decision: the read never reached an apiserver.
func TestGetDenyBy1708_NoUserEndpointIs401BySnowplow(t *testing.T) {
	res := Get(context.Background(), templatesv1.ObjectReference{
		Reference: templatesv1.Reference{Name: "x", Namespace: "ns"}, APIVersion: "v1", Resource: "configmaps"})
	if res.Err == nil || res.Err.Code != http.StatusUnauthorized {
		t.Fatalf("PRECONDITION: want a 401 for a ctx with no user endpoint, got %+v", res.Err)
	}
	if got := denyByOf1708(t, ErrAttr(res)); got != redact.DenyBySnowplow {
		t.Fatalf("no user endpoint: err.deny_by=%v, want snowplow", got)
	}
}

type regateCount1708 struct{ calls, marked int }

// regateCallers1708 counts, in get.go, the calls of regateForbidden (the
// definition excluded) and the SnowplowDenied marks.
func regateCallers1708(t *testing.T) regateCount1708 {
	t.Helper()
	src, err := os.ReadFile("get.go")
	if err != nil {
		t.Fatal(err)
	}
	s := string(src)
	return regateCount1708{
		calls:  strings.Count(s, "= regateForbidden("),
		marked: strings.Count(s, "res.SnowplowDenied = true"),
	}
}

// The two re-gate sites of getFromAPIServer set the flag with the Err they build.
func TestGetDenyBy1708_BothReGateSitesMarkTheResult(t *testing.T) {
	// regateForbidden is only called together with SnowplowDenied = true: the
	// pre-dial and the post-fetch deny. A third caller without it fails here.
	got := regateCallers1708(t)
	if got.calls != 2 || got.marked != 3 {
		t.Fatalf("regateForbidden is called %d times and marks SnowplowDenied %d times, want 2 and 3 (two re-gates and the no-user-endpoint 401)", got.calls, got.marked)
	}
}
