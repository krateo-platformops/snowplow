package objects

// get_deny_by_1708_test.go — #1708: a Result whose Err is the 403 snowplow
// decided (the ServiceAccount read re-gated for the ctx identity,
// regateForbidden) says so on every log line and error built from it; the
// apiserver's own 403 says apiserver.

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/http/response"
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
	if got.calls != got.marked || got.calls != 2 {
		t.Fatalf("regateForbidden is called %d times and marks SnowplowDenied %d times, want 2 and 2", got.calls, got.marked)
	}
}
