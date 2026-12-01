package objects

// get_reference_log_1688_test.go (#1688): the "reference is not an apiserver
// path" line carries its status through the one upstream-status shape, the
// group `err` (status, reason, msg_sha256), not as top-level attributes.

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
)

func TestReferenceRefusalLine1688_IsOneErrGroup(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "")
	var logs syncBuf1684
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: "https://unused.test", Token: "t"}))
	res := Get(ctx, ref1414("v1", "../../../../metrics", "x"))
	if res.Err == nil || res.Err.Code != 400 {
		t.Fatalf("SETUP: the reference must be refused with 400, got %+v", res.Err)
	}
	out := logs.String()
	if !strings.Contains(out, "reference is not an apiserver path") {
		t.Fatalf("SETUP: the line was not logged: %s", out)
	}
	if !strings.Contains(out, `"err":{"status":400,`) || !strings.Contains(out, `"msg_sha256":"`) {
		t.Errorf("the line must carry the err group with status and msg_sha256:\n%s", out)
	}
}
