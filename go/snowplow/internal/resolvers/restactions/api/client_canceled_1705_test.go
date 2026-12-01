package api

// client_canceled_1705_test.go — #1705: a cancelled request is not a UAF
// failure. The real userAccessFilter (refilter.go) under a cancelled request
// context logs no WARN/ERROR line, records no stage failure and no resource-set
// evaluation, and logs one DEBUG line with reason client_canceled; under a live
// context the same filter failing on a real jq error still fails closed loudly.

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type c1705Log struct {
	mu    sync.Mutex
	lines []string // "LEVEL msg k=v …"
}

func (c *c1705Log) Enabled(context.Context, slog.Level) bool { return true }
func (c *c1705Log) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Level.String() + " " + r.Message)
	r.Attrs(func(a slog.Attr) bool { b.WriteString(" " + a.Key + "=" + a.Value.String()); return true })
	c.mu.Lock()
	c.lines = append(c.lines, b.String())
	c.mu.Unlock()
	return nil
}
func (c *c1705Log) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *c1705Log) WithGroup(string) slog.Handler      { return c }

func (c *c1705Log) logger() *slog.Logger { return slog.New(c) }

func (c *c1705Log) loud() (out []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, l := range c.lines {
		if strings.HasPrefix(l, "WARN") || strings.HasPrefix(l, "ERROR") {
			out = append(out, l)
		}
	}
	return out
}

func (c *c1705Log) debugCanceled() (n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, l := range c.lines {
		if strings.HasPrefix(l, "DEBUG") && strings.Contains(l, "reason="+ClientCanceledReason) {
			n++
		}
	}
	return n
}

func c1705Ctx(cancelled bool) (context.Context, *c1705Log) {
	rec := &c1705Log{}
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithLogger(slog.New(rec)),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: "cyberjoker", Groups: []string{"devs"}}))
	if cancelled {
		c, cancel := context.WithCancel(ctx)
		cancel()
		ctx = c
	}
	return ctx, rec
}

var c1705GR = schema.GroupResource{Group: "composition.krateo.io", Resource: "compositions"}

func TestIssue1705_UAF_ResourcesFrom_CancelledRequestIsNotAFailure(t *testing.T) {
	newRefilterTestWatcher(t, seedCompReaderRBAC("ns-a")...)
	uaf := &templates.UserAccessFilterSpec{Verb: "list", Group: "composition.krateo.io", ResourcesFrom: `["compositions"]`, NamespaceFrom: ".metadata.namespace"}
	pig := func() map[string]any {
		return map[string]any{"s": map[string]any{"items": nsItems(4, "ns-a", "ns-b")}}
	}

	ctx, rec := c1705Ctx(true)
	res := applyUserAccessFilterOnPig(ctx, pig(), nil, "s", uaf, c1705GR, true)
	if !res.ClientCanceled || res.ResourcesUnresolved || res.UserInfoMissing {
		t.Fatalf("#1705 RED: res=%+v, want ClientCanceled and no stage failure", res)
	}
	if loud := rec.loud(); len(loud) != 0 {
		t.Fatalf("#1705 RED: a cancelled request logged WARN/ERROR lines: %q", loud)
	}
	if rec.debugCanceled() == 0 {
		t.Fatalf("want a DEBUG line with reason client_canceled, got %q", rec.lines)
	}

	// Control: the same filter with a LIVE context and a real jq failure (keys
	// on a string) fails closed, loudly, as before.
	bad := &templates.UserAccessFilterSpec{Verb: "list", Group: "composition.krateo.io", ResourcesFrom: `"x" | keys`}
	ctx2, rec2 := c1705Ctx(false)
	res2 := applyUserAccessFilterOnPig(ctx2, pig(), nil, "s", bad, c1705GR, true)
	if !res2.ResourcesUnresolved || res2.ClientCanceled {
		t.Fatalf("control: res=%+v, want ResourcesUnresolved", res2)
	}
	joined := strings.Join(rec2.loud(), "\n")
	if !strings.Contains(joined, "ResourcesFrom JQ eval failed") || !strings.Contains(joined, "resource set unresolved") {
		t.Fatalf("control: a real jq failure must still log both lines, got %q", rec2.loud())
	}
	if rec2.debugCanceled() != 0 {
		t.Fatalf("control: a live request logged client_canceled")
	}
}

func TestIssue1705_UAF_PerItemJQ_CancelledRequestIsNotAFailure(t *testing.T) {
	newRefilterTestWatcher(t, seedCompReaderRBAC("ns-a")...)
	// Static resource: no resourcesFrom, so the per-item NamespaceFrom jq runs.
	uaf := &templates.UserAccessFilterSpec{Verb: "list", Group: "composition.krateo.io", Resource: "compositions", NamespaceFrom: ".metadata.namespace | ascii_downcase"}
	items := nsItems(4, "ns-a", "ns-b")
	ctx, rec := c1705Ctx(true)
	applyUserAccessFilterOnPig(ctx, map[string]any{"s": map[string]any{"items": items}}, nil, "s", uaf, c1705GR, true)
	if loud := rec.loud(); len(loud) != 0 {
		t.Fatalf("#1705 RED: a cancelled request logged WARN/ERROR lines: %q", loud)
	}
}

func TestIssue1705_FailureLevelOf_CancelIsDebugAndNotNoted(t *testing.T) {
	ctx, _ := c1705Ctx(true)
	if got := FailureLevelOf(ctx, slog.LevelError, "t", context.Canceled); got != slog.LevelDebug {
		t.Fatalf("level=%v, want DEBUG for a cancelled request's error", got)
	}
	// A request whose own DEADLINE expired is not a client leaving (review B2):
	// even a context.Canceled error under it keeps its level.
	dctx, dcancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer dcancel()
	if got := FailureLevelOf(dctx, slog.LevelError, "t", context.Canceled); got != slog.LevelError {
		t.Fatalf("level=%v: an expired deadline must not demote a failure line", got)
	}
	if RequestCanceled(dctx) {
		t.Fatalf("RequestCanceled counted an expired deadline as a client cancel")
	}
	live, _ := c1705Ctx(false)
	if got := FailureLevelOf(live, slog.LevelError, "t", context.Canceled); got != slog.LevelError {
		t.Fatalf("level=%v: a context.Canceled under a LIVE ctx is not this request's cancel", got)
	}
}
