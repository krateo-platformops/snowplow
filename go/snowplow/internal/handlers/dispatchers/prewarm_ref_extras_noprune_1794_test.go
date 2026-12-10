package dispatchers

import (
	"log/slog"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// A walk with no extras anywhere never takes the harvester lock to prune, and
// its failed-child WARN line carries no extras_keys.
func TestReview1794_NoExtrasWalkNeverPrunesAndLogsNoExtrasKeys(t *testing.T) {
	var buf r1794LogBuf
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	f := e1792SetupObjs(t, []*unstructured.Unstructured{
		e1792Panel(e1792Root, nil, e1792Ref("plain", e1792Plain, nil), e1792Ref("gone", "n1794-missing", nil)),
		e1792Panel(e1792Plain, nil),
	})
	r1794Rewalk(t, f)
	h := f.env.deps.navHarv
	if got := h.pruneScans.Load(); got != 0 {
		t.Fatalf("#1794 no-extras RED: a walk with no extras took the harvester lock to prune %d time(s)", got)
	}
	if h.owned.Load() {
		t.Fatal("#1794 no-extras RED: the harvester records an owner though no entry carries extras")
	}
	logs := buf.String()
	if !strings.Contains(logs, "phase1.walk.child_fetch_failed") {
		t.Fatal("PRECONDITION: no child_fetch_failed line")
	}
	if strings.Contains(logs, "extras_keys") {
		t.Fatal("#1794 no-extras RED: a walk with no extras logs extras_keys")
	}
}
