package resourcesrefstemplate

// issue638_no_body_test.go — #638 (reviewer-628 re-gate, finding 2): the
// resourcesRefsTemplate field render wrote the RAW jq error into the expanded
// ref's id / name / namespace fields, so gojq's preview of the data value (a
// Secret prefix) was served and logged. The fields and the iterator error must
// carry the error class only. RED on 4842cd83.

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"k8s.io/utils/ptr"
)

const s638Sentinel = "withheld-sentinel-638-zz"

func TestIssue638_TemplateFieldRender_NoResponseBytes(t *testing.T) {
	var logs bytes.Buffer
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))

	ds := map[string]any{"items": []any{
		map[string]any{"name": "cm-a", "secret": s638Sentinel},
	}}

	// Field render: name/id/namespace expressions fail at runtime on the value.
	items := []templatesv1.ResourceRefTemplate{{
		Iterator: ptr.To("${ .items }"),
		Template: templatesv1.ResourceRef{
			ID:         "${ .secret | keys }",
			Verb:       "get",
			Resource:   "configmaps",
			APIVersion: "v1",
			Name:       "${ .secret + 1 }",
			Namespace:  "${ .secret[] }",
		},
	}}
	// #651 (a) — a failing field now FAILS the template (no ref carries error
	// text any more), so the #638 property moves to the returned error: it is
	// served as status.error and logged, and must carry the class only.
	refs, err := Resolve(ctx, items, ds)
	if err == nil {
		t.Fatalf("Resolve did not fail on failing field expressions: refs=%+v", refs)
	}
	if len(refs) != 0 {
		t.Errorf("a failing template emitted refs: %+v", refs)
	}
	if strings.Contains(err.Error(), s638Sentinel) {
		t.Errorf("the field error carries response bytes: %v", err)
	}
	if !strings.Contains(err.Error(), "jq runtime error") {
		t.Errorf("field error = %v: the arm did not exercise a runtime error", err)
	}

	// Iterator: a runtime error over the value — returned and logged.
	items = []templatesv1.ResourceRefTemplate{{
		Iterator: ptr.To("${ .items[0].secret | keys }"),
		Template: templatesv1.ResourceRef{Verb: "get", Resource: "configmaps", APIVersion: "v1", Name: "x"},
	}}
	_, err = Resolve(ctx, items, ds)
	if err == nil {
		t.Fatal("iterator over a string did not error — the arm cannot see the leak")
	}
	if strings.Contains(err.Error(), s638Sentinel) {
		t.Errorf("iterator error carries response bytes: %v", err)
	}
	if !strings.Contains(logs.String(), "unable to execute iterator") {
		t.Fatalf("the iterator failure was not logged: %s", logs.String())
	}
	if strings.Contains(logs.String(), s638Sentinel) {
		t.Errorf("a log line carries response bytes: %s", logs.String())
	}
}

// #1705 review B1: a cancelled request is not an iterator failure of the
// resourcesRefsTemplate: no ERROR/WARN, one client_canceled DEBUG line.
func TestIssue1705_TemplateIterator_CancelledRequestIsNotAFailure(t *testing.T) {
	run := func(cancelled bool) string {
		var logs bytes.Buffer
		ctx := xcontext.BuildContext(context.Background(),
			xcontext.WithLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
		if cancelled {
			c, cancel := context.WithCancel(ctx)
			cancel()
			ctx = c
		}
		ds := map[string]any{"items": []any{map[string]any{"name": "cm-a"}}}
		items := []templatesv1.ResourceRefTemplate{{
			Iterator: ptr.To("${ [.items[] | .name | ascii_downcase] }"),
			Template: templatesv1.ResourceRef{ID: "x", Verb: "get", Resource: "configmaps", APIVersion: "v1", Name: "${ . }", Namespace: "ns"},
		}}
		_, _ = Resolve(ctx, items, ds)
		return logs.String()
	}
	got := run(true)
	if strings.Contains(got, `"level":"ERROR"`) || strings.Contains(got, `"level":"WARN"`) {
		t.Fatalf("#1705 RED: a cancelled request logged ERROR/WARN:\n%s", got)
	}
	if strings.Count(got, `"reason":"client_canceled"`) != 1 {
		t.Fatalf("want exactly one client_canceled DEBUG line:\n%s", got)
	}
	if ctl := run(false); strings.Contains(ctl, "client_canceled") {
		t.Fatalf("control: a live request logged client_canceled:\n%s", ctl)
	}
}
