//go:build unit || integration

package api

// issue1358_client_left_test.go — #1358: a resolve the CLIENT's leaving stops
// before its last stage, or inside the permission filter of its last stage,
// records a stage error, so no Put gate takes the shortened answer for a whole
// one. The twin of issue1902_early_end_test.go, whose contexts end by a time limit
// (context.DeadlineExceeded); here they end by context.Canceled, which several
// failure sites treat as "not a failure" (#1705).
//
// Mutations (logic-only): drop recordStageStopped's Bump → the first test RED;
// drop the `rf.CutShort` case in jsonHandlerCore → the second RED.

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/rbac"
)

func TestIssue1358_ClientLeftBetweenStages_IsAStageError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("a stage after the client left was dialled: %s", r.URL.Path)
	}))
	t.Cleanup(srv.Close)
	for name, second := range map[string]*templates.API{
		"access stage follows":  access1902("second", "first"),
		"dialled stage follows": get1902("second", "/second", "first"),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			a1730Stub(t, func(context.Context, rbac.UserCanOptions) (bool, error) {
				cancel() // the client leaves while the first stage succeeds
				return true, nil
			})
			dict, sink := resolve1902(ctx, srv.URL, access1902("first", ""), second)
			if _, ran := dict["first"]; !ran {
				t.Fatalf("PRE: the first stage must run (dict %v)", dict)
			}
			if _, ran := dict["second"]; ran {
				t.Fatalf("PRE: the second stage must not run (dict %v)", dict)
			}
			if stage, _ := sink.Sample(); sink.Count() != 1 || stage != "second" {
				t.Fatalf("#1358 RED: the resolve stopped before its second stage and recorded %d stage error(s) (stage %q), "+
					"want 1 on \"second\"", sink.Count(), stage)
			}
		})
	}
}

func TestIssue1358_ClientLeftWhileThePermissionFilterRuns(t *testing.T) {
	newRefilterTestWatcher(t, seedCompReaderRBAC("ns-a")...)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"items":[{"metadata":{"name":"a","namespace":"ns-a"}},{"metadata":"not-an-object"},`+
			`{"metadata":{"name":"b","namespace":"ns-a"}}]}`)
	}))
	t.Cleanup(srv.Close)
	a651SAEndpoint(t, srv.URL)
	stage := get1902("list", "/list", "")
	stage.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "list", Group: "composition.krateo.io",
		Resource: "compositions", NamespaceFrom: ".metadata.namespace"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	left := 0
	ctx = xcontext.BuildContext(ctx, xcontext.WithLogger(slog.New(onLine1902{
		match: "NamespaceFrom JQ eval failed", // the second item's line
		fn:    func(context.Context) { left++; cancel() },
	})))
	dict, sink := resolve1902(ctx, srv.URL, stage)
	env, _ := dict["list"].(map[string]any)
	kept, _ := env["items"].([]any)
	if left != 1 || len(kept) != 1 {
		t.Fatalf("PRE: the client must leave at the second item, with the first one kept (left %d, kept %d)", left, len(kept))
	}
	if stage, _ := sink.Sample(); sink.Count() != 1 || stage != "list" {
		t.Fatalf("#1358 RED: an item the requester may see was dropped because the client left, and the resolve recorded "+
			"%d stage error(s) (stage %q), want 1 on \"list\"", sink.Count(), stage)
	}
}
