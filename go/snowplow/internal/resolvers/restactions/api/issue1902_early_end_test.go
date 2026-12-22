//go:build unit || integration

package api

// issue1902_early_end_test.go — #1902: a resolve that stops before its last stage
// records a stage error, whatever stopped it, so no Put gate stores what it
// returns; and a resolve that ran every stage records none, even when its time
// ran out during the last one.
//
//   E1  the time runs out during a stage that succeeds and a stage follows it: an
//       access stage (runAccessStage's guard) and a dialled one (runStage's).
//   E2  control: the same stage is the last one.
//   E3  a stage's endpointRef Secret cannot be read.
//   E4  the time runs out while the permission filter checks the items of the LAST
//       stage: the items not checked are not denials.
//   E5  control: an item whose expression fails under a live context is a denial,
//       as before, and records no stage error.
//
// Mutations (logic-only): drop recordStageStopped's Bump → E1 and E3 RED; call it
// only on the runStageTraced exit → E1/access RED; drop the `rf.CutShort` case in
// jsonHandlerCore → E4 RED.

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/testsupport/limitctx"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
)

func resolve1902(ctx context.Context, srvURL string, items ...*templates.API) (map[string]any, *cache.StageErrorSink) {
	ctx = xcontext.BuildContext(ctx, xcontext.WithUserInfo(jwtutil.UserInfo{Username: "cyberjoker", Groups: []string{"devs"}}))
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: srvURL})
	ctx, sink := cache.WithStageErrorSink(ctx)
	dict, _ := ResolveWithFailure(ctx, ResolveOptions{RC: &rest.Config{Host: srvURL}, Items: items,
		RESTActionNamespace: "ns-1902", RESTActionName: "ra-1902"})
	return dict, sink
}

func access1902(name, dependsOn string) *templates.API {
	a := &templates.API{Name: name, Access: &templates.AccessSpec{Verb: "get", Resource: "pods"}}
	if dependsOn != "" {
		a.DependsOn = &templates.Dependency{Name: dependsOn}
	}
	return a
}

func get1902(name, path, dependsOn string) *templates.API {
	a := &templates.API{Name: name, Path: path, Verb: ptr.To(http.MethodGet)}
	if dependsOn != "" {
		a.DependsOn = &templates.Dependency{Name: dependsOn}
	}
	return a
}

func TestIssue1902_TimeUpBetweenStages_IsAStageError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("a stage after the end of the time was dialled: %s", r.URL.Path)
	}))
	t.Cleanup(srv.Close)
	for name, second := range map[string]*templates.API{
		"access stage follows":   access1902("second", "first"),
		"dialled stage follows":  get1902("second", "/second", "first"),
		"control, nothing after": nil,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, pass := limitctx.New(context.Background())
			asked := 0
			a1730Stub(t, func(context.Context, rbac.UserCanOptions) (bool, error) {
				asked++
				pass() // the time runs out while the first stage succeeds
				return true, nil
			})
			items := []*templates.API{access1902("first", "")}
			if second != nil {
				items = append(items, second)
			}
			dict, sink := resolve1902(ctx, srv.URL, items...)
			if _, ran := dict["first"]; !ran || asked != 1 {
				t.Fatalf("PRE: the first stage must run and succeed, and no other access question be asked (dict %v, asked %d)", dict, asked)
			}
			if second == nil {
				if sink.Count() != 0 {
					stage, smp := sink.Sample()
					t.Fatalf("a complete answer recorded a stage error (%s: %+v): it would not be stored", stage, smp)
				}
				return
			}
			if _, ran := dict["second"]; ran {
				t.Fatalf("PRE: the second stage must not run once the time is up (dict %v)", dict)
			}
			if stage, _ := sink.Sample(); sink.Count() != 1 || stage != "second" {
				t.Fatalf("#1902 RED: the resolve stopped before its second stage and recorded %d stage error(s) (stage %q), "+
					"want 1 on \"second\": every Put gate would store the first stage alone as the whole answer", sink.Count(), stage)
			}
		})
	}
}

func TestIssue1902_FailedEndpointRead_IsAStageError(t *testing.T) {
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/secrets/") {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"InternalError","code":500}`)
			return
		}
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(srv.Close)
	remote := get1902("remote", "/things", "first")
	remote.EndpointRef = &templates.Reference{Name: "provider-ep", Namespace: "ns-1902"}
	dict, sink := resolve1902(context.Background(), srv.URL,
		get1902("first", "/first", ""), remote, get1902("after", "/after", "remote"))
	if _, ran := dict["first"]; !ran {
		t.Fatalf("PRE: the first stage must run (dict %v)", dict)
	}
	for _, id := range []string{"remote", "after"} {
		if _, ran := dict[id]; ran {
			t.Fatalf("PRE: stage %s must not run when the endpoint Secret cannot be read (dict %v)", id, dict)
		}
	}
	if stage, _ := sink.Sample(); sink.Count() != 1 || stage != "remote" {
		t.Fatalf("#1902 RED: the endpointRef Secret could not be read, the stages after it were skipped, and the resolve "+
			"recorded %d stage error(s) (stage %q), want 1 on \"remote\"", sink.Count(), stage)
	}
}

// onLine1902 calls fn, with the ctx the line was logged under, on every line whose
// message contains match.
type onLine1902 struct {
	match string
	fn    func(ctx context.Context)
}

func (h onLine1902) Enabled(context.Context, slog.Level) bool { return true }
func (h onLine1902) Handle(ctx context.Context, r slog.Record) error {
	if strings.Contains(r.Message, h.match) {
		h.fn(ctx)
	}
	return nil
}
func (h onLine1902) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h onLine1902) WithGroup(string) slog.Handler      { return h }

func TestIssue1902_TimeUpWhileThePermissionFilterRuns(t *testing.T) {
	newRefilterTestWatcher(t, seedCompReaderRBAC("ns-a")...)
	// Six items the requester may see, and in the middle one whose namespace
	// expression fails: the line that logs it is where the time runs out.
	var items []string
	for i := range 7 {
		if i == 3 {
			items = append(items, `{"metadata":"not-an-object"}`)
			continue
		}
		items = append(items, fmt.Sprintf(`{"metadata":{"name":"c-%d","namespace":"ns-a"}}`, i))
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"items":[`+strings.Join(items, ",")+`]}`)
	}))
	t.Cleanup(srv.Close)
	a651SAEndpoint(t, srv.URL)
	stage := get1902("list", "/list", "")
	stage.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "list", Group: "composition.krateo.io",
		Resource: "compositions", NamespaceFrom: ".metadata.namespace"}

	for _, timeUp := range []bool{true, false} {
		t.Run(fmt.Sprintf("time_up=%v", timeUp), func(t *testing.T) {
			ctx, pass := limitctx.New(context.Background())
			failed := 0
			ctx = xcontext.BuildContext(ctx, xcontext.WithLogger(slog.New(onLine1902{
				match: "NamespaceFrom JQ eval failed",
				fn: func(lineCtx context.Context) {
					failed++
					if timeUp {
						pass()
						<-lineCtx.Done()
					}
				}})))
			dict, sink := resolve1902(ctx, srv.URL, stage)
			env, _ := dict["list"].(map[string]any)
			kept, _ := env["items"].([]any)
			if failed == 0 {
				t.Fatalf("PRE: the item with no namespace must fail its expression (dict %v)", dict)
			}
			if !timeUp {
				if len(kept) != 6 || failed != 1 || sink.Count() != 0 {
					t.Fatalf("control: one item's failing expression must drop that item only, with no stage error; "+
						"kept %d, failed %d, stage errors %d", len(kept), failed, sink.Count())
				}
				return
			}
			if len(kept) != 3 {
				t.Fatalf("PRE: the three items checked in time must be kept, got %d", len(kept))
			}
			if failed != 1 {
				t.Errorf("%d items were evaluated after the time ran out; the filter must stop at the first", failed-1)
			}
			if stage, _ := sink.Sample(); sink.Count() != 1 || stage != "list" {
				t.Fatalf("#1902 RED: three items the requester may see were dropped because the time ran out, and the resolve "+
					"recorded %d stage error(s) (stage %q), want 1 on \"list\": the shortened list would be stored", sink.Count(), stage)
			}
		})
	}
}
