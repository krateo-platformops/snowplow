package dispatchers

// issue1882_missing_secret_log_test.go — #1882: 100 visits to a RESTAction whose
// endpointRef Secret is missing for good write ONE line above DEBUG, and the
// metric counts all 100.
//
//	H1  the real /call handler, resolver and Secret read (the #443 ps harness).
//	H2  both handlers: "declining to cache" a stage error is a DEBUG line and is
//	    counted (the #1265 harness: only the resolve is a stand-in).
//	H3  what forgets the notes of a deleted RESTAction reads the real watcher.

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func log1882(ctx context.Context) (context.Context, *syncBuffer) {
	buf := &syncBuffer{}
	return xcontext.BuildContext(ctx, xcontext.WithLogger(
		slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))), buf
}

// lines1882 is the level and message of every line whose level is at least min.
func lines1882(t *testing.T, buf *syncBuffer, min slog.Level) []string {
	t.Helper()
	var out []string
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var rec struct {
			Level slog.Level `json:"level"`
			Msg   string     `json:"msg"`
		}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("a log line is not one JSON object: %v", err)
		}
		if rec.Level >= min {
			out = append(out, rec.Level.String()+" "+rec.Msg)
		}
	}
	return out
}

// declined1882 is snowplow_customer_serves_declined_total{decline_reason=stage_error}
// of handler, summed over the caller classes.
func declined1882(handler string) uint64 {
	var n uint64
	for _, c := range CustomerDeclinedServesSnapshot() {
		if c.Handler == handler && c.DeclineReason == cache.DeclineStageError.String() {
			n += c.Count
		}
	}
	return n
}

func ra1882(name string) map[string]any {
	return in443RA(name, `{k: (.crd.data.k // "none")}`, map[string]any{"name": "crd", "verb": "GET", "path": i1184Path,
		"continueOnError": true, "errorKey": "crdError",
		"endpointRef": map[string]any{"name": "no-such-endpoint-1882", "namespace": psAuthnNS}})
}

func TestIssue1882_H1_MissingSecret_HundredVisits_OneLineAboveDebug(t *testing.T) {
	restactionsapi.ResetEndpointRefFailuresForTest()
	t.Cleanup(restactionsapi.ResetEndpointRefFailuresForTest)
	ra := ra1882("missing-secret-1882")
	f := in443Setup(t, &unstructured.Unstructured{Object: ra})
	ctx, buf := log1882(in443Ctx(f, psAlice))

	const visits = 100
	before := declined1882("restactions")
	for i := 0; i < visits; i++ {
		if rec := serveStored(t, f, ctx, ra); rec.Code != http.StatusOK {
			t.Fatalf("PRECONDITION: visit %d answered %d, want the partial answer with 200: %s", i, rec.Code, rec.Body.String())
		}
	}
	if got := declined1882("restactions") - before; got != visits {
		t.Fatalf("snowplow_customer_serves_declined_total{stage_error} moved by %d for %d visits: every one must be counted, and none stored", got, visits)
	}
	above := lines1882(t, buf, slog.LevelWarn)
	if len(above) != 1 || above[0] != "ERROR unable to resolve api endpoint reference" {
		t.Fatalf("#1882 RED: %d visits wrote %d lines above DEBUG, want the one ERROR: %v", visits, len(above), above)
	}
}

func TestIssue1882_H2_DeclinedStageError_IsDebug_AndCounted(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			e.onResolve = func(ctx context.Context) { cache.StageErrorSinkFromContext(ctx).Bump("s", "the stage failed") }
			ctx, buf := log1882(h1ReqCtx(h1User))
			before := declined1882(tg.name)
			e.serve(ctx, nil)
			e.serve(ctx, nil)
			e.wantResolves(t, "a stage error is never stored", 2)
			if got := declined1882(tg.name) - before; got != 2 {
				t.Fatalf("snowplow_customer_serves_declined_total{stage_error} moved by %d, want 2", got)
			}
			n := 0
			for _, l := range lines1882(t, buf, slog.LevelDebug) {
				if strings.Contains(l, "declining to cache the partial result") {
					n++
					if !strings.HasPrefix(l, "DEBUG ") {
						t.Fatalf("#1882 RED: a line per visit above DEBUG: %s", l)
					}
				}
			}
			if n != 2 {
				t.Fatalf("PRECONDITION: %d \"declining to cache\" lines for 2 visits", n)
			}
		})
	}
}

func TestIssue1882_H3_RESTActionGone_ReadsTheWatcher(t *testing.T) {
	const name = "still-there-1882"
	in443Setup(t, &unstructured.Unstructured{Object: ra1882(name)})
	if cache.RESTActionGone(h1NS, "deleted-1882") {
		t.Fatal("with no RESTAction informer the watcher cannot tell: want false")
	}
	if _, synced := cache.Global().EnsureResourceType(h1RAGVR); synced != nil {
		select {
		case <-synced:
		case <-time.After(5 * time.Second):
			t.Fatal("PRECONDITION: the RESTAction informer did not sync")
		}
	}
	if !cache.Global().IsServable(h1RAGVR) {
		t.Fatal("PRECONDITION: the RESTAction informer is not servable")
	}
	if cache.RESTActionGone(h1NS, name) {
		t.Fatal("#1882 RED: a RESTAction the watcher holds reads as gone: its notes would be dropped")
	}
	if !cache.RESTActionGone(h1NS, "deleted-1882") {
		t.Fatal("#1882 RED: a RESTAction the watcher does not hold reads as there: its notes would stay for ever")
	}
}
