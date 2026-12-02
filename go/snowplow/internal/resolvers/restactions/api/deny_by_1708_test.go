package api

// deny_by_1708_test.go — #1708: a line that reports a 401 or 403 says WHO decided
// it, err.deny_by in {snowplow, apiserver}, derived from the error value.
//
// Every arm drives the REAL api.Resolve and reads the "api call response
// failure" line it logs:
//
//   - the re-gate (pre-dial) deny of branch C     → snowplow
//   - an apiserver 403 on the SAME site and line  → apiserver (sa_dial unchanged)
//   - a LIST served from the informer / content cell, denied by snowplow's own
//     RBAC gate (the informer-dispatch per-identity deny) → snowplow
//   - the same LIST dialled directly, refused by the caller's apiserver → apiserver

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"k8s.io/client-go/rest"
)

// syncBuf1708 is a log sink the resolver's goroutines write to concurrently.
type syncBuf1708 struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf1708) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf1708) failureLines(t *testing.T) []map[string]any {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(s.b.String()), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) == nil && rec["msg"] == "api call response failure" {
			out = append(out, rec)
		}
	}
	return out
}

func newLogger1708() (*slog.Logger, *syncBuf1708) {
	buf := &syncBuf1708{}
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})), buf
}

// errGroup1708 is the line's err group (a Status): status and deny_by.
func errGroup1708(t *testing.T, rec map[string]any) (int, string) {
	t.Helper()
	g, ok := rec["err"].(map[string]any)
	if !ok {
		t.Fatalf("the line's err is not a Status group: %v", rec)
	}
	status, _ := g["status"].(float64)
	by, _ := g[redact.DenyByKey].(string)
	return int(status), by
}

// resolveDispatch1708 resolves one GET stage on the branch C harness as u677
// (the SA dispatch, re-gated for the caller) and returns the failure lines.
func resolveDispatch1708(t *testing.T, rc *rest.Config, l1Key, path string) []map[string]any {
	t.Helper()
	log, buf := newLogger1708()
	ctx := cache.WithInternalRESTConfig(ctxWithUser("u677"), rc)
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: rc.Host})
	ctx = cache.WithL1KeyContext(ctx, l1Key)
	ctx = xcontext.BuildContext(ctx, xcontext.WithLogger(log))
	ctx, _ = withSinks681(ctx)
	Resolve(context.WithoutCancel(ctx), ResolveOptions{
		RC: rc, Items: []*templates.API{stage681("s", path)},
		RESTActionNamespace: "krateo-system", RESTActionName: "ra1708",
	})
	return buf.failureLines(t)
}

func TestDenyBy1708_ReGateDenyIsSnowplow_ApiserverRefusalOnTheSameLineIsApiserver(t *testing.T) {
	setup711(t, func(string) bool { return true })
	f, rc := newFakeAPI677(t)
	f.forbidden["fb"] = true

	// u677 may not get configmaps in team-b: snowplow's pre-dial re-gate decides.
	denied := resolveDispatch1708(t, rc, "cell-1708-a", "/api/v1/namespaces/team-b/configmaps/catalog")
	if len(denied) != 1 {
		t.Fatalf("re-gate deny: %d failure lines, want 1: %v", len(denied), denied)
	}
	if st, by := errGroup1708(t, denied[0]); st != 403 || by != redact.DenyBySnowplow {
		t.Fatalf("re-gate deny: err.status=%d err.deny_by=%q, want 403 / snowplow: %v", st, by, denied[0])
	}

	// u677 may get configmaps in team-a, and the apiserver refuses the read: the
	// SAME site (dispatch internal-rest-config), the SAME 403, a different decider.
	refused := resolveDispatch1708(t, rc, "cell-1708-b", "/api/v1/namespaces/team-a/configmaps/fb")
	if len(refused) != 1 {
		t.Fatalf("apiserver 403: %d failure lines, want 1: %v", len(refused), refused)
	}
	if st, by := errGroup1708(t, refused[0]); st != 403 || by != redact.DenyByApiserver {
		t.Fatalf("apiserver 403: err.status=%d err.deny_by=%q, want 403 / apiserver: %v", st, by, refused[0])
	}
	if denied[0]["dispatch"] != refused[0]["dispatch"] || denied[0]["dispatch"] != "internal-rest-config" {
		t.Fatalf("the two lines must come from the same site: %v / %v", denied[0]["dispatch"], refused[0]["dispatch"])
	}
	// sa_dial is endpoint provenance, unchanged: true on both (the SA endpoint),
	// which is why it cannot tell the two apart.
	if denied[0]["sa_dial"] != refused[0]["sa_dial"] {
		t.Fatalf("sa_dial differs (%v / %v): it must not carry the decider", denied[0]["sa_dial"], refused[0]["sa_dial"])
	}
}

// The informer-dispatch per-identity deny (a LIST served from snowplow's own
// copy) is snowplow's; the same LIST dialled directly is the apiserver's.
func TestDenyBy1708_InformerServedListDenyIsSnowplow_DirectDialIsApiserver(t *testing.T) {
	rw := watcher961(t)
	log, buf := newLogger1708()
	logger961.Store(log)
	t.Cleanup(func() { logger961.Store(nil) })

	cases := []struct {
		arm      arm961
		dispatch string
		want     string
	}{
		{armContent, "apistage-content", redact.DenyBySnowplow},
		{armInline, "informer", redact.DenyBySnowplow},
		{armDirect, "", redact.DenyByApiserver},
	}
	for _, c := range cases {
		buf.mu.Lock()
		buf.b.Reset()
		buf.mu.Unlock()
		resolve961(t, rw, c.arm, u961None, p961TeamA, true, apiAnswer961{forbidden: true})
		lines := buf.failureLines(t)
		if len(lines) != 1 {
			t.Fatalf("%s: %d failure lines, want 1: %v", c.arm, len(lines), lines)
		}
		if c.dispatch != "" && lines[0]["dispatch"] != c.dispatch {
			t.Fatalf("%s: dispatch=%v, want %s", c.arm, lines[0]["dispatch"], c.dispatch)
		}
		if st, by := errGroup1708(t, lines[0]); st != 403 || by != c.want {
			t.Fatalf("%s: err.status=%d err.deny_by=%q, want 403 / %s: %v", c.arm, st, by, c.want, lines[0])
		}
	}
}

// B1 — the StageFailure a resolve returns rebuilds a StatusError from the
// recorded code, which carries no origin. The decider is recorded with the
// failure and put back on the error every caller reports (restactions.Resolve
// returns failure.Err), so a re-gate deny stays snowplow's and an apiserver 403
// stays the apiserver's, through the line a downstream caller logs.
func TestDenyBy1708_StageFailureKeepsTheDecider(t *testing.T) {
	setup711(t, func(string) bool { return true })
	f, rc := newFakeAPI677(t)
	f.forbidden["fb"] = true
	for _, c := range []struct {
		name, path, want string
	}{
		{"re-gate deny", "/api/v1/namespaces/team-b/configmaps/catalog", redact.DenyBySnowplow},
		{"apiserver 403", "/api/v1/namespaces/team-a/configmaps/fb", redact.DenyByApiserver},
	} {
		ctx := cache.WithInternalRESTConfig(ctxWithUser("u677"), rc)
		ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: rc.Host})
		ctx = cache.WithL1KeyContext(ctx, "cell-1708-"+c.want)
		ctx, _ = withSinks681(ctx)
		stage := stage681("s", c.path)
		stage.ContinueOnError = nil // the stage's failure is the resolve's
		_, failure := ResolveWithFailure(context.WithoutCancel(ctx), ResolveOptions{
			RC: rc, Items: []*templates.API{stage}, RESTActionNamespace: "krateo-system", RESTActionName: "ra1708",
		})
		if failure == nil || failure.Code != 403 {
			t.Fatalf("%s: PRECONDITION: want a 403 stage failure, got %+v", c.name, failure)
		}
		err := failure.Err("krateo-system", "ra1708")
		if got := redact.DenyBy(err); got != c.want {
			t.Fatalf("%s: DenyBy(StageFailure.Err)=%s, want %s", c.name, got, c.want)
		}
		// The line a downstream caller (the widget's apiRef, the dispatcher) logs.
		log, buf := newLogger1708()
		log.Warn("downstream", redact.UpstreamErr(err))
		var rec map[string]any
		if e := json.Unmarshal(bytes.TrimSpace(buf.b.Bytes()), &rec); e != nil {
			t.Fatal(e)
		}
		if st, by := errGroup1708(t, rec); st != 403 || by != c.want {
			t.Fatalf("%s: the downstream line says status=%d deny_by=%q, want 403 / %s", c.name, st, by, c.want)
		}
	}
}
