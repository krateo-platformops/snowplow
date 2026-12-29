package api

// no_caller_1870_test.go — #1870: a stage that forwards the caller's token
// (exportJwt) is not sent when nobody called, and snowplow's own token is not given
// to a stage that calls another server. The real Resolve, dialling two recording servers through
// named endpointRefs: "self-ep" is snowplow itself (SetSelfHost), "out-ep" is
// another host. A failure of the rule starts with "RED:".

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/loopbacktoken"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"k8s.io/client-go/rest"
)

const (
	n1870Own    = "own-token-1870"
	n1870Person = "person-token-1870"
	n1870Header = "X-Snowplow-No-Caller"
)

// n1870Srv records the headers of every request, by path.
type n1870Srv struct {
	srv  *httptest.Server
	mu   sync.Mutex
	hits map[string][]http.Header
}

func newN1870Srv(t *testing.T) *n1870Srv {
	t.Helper()
	z := &n1870Srv{hits: map[string][]http.Header{}}
	z.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		z.mu.Lock()
		z.hits[r.URL.Path] = append(z.hits[r.URL.Path], r.Header.Clone())
		z.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(z.srv.Close)
	return z
}

func (z *n1870Srv) got(path string) []http.Header {
	z.mu.Lock()
	defer z.mu.Unlock()
	return append([]http.Header(nil), z.hits[path]...)
}

func n1870Setup(t *testing.T) (self, out *n1870Srv) {
	t.Helper()
	self, out = newN1870Srv(t), newN1870Srv(t)
	if !SetSelfHost(self.srv.URL) {
		t.Fatalf("SETUP: SetSelfHost(%q) did not take", self.srv.URL)
	}
	t.Cleanup(func() { SetSelfHost("") })
	x1106Env(t, "", map[string]map[string]string{
		"self-ep": {"server-url": self.srv.URL},
		"out-ep":  {"server-url": x1106OtherURL(out.srv)},
	})
	return self, out
}

func n1870Stage(name, ref string, exportJWT bool) *templates.API {
	s := t1530Stage(name, ref, "/"+name, exportJWT)
	s.ErrorKey = ptr.To(name + "Err")
	return s
}

// n1870Resolve resolves the stages under ctx and returns the answer and the
// Put-gate verdict a writer of it would read.
func n1870Resolve(ctx context.Context, stages ...*templates.API) (map[string]any, cache.PutVerdict) {
	ctx = xcontext.BuildContext(ctx,
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: x1106User, Groups: []string{"tenants"}}),
		xcontext.WithLogger(slog.Default()))
	ctx, _ = cache.WithStageErrorSink(ctx)
	ctx, _ = cache.WithPerIdentityForbiddenSink(ctx)
	ctx, _ = cache.WithExternalTouchedSink(ctx)
	dict := Resolve(ctx, ResolveOptions{
		RC: &rest.Config{Host: "http://127.0.0.1:1"}, AuthnNS: x1106NS, Items: stages,
		RESTActionNamespace: x1106NS, RESTActionName: "actions-1870",
	})
	return dict, cache.PutGateVerdict(cache.PutGateSinksFromContext(ctx), "restactions")
}

// n1870Ways is every way background work reaches a stage: with no source of a
// token, and with a source that answers, fails, or has nothing.
func n1870Ways() map[string]func(asked *int) context.Context {
	seed := func(context.Context) context.Context {
		return cache.WithBackgroundResolveOrigin(context.Background(), cache.BackgroundOriginCohortSeed)
	}
	refresher := func(context.Context) context.Context {
		return cache.WithBackgroundResolveOrigin(context.Background(), cache.BackgroundOriginRefresher)
	}
	bare := func(work func(context.Context) context.Context) func(*int) context.Context {
		return func(*int) context.Context { return work(context.Background()) }
	}
	with := func(work func(context.Context) context.Context, tok string, err error) func(*int) context.Context {
		return func(asked *int) context.Context {
			return loopbacktoken.WithSource(work(context.Background()), func(context.Context) (string, error) {
				*asked++
				return tok, err
			})
		}
	}
	unmarked := func(ctx context.Context) context.Context { return ctx }
	ways := map[string]func(*int) context.Context{}
	ways["no source, seed"] = bare(seed)
	ways["no source, refresher"] = bare(refresher)
	ways["no source, prewarm"] = bare(cache.WithPrewarmPath)
	ways["the source answers"] = with(seed, n1870Own, nil)
	ways["the source fails"] = with(seed, "", errors.New("refused"))
	ways["the source has nothing"] = with(seed, "", nil)
	ways["the source ran out of time"] = with(seed, "", context.DeadlineExceeded)
	// A token beside an error is not one to use.
	ways["the source fails with a token"] = with(seed, n1870Own, errors.New("expired"))
	// The source alone says that the work is snowplow's own.
	ways["only a source"] = with(unmarked, n1870Own, nil)
	return ways
}

func n1870NotSent(t *testing.T, dict map[string]any, v cache.PutVerdict, errKey string) {
	t.Helper()
	b, _ := json.Marshal(dict[errKey])
	if !strings.Contains(string(b), "401") || !strings.Contains(string(b), "not sent") {
		t.Fatalf("RED: the stage that was not sent must be recorded under its errorKey as a 401, got %s", b)
	}
	if v.Store() || !v.Permanent() || v.WithExternalTTL(true).Store() {
		t.Fatalf("RED: an answer that lacks the stage must never be stored (store=%v permanent=%v opt-in store=%v)",
			v.Store(), v.Permanent(), v.WithExternalTTL(true).Store())
	}
}

func TestIssue1870_NothingIsSentToAnotherHostWithoutACaller(t *testing.T) {
	for name, ctxOf := range n1870Ways() {
		t.Run(name, func(t *testing.T) {
			_, out := n1870Setup(t)
			asked := 0
			dict, v := n1870Resolve(ctxOf(&asked), n1870Stage("fwd", "out-ep", true), n1870Stage("plain", "out-ep", false))
			if got := out.got("/fwd"); len(got) != 0 {
				t.Fatalf("RED: the stage was sent %d time(s) with nobody's token (own token: %v)", len(got),
					strings.Contains(got[0].Get("Authorization"), n1870Own))
			}
			if asked != 0 {
				t.Fatalf("RED: snowplow's own token was asked for %d time(s) for a stage that calls another host", asked)
			}
			n1870NotSent(t, dict, v, "fwdErr")
			if name == "no source, refresher" {
				return // it asks no other host at all (refresh_not_asked_test.go)
			}
			if got := out.got("/plain"); len(got) != 1 || got[0].Get("Authorization") != "" {
				t.Fatalf("RED: only the stage that needs a caller is left out; the other was sent %d time(s)", len(got))
			}
		})
	}
}

// Without continueOnError the refusal is an error of the stage, with its reason.
func TestIssue1870_AStageThatIsNotSentFailsWithItsReason(t *testing.T) {
	_, out := n1870Setup(t)
	s := n1870Stage("fwd", "out-ep", true)
	s.ContinueOnError = nil
	ctx := cache.WithPrewarmPath(xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: x1106User, Groups: []string{"tenants"}}),
		xcontext.WithLogger(slog.Default())))
	_, failure := ResolveWithFailure(ctx, ResolveOptions{
		RC: &rest.Config{Host: "http://127.0.0.1:1"}, AuthnNS: x1106NS, Items: []*templates.API{s},
		RESTActionNamespace: x1106NS, RESTActionName: "actions-1870",
	})
	if got := out.got("/fwd"); len(got) != 0 {
		t.Fatalf("RED: the stage was sent %d time(s) with nobody's token", len(got))
	}
	if failure == nil || failure.Code != http.StatusUnauthorized || !strings.Contains(failure.Message, "background work has no caller") {
		t.Fatalf("RED: the failure must say that the stage was not sent and why, got %+v", failure)
	}
	// #1708 — nothing was sent, so the 401 is no server's.
	if by := redact.DenyBy(failure.Err(x1106NS, "actions-1870")); by != redact.DenyBySnowplow {
		t.Fatalf("RED: snowplow refused the call itself, but the failure names %q", by)
	}
}

func TestIssue1870_SnowplowItselfGetsItsOwnToken(t *testing.T) {
	for name, ctxOf := range n1870Ways() {
		t.Run(name, func(t *testing.T) {
			self, _ := n1870Setup(t)
			asked := 0
			dict, v := n1870Resolve(ctxOf(&asked), n1870Stage("hop", "self-ep", false))
			got := self.got("/hop")
			if name != "the source answers" && name != "only a source" {
				if len(got) != 0 {
					t.Fatalf("RED: a call to snowplow itself was sent %d time(s) without a token to present", len(got))
				}
				n1870NotSent(t, dict, v, "hopErr")
				return
			}
			if len(got) != 1 || got[0].Get("Authorization") != "Bearer "+n1870Own || asked != 1 {
				t.Fatalf("RED: snowplow's call to itself must carry its own token once, got %d request(s), asked %d time(s)", len(got), asked)
			}
			if h := got[0].Get(n1870Header); h != "1" {
				t.Fatalf("RED: the hop must be told that the token is snowplow's own: %s is %q", n1870Header, h)
			}
		})
	}
}

// A person's own call is as it always was, with a token and without one.
func TestIssue1870_APersonsCallIsUnchanged(t *testing.T) {
	for name, tok := range map[string]string{"signed in": n1870Person, "not signed in": ""} {
		t.Run(name, func(t *testing.T) {
			self, out := n1870Setup(t)
			ctx, want := context.Background(), ""
			if tok != "" {
				ctx, want = xcontext.BuildContext(ctx, xcontext.WithAccessToken(tok)), "Bearer "+tok
			}
			dict, _ := n1870Resolve(ctx, n1870Stage("fwd", "out-ep", true), n1870Stage("hop", "self-ep", false))
			for path, z := range map[string]*n1870Srv{"/fwd": out, "/hop": self} {
				got := z.got(path)
				if len(got) != 1 || got[0].Get("Authorization") != want {
					t.Fatalf("RED: %s must be sent once with the person's own token or none, got %d request(s)", path, len(got))
				}
				if _, there := got[0][n1870Header]; there {
					t.Fatalf("RED: %s carries %s on a person's call", path, n1870Header)
				}
			}
			if dict["fwdErr"] != nil || dict["hopErr"] != nil {
				t.Fatalf("RED: a person's stages failed: %v %v", dict["fwdErr"], dict["hopErr"])
			}
		})
	}
}

// A person's work that is not a plain request (a demand revalidation, an export)
// has their token, so the origin of the work decides nothing.
func TestIssue1870_ATokenOfAPersonIsForwardedWhateverTheWork(t *testing.T) {
	_, out := n1870Setup(t)
	ctx := cache.WithBackgroundHop(xcontext.BuildContext(context.Background(), xcontext.WithAccessToken(n1870Person)))
	n1870Resolve(ctx, n1870Stage("fwd", "out-ep", true))
	if got := out.got("/fwd"); len(got) != 1 || got[0].Get("Authorization") != "Bearer "+n1870Person {
		t.Fatalf("RED: the person's token must be forwarded once, got %d request(s)", len(got))
	}
}

// The header is for snowplow only, also when the RESTAction writes it itself.
func TestIssue1870_TheHeaderNeverReachesAnotherHost(t *testing.T) {
	_, out := n1870Setup(t)
	s := n1870Stage("plain", "out-ep", false)
	s.Headers = []string{strings.ToLower(n1870Header) + ": 1", "Accept: application/json"}
	n1870Resolve(xcontext.BuildContext(context.Background(), xcontext.WithAccessToken(n1870Person)), s)
	got := out.got("/plain")
	if len(got) != 1 || got[0].Get("Accept") != "application/json" {
		t.Fatalf("SETUP: the stage must be sent once with its other header, got %d request(s)", len(got))
	}
	if _, there := got[0][n1870Header]; there {
		t.Fatalf("RED: another host received %s", n1870Header)
	}
}
