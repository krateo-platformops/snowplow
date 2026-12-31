package api

// target_token_test.go: a stage with exportJwt that calls an address of the setting presents
// a token made out to it. The real Resolve, with internal/authn's client in front of a
// made-up authn that checks a request as authn does, and a target that records what it
// gets. A failure of a rule starts with "RED:".

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/authn"
	"github.com/krateo-platformops/snowplow/internal/authn/authntest"
	"github.com/krateo-platformops/snowplow/internal/cache"
	snowplowaudit "github.com/krateo-platformops/snowplow/internal/support/audit"
	"k8s.io/client-go/rest"
)

const tgAudience = "reports.reporting"

// tgRig is an authn, a target ("out-ep", an address of the setting) and another server
// ("other-ep", which is not).
type tgRig struct {
	authn       *authntest.Authn
	front       *httptest.Server
	out, other  *x1106Srv
	proxy       *x1106Srv // the proxy that "proxied-ep", with the target's address, names
	audienceSet map[string]string
	ask         AskTargetToken
	redirect    atomic.Int32           // the code with which the target sends everything to /there
	hold        atomic.Pointer[func()] // the target runs it before it answers
}

// newTgRig answers each call with the name that its token holds.
func newTgRig(t *testing.T) *tgRig {
	t.Helper()
	r := &tgRig{authn: authntest.New(tgAudience)}
	echo := func(w http.ResponseWriter, req *http.Request) {
		if code := r.redirect.Load(); code != 0 && req.URL.Path != "/there" {
			http.Redirect(w, req, "/there", int(code))
			return
		}
		if hold := r.hold.Load(); hold != nil {
			(*hold)()
		}
		c, _ := r.authn.Decode(strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer "))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"who":%q}`, c.Username)
	}
	r.out, r.other, r.front = newX1106Srv(t, false, echo), newX1106Srv(t, false, echo), httptest.NewServer(r.authn)
	r.proxy = newX1106Srv(t, false, echo)
	t.Cleanup(r.front.Close)
	x1106Env(t, "", map[string]map[string]string{
		"out-ep":     {"server-url": x1106OtherURL(r.out.srv)},
		"other-ep":   {"server-url": x1106OtherURL(r.other.srv)},
		"proxied-ep": {"server-url": x1106OtherURL(r.out.srv), "proxy-url": r.proxy.srv.URL},
	})
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, []byte(authntest.Own), 0o600); err != nil {
		t.Fatal(err)
	}
	setting := fmt.Sprintf(`[{"address":%q,"audience":%q}]`, strings.ToUpper(x1106OtherURL(r.out.srv)), tgAudience)
	set, err := ParseTargetTokens(setting, "http://snowplow.krateo-system.svc:8081", "snowplow.krateo-system")
	if err != nil {
		t.Fatalf("RED: the setting is refused: %v", err)
	}
	r.audienceSet, r.ask = set, authn.NewTargetTokens(authn.New(r.front.URL, path)).Token
	t.Cleanup(func() { SetTargetTokens(nil, nil) })
	return r
}

func (r *tgRig) on() { SetTargetTokens(r.audienceSet, r.ask) }

type tgPerson struct {
	name, token string
	groups      []string
}

func (r *tgRig) person(name string, groups ...string) tgPerson {
	return tgPerson{name, r.authn.Token(name, groups, time.Now().Add(time.Hour)), groups}
}

// tgResolve resolves the stages for p.
func tgResolve(ctx context.Context, p tgPerson, stages ...*templates.API) (map[string]any, *StageFailure, cache.PutVerdict) {
	ctx = xcontext.BuildContext(ctx,
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: p.name, Groups: p.groups}),
		xcontext.WithAccessToken(p.token),
		xcontext.WithLogger(slog.Default()))
	ctx, _ = cache.WithStageErrorSink(ctx)
	ctx, _ = cache.WithPerIdentityForbiddenSink(ctx)
	ctx, _ = cache.WithExternalTouchedSink(ctx)
	dict, failure := ResolveWithFailure(ctx, ResolveOptions{
		RC: &rest.Config{Host: "http://127.0.0.1:1"}, AuthnNS: x1106NS, Items: stages,
		RESTActionNamespace: x1106NS, RESTActionName: "target-actions",
	})
	return dict, failure, cache.PutGateVerdict(cache.PutGateSinksFromContext(ctx), "restactions")
}

// tgMany is a stage that calls the target once per item.
func tgMany(n int) *templates.API {
	var items []string
	for i := range n {
		items = append(items, fmt.Sprintf(`"%d"`, i))
	}
	s := n1870Stage("many", "out-ep", true)
	s.Path = `${ "/many/" + . }`
	s.DependsOn = &templates.Dependency{Iterator: ptr.To("[" + strings.Join(items, ",") + "]")}
	return s
}

func tgAuths(z *x1106Srv) []string {
	var out []string
	for _, h := range z.all() {
		out = append(out, h.Auth)
	}
	return out
}

func tgNeverStored(t *testing.T, v cache.PutVerdict) {
	t.Helper()
	if v.Store() || !v.Permanent() || v.WithExternalTTL(true).Store() || v.StorableUnderExternalTTL() {
		t.Errorf("RED: the answer is the person's own and can be stored (store=%v permanent=%v opt-in=%v)", v.Store(), v.Permanent(), v.WithExternalTTL(true).Store())
	}
}

func TestTargetTokenStage_OnlyAnAddressOfTheSettingGetsOne(t *testing.T) {
	r := newTgRig(t)
	ann := r.person("anna", "devs")
	stages := func() []*templates.API {
		plain := n1870Stage("plain", "out-ep", false)
		return []*templates.API{n1870Stage("listed", "out-ep", true), n1870Stage("unlisted", "other-ep", true), plain}
	}
	// Without the setting: the person's own token, as ever.
	_, _, v := tgResolve(context.Background(), ann, stages()...)
	own := "Bearer " + ann.token
	if a := tgAuths(r.out); !slices.Contains(a, own) || !slices.Contains(a, "") || len(a) != 2 || r.authn.Seen() != 0 {
		t.Fatalf("RED: without the setting: own token sent: %v, calls %d, exchanges %d", slices.Contains(a, own), len(a), r.authn.Seen())
	}
	tgNeverStored(t, v)

	r.on()
	dict, _, v := tgResolve(context.Background(), ann, stages()...)
	a := tgAuths(r.out)[2:]
	if slices.Contains(a, own) {
		t.Fatal("RED: the target got the person's own token")
	}
	if len(a) != 2 || !slices.Contains(a, "") {
		t.Fatalf("RED: %d calls, want one with a token and one without", len(a))
	}
	slices.Sort(a)
	if c, ok := r.authn.Decode(strings.TrimPrefix(a[1], "Bearer ")); !ok || c.Username != "anna" || !slices.Equal(c.Audience, []string{tgAudience}) {
		t.Errorf("RED: the target's token is of %q for %v", c.Username, c.Audience)
	}
	if b := tgAuths(r.other); len(b) != 2 || b[0] != own || b[1] != own {
		t.Error("RED: a server that is not in the setting must get the person's own token")
	}
	if s := fmt.Sprint(dict["listed"]); !strings.Contains(s, "anna") {
		t.Errorf("RED: the stage's answer is %s", s)
	}
	tgNeverStored(t, v)
	_, _, v = tgResolve(context.Background(), ann, n1870Stage("listed", "out-ep", true))
	tgNeverStored(t, v)
	// No token to exchange: the call goes out without one, as without the setting.
	seen := r.authn.Seen()
	tgResolve(context.Background(), tgPerson{name: "anna"}, n1870Stage("nobody", "out-ep", true))
	if all := tgAuths(r.out); all[len(all)-1] != "" || r.authn.Seen() != seen {
		t.Error("RED: a caller without a token changed the call")
	}
}

func TestTargetTokenAddress_OneSpelling(t *testing.T) {
	same := [][]string{
		{"http://reports.reporting", "http://reports.reporting:80/", "HTTP://Reports.Reporting.svc", "http://reports.reporting.svc.cluster.local.", "http://reports.reporting.svc.cluster.local:080", "http://reports.reporting.svc"},
		{"https://api.example.com", "https://API.example.com:443", "https://api.example.com./v1/x?y=z"},
		{"http://10.0.0.7:8080", "http://10.0.0.7:8080/base"},
		{"http://[::1]:8080", "http://[0:0:0:0:0:0:0:1]:8080"},
	}
	seen := map[string]string{}
	for _, group := range same {
		want, ok := targetAddress(group[0])
		if other, twice := seen[want]; !ok || twice {
			t.Fatalf("RED: %s is %q (%v), like %s", group[0], want, ok, other)
		}
		seen[want] = group[0]
		for _, x := range group {
			if got, ok := targetAddress(x); !ok || got != want {
				t.Errorf("RED: %s is %q, want %q as for %s", x, got, want, group[0])
			}
		}
	}
	for _, x := range []string{"https://reports.reporting", "http://reports.reporting:8080", "http://reports.other", "http://reports.reporting.svc.example.com", "http://reports", "http://reports.reporting.", "http://reports.reporting.svc.",
		"http://x@10.0.0.8:8080", "http://api.example.com:443"} {
		if got, ok := targetAddress(x); !ok || seen[got] != "" {
			t.Errorf("RED: %s is %q, the address of %q", x, got, seen[got])
		}
	}
	for _, x := range []string{"", "reports.reporting:80", "ftp://reports.reporting", "http://", "http://reports.reporting:0", "http://reports.reporting:70000", "http://a b"} {
		if got, ok := targetAddress(x); ok {
			t.Errorf("RED: %q is taken as the address %q", x, got)
		}
	}
}

func TestTargetTokenSetting_IsCheckedAsAWhole(t *testing.T) {
	parse := func(raw string) (map[string]string, error) {
		return ParseTargetTokens(raw, "http://snowplow.krateo.svc.cluster.local:8081", "snowplow.krateo")
	}
	for _, none := range []string{"", "  ", "[]"} {
		if set, err := parse(none); err != nil || len(set) != 0 {
			t.Errorf("RED: %q is %v (%v)", none, set, err)
		}
	}
	set, err := parse(`[{"address":"http://Reports.reporting.svc:8080/","audience":"reports.reporting"},{"address":"http://10.0.0.7:8080","audience":"reports.reporting"},{"address":"https://wiki.example.com","audience":"https://wiki.example.com/api"}]`)
	if err != nil || len(set) != 3 || set["http://reports.reporting.svc.cluster.local:8080"] != "reports.reporting" || set["https://wiki.example.com:443"] != "https://wiki.example.com/api" {
		t.Errorf("RED: a good setting is %v (%v)", set, err)
	}
	entry := func(address, audience string) string {
		return fmt.Sprintf(`{"address":%q,"audience":%q}`, address, audience)
	}
	good := entry("http://reports.reporting", "reports.reporting")
	for what, raw := range map[string]string{
		"not JSON":                     `reports`,
		"null":                         `null`,
		"a null in the list":           `[null]`,
		"an object":                    good,
		"something after the list":     `[` + good + `] x`,
		"a second list":                `[` + good + `][]`,
		"an unknown field":             `[{"address":"http://reports.reporting","audience":"reports.reporting","name":"x"}]`,
		"no address":                   `[{"audience":"reports.reporting"}]`,
		"no audience":                  `[{"address":"http://reports.reporting"}]`,
		"no scheme":                    `[` + entry("reports.reporting", "reports.reporting") + `]`,
		"another scheme":               `[` + entry("ftp://reports.reporting", "reports.reporting") + `]`,
		"a path":                       `[` + entry("http://reports.reporting/api", "reports.reporting") + `]`,
		"a query":                      `[` + entry("http://reports.reporting?x=y", "reports.reporting") + `]`,
		"a login":                      `[` + entry("http://a:b@reports.reporting", "reports.reporting") + `]`,
		"a fragment":                   `[` + entry("http://reports.reporting#", "reports.reporting") + `]`,
		"a port that is none":          `[` + entry("http://reports.reporting:0", "reports.reporting") + `]`,
		"an audience that is no name":  `[` + entry("http://reports.reporting", "Reports Reporting") + `]`,
		"an address twice":             `[` + good + `,` + entry("HTTP://reports.reporting.svc.cluster.local:80", "wiki.docs") + `]`,
		"snowplow's address":           `[` + entry("http://snowplow.krateo:8081", "reports.reporting") + `]`,
		"snowplow's audience":          `[` + entry("http://reports.reporting", "snowplow.krateo") + `]`,
		"a bad entry behind a good on": `[` + good + `,` + entry("http://wiki.docs/x", "wiki.docs") + `]`,
	} {
		if set, err := parse(raw); err == nil {
			t.Errorf("RED: %s is taken: %v", what, set)
		}
	}
}

// Whatever authn does wrong, nothing is sent: the stage has an error that names nobody and
// nothing, all its items wait once, and the answer can't be stored.
func TestTargetTokenStage_WithoutATokenNothingIsSent(t *testing.T) {
	for _, x := range []struct {
		what, outcome string
		hook          func(http.ResponseWriter, *http.Request) bool
		away          bool
	}{
		{what: "away", outcome: authn.TargetTokenUnavailable, away: true},
		{what: "slow", outcome: authn.TargetTokenTimedOut, hook: func(_ http.ResponseWriter, r *http.Request) bool {
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return true
		}},
		{what: "401", outcome: authn.TargetTokenRefused, hook: tgRefuse(401, "")},
		{what: "403", outcome: authn.TargetTokenRefused, hook: tgRefuse(403, "")},
		{what: "429", outcome: authn.TargetTokenRateLimited, hook: tgRefuse(429, "3600")},
		{what: "503", outcome: authn.TargetTokenUnavailable, hook: tgRefuse(503, "3600")},
	} {
		t.Run(x.what, func(t *testing.T) {
			w := &x1106Writer{}
			prev := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug})))
			t.Cleanup(func() { slog.SetDefault(prev) })
			r := newTgRig(t)
			r.on()
			r.authn.Hook(x.hook)
			if x.away {
				r.front.Close()
			}
			ann, before := r.person("anna", "devs"), authn.TargetTokenExchanges()
			begin, items := time.Now(), 3*iterParallelism(context.Background())
			many := tgMany(items)
			dict, _, v := tgResolve(context.Background(), ann, many, n1870Stage("beside", "other-ep", false))
			if d := time.Since(begin); d >= 2*authn.TargetTokenTimeout {
				t.Errorf("RED: the items waited %s", d)
			}
			if after := authn.TargetTokenExchanges(); after[x.outcome] <= before[x.outcome] {
				t.Errorf("RED: exchanges %v, want more %s than %v", after, x.outcome, before)
			}
			if n := len(r.out.all()); n != 0 {
				t.Errorf("RED: %d calls went out without the target's token", n)
			}
			b, _ := json.Marshal(dict["manyErr"])
			var entries []map[string]any
			if json.Unmarshal(b, &entries) != nil || len(entries) != items {
				t.Errorf("RED: %d of %d items have an error", len(entries), items)
			}
			for _, e := range entries {
				if e["code"] != float64(http.StatusBadGateway) || !strings.Contains(fmt.Sprint(e["message"]), "not sent") {
					t.Errorf("RED: an item's error is %v", e)
				}
			}
			tgNamesNothing(t, "the stage's error", string(b), r, ann)
			if dict["beside"] == nil {
				t.Error("RED: the other stage has no answer")
			}
			tgNeverStored(t, v)
			if n := strings.Count(w.String(), "stage not sent: no token for its target"); n != 1 || !strings.Contains(w.String(), `"outcome":"`+x.outcome+`"`) {
				t.Errorf("RED: %d log lines, want one with the outcome %s", n, x.outcome)
			}
			if s := w.String(); strings.Contains(s, ann.token) || strings.Contains(s, authntest.Own) || strings.Contains(s, tgAudience) {
				t.Error("RED: the log holds a token or the target's name")
			}
			// Without continueOnError it is the resolve's own status.
			strict := n1870Stage("strict", "out-ep", true)
			strict.ContinueOnError = nil
			_, failure, _ := tgResolve(context.Background(), ann, strict)
			if failure == nil || failure.Code != http.StatusBadGateway || !strings.Contains(failure.Message, "not sent: authn") {
				t.Fatalf("RED: the resolve's failure is %+v", failure)
			}
			tgNamesNothing(t, "the resolve's failure", failure.Message, r, ann)
			if n := len(r.out.all()); n != 0 {
				t.Errorf("RED: %d calls went out without the target's token", n)
			}
		})
	}
}

func tgRefuse(code int, retryAfter string) func(http.ResponseWriter, *http.Request) bool {
	return func(w http.ResponseWriter, _ *http.Request) bool {
		if retryAfter != "" {
			w.Header().Set("Retry-After", retryAfter)
		}
		authntest.Refuse(w, code, "anna "+tgAudience)
		return true
	}
}

func tgNamesNothing(t *testing.T, what, text string, r *tgRig, p tgPerson) {
	t.Helper()
	for _, secret := range []string{p.token, authntest.Own, p.name, p.groups[0], tgAudience, "/many", "/strict", "/delegate", "localhost", strings.TrimPrefix(r.front.URL, "http://")} {
		if strings.Contains(text, secret) {
			t.Errorf("RED: %s holds %.12q: %.300s", what, secret, text)
		}
	}
}

// Background work: no exchange, and the stage isn't sent, as without the setting.
func TestTargetTokenStage_WithoutACallerNothingIsAsked(t *testing.T) {
	for way, begin := range n1870Ways() {
		t.Run(way, func(t *testing.T) {
			r := newTgRig(t)
			r.on()
			dict, v := n1870Resolve(begin(new(int)), n1870Stage("back", "out-ep", true))
			n1870NotSent(t, dict, v, "backErr")
			if a, n := r.authn.Seen(), len(r.out.all()); a != 0 || n != 0 {
				t.Errorf("RED: %d exchanges and %d calls for work that has no caller", a, n)
			}
		})
	}
}

// Two people, the same read, at the same moment: each gets the answer to their own token.
// The target holds the first call until the other person's has arrived.
func TestTargetTokenStage_TwoPeopleAtTheSameMoment(t *testing.T) {
	r := newTgRig(t)
	r.on()
	var arrived atomic.Int32
	both := make(chan struct{})
	hold := func() {
		if arrived.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
		case <-time.After(5 * time.Second):
			t.Error("RED: only one person's call has arrived")
		}
	}
	r.hold.Store(&hold)
	var wg sync.WaitGroup
	for _, name := range []string{"anna", "bob"} {
		p := r.person(name, "devs")
		wg.Go(func() {
			dict, _, _ := tgResolve(context.Background(), p, n1870Stage("same", "out-ep", true))
			if s := fmt.Sprint(dict["same"]); s != fmt.Sprint(map[string]any{"who": name}) {
				t.Errorf("RED: %s got %s (%v)", name, s, dict["sameErr"])
			}
		})
	}
	wg.Wait()
	if n := r.authn.Seen(); n != 2 {
		t.Errorf("RED: %d exchanges for two people", n)
	}
}

// The token is asked for at each send, with the person, groups and token of the call. When
// it is renewed while a stage runs, the items after that have the new one.
func TestTargetTokenStage_EachItemAsksAgain(t *testing.T) {
	r := newTgRig(t)
	ann := r.person("anna", "devs", "ops")
	var asked atomic.Int32
	SetTargetTokens(r.audienceSet, func(_ context.Context, c authn.Caller, audience string) (string, error) {
		if c.Token != ann.token || c.Username != "anna" || !slices.Equal(c.Groups, ann.groups) || audience != tgAudience {
			t.Errorf("RED: asked for %q, groups %v, audience %q", c.Username, c.Groups, audience)
		}
		if asked.Add(1) <= 4 {
			return "first", nil
		}
		return "second", nil
	})
	dict, _, _ := tgResolve(context.Background(), ann, tgMany(12))
	got := map[string]int{}
	for _, a := range tgAuths(r.out) {
		got[a]++
	}
	if len(got) != 2 || got["Bearer first"] != 4 || got["Bearer second"] != 8 {
		t.Errorf("RED: the calls by token: %v, want 4 with the first and 8 with the second (%v)", got, dict["manyErr"])
	}
}

// A call with the target's token follows no redirect, not even on the same address. The
// same call with the person's own token does, as ever.
func TestTargetTokenStage_FollowsNoRedirect(t *testing.T) {
	for _, on := range []bool{false, true} {
		for _, code := range []int{302, 307} {
			r := newTgRig(t)
			r.redirect.Store(int32(code))
			if on {
				r.on()
			}
			p, stage := r.person("anna", "devs"), n1870Stage("moved", "out-ep", true)
			stage.ContinueOnError = nil
			dict, failure, _ := tgResolve(context.Background(), p, stage)
			followed := len(r.out.all()) == 2
			if on {
				// As for every redirect that is not followed (#729): 502 for the RESTAction, and
				// the code of the answer under the errorKey.
				says := fmt.Sprintf("upstream answered %d %s, a redirect snowplow does not follow", code, http.StatusText(code))
				b, _ := json.Marshal(dict["movedErr"])
				if s := string(b); followed || !strings.Contains(s, fmt.Sprintf(`"code":%d`, code)) || !strings.Contains(s, says) {
					t.Errorf("RED: a %d was followed (%v), and the stage's error is %s", code, followed, s)
				}
				if failure == nil || failure.Code != http.StatusBadGateway || failure.Message != says {
					t.Errorf("RED: after a %d the RESTAction's failure is %+v", code, failure)
				}
				for _, address := range []string{"/there", "href"} {
					if strings.Contains(string(b)+fmt.Sprintf("%+v", failure), address) {
						t.Errorf("RED: the error of a %d says where to: %s, %+v", code, b, failure)
					}
				}
				tgNamesNothing(t, "the stage's error", string(b), r, p)
			}
			if !on && !followed {
				t.Errorf("RED: without the setting a %d on the same address must be followed as before: %v", code, dict["movedErr"])
			}
		}
	}
}

// tgLog sends the log to the returned writer, at DEBUG.
func tgLog(t *testing.T) *x1106Writer {
	t.Helper()
	w, prev := &x1106Writer{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return w
}

// With DEBUG on, no token is in the log after an exchange and a call that went well.
func TestTargetTokenStage_NoTokenIsLogged(t *testing.T) {
	w := tgLog(t)
	r := newTgRig(t)
	r.on()
	ann := r.person("anna", "devs")
	if dict, _, _ := tgResolve(context.Background(), ann, n1870Stage("good", "out-ep", true)); dict["good"] == nil {
		t.Fatalf("RED: the stage has no answer: %v", dict["goodErr"])
	}
	issued := r.authn.Issued()
	if len(issued) != 1 || w.String() == "" {
		t.Fatalf("RED: %d tokens issued, %d bytes logged", len(issued), len(w.String()))
	}
	for what, token := range map[string]string{"the person's": ann.token, "the target's": strings.TrimPrefix(tgAuths(r.out)[0], "Bearer "), "snowplow's": authntest.Own} {
		if token == "" || strings.Contains(w.String(), token) {
			t.Errorf("RED: %s token is in the log", what)
		}
	}
}

// An endpoint with the target's address and a proxy-url: nothing goes to authn, to the
// proxy or to the target. Without the setting the call goes through the proxy as before.
func TestTargetTokenStage_NothingGoesToAProxy(t *testing.T) {
	r := newTgRig(t)
	ann := r.person("anna", "devs")
	tgResolve(context.Background(), ann, n1870Stage("proxied", "proxied-ep", true))
	if a := tgAuths(r.proxy); len(a) != 1 || a[0] != "Bearer "+ann.token {
		t.Fatalf("RED: without the setting the proxy got %d calls, want the one of before", len(a))
	}
	r.on()
	w := tgLog(t)
	dict, _, v := tgResolve(context.Background(), ann, n1870Stage("proxied", "proxied-ep", true))
	if p, o, a := len(r.proxy.all())-1, len(r.out.all()), r.authn.Seen(); p != 0 || o != 0 || a != 0 {
		t.Errorf("RED: %d calls to the proxy, %d to the target, %d to authn", p, o, a)
	}
	b, _ := json.Marshal(dict["proxiedErr"])
	if s := string(b); !strings.Contains(s, "502") || !strings.Contains(s, "not sent") || !strings.Contains(s, "proxy") {
		t.Errorf("RED: the stage's error is %s", s)
	}
	tgNamesNothing(t, "the stage's error", string(b), r, ann)
	tgNeverStored(t, v)
	if !strings.Contains(w.String(), `"outcome":"proxy"`) {
		t.Error("RED: the log does not say why the stage was not sent")
	}
}

// While the setting names a target, each call that carries the person's own token to
// another server is counted, and the first of a stage is logged with the names of the
// RESTAction and the stage alone.
func TestTargetTokenStage_CallsWithThePersonsOwnTokenAreCounted(t *testing.T) {
	const line = "calls of a stage carry the caller's own token"
	forget := func() {
		callerTokenStages.mu.Lock()
		defer callerTokenStages.mu.Unlock()
		clear(callerTokenStages.held)
	}
	forget()
	t.Cleanup(forget)
	t.Cleanup(func() { SetSelfHost("") })
	w := tgLog(t)
	r := newTgRig(t)
	ann := r.person("anna", "devs")
	many := func() *templates.API {
		s := tgMany(3)
		s.EndpointRef = &templates.Reference{Name: "other-ep", Namespace: x1106NS}
		return s
	}
	for _, x := range []struct {
		what         string
		before       func()
		p            tgPerson
		stages       []*templates.API
		calls, lines int
	}{
		{"without the setting", func() {}, ann, []*templates.API{many()}, 0, 0},
		{"to the target", r.on, ann, []*templates.API{n1870Stage("listed", "out-ep", true)}, 0, 0},
		{"without exportJwt", func() {}, ann, []*templates.API{n1870Stage("plain", "other-ep", false)}, 0, 0},
		{"a person without a token", func() {}, tgPerson{name: "anna"}, []*templates.API{n1870Stage("none", "other-ep", true)}, 0, 0},
		{"three items", func() {}, ann, []*templates.API{many(), n1870Stage("one", "other-ep", true)}, 4, 2},
		{"again, by somebody else", func() {}, r.person("bob", "ops"), []*templates.API{many(), n1870Stage("one", "other-ep", true)}, 4, 0},
		{"to snowplow itself", func() { SetSelfHost(x1106OtherURL(r.other.srv)) }, ann, []*templates.API{n1870Stage("self", "other-ep", true)}, 0, 0},
	} {
		x.before()
		calls, lines := CallerTokenCalls(), strings.Count(w.String(), line)
		tgResolve(context.Background(), x.p, x.stages...)
		if n := CallerTokenCalls() - calls; n != uint64(x.calls) {
			t.Errorf("RED: %s: %d calls counted, want %d", x.what, n, x.calls)
		}
		if n := strings.Count(w.String(), line) - lines; n != x.lines {
			t.Errorf("RED: %s: %d lines, want %d", x.what, n, x.lines)
		}
	}
	for _, l := range strings.Split(w.String(), "\n") {
		if !strings.Contains(l, line) {
			continue
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(l), &got); err != nil {
			t.Fatal(err)
		}
		delete(got, "time")
		delete(got, "traceId") // on every line of a request
		if len(got) != 5 || got["level"] != "WARN" || got["restaction_namespace"] != x1106NS || got["restaction_name"] != "target-actions" || (got["name"] != "many" && got["name"] != "one") {
			t.Errorf("RED: the line says %v", got)
		}
	}
}

// A write that got no token has one record, like every write that is not sent; one that
// was sent has the record of its answer; a read has none.
func TestTargetTokenStage_AWriteWithoutATokenIsRecorded(t *testing.T) {
	r := newTgRig(t)
	r.on()
	p := r.person("anna", "devs")
	resolve := func(stages ...*templates.API) []map[string]string {
		rec := audittest.NewRecorder(t)
		snowplowaudit.SetDefault(snowplowaudit.New(rec.Logger(snowplowaudit.Scope)))
		defer snowplowaudit.SetDefault(nil)
		tgResolve(context.Background(), p, stages...)
		var out []map[string]string
		for _, l := range rec.Records() {
			m := attrs22(l)
			m["body"] = l.Body().AsString()
			out = append(out, m)
		}
		return out
	}
	write := func(s *templates.API) *templates.API {
		s.Verb = ptr.To(http.MethodPost)
		return s
	}
	if got := resolve(write(n1870Stage("sent", "out-ep", true))); len(got) != 1 || got[0][krateoaudit.KeyOutcome] != krateoaudit.OutcomeSuccess {
		t.Errorf("RED: the records of a write that was sent: %v", got)
	}
	r.authn.Hook(tgRefuse(403, ""))
	p = r.person("bob", "devs") // no token is held for him
	host := strings.TrimPrefix(x1106OtherURL(r.out.srv), "http://")
	for what, x := range map[string]struct {
		stage *templates.API
		body  string
	}{
		"one call":    {write(n1870Stage("one", "out-ep", true)), snowplowaudit.MessageNoTargetToken},
		"three calls": {write(tgMany(3)), snowplowaudit.MessageNoTargetToken + " (3 items)"},
		"a proxy":     {write(n1870Stage("proxied", "proxied-ep", true)), snowplowaudit.MessageNoTargetToken},
	} {
		got := resolve(x.stage)
		if len(got) != 1 {
			t.Errorf("RED: %s: %d records, want 1", what, len(got))
			continue
		}
		g := got[0]
		if _, code := g[krateoaudit.KeyHTTPStatusCode]; code || g["body"] != x.body || g[krateoaudit.KeyOutcome] != krateoaudit.OutcomeFailure ||
			g[krateoaudit.KeyRESTActionStage] != x.stage.Name || g[krateoaudit.KeyServerAddress] != host || g[krateoaudit.KeyHTTPMethod] != http.MethodPost {
			t.Errorf("RED: %s: the record is %v", what, g)
		}
	}
	if got := resolve(n1870Stage("read", "out-ep", true)); len(got) != 0 {
		t.Errorf("RED: a read that was not sent has %d records", len(got))
	}
}
