package api

// refresh_not_asked_test.go: which calls the refresher leaves out (refresh_not_asked.go),
// where the stage stands, and who still asks. The real Resolve, dialling two recording
// servers through named endpointRefs: "self-ep" is snowplow itself, "out-ep" another host.
// A failure of the rule starts with "RED:".

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/loopbacktoken"
)

// naRefresher is the refresher's context, with a token for snowplow's calls to itself, so
// that the stages around the one that is left out can be seen to run.
func naRefresher() context.Context {
	return loopbacktoken.WithSource(cache.WithBackgroundResolveOrigin(context.Background(), cache.BackgroundOriginRefresher),
		func(context.Context) (string, error) { return n1870Own, nil })
}

func naAfter(s *templates.API, dep, iterator string) *templates.API {
	s.DependsOn = &templates.Dependency{Name: dep}
	if iterator != "" {
		s.DependsOn.Iterator = ptr.To(iterator)
	}
	return s
}

func naLeftOut(t *testing.T, dict map[string]any, v cache.PutVerdict) {
	t.Helper()
	b, _ := json.Marshal(dict["feedErr"])
	if !strings.Contains(string(b), "not asked") {
		t.Errorf("RED: the call that was left out must say so under its errorKey, got %s", b)
	}
	if v.Store() || !v.Permanent() || v.Reason() != cache.PutReasonExternal {
		t.Errorf("RED: want an answer that is never stored, because it is external; got store=%v permanent=%v reason=%q",
			v.Store(), v.Permanent(), v.Reason())
	}
}

func TestRefreshNotAsked_WhereverTheStageStands(t *testing.T) {
	feed := func() *templates.API { return n1870Stage("feed", "out-ep", false) }
	hop := func(name string) *templates.API { return n1870Stage(name, "self-ep", false) }
	for _, c := range []struct {
		name   string
		stages []*templates.API
		run    []string // the other stages that must run
		not    []string // and those that have nothing to do without the answer
	}{
		{"alone", []*templates.API{feed()}, nil, nil},
		{"first", []*templates.API{feed(), naAfter(hop("b"), "feed", "")}, []string{"b"}, nil},
		{"middle", []*templates.API{hop("a"), naAfter(feed(), "a", ""), naAfter(hop("b"), "feed", "")}, []string{"a", "b"}, nil},
		{"last", []*templates.API{hop("a"), naAfter(feed(), "a", "")}, []string{"a"}, nil},
		{"several items", []*templates.API{hop("a"), naAfter(feed(), "a", "[1, 2, 3]"), naAfter(hop("b"), "feed", "")}, []string{"a", "b"}, nil},
		{"a loop over its answer", []*templates.API{feed(), naAfter(hop("b"), "feed", "[.feed | values]")}, nil, []string{"b"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			self, out := n1870Setup(t)
			dict, v := n1870Resolve(naRefresher(), c.stages...)
			if n := len(out.got("/feed")); n != 0 {
				t.Fatalf("RED: the refresher sent %d request(s) to another host", n)
			}
			naLeftOut(t, dict, v)
			for _, s := range c.run {
				if n := len(self.got("/" + s)); n != 1 {
					t.Errorf("RED: stage %s ran %d time(s), want once", s, n)
				}
			}
			for _, s := range c.not {
				if n := len(self.got("/" + s)); n != 0 {
					t.Errorf("RED: stage %s ran %d time(s) over an answer that is not there", s, n)
				}
			}
		})
	}
}

// A stage that plans no call leaves nothing out (that the whole answer is then stored:
// dispatchers/refresh_not_asked_test.go).
func TestRefreshNotAsked_NothingPlannedIsNothingLeftOut(t *testing.T) {
	self, out := n1870Setup(t)
	dict, _ := n1870Resolve(naRefresher(), n1870Stage("a", "self-ep", false),
		naAfter(n1870Stage("feed", "out-ep", false), "a", "[]"))
	if len(self.got("/a")) != 1 || len(out.got("/feed")) != 0 {
		t.Fatal("SETUP: the first stage must run and the second must plan no call")
	}
	if dict["feedErr"] != nil {
		t.Fatalf("RED: nothing was left out, and it says so: %v", dict["feedErr"])
	}
}

// Everybody else asks as before.
func TestRefreshNotAsked_OnlyByTheRefresher(t *testing.T) {
	for name, ctx := range map[string]context.Context{
		"a person":             context.Background(),
		"the seed":             cache.WithBackgroundResolveOrigin(context.Background(), cache.BackgroundOriginCohortSeed),
		"the engine":           cache.WithBackgroundResolveOrigin(context.Background(), cache.BackgroundOriginPrewarmEngineBoot),
		"the warm-up's walk":   cache.WithPrewarmPath(context.Background()),
		"work without a name":  cache.WithBackgroundResolve(context.Background()),
		"a call by background": cache.WithBackgroundHop(context.Background()),
	} {
		t.Run(name, func(t *testing.T) {
			_, out := n1870Setup(t)
			dict, _ := n1870Resolve(ctx, n1870Stage("feed", "out-ep", false))
			if n := len(out.got("/feed")); n != 1 || dict["feedErr"] != nil {
				t.Fatalf("RED: %s must ask once, asked %d time(s): %v", name, n, dict["feedErr"])
			}
		})
	}
}

// A stage that forwards the caller's token keeps the rule of #1870 in a refresh too.
func TestRefreshNotAsked_AStageThatNeedsACallerKeepsItsOwnRule(t *testing.T) {
	_, out := n1870Setup(t)
	dict, v := n1870Resolve(naRefresher(), n1870Stage("fwd", "out-ep", true))
	if len(out.got("/fwd")) != 0 {
		t.Fatal("RED: sent without a caller")
	}
	n1870NotSent(t, dict, v, "fwdErr")
}
