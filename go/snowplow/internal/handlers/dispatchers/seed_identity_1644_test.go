package dispatchers

// seed_identity_1644_test.go — #1644: the seed derives a request's identity for
// the key fold and the template exactly as the /call path does.
//
//   - the seeded cell's CONTENT equals what a /call resolves for the same
//     identity (not just its key): the resolve stub reads the identity through
//     widgets.DeclaredIdentity and xcontext.UserInfo, the two readers the real
//     widgets.Resolve uses, and renders what it saw into the widget;
//   - the seed's UserInfo is the credential's own groups, with no
//     system:authenticated (that group lives in the RBAC evaluation only —
//     rbac.EvaluationGroups, tested in internal/rbac/evaltest);
//   - a group-only class skips a username-folding widget, counted, and stores
//     nothing.
//
// The key parity of identityContext:[groups] and the inline-GET parent is
// TestLearnedSeedKeyEqualsDispatchKey (learned_seed_key_parity_test.go).

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	corev1 "k8s.io/api/core/v1"
)

// i1644Render is the resolve stub: it renders what the identity readers see.
func i1644Render(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
	seen := map[string]any{}
	if o.In != nil {
		if id := widgets.DeclaredIdentity(ctx, o.In.Object); id != nil {
			seen["declared"] = id
		}
	}
	if ui, err := xcontext.UserInfo(ctx); err == nil {
		seen["groups"] = append([]string{}, ui.Groups...)
	}
	return h1WidgetUnstructured(map[string]any{"seen": seen}), nil
}

// i1644Seen reads the rendered identity out of a stored cell body.
func i1644Seen(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		t.Fatalf("cell body is not JSON: %v", err)
	}
	spec, _ := obj["spec"].(map[string]any)
	seen, ok := spec["seen"].(map[string]any)
	if !ok {
		t.Fatalf("cell body carries no rendered identity: %s", raw)
	}
	return seen
}

// i1644Seed runs the learned-class seed for one fresh identity over the shapes,
// with the rendering stub, and returns the seeded cells' bodies by widget name.
func i1644Seed(t *testing.T, id lskIdentity, shapes []lskShape) map[string][]byte {
	t.Helper()
	t.Setenv("WIDGET_CONTENT_L1_ENABLED", "false")
	opts := l262Opts{secrets: []*corev1.Secret{
		l262ClientconfigSecret(t, id.user+"-clientconfig", id.user, id.groups, time.Now().Add(-time.Minute), "1"),
	}}
	if id.ownBinding {
		opts.extraUsers = []string{id.user}
	}
	env := l262Setup(t, opts)
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, 1)
	prev := widgetsResolveFn
	widgetsResolveFn = i1644Render
	t.Cleanup(func() { widgetsResolveFn = prev })

	navHarv := newNavWidgetHarvester()
	raHarv := newContentPrewarmHarvester()
	for _, s := range shapes {
		w := s.cr()
		navHarv.harvestNavWidget(w, h1WidgetGVR, prewarmPaginationFor(context.Background(), s.path))
		raHarv.harvestApiRef(w)
	}
	env.deps = rePrewarmDeps{harvester: raHarv, navHarv: navHarv, authnNS: l262AuthnNS}
	if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
		t.Fatalf("rePrewarmLearnedClasses: %v", err)
	}
	out := map[string][]byte{}
	store := cache.ResolvedCache()
	for name, cells := range lskCells(t, "widgets") {
		if len(cells) != 1 {
			t.Fatalf("%s: %d seeded cells, want 1", name, len(cells))
		}
		e, ok := store.GetNoTouch(cells[0].key)
		if !ok {
			t.Fatalf("%s: seeded cell vanished", name)
		}
		out[name] = e.RawJSON
	}
	return out
}

func i1644Shapes() []lskShape {
	var out []lskShape
	for _, s := range lskShapes() {
		switch s.name {
		case "plain-apiref", "identity-groups", "identity-username", "inline-get-parent":
			out = append(out, s)
		}
	}
	return out
}

func TestSeededCellContentEqualsCallContent1644(t *testing.T) {
	groups := []string{l262Group}
	for _, id := range []lskIdentity{
		{name: "own-binding", user: "fresh-bob", groups: groups, ownBinding: true},
		{name: "group-only", user: "fresh-alice", groups: groups},
	} {
		id := id
		t.Run(id.name, func(t *testing.T) {
			shapes := i1644Shapes()
			seeded := i1644Seed(t, id, shapes)
			reqCtx := l262CustomerCtx(id.user, id.groups)
			for _, s := range shapes {
				raw, ok := seeded[s.name]
				if !ok {
					// Only the username-folding widgets of a group-only class may be
					// absent (TestGroupOnlySeedSkipsUsernameFoldingWidget1644).
					if id.name == "group-only" && (s.name == "identity-username" || s.name == "inline-get-parent") {
						continue
					}
					t.Errorf("%s: not seeded", s.name)
					continue
				}
				w, err := i1644Render(reqCtx, widgets.ResolveOptions{In: s.cr()})
				if err != nil {
					t.Fatal(err)
				}
				want := w.Object["spec"].(map[string]any)["seen"]
				wantJSON, _ := json.Marshal(want)
				var wantNorm any
				_ = json.Unmarshal(wantJSON, &wantNorm)
				if got := i1644Seen(t, raw); !reflect.DeepEqual(any(got), wantNorm) {
					t.Errorf("%s: seeded content differs from the /call-resolved content for the same identity:\n seeded %v\n call   %v",
						s.name, got, wantNorm)
				}
			}
		})
	}
}

func TestGroupOnlySeedSkipsUsernameFoldingWidget1644(t *testing.T) {
	before := func() uint64 { return backgroundResolveSkipped[bgSkipSiteWidgetSeed][bgSkipReasonNeedsUsername].Load() }
	b := before()
	seeded := i1644Seed(t, lskIdentity{name: "group-only", user: "fresh-alice", groups: []string{l262Group}}, i1644Shapes())
	for _, n := range []string{"identity-username", "inline-get-parent"} {
		if _, ok := seeded[n]; ok {
			t.Errorf("%s folds the username but a cell was stored for the group-only class", n)
		}
	}
	for _, n := range []string{"plain-apiref", "identity-groups"} {
		if _, ok := seeded[n]; !ok {
			t.Errorf("%s does not fold a username and must still be seeded", n)
		}
	}
	if d := before() - b; d < 2 {
		t.Errorf("needs_username counted %d skips, want at least 2 (identity-username, inline-get-parent)", d)
	}
}

// The seed's UserInfo is the credential's own identity: no system: group, a
// copy that never aliases the cohort's slice.
func TestSeedUserInfoIsTheCredentialsOwnIdentity1644(t *testing.T) {
	cohortGroups := []string{"devs", "ops"}
	ui := seedUserInfo("", cohortGroups)
	if !reflect.DeepEqual(ui, jwtutil.UserInfo{Groups: []string{"devs", "ops"}}) {
		t.Fatalf("seed UserInfo = %+v", ui)
	}
	ui.Groups[0] = "mutated"
	if cohortGroups[0] != "devs" {
		t.Fatalf("seed UserInfo aliases the cohort's groups")
	}
	cohort := seedTarget{Username: "", Groups: cohortGroups}
	ctx := withCohortSeedContext(context.Background(), cohort, endpoints.Endpoint{}, nil)
	got, err := xcontext.UserInfo(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range got.Groups {
		if g == "system:authenticated" || g == "system:unauthenticated" {
			t.Fatalf("seed UserInfo carries %q: the identity a widget folds must be the credential's own", g)
		}
	}
}

// The RBAC side of the same seed context: a group representative's evaluation
// holds system:authenticated (what #424 gave it through UserInfo), a seed with
// a username evaluates its own groups (the matcher adds the implicit group), and
// neither changes the identity a widget folds.
func TestSeedContextEvaluatesAsAnAuthenticatedMember1644(t *testing.T) {
	eval := func(c seedTarget) []string {
		ctx := withCohortSeedContext(context.Background(), c, endpoints.Endpoint{}, nil)
		ui, err := xcontext.UserInfo(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return rbac.EvaluationGroups(ctx, ui.Username, ui.Groups)
	}
	if got := eval(seedTarget{Groups: []string{"devs"}}); !reflect.DeepEqual(got, []string{"devs", "system:authenticated"}) {
		t.Errorf("group representative evaluates with %q, want its groups + system:authenticated", got)
	}
	if got := eval(seedTarget{Username: "u", Groups: []string{"devs"}}); !reflect.DeepEqual(got, []string{"devs"}) {
		t.Errorf("a seed with a username evaluates with %q, want its own groups (the matcher adds the implicit group)", got)
	}
	if got := eval(seedTarget{Groups: []string{"system:unauthenticated"}}); !reflect.DeepEqual(got, []string{"system:unauthenticated"}) {
		t.Errorf("a representative presenting system:unauthenticated evaluates with %q", got)
	}
}
