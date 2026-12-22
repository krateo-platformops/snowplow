package dispatchers

// seed_live_widgets_859_test.go — #859: every seed path resolves a widget from
// the live informer at the moment it resolves, never from a copy the walk took.
//
//   - TestS859_EditedWidgetIsResolvedWithTheNewSpec_ByEachNonWalkingPath: a
//     widget harvested with apiRef A is edited to B (new resourceVersion) and NO
//     walk runs; the cohort/class seed (#262), the reseed engine (#258), the
//     #258 rbac-shift handler and the boot resume pass each resolve B. Before
//     #859 each resolved A (the harvested copy) for up to one keep-warm
//     interval and Put the result under the live key.
//   - TestS859_AnApiRefMoveStopsSeedingTheOldRESTAction: the RESTAction targets
//     come from the live widgets' current spec.apiRef, not from the harvester's
//     add-only union, so the address an edit moved away from stops being seeded.
//   - TestS859_ADeletedWidgetIsForgotten / TestS859_NoServableInformerDeclinesTheUnit:
//     a live NotFound forgets the coordinate through forgetCoordinate; a GVR with
//     no servable informer declines the unit, keeps the coordinate and never
//     reaches the apiserver.
//   - TestS859_SeedKeyEqualsServeKeyForTheLiveSpec: an edit that changes a key
//     input (inline apiRef extras) between the walk and the seed moves the seed
//     key with it, and the seeded cell is the one the serve path derives.

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	s859RA_A = "s859-ra-a"
	s859RA_B = "s859-ra-b"
	s859Name = "s859-w"
)

func s859Widget(rv, apiRef string, extras map[string]any) *unstructured.Unstructured {
	ref := map[string]any{"name": apiRef, "namespace": h1NS}
	if extras != nil {
		ref["extras"] = extras
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version,
		"kind":       "Panel",
		"metadata": map[string]any{"name": s859Name, "namespace": h1NS,
			"uid": "uid-s859-w", "resourceVersion": rv},
		"spec": map[string]any{"apiRef": ref},
	}}
}

// s859Recorder records the apiRef each resolve of the s859 widget used, and the
// RESTActions the engine seeded.
type s859Recorder struct {
	mu   sync.Mutex
	ras  []string // apiRef names the s859 widget was resolved with
	seed []string // RESTAction names seedOneRestaction was asked for
}

func (r *s859Recorder) widgetResolves() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.ras...)
}

func (r *s859Recorder) restactions() map[string]bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := map[string]bool{}
	for _, n := range r.seed {
		out[n] = true
	}
	return out
}

func (r *s859Recorder) reset() {
	r.mu.Lock()
	r.ras, r.seed = nil, nil
	r.mu.Unlock()
}

// s859Env is the #262 learned-class harness (a real watcher, a real learned
// class for erin) with the s859 widget harvested at spec A and the resolve
// seams recording what they were handed.
func s859Env(t *testing.T) (*l262Env, *s859Recorder) {
	t.Helper()
	env := l262Setup(t, l262Opts{secrets: []*corev1.Secret{
		l262ClientconfigSecret(t, "erin-clientconfig", "erin", []string{l262Group}, time.Now().Add(-time.Hour), "1"),
	}})
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, 1)

	rec := &s859Recorder{}
	inner := widgetsResolveFn
	widgetsResolveFn = func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		name, ref := "", ""
		if o.In != nil {
			name = o.In.GetName()
			if r, err := widgets.GetApiRef(o.In.Object); err == nil {
				ref = r.Name
			}
		}
		if name == s859Name {
			rec.mu.Lock()
			rec.ras = append(rec.ras, ref)
			rec.mu.Unlock()
		}
		if _, err := inner(ctx, o); err != nil {
			return nil, err
		}
		return h1WidgetUnstructured(map[string]any{"resolvedFrom": ref}), nil
	}
	t.Cleanup(func() { widgetsResolveFn = inner })

	innerRA := seedOneRestactionFn
	seedOneRestactionFn = func(ctx context.Context, ref templatesv1.ObjectReference, pg prewarmPagination, authnNS string, mode seedScopeMode) error {
		rec.mu.Lock()
		rec.seed = append(rec.seed, ref.Name)
		rec.mu.Unlock()
		return innerRA(ctx, ref, pg, authnNS, mode)
	}
	t.Cleanup(func() { seedOneRestactionFn = innerRA })

	// The walk harvested the widget at spec A (and its apiRef, as walk() does).
	a := s859Widget("1", s859RA_A, nil)
	harvestLive(env.deps.navHarv, a, h1WidgetGVR, unpaginatedPrewarm)
	env.deps.harvester.harvestApiRef(a)
	t.Cleanup(func() { deleteLive(h1WidgetGVR, h1NS, s859Name) })
	return env, rec
}

// s859BindingTargets makes the per-binding target source answer one target (the
// group erin belongs to) for every GVR, as the index the boot pass rebuilds
// does on a cluster with a binding; the hermetic index is empty after the
// pass's own rebuild.
func s859BindingTargets(t *testing.T) {
	t.Helper()
	orig := enumeratePrewarmTargetsForGVRFn
	enumeratePrewarmTargetsForGVRFn = func(gvr schema.GroupVersionResource, verb string) []cache.PrewarmTarget {
		return []cache.PrewarmTarget{{
			BindingUID: "C:uid-l262-devs",
			Subject:    cache.SubjectIdentity{Groups: []string{l262Group}},
			GVR:        gvr, Verb: verb, CollapsedBindings: 1, Population: 1,
		}}
	}
	t.Cleanup(func() { enumeratePrewarmTargetsForGVRFn = orig })
}

func s859Edit(rv, apiRef string) { putLive(h1WidgetGVR, s859Widget(rv, apiRef, nil)) }

func s859RequireOnlyB(t *testing.T, rec *s859Recorder, path string) {
	t.Helper()
	got := rec.widgetResolves()
	if len(got) == 0 {
		t.Fatalf("%s: NON-VACUITY: the path resolved the widget zero times", path)
	}
	for _, r := range got {
		if r != s859RA_B {
			t.Fatalf("#859 RED: the %s path resolved the widget with apiRef %q, the spec it was harvested with; "+
				"the CR was edited to %q and no walk ran (resolved: %v)", path, r, s859RA_B, got)
		}
	}
}

func TestS859_EditedWidgetIsResolvedWithTheNewSpec_ByEachNonWalkingPath(t *testing.T) {
	t.Run("learned-class-seed", func(t *testing.T) {
		env, rec := s859Env(t)
		s859Edit("2", s859RA_B)
		if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
			t.Fatal(err)
		}
		s859RequireOnlyB(t, rec, "learned/cohort class seed (#262)")
	})

	t.Run("reseed-engine", func(t *testing.T) {
		env, rec := s859Env(t)
		s859Edit("2", s859RA_B)
		var e navWidgetEntry
		for _, c := range env.deps.navHarv.snapshot() {
			if c.Name == s859Name {
				e = c
			}
		}
		reqs := []reseedRequest{{
			identity: seedTarget{Username: "erin", Groups: []string{l262Group}},
			isWidget: true, widget: e,
		}}
		if re := reseedTargets(context.Background(), env.deps, reqs); len(re) != 0 {
			t.Fatalf("reseed left %d to re-enqueue", len(re))
		}
		s859RequireOnlyB(t, rec, "reseed engine (#258)")
	})

	t.Run("rbac-shift", func(t *testing.T) {
		env, rec := s859Env(t)
		s859Edit("2", s859RA_B)
		var rs cache.RotatedSubjectSet
		// The registry dedups by code pointer and is process-global: without a
		// reset, a repeat run (-count>1) skips this registration and the stale
		// closure writes the FIRST run's rs, leaving this one empty.
		cache.ResetRBACShiftHooksForTest()
		t.Cleanup(cache.ResetRBACShiftHooksForTest)
		cache.RegisterRBACShiftHook(func(r cache.RotatedSubjectSet) { rs = r })
		cache.NotifyRBACShiftForTest([]cache.RotatedSubject{{Kind: "Group", Name: l262Group}})
		if err := rePrewarmRBACShift(context.Background(), env.deps, rs); err != nil {
			t.Fatal(err)
		}
		s859RequireOnlyB(t, rec, "rbac-shift reseed (#258)")
	})

	t.Run("boot-resume", func(t *testing.T) {
		env, rec := s859Env(t)
		s859Edit("2", s859RA_B)
		deps := env.deps
		deps.rw = env.rw
		s859BindingTargets(t)
		deps.lister = func(context.Context) ([]navigationRoot, error) {
			t.Fatal("the boot RESUME pass walked: the test is not exercising the non-walking path")
			return nil, nil
		}
		ctx := cache.WithBootResumeAttempt(context.Background(), 1)
		if err := rePrewarmBootScoped(ctx, deps, seedModeBoot); err != nil {
			t.Fatal(err)
		}
		s859RequireOnlyB(t, rec, "boot resume")
	})
}

func TestS859_AnApiRefMoveStopsSeedingTheOldRESTAction(t *testing.T) {
	env, rec := s859Env(t)
	s859Edit("2", s859RA_B)

	// The add-only union still holds the old address: that is what the engine
	// used to seed from.
	held := map[string]bool{}
	for _, r := range env.deps.harvester.snapshot() {
		held[r.Name] = true
	}
	if !held[s859RA_A] {
		t.Fatal("PRECONDITION: the harvest union holds the old apiRef")
	}

	refs := map[string]bool{}
	for _, r := range liveRestActionRefs(context.Background(), env.deps.navHarv) {
		refs[r.Name] = true
	}
	if refs[s859RA_A] || !refs[s859RA_B] {
		t.Fatalf("#859 RED: the RESTAction targets are %v; want the live apiRef %q and not the moved-from %q",
			refs, s859RA_B, s859RA_A)
	}

	// And through a real engine pass: the old RESTAction is never asked for.
	deps := env.deps
	deps.rw = env.rw
	s859BindingTargets(t)
	deps.lister = func(context.Context) ([]navigationRoot, error) {
		t.Fatal("walked")
		return nil, nil
	}
	rec.reset()
	if err := rePrewarmBootScoped(cache.WithBootResumeAttempt(context.Background(), 1), deps, seedModeBoot); err != nil {
		t.Fatal(err)
	}
	seeded := rec.restactions()
	if seeded[s859RA_A] {
		t.Fatalf("#859 RED: the engine seeded the RESTAction the widget no longer references (%v)", seeded)
	}
	if !seeded[s859RA_B] {
		t.Fatalf("NON-VACUITY: the engine did not seed the live apiRef %q (%v)", s859RA_B, seeded)
	}
}

func TestS859_ADeletedWidgetIsForgotten(t *testing.T) {
	env, rec := s859Env(t)
	gone := func() uint64 { return seedWidgetLiveGoneTotal.Load() }
	forgotten := harvestForgottenNavTotal.Load()
	before := gone()

	deleteLive(h1WidgetGVR, h1NS, s859Name)
	if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.widgetResolves()); n != 0 {
		t.Fatalf("a deleted widget was resolved %d time(s)", n)
	}
	for _, e := range env.deps.navHarv.snapshot() {
		if e.Name == s859Name {
			t.Fatal("#859 RED: the harvester still holds a coordinate whose widget the informer no longer has")
		}
	}
	if gone() == before {
		t.Fatal("the live NotFound was not counted")
	}
	if harvestForgottenNavTotal.Load() == forgotten {
		t.Fatal("the coordinate was not removed through forgetCoordinate (its own counter did not move)")
	}
}

func TestS859_NoServableInformerDeclinesTheUnit(t *testing.T) {
	env, rec := s859Env(t)
	orig := liveWidgetReadFn
	liveWidgetReadFn = func(gvr schema.GroupVersionResource, ns, name string) (*unstructured.Unstructured, cache.ObjectPresence) {
		if name == s859Name {
			return nil, cache.ObjectUnknown
		}
		return orig(gvr, ns, name)
	}
	t.Cleanup(func() { liveWidgetReadFn = orig })
	unknown := seedWidgetLiveUnknownTotal.Load()

	if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
		t.Fatal(err)
	}
	if n := len(rec.widgetResolves()); n != 0 {
		t.Fatalf("a widget with no servable informer was resolved %d time(s)", n)
	}
	kept := false
	for _, e := range env.deps.navHarv.snapshot() {
		kept = kept || e.Name == s859Name
	}
	if !kept {
		t.Fatal("an UNKNOWN verdict forgot the coordinate: only an authoritative absence may")
	}
	if seedWidgetLiveUnknownTotal.Load() == unknown {
		t.Fatal("the declined unit was not counted")
	}
}

// TestS859_SeedKeyEqualsServeKeyForTheLiveSpec — an edit changes a key input
// (the inline apiRef extras fold into the key) between the walk and the seed.
// The seed derives its key from the LIVE spec, so the cell it Puts is the one
// the serve path derives for that spec, and it is not the cell the harvested
// spec would have keyed.
func TestS859_SeedKeyEqualsServeKeyForTheLiveSpec(t *testing.T) {
	cache.CompleteRBACSnapshotForTest(t)
	env, _ := s859Env(t)
	_ = env
	edited := s859Widget("2", s859RA_A, map[string]any{"variant": "edited"})
	putLive(h1WidgetGVR, edited)

	erinCtx := l262CustomerCtx("erin", []string{l262Group})
	serveKey, handle, _ := dispatchCacheLookupKey(erinCtx, "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, s859Name, -1, -1, effectiveKeyExtras(erinCtx, edited.Object, nil))
	oldKey, _, _ := dispatchCacheLookupKey(erinCtx, "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, s859Name, -1, -1,
		effectiveKeyExtras(erinCtx, s859Widget("1", s859RA_A, nil).Object, nil))
	if serveKey == oldKey {
		t.Fatal("PRECONDITION: the edit must move the key (inline extras are a key input)")
	}

	// Seed as erin's group representative would, with no walk in between.
	var entry navWidgetEntry
	for _, c := range env.deps.navHarv.snapshot() {
		if c.Name == s859Name {
			entry = c
		}
	}
	seedCtx := withCohortSeedContext(context.Background(),
		seedTarget{Username: "erin", Groups: []string{l262Group}}, endpoints.Endpoint{}, nil)
	seedKey, _, _ := dispatchCacheLookupKey(seedCtx, "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version,
		h1WidgetGVR.Resource, h1NS, s859Name, -1, -1, effectiveKeyExtras(seedCtx, liveObj(entry).Object, nil))
	if err := seedOneWidget(seedCtx, entry, l262AuthnNS, seedModeBoot); err != nil {
		t.Fatal(err)
	}
	if e, ok := handle.GetNoTouch(serveKey); !ok || !strings.Contains(string(e.RawJSON), s859RA_A) {
		t.Fatalf("#859 RED: no cell at the key the serve path derives for the live spec (%q): ok=%v", serveKey, ok)
	}
	if _, ok := handle.GetNoTouch(oldKey); ok {
		t.Fatal("#859 RED: a cell was Put under the key of the harvested (pre-edit) spec")
	}
	_ = seedKey
	_ = xcontext.UserInfo
	_ = jwtutil.UserInfo{}
}
