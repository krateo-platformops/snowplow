package dispatchers

// prewarm_asks_once_per_type_test.go — a pass asks once per type for whom the type
// is prepared, and prepares the same answers in the same order as a pass that asks
// for every widget and every RESTAction (onceAskedPerUnit, the loop from before).
//
// The harness is #262's: a real RBAC informer, binding index, registry of known
// people and enumeration. Where a test needs stored answers the seeds are real too,
// with their resolver edges stubbed (l262Stubs).

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

const (
	onceRBAC = "rbac.authorization.k8s.io"
	onceDave = "once-dave"
)

// onceTypes returns n types. Each two neighbours have the same resource name in
// different API groups.
func onceTypes(resource string, n int) []schema.GroupVersionResource {
	out := make([]schema.GroupVersionResource, 0, n)
	for i := range n {
		out = append(out, schema.GroupVersionResource{Group: []string{"once-a.krateo.io", "once-b.krateo.io"}[i%2],
			Version: "v1", Resource: fmt.Sprintf("%s%d", resource, i/2)})
	}
	return out
}

// onceCluster is the #262 harness with resident units of many types.
type onceCluster struct {
	env     *l262Env
	deps    rePrewarmDeps
	widgets []schema.GroupVersionResource // the widgets' types
	lists   []schema.GroupVersionResource // the types the RESTActions list
}

// onceSetup starts the harness with the rights objs, and nw widgets and nr
// RESTActions spread over the types.
func onceSetup(t testing.TB, objs []runtime.Object, widgets, lists []schema.GroupVersionResource, nw, nr int) onceCluster {
	t.Helper()
	if err := cache.WaitRBACRebuildQuiesceForTest(10 * time.Second); err != nil {
		t.Fatalf("SETUP: an earlier test's rights are still being published: %v", err)
	}
	c := onceCluster{env: l262Setup(t, l262Opts{extraObjs: objs}), widgets: widgets, lists: lists}
	cache.SeedBindingsIndexFromSnapshotForTest(slices.Concat(widgets, lists))
	navHarv, raHarv := newNavWidgetHarvester(), newContentPrewarmHarvester()
	for i := range nw {
		gvr := widgets[i%len(widgets)]
		w := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": gvr.Group + "/" + gvr.Version,
			"kind":       "OnceKind",
			"metadata":   map[string]any{"name": fmt.Sprintf("once-w%04d", i), "namespace": fmt.Sprintf("once-ns-%d", i%3)},
			"spec":       map[string]any{"apiRef": map[string]any{"name": fmt.Sprintf("once-ra%04d", i%nr), "namespace": h1NS}},
		}}
		harvestLive(navHarv, w, gvr, unpaginatedPrewarm)
		raHarv.harvestApiRef(w)
	}
	prev := restActionTargetGVRFn
	t.Cleanup(func() { restActionTargetGVRFn = prev })
	restActionTargetGVRFn = func(_ context.Context, ref templatesv1.ObjectReference) (schema.GroupVersionResource, string) {
		i := 0
		if _, err := fmt.Sscanf(ref.Name, "once-ra%d", &i); err != nil {
			return schema.GroupVersionResource{}, residentDropNoStaticTarget
		}
		gvr := lists[i%len(lists)]
		return schema.GroupVersionResource{Group: gvr.Group, Resource: gvr.Resource}, raTargetFound
	}
	c.deps = rePrewarmDeps{harvester: raHarv, navHarv: navHarv, authnNS: l262AuthnNS}
	return c
}

// oncePerson is somebody who signed in.
type oncePerson struct {
	name   string
	groups []string
}

func onceKnown(people []oncePerson) {
	for _, p := range people {
		cache.ObserveLiveIdentity(p.name, p.groups, time.Now().Add(time.Hour))
	}
}

// onceReaders binds each of the people, and a ServiceAccount, to a role that reads
// every type.
func onceReaders(gvrs []schema.GroupVersionResource, people []oncePerson) []runtime.Object {
	role := &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "once-reader"}}
	for _, g := range gvrs {
		role.Rules = append(role.Rules, rbacv1.PolicyRule{Verbs: []string{"get", "list"}, APIGroups: []string{g.Group}, Resources: []string{g.Resource}})
	}
	objs := []runtime.Object{role}
	for _, p := range people {
		b := l262Binding("once-"+p.name, "User", p.name)
		b.RoleRef.Name = role.Name
		objs = append(objs, b)
	}
	sa := l262Binding("once-controller", "ServiceAccount", "controller")
	sa.RoleRef.Name = role.Name
	sa.Subjects = []rbacv1.Subject{{Kind: "ServiceAccount", Name: "controller", Namespace: "once-ns-0"}}
	return append(objs, sa)
}

// onceRights makes up roles, bindings and people: cluster-wide and namespaced, with
// wildcards, other verbs and named objects, for people, groups and ServiceAccounts.
func onceRights(r *rand.Rand, gvrs []schema.GroupVersionResource) ([]runtime.Object, []oncePerson) {
	const nRoles, nBindings, nPeople, nGroups, nNamespaces = 12, 30, 12, 5, 3
	verbs := [][]string{{"get"}, {"list"}, {"get", "list"}, {"*"}, {"watch"}}
	ns := func(i int) string { return fmt.Sprintf("once-ns-%d", i) }
	var objs []runtime.Object
	for i := range nRoles {
		var rules []rbacv1.PolicyRule
		for range 1 + r.IntN(3) {
			g := gvrs[r.IntN(len(gvrs))]
			rule := rbacv1.PolicyRule{Verbs: verbs[r.IntN(len(verbs))], APIGroups: []string{g.Group}, Resources: []string{g.Resource}}
			switch r.IntN(12) {
			case 0:
				rule.APIGroups, rule.Resources = []string{"*"}, []string{"*"}
			case 1:
				rule.APIGroups = []string{"*"}
			case 2, 3, 4:
				rule.ResourceNames = []string{"once-w0000"}
			}
			rules = append(rules, rule)
		}
		name := fmt.Sprintf("once-role-%d", i)
		objs = append(objs, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules})
		for n := range nNamespaces {
			objs = append(objs, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns(n)}, Rules: rules})
		}
	}
	for i := range nBindings {
		var subjects []rbacv1.Subject
		for range 1 + r.IntN(3) {
			switch r.IntN(5) {
			case 0, 1:
				subjects = append(subjects, rbacv1.Subject{Kind: "User", APIGroup: onceRBAC, Name: fmt.Sprintf("once-p%d", r.IntN(nPeople))})
			case 2, 3:
				subjects = append(subjects, rbacv1.Subject{Kind: "Group", APIGroup: onceRBAC, Name: fmt.Sprintf("once-g%d", r.IntN(nGroups))})
			default:
				subjects = append(subjects, rbacv1.Subject{Kind: "ServiceAccount", Name: fmt.Sprintf("once-sa%d", r.IntN(3)), Namespace: ns(r.IntN(nNamespaces))})
			}
		}
		name := fmt.Sprintf("once-binding-%02d", i)
		meta := metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)}
		ref := rbacv1.RoleRef{APIGroup: onceRBAC, Kind: "ClusterRole", Name: fmt.Sprintf("once-role-%d", r.IntN(nRoles))}
		kind := r.IntN(3)
		if kind == 0 {
			objs = append(objs, &rbacv1.ClusterRoleBinding{ObjectMeta: meta, Subjects: subjects, RoleRef: ref})
			continue
		}
		if kind == 1 {
			ref.Kind = "Role"
		}
		meta.Namespace = ns(r.IntN(nNamespaces))
		objs = append(objs, &rbacv1.RoleBinding{ObjectMeta: meta, Subjects: subjects, RoleRef: ref})
	}
	var people []oncePerson
	for i := range nPeople {
		p := oncePerson{name: fmt.Sprintf("once-p%d", i)}
		for g := range nGroups {
			if r.IntN(3) == 0 {
				p.groups = append(p.groups, fmt.Sprintf("once-g%d", g))
			}
		}
		people = append(people, p)
	}
	return objs, people
}

// onceAskedPerUnit is enumerateResident as it was: it asks for every widget and
// every RESTAction anew.
func onceAskedPerUnit(ctx context.Context, deps rePrewarmDeps) []residentUnit {
	widgetUnits := deps.navHarv.snapshot()
	sort.SliceStable(widgetUnits, func(i, j int) bool {
		if widgetUnits[i].NavOrder != widgetUnits[j].NavOrder {
			return widgetUnits[i].NavOrder < widgetUnits[j].NavOrder
		}
		return reseedWidgetNSName(widgetUnits[i]) < reseedWidgetNSName(widgetUnits[j])
	})
	raUnits := liveRestActionRefs(ctx, deps.navHarv)
	sort.SliceStable(raUnits, func(i, j int) bool {
		return raUnits[i].Namespace+"/"+raUnits[i].Name < raUnits[j].Namespace+"/"+raUnits[j].Name
	})
	byLabel := func(ts []seedTarget) []seedTarget {
		sort.SliceStable(ts, func(i, j int) bool { return learnedKey(ts[i]) < learnedKey(ts[j]) })
		return ts
	}
	raCtx := withSAIdentityContext(ctx, deps.saEP, deps.saRC)
	out := make([]residentUnit, 0, len(widgetUnits)+len(raUnits))
	for _, e := range widgetUnits {
		engineYieldCheckpoint(ctx)
		out = append(out, residentUnit{isWidget: true, widget: e, harvested: true, targets: byLabel(reseedIdentityTargetsAll(e.GVR))})
	}
	for _, ref := range raUnits {
		engineYieldCheckpoint(ctx)
		targetGVR, miss := restActionTargetGVRFn(raCtx, ref)
		if miss != raTargetFound {
			continue
		}
		out = append(out, residentUnit{ra: ref, harvested: true, targets: byLabel(reseedIdentityTargetsAll(targetGVR))})
	}
	return out
}

func onceUnitName(u residentUnit) string {
	if u.isWidget {
		return "widget " + reseedWidgetNSName(u.widget)
	}
	return "restaction " + u.ra.Namespace + "/" + u.ra.Name
}

// onceLines is everything a pass found out, one line per unit and per target, in order.
func onceLines(units []residentUnit) []string {
	var out []string
	for _, u := range units {
		out = append(out, fmt.Sprintf("%s of %s harvested=%v", onceUnitName(u), u.widget.GVR, u.harvested))
		for _, c := range u.targets {
			out = append(out, fmt.Sprintf("  %q %+v", learnedKey(c), c))
		}
	}
	return out
}

// onceSame fails at the first line in which got differs from want.
func onceSame(t *testing.T, what string, got, want []string) {
	t.Helper()
	for i := range max(len(got), len(want)) {
		g, w := "(nothing)", "(nothing)"
		if i < len(got) {
			g = got[i]
		}
		if i < len(want) {
			w = want[i]
		}
		if g != w {
			t.Fatalf("RED: %s: line %d of %d is\n%s\nwant\n%s", what, i+1, len(want), g, w)
		}
	}
}

// onceCountAsks counts how often a pass works out for whom a type is prepared. The
// result takes the counts and starts again at nothing.
func onceCountAsks(t testing.TB) func() map[schema.GroupVersionResource]int {
	var mu sync.Mutex
	asked := map[schema.GroupVersionResource]int{}
	prev := enumerateBasePrewarmTargetsFn
	t.Cleanup(func() { enumerateBasePrewarmTargetsFn = prev })
	enumerateBasePrewarmTargetsFn = func(gvr schema.GroupVersionResource, verb string) []cache.PrewarmTarget {
		mu.Lock()
		asked[gvr]++
		mu.Unlock()
		return prev(gvr, verb)
	}
	return func() map[schema.GroupVersionResource]int {
		mu.Lock()
		defer mu.Unlock()
		out := maps.Clone(asked)
		clear(asked)
		return out
	}
}

// onceRecordSeeds replaces the seeds of a pass by a record of them: which unit, for
// whom, in order. Each counts as resolved and takes no real time.
func onceRecordSeeds(t *testing.T) func() []string {
	clock := l262VirtualClock(t)
	var mu sync.Mutex
	var seeds []string
	note := func(ctx context.Context, unit string) error {
		ui, err := xcontext.UserInfo(ctx)
		if err != nil {
			return err
		}
		mu.Lock()
		seeds = append(seeds, fmt.Sprintf("%s for %q", unit, cache.LearnedClassKey(ui.Username, ui.Groups)))
		mu.Unlock()
		clock.advance(time.Microsecond)
		markSeedUnitResolved(ctx)
		return nil
	}
	w, ra := seedOneWidgetFn, seedOneRestactionFn
	t.Cleanup(func() { seedOneWidgetFn, seedOneRestactionFn = w, ra })
	seedOneWidgetFn = func(ctx context.Context, e navWidgetEntry, _ string, _ seedScopeMode) error {
		return note(ctx, "widget "+reseedWidgetNSName(e))
	}
	seedOneRestactionFn = func(ctx context.Context, ref templatesv1.ObjectReference, _ prewarmPagination, _ string, _ seedScopeMode) error {
		return note(ctx, "restaction "+ref.Namespace+"/"+ref.Name)
	}
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := seeds
		seeds = nil
		return out
	}
}

// onceRotated is the set a change of the subject's rights hands to the pass.
func onceRotated(t *testing.T, s cache.RotatedSubject) cache.RotatedSubjectSet {
	t.Helper()
	acc := cache.NewRBACShiftAccumulator()
	cache.ResetRBACShiftHooksForTest()
	t.Cleanup(cache.ResetRBACShiftHooksForTest)
	cache.RegisterRBACShiftHook(func(rs cache.RotatedSubjectSet) { acc.Merge(rs) })
	cache.NotifyRBACShiftForTest([]cache.RotatedSubject{s})
	cache.ResetRBACShiftHooksForTest()
	rs := acc.Drain()
	if rs.Len() != 1 {
		t.Fatalf("SETUP: %d subjects with changed rights, want 1", rs.Len())
	}
	return rs
}

// onceSeedPass runs the pass over all units, as at a start or as planned.
func onceSeedPass(t *testing.T, c onceCluster, mode seedScopeMode) {
	t.Helper()
	if err := seedScopeYielding(context.Background(), c.deps.harvester.snapshot(), c.deps.navHarv.snapshot(),
		endpoints.Endpoint{}, nil, l262AuthnNS, mode); err != nil {
		t.Fatalf("the %v pass: %v", mode, err)
	}
}

func TestAskOnce_EveryPassAsksOncePerType(t *testing.T) {
	widgets, lists := onceTypes("oncekinds", 4), onceTypes("oncelists", 2)
	people := []oncePerson{{name: "once-p0"}, {name: "once-p1"}, {name: "once-p2"}}
	c := onceSetup(t, onceReaders(slices.Concat(widgets, lists), people), widgets, lists, 200, 12)
	onceKnown(people)
	seeds := onceRecordSeeds(t)
	asked := onceCountAsks(t)
	ctx := context.Background()
	rotated := onceRotated(t, cache.RotatedSubject{Kind: "User", Name: "once-p1"})

	for _, pass := range []struct {
		name string
		run  func()
		// every unit is prepared for so many people
		people int
	}{
		{"a change of rights", func() {
			if err := rePrewarmRBACShift(ctx, c.deps, rotated); err != nil {
				t.Fatal(err)
			}
		}, 1},
		{"a second change of rights", func() {
			if err := rePrewarmRBACShift(ctx, c.deps, rotated); err != nil {
				t.Fatal(err)
			}
		}, 1},
		{"a sign-in", func() {
			if err := rePrewarmLearnedClasses(ctx, c.deps); err != nil {
				t.Fatal(err)
			}
		}, 3},
		{"the start", func() { onceSeedPass(t, c, seedModeBoot) }, 3},
		{"the planned pass", func() { onceSeedPass(t, c, seedModeKeepwarm) }, 3},
	} {
		seeds()
		asked()
		pass.run()
		got := asked()
		n := 0
		for _, k := range got {
			n += k
		}
		if want := len(widgets) + len(lists); n != want || len(got) != want {
			t.Errorf("RED: %s: asked %d times about %d types, want once about each of %d", pass.name, n, len(got), want)
		}
		if got, want := len(seeds()), (200+12)*pass.people; got != want {
			t.Errorf("RED: %s: %d answers prepared, want %d", pass.name, got, want)
		}
	}
}

func TestAskOnce_TheSameAnswersInTheSameOrder(t *testing.T) {
	widgets, lists := onceTypes("oncekinds", 6), onceTypes("oncelists", 4)
	learned, base, differ := 0, 0, 0
	for seed := uint64(1); seed <= 12; seed++ {
		t.Run(fmt.Sprintf("rights %d", seed), func(t *testing.T) {
			objs, people := onceRights(rand.New(rand.NewPCG(seed, 1)), slices.Concat(widgets, lists))
			c := onceSetup(t, objs, widgets, lists, 30, 8)
			onceKnown(people)
			ctx := context.Background()
			old := onceAskedPerUnit(ctx, c.deps)
			if len(old) != 30+8 {
				t.Fatalf("SETUP: %d units, want 38", len(old))
			}
			onceSame(t, "the units and for whom they are prepared", onceLines(enumerateResident(ctx, c.deps, false)), onceLines(old))
			for _, u := range old {
				for _, k := range u.targets {
					if k.Learned {
						learned++
					} else {
						base++
					}
				}
			}
			// Units 0 and 1 have the same resource name in two API groups.
			if fmt.Sprint(old[0].targets) != fmt.Sprint(old[1].targets) {
				differ++
			}
		})
	}
	if learned == 0 || base == 0 || differ == 0 {
		t.Fatalf("SETUP: %d people of their own, %d of a binding, %d times different people for two types of one name: want some of each", learned, base, differ)
	}
}

// The start and the planned pass have their own order. The log line lets two
// versions of the code be compared: it holds the digest of everything seeded.
func TestAskOnce_TheStartPreparesEverybodyOfABinding(t *testing.T) {
	widgets, lists := onceTypes("oncekinds", 6), onceTypes("oncelists", 4)
	wanted := 0
	for seed := uint64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprintf("rights %d", seed), func(t *testing.T) {
			objs, people := onceRights(rand.New(rand.NewPCG(seed, 2)), slices.Concat(widgets, lists))
			c := onceSetup(t, objs, widgets, lists, 30, 8)
			onceKnown(people)
			seeds := onceRecordSeeds(t)
			allowed, want := map[string]bool{}, map[string]bool{}
			for _, u := range onceAskedPerUnit(context.Background(), c.deps) {
				for _, k := range u.targets {
					s := fmt.Sprintf("%s for %q", onceUnitName(u), learnedKey(k))
					allowed[s] = true
					if !k.Learned {
						want[s] = true
					}
				}
			}
			wanted += len(want)
			for _, mode := range []seedScopeMode{seedModeBoot, seedModeKeepwarm} {
				onceSeedPass(t, c, mode)
				got := seeds()
				t.Logf("SEQUENCE rights=%d pass=%v seeds=%d digest=%x", seed, mode, len(got), sha256.Sum256([]byte(strings.Join(got, "\n"))))
				times := map[string]int{}
				for _, s := range got {
					times[s]++
					if !allowed[s] {
						t.Errorf("RED: the %v pass prepared %s, who has no right to the type", mode, s)
					}
				}
				for s := range want {
					if mode == seedModeBoot && times[s] != 1 {
						t.Errorf("RED: the start prepared %s %d times, want once", s, times[s])
					}
				}
			}
		})
	}
	if wanted == 0 {
		t.Fatal("SETUP: nobody of a binding is prepared for in any round")
	}
}

// onceGrant gives user the harness's reading role through the watch, and returns
// when the change of the rights was told.
func onceGrant(t *testing.T, env *l262Env, user string) cache.RotatedSubjectSet {
	t.Helper()
	b := l262Binding("once-"+user, "User", user)
	b.TypeMeta = metav1.TypeMeta{APIVersion: onceRBAC + "/v1", Kind: "ClusterRoleBinding"}
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.dyn.Resource(l262CRBGVR).Create(context.Background(), &unstructured.Unstructured{Object: obj}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if rs, ok := s258RotatedFor(user); ok {
			return rs
		}
		if time.Now().After(deadline) {
			t.Fatal("SETUP: the change of the rights was never told")
		}
		cache.RebuildRBACSnapshotForTest(env.rw)
	}
}

// onceDaveEnv is the plain harness with Dave signed in, who has no right yet.
func onceDaveEnv(t *testing.T) (*l262Env, func() int) {
	t.Helper()
	if err := cache.WaitRBACRebuildQuiesceForTest(10 * time.Second); err != nil {
		t.Fatalf("SETUP: an earlier test's rights are still being published: %v", err)
	}
	env := l262Setup(t, l262Opts{})
	l262Stubs(t, l262StubOpts{})
	onceKnown([]oncePerson{{name: onceDave}})
	rec := s841Record(t)
	return env, func() int {
		n := 0
		for _, e := range rec.snapshot() {
			if e.user == onceDave {
				n++
			}
		}
		return n
	}
}

func TestAskOnce_ANewRightIsPreparedByTheNextPass(t *testing.T) {
	env, seeds := onceDaveEnv(t)
	ctx := context.Background()
	if err := rePrewarmRBACShift(ctx, env.deps, onceRotated(t, cache.RotatedSubject{Kind: "User", Name: onceDave})); err != nil {
		t.Fatal(err)
	}
	if n := seeds(); n != 0 {
		t.Fatalf("SETUP: %d answers prepared for Dave, who has no right yet", n)
	}
	registerS258WideningHook(t)
	s258ResetSink()
	rotated := onceGrant(t, env, onceDave)
	if err := rePrewarmRBACShift(ctx, env.deps, rotated); err != nil {
		t.Fatal(err)
	}
	if w, n := l262Warm(t, env, l262CustomerCtx(onceDave, nil)); w != n {
		t.Fatalf("RED: after the pass that follows Dave's new right, %d of his %d answers are prepared", w, n)
	}
}

func TestAskOnce_ARightGivenDuringAPassIsPreparedByTheOneThatFollows(t *testing.T) {
	env, seeds := onceDaveEnv(t)
	ctx := context.Background()
	rotated := onceRotated(t, cache.RotatedSubject{Kind: "User", Name: "once-somebody"})
	e := newTestEngine()
	e.rbacShift = cache.NewRBACShiftAccumulator()
	t.Cleanup(cache.ResetRBACShiftHooksForTest)
	registerEngineRBACShiftHook(e)
	cache.RegisterRBACShiftHook(s258WideningHookFn) // after the engine's: once it was told, the engine was too
	s258ResetSink()

	// The widgets' type is asked about before the grant, the RESTActions' after it.
	given := false
	prev := enumerateBasePrewarmTargetsFn
	t.Cleanup(func() { enumerateBasePrewarmTargetsFn = prev })
	enumerateBasePrewarmTargetsFn = func(gvr schema.GroupVersionResource, verb string) []cache.PrewarmTarget {
		if gvr == l262TargetGVR && !given {
			given = true
			onceGrant(t, env, onceDave)
		}
		return prev(gvr, verb)
	}
	if err := rePrewarmRBACShift(ctx, env.deps, rotated); err != nil {
		t.Fatal(err)
	}
	if n := seeds(); !given || n != 0 {
		t.Fatalf("SETUP: right given during the pass: %v; %d answers prepared for Dave by that pass, want 0", given, n)
	}
	if s, ok := e.drainScopeForTest(); !ok || s.kind != scopeKindRBACShift {
		t.Fatal("RED: no pass follows a right given during a pass")
	}
	if err := rePrewarmRBACShift(ctx, env.deps, e.rbacShift.Drain()); err != nil {
		t.Fatal(err)
	}
	if w, n := l262Warm(t, env, l262CustomerCtx(onceDave, nil)); w != n {
		t.Fatalf("RED: after the pass that follows, %d of Dave's %d answers are prepared", w, n)
	}
}

func TestAskOnce_UnitsOfOneTypeDontChangeEachOthersList(t *testing.T) {
	widgets, lists := onceTypes("oncekinds", 1), onceTypes("oncelists", 1)
	people := []oncePerson{{name: "once-p0"}, {name: "once-p1"}, {name: "once-p2"}}
	c := onceSetup(t, onceReaders(slices.Concat(widgets, lists), people), widgets, lists, 3, 1)
	onceKnown(people)
	units := enumerateResident(context.Background(), c.deps, false)
	if len(units) != 4 || len(units[0].targets) != 3 {
		t.Fatalf("SETUP: %d units, the first for %d people: want 4 and 3", len(units), len(units[0].targets))
	}
	before := onceLines(units)

	longer := make([][]seedTarget, len(units))
	var wg sync.WaitGroup
	for i := range units {
		wg.Go(func() { longer[i] = append(units[i].targets, seedTarget{Username: fmt.Sprintf("once-extra-%d", i)}) })
	}
	wg.Wait()
	for i, ts := range longer {
		if got, want := ts[len(ts)-1].Username, fmt.Sprintf("once-extra-%d", i); got != want {
			t.Errorf("RED: unit %d added %s to its list and finds %s there", i, want, got)
		}
	}

	pending := map[string]struct{}{}
	for _, id := range cache.LearnedIdentitiesSnapshot() {
		if id.Username == "once-p1" {
			pending[id.Key()] = struct{}{}
		}
	}
	if n := len(newlyMatchedBaseReqs(units, pending)); n != 4 {
		t.Errorf("RED: %d answers to prepare for one person who just signed in, want 4", n)
	}
	planFromResident(units)
	if n := len(rotatedReqsFromResident(units, onceRotated(t, cache.RotatedSubject{Kind: "User", Name: "once-p1"}))); n != 4 {
		t.Errorf("RED: %d answers to prepare for one person, want 4", n)
	}
	onceSame(t, "the lists after the pass used them", onceLines(units), before)
}

func TestAskOnce_ARightOfAServiceAccountPreparesNothing(t *testing.T) {
	widgets, lists := onceTypes("oncekinds", 4), onceTypes("oncelists", 2)
	people := []oncePerson{{name: "once-p0"}, {name: "once-p1"}}
	c := onceSetup(t, onceReaders(slices.Concat(widgets, lists), people), widgets, lists, 20, 4)
	onceKnown(people)
	seeds := onceRecordSeeds(t)
	rotated := onceRotated(t, cache.RotatedSubject{Kind: "ServiceAccount", Name: "controller", Namespace: "once-ns-0"})
	if err := rePrewarmRBACShift(context.Background(), c.deps, rotated); err != nil {
		t.Fatal(err)
	}
	if got := seeds(); len(got) != 0 {
		t.Errorf("RED: %d answers prepared after a change of a ServiceAccount's rights, want none; the first: %s", len(got), got[0])
	}
}

// BenchmarkAskOnce_OnePass is the part of a pass that finds out what to prepare for
// whom, on a large installation, asked per type and per unit.
func BenchmarkAskOnce_OnePass(b *testing.B) {
	widgets, lists := onceTypes("oncekinds", 40), onceTypes("oncelists", 10)
	people := make([]oncePerson, 250)
	for i := range people {
		people[i] = oncePerson{name: fmt.Sprintf("once-p%03d", i), groups: []string{"once-all", fmt.Sprintf("once-team%d", i%10)}}
	}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	b.Cleanup(func() { slog.SetDefault(prev) })
	objs := onceReaders(slices.Concat(widgets, lists), people)
	for i := range 10 { // with a team's right everybody has two bindings, so each is prepared for as a person
		team := l262Binding(fmt.Sprintf("once-team%d", i), "Group", fmt.Sprintf("once-team%d", i))
		team.RoleRef.Name = "once-reader"
		objs = append(objs, team)
	}
	c := onceSetup(b, objs, widgets, lists, 1846, 180)
	onceKnown(people)
	ctx := context.Background()
	for _, way := range []struct {
		name string
		pass func() []residentUnit
	}{
		{"per_unit", func() []residentUnit { return onceAskedPerUnit(ctx, c.deps) }},
		{"per_type", func() []residentUnit { return enumerateResident(ctx, c.deps, false) }},
	} {
		b.Run(way.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if n := len(way.pass()); n != 1846+180 {
					b.Fatalf("SETUP: %d units, want 2026", n)
				}
			}
		})
	}
}
