package dispatchers

// learned_identity_262_test.go — #262 falsifiers F1–F5 (F6 privacy lives in
// learned_identity_262_privacy_test.go; the #436 arm in
// rotated_effective_groups_436_test.go). F7 (Chrome across a roll) is the
// post-deploy acceptance and is not here.
//
//   F1 TestF1_262_LearnedClassWarmAfterRestart — a user with an extra User
//      binding, known ONLY from their clientconfig Secret (a fresh process: no
//      traffic), finds EVERY nav widget and RESTAction warm after the boot seed.
//   F2 TestF2_262_RotationOnPreviouslyUnboundGroup — the user presents a group
//      nothing binds (so they share the group representative's cells); a binding
//      then lands on that group through the real informer → flush → hook path.
//      Their key moves away from the representative's; the #258 reseed must warm
//      the NEW key.
//   F3 TestF3_262_LoginSecretUpdateSeedsNewClass — a re-login with a new group
//      set (clientconfig Secret UPDATE) through the real informer → registry →
//      hook → engine worker → class-seed scope; the new key is warm, latency
//      measured.
//   F4 TestF4_262_BoundHolds_EngineBindsFirst / ..._MemoryBindsFirst — the
//      self-adapting bound: newest-first prefix, the unseeded counter, the
//      engine capacity identity, and a keepwarm cycle inside the interval; and
//      the memory side binding first.
//   F5 TestF5_262_Precision_SameGroupUsersAddNoTargets — 1000 same-group users
//      add ZERO learned targets (lossless dedup); the one user with an extra
//      binding among them adds exactly one class.

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// ── F1 ───────────────────────────────────────────────────────────────────────

func TestF1_262_LearnedClassWarmAfterRestart(t *testing.T) {
	now := time.Now()
	env := l262Setup(t, l262Opts{
		extraUsers: []string{"dave"},
		secrets: []*corev1.Secret{
			l262ClientconfigSecret(t, "dave-clientconfig", "dave", []string{l262Group}, now.Add(-time.Hour), "1"),
			l262ClientconfigSecret(t, "erin-clientconfig", "erin", []string{l262Group}, now.Add(-2*time.Hour), "1"),
			// not a login artifact: ignored
			{ObjectMeta: metav1.ObjectMeta{Name: "authn-jwt-signing-key", Namespace: l262AuthnNS}, Data: map[string][]byte{"private.pem": []byte("x")}},
		},
	})
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, 2)

	daveCtx := l262CustomerCtx("dave", []string{l262Group})
	erinCtx := l262CustomerCtx("erin", []string{l262Group})
	daveKeys, _ := l262Keys(t, env, daveCtx)
	erinKeys, _ := l262Keys(t, env, erinCtx)
	for i := range daveKeys {
		if daveKeys[i] == erinKeys[i] {
			t.Fatalf("PRECONDITION: dave's extra binding must give him a key no group member derives (unit %d)", i)
		}
	}
	if w, _ := l262Warm(t, env, daveCtx); w != 0 {
		t.Fatalf("PRECONDITION: a fresh process holds no warm cell for dave, got %d", w)
	}

	l262Boot(t, env, seedModeBoot)

	warm, total := l262Warm(t, env, daveCtx)
	if total != len(env.widgets)+len(env.ras) || total < 5 {
		t.Fatalf("fixture: %d units, want every widget and RESTAction", total)
	}
	if warm != total {
		t.Fatalf("F1 RED: dave (extra User binding, known only from his clientconfig Secret) finds %d/%d "+
			"nav units warm after the boot seed; every widget and RESTAction must be warm", warm, total)
	}
	// The group-only member is served by the representative's cells (no learned
	// seed needed, none spent).
	if w, n := l262Warm(t, env, erinCtx); w != n {
		t.Fatalf("erin (group-only) finds %d/%d warm", w, n)
	}
	if r, s, u := cache.LearnedClassCounts(); r != 2 || s != 2 || u != 0 {
		t.Fatalf("counters: registered=%d from_secrets=%d unparseable=%d, want 2/2/0", r, s, u)
	}
	if seeded, unseeded := cache.LearnedAdmissionStats(); seeded != 1 || unseeded != 0 {
		t.Fatalf("admission: seeded=%d unseeded_capacity=%d, want 1/0 (erin is not distinct)", seeded, unseeded)
	}
}

// ── F2 ───────────────────────────────────────────────────────────────────────

func TestF2_262_RotationOnPreviouslyUnboundGroup(t *testing.T) {
	registerS258WideningHook(t)
	s258ResetSink()
	const auditors = "l262-auditors" // presented by frank, bound by nothing (yet)
	env := l262Setup(t, l262Opts{
		secrets: []*corev1.Secret{
			l262ClientconfigSecret(t, "frank-clientconfig", "frank", []string{l262Group, auditors}, time.Now().Add(-time.Hour), "1"),
		},
	})
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, 1)

	frankCtx := l262CustomerCtx("frank", []string{l262Group, auditors})
	repCtx := l262CustomerCtx("", []string{l262Group})
	before, _ := l262Keys(t, env, frankCtx)
	repKeys, _ := l262Keys(t, env, repCtx)
	for i := range before {
		if before[i] != repKeys[i] {
			t.Fatalf("PRECONDITION: with %s unbound frank shares the group representative's key (unit %d)", auditors, i)
		}
	}
	if n := len(l262LearnedTargets(h1WidgetGVR)); n != 0 {
		t.Fatalf("PRECONDITION: frank is not DISTINCT before the grant; the wrapper emitted %d learned target(s)", n)
	}
	l262Boot(t, env, seedModeBoot)
	if w, n := l262Warm(t, env, frankCtx); w != n {
		t.Fatalf("PRECONDITION: frank is warm through the representative before the grant (%d/%d)", w, n)
	}

	// THE ROTATION: a binding on the previously unbound group, through the real
	// informer → bindings delta → pending bump → publish → flush → hook.
	rb := &rbacv1.RoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Namespace: l262XNS, Name: "l262-auditors", UID: types.UID("uid-l262-auditors")},
		Subjects:   []rbacv1.Subject{{Kind: "Group", APIGroup: "rbac.authorization.k8s.io", Name: auditors}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "l262-extra"},
	}
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(rb)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.dyn.Resource(l262RBGVR).Namespace(l262XNS).Create(context.Background(),
		&unstructured.Unstructured{Object: obj}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	var rotated cache.RotatedSubjectSet
	deadline := time.Now().Add(10 * time.Second)
	for {
		if rs, ok := s258RotatedForGroup(auditors); ok {
			rotated = rs
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the binding ADD never produced an RBAC-shift flush naming the group")
		}
		cache.RebuildRBACSnapshotForTest(env.rw)
		time.Sleep(20 * time.Millisecond)
	}
	after, _ := l262Keys(t, env, frankCtx)
	for i := range after {
		if after[i] == before[i] {
			t.Fatalf("PRECONDITION: the grant must move frank's key (unit %d)", i)
		}
	}
	if w, _ := l262Warm(t, env, frankCtx); w != 0 {
		t.Fatalf("PRECONDITION: frank's post-grant keys are cold before the reseed, got %d warm", w)
	}

	// The REAL #258 handler with the REAL rotated set.
	if err := rePrewarmRBACShift(context.Background(), env.deps, rotated); err != nil {
		t.Fatalf("rePrewarmRBACShift: %v", err)
	}
	if w, n := l262Warm(t, env, frankCtx); w != n {
		t.Fatalf("F2 RED: after a binding landed on frank's previously unbound group, %d/%d of his NEW "+
			"keys are warm; the rotation reseed must warm every one", w, n)
	}
}

// s258RotatedForGroup returns the first captured set in which a member of
// group rotated.
func s258RotatedForGroup(group string) (cache.RotatedSubjectSet, bool) {
	s258WideningSink.mu.Lock()
	defer s258WideningSink.mu.Unlock()
	for _, rs := range s258WideningSink.sets {
		if rs.Rotated("someone", []string{group}) && !rs.Rotated("someone", nil) {
			return rs, true
		}
	}
	return cache.RotatedSubjectSet{}, false
}

// ── F3 ───────────────────────────────────────────────────────────────────────

func TestF3_262_LoginSecretUpdateSeedsNewClass(t *testing.T) {
	const ops = "l262-ops"
	env := l262Setup(t, l262Opts{
		groupCohorts: []string{ops},
		secrets: []*corev1.Secret{
			l262ClientconfigSecret(t, "gina-clientconfig", "gina", []string{l262Group}, time.Now().Add(-time.Hour), "1"),
		},
	})
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, 1)
	l262Boot(t, env, seedModeBoot) // the boot pass; gina (group-only) is not distinct
	_ = cache.DrainPendingLearnedClasses()

	// The engine worker, with the production scope handler and hook.
	e := newTestEngine()
	e.scopeHandler = makeBootScopeHandler(env.deps)
	registerEngineLearnedClassHook(e)
	l262StartWorker(t, e)

	newCtx := l262CustomerCtx("gina", []string{l262Group, ops})
	if w, _ := l262Warm(t, env, newCtx); w != 0 {
		t.Fatalf("PRECONDITION: gina's post-login keys are cold, got %d warm", w)
	}

	// THE LOGIN: authn re-issues gina's clientconfig with her new group set.
	upd := l262ClientconfigSecret(t, "gina-clientconfig", "gina", []string{l262Group, ops}, time.Now(), "2")
	start := time.Now()
	if _, err := env.kube.CoreV1().Secrets(l262AuthnNS).Update(context.Background(), upd, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	deadline := start.Add(10 * time.Second)
	var latency time.Duration
	for {
		if w, n := l262Warm(t, env, newCtx); w == n {
			latency = time.Since(start)
			break
		}
		if time.Now().After(deadline) {
			w, n := l262Warm(t, env, newCtx)
			t.Fatalf("F3 RED: a re-login with a new group set (clientconfig Secret UPDATE) left %d/%d of the "+
				"new class's units cold after 10s", n-w, n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Logf("F3 seed latency (Secret UPDATE → every unit of the new class warm): %v", latency)
	if r, _, _ := cache.LearnedClassCounts(); r != 1 {
		t.Fatalf("the re-login REPLACES gina's class: registered=%d, want 1", r)
	}
}

// ── F4 ───────────────────────────────────────────────────────────────────────

// l262ManyUsers returns n users with an extra binding each (n distinct classes)
// and their Secrets, NotBefore increasing with the index (user n-1 newest).
func l262ManyUsers(t *testing.T, n int) ([]string, []*corev1.Secret) {
	users := make([]string, n)
	secrets := make([]*corev1.Secret, n)
	base := time.Now().Add(-time.Duration(n+1) * time.Minute)
	for i := 0; i < n; i++ {
		users[i] = "u" + strconv.Itoa(i)
		secrets[i] = l262ClientconfigSecret(t, users[i]+"-clientconfig", users[i], []string{l262Group},
			base.Add(time.Duration(i)*time.Minute), "1")
	}
	return users, secrets
}

func TestF4_262_BoundHolds_EngineBindsFirst(t *testing.T) {
	// keepwarm interval = TTL×3/4 = 750ms. Fixed, DISTINCT per-kind costs (widget
	// 40ms, RESTAction 60ms) make the bound deterministic: the nav-phase decision
	// (t_ra not yet measured, so it borrows t_widget) and the RA-phase decision
	// (t_ra measured) are asserted separately — widgets against the classes
	// seeded pre-latch, RESTActions against the RA-phase admitted set.
	t.Setenv("RESOLVED_CACHE_TTL_SECONDS", "1")
	users, secrets := l262ManyUsers(t, 5)
	env := l262Setup(t, l262Opts{extraUsers: users, secrets: secrets, widgets: 2, ras: 2})
	// #930 — the costs are VIRTUAL: each resolve advances the injected seedClock
	// by its kind's cost instead of sleeping, so the bound's inputs (t_widget,
	// t_ra) and the keepwarm cycle are sums of the resolves the engine actually
	// ran, not readings of a loaded host's wall clock.
	clk := l262VirtualClock(t)
	l262Stubs(t, l262StubOpts{widgetSleep: 40 * time.Millisecond, raSleep: 60 * time.Millisecond, clock: clk})
	l262WaitLearned(t, 5)
	knowEveryRepresentative(t, h1WidgetGVR, h1RAGVR, l262TargetGVR) // #841: the base cohort's group-only member is a known requester
	phases := l262ObservePhases(t)

	l262Boot(t, env, seedModeBoot)

	seeded, unseeded := cache.LearnedAdmissionStats()
	capm := l262CapacityMap(t)
	us := func(k string) time.Duration { return time.Duration(capm[k].(int64)) * time.Microsecond }
	tW, tR := us("t_widget_us"), us("t_ra_us")
	interval := keepwarmSweepInterval()
	baseW, baseR := capm["base_widget_units"].(int), capm["base_ra_units"].(int)
	budget, used := us("budget_us"), us("admitted_cost_us")
	pre, ra := phases.get("prelatch"), phases.get("ra")
	t.Logf("F4 engine bound: t_widget=%v t_ra=%v interval=%v base_units=%d+%d budget=%v admitted_cost=%v "+
		"prelatch=%d ra_admitted=%d seeded=%d unseeded_capacity=%d nav_only=%d bound=%v",
		tW, tR, interval, baseW, baseR, budget, used, len(pre), len(ra), seeded, unseeded, cache.LearnedNavOnly(), capm["bound"])

	if !capm["t_widget_measured"].(bool) || !capm["t_ra_measured"].(bool) || tW < 40*time.Millisecond || tR < 60*time.Millisecond {
		t.Fatalf("both per-kind costs must be MEASURED (widget ≥40ms, RA ≥60ms): widget %v/%v ra %v/%v",
			capm["t_widget_measured"], tW, capm["t_ra_measured"], tR)
	}
	want := interval - time.Duration(baseW)*tW - time.Duration(baseR)*tR
	if d := budget - want; d < -time.Millisecond || d > time.Millisecond {
		t.Fatalf("budget identity: budget=%v, want interval − W_base·t_widget − R_base·t_ra = %v", budget, want)
	}
	if seeded != len(ra) || seeded < 1 || unseeded < 1 || seeded+unseeded != 5 {
		t.Errorf("F4 RED: the bound must admit some and leave some out: seeded=%d unseeded_capacity=%d ra_admitted=%d (5 distinct)",
			seeded, unseeded, len(ra))
	}
	if capm["bound"] != "engine" {
		t.Errorf("bound=%v, want engine", capm["bound"])
	}
	classCost := 2*tW + 2*tR // 2 widgets + 2 RESTActions per class
	if used > budget || used+classCost <= budget {
		t.Errorf("the admitted prefix must be the LONGEST that fits: admitted_cost=%v budget=%v (one class costs %v)", used, budget, classCost)
	}
	// NEWEST FIRST, per kind: both sets are newest-first prefixes, the RA-phase
	// set is a prefix of the pre-latch set, and warmth matches each kind's set.
	newest := func(n int) []string {
		out := make([]string, 0, n)
		for i := len(users) - 1; i >= len(users)-n && i >= 0; i-- {
			out = append(out, cache.LearnedClassKey(users[i], []string{l262Group}))
		}
		return out
	}
	if !l262SameKeys(pre, newest(len(pre))) || !l262SameKeys(ra, newest(len(ra))) || len(ra) > len(pre) {
		t.Fatalf("F4 RED: the pre-latch (%d) and RA-phase (%d) sets must be newest-first prefixes, RA ⊆ pre-latch", len(pre), len(ra))
	}
	if navOnly := cache.LearnedNavOnly(); navOnly != len(pre)-len(ra) {
		t.Errorf("nav_only=%d, want the pre-latch classes the RA phase dropped = %d", navOnly, len(pre)-len(ra))
	}
	for i, u := range users {
		k := cache.LearnedClassKey(u, []string{l262Group})
		wWarm, wTotal, rWarm, rTotal := l262WarmByKind(t, env, l262CustomerCtx(u, []string{l262Group}))
		inPre, inRA := l262Contains(pre, k), l262Contains(ra, k)
		if (inPre && wWarm != wTotal) || (!inPre && wWarm != 0) {
			t.Errorf("F4 RED (widgets): %s (index %d) pre-latch=%v but %d/%d widget units warm", u, i, inPre, wWarm, wTotal)
		}
		if (inRA && rWarm != rTotal) || (!inRA && rWarm != 0) {
			t.Errorf("F4 RED (RESTActions): %s (index %d) RA-admitted=%v but %d/%d RA units warm", u, i, inRA, rWarm, rTotal)
		}
	}

	// THE CYCLE FITS THE INTERVAL: once every cell is past the keepwarm
	// age-skip threshold, one keepwarm pass re-resolves the base cohort and the
	// admitted classes — inside one sweep interval.
	//
	// #930 — the cycle is read on the VIRTUAL clock: it is exactly the sum of the
	// costs of the resolves the pass ran (2 widgets + 2 RESTActions per base
	// cohort and per admitted class). Before #930 it was real elapsed time and a
	// loaded host read 799.6 ms and 935.6 ms against the 750 ms interval with the
	// same work. The sleep below only AGES the cells past the store's age-skip
	// threshold (the store's clock is real here); a longer sleep can only age them
	// more, so it cannot change which resolves the pass runs.
	// #1724: a tracked cell has no TTL, max entry age or keep-warm age skip; this arm covers the UNTRACKED path
	for _, k := range cache.ResolvedCache().KeysForTest() {
		cache.MarkKeyUntrackedForTest(k)
	}
	time.Sleep(keepwarmAgeSkipThreshold() + 50*time.Millisecond)
	start := clk.now()
	l262Boot(t, env, seedModeKeepwarm)
	cycle := clk.now().Sub(start)
	kw := phases.get("keepwarm")
	wantCycle := time.Duration(baseW)*tW + time.Duration(baseR)*tR + time.Duration(len(kw))*classCost
	t.Logf("F4 keepwarm cycle: %v (interval %v, base %d+%d units + %d admitted classes × %v = %v)",
		cycle, interval, baseW, baseR, len(kw), classCost, wantCycle)
	if cycle != wantCycle {
		t.Fatalf("F4 RED: the keepwarm cycle cost %v, want exactly the base cohort plus the %d classes it ran = %v", cycle, len(kw), wantCycle)
	}
	if cycle > interval {
		t.Fatalf("F4 RED: a keepwarm cycle over the admitted set took %v, longer than the %v sweep interval", cycle, interval)
	}
	if !l262SameKeys(kw, ra) {
		t.Fatalf("F4 RED: the keepwarm pass ran %d classes, want exactly the %d RA-phase admitted classes", len(kw), len(ra))
	}
}

func TestF4_262_BoundHolds_MemoryBindsFirst(t *testing.T) {
	users, secrets := l262ManyUsers(t, 5)
	env := l262Setup(t, l262Opts{extraUsers: users, secrets: secrets, widgets: 2, ras: 2})
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, 5)
	knowEveryRepresentative(t, h1WidgetGVR, h1RAGVR, l262TargetGVR) // #841: the base cohort's group-only member is a known requester

	// The adaptive admission ceiling (GOMEMLIMIT-relative) leaves room for
	// exactly two classes' cells at the store's measured mean entry size, read
	// at the instant the bound is applied. The engine side is ample (TTL 3600s).
	const unitsPerClass = 4
	const limit = int64(1) << 40
	restore := cache.SetAdmissionRuntimeSeamsForTest(
		func() int64 { return limit },
		func() int64 {
			store := cache.ResolvedCache()
			avg := int64(1)
			if mean := store.Load().MeanEntryBytes(); mean > 0 {
				avg = mean
			}
			target := 2*unitsPerClass*avg + avg/2
			return limit - limit/8 - target
		})
	t.Cleanup(restore)

	l262Boot(t, env, seedModeBoot)

	capm := l262CapacityMap(t)
	seeded, unseeded := cache.LearnedAdmissionStats()
	t.Logf("F4 memory bound: memory_headroom_bytes=%v avg_entry_bytes=%v budget_us=%v seeded=%d unseeded_capacity=%d bound=%v",
		capm["memory_headroom_bytes"], capm["avg_entry_bytes"], capm["budget_us"], seeded, unseeded, capm["bound"])
	if capm["bound"] != "memory" || seeded != 2 || unseeded != 3 {
		t.Fatalf("F4 RED (memory): bound=%v seeded=%d unseeded=%d, want memory / 2 / 3", capm["bound"], seeded, unseeded)
	}
	for i, u := range users {
		w, n := l262Warm(t, env, l262CustomerCtx(u, []string{l262Group}))
		if newest := i >= len(users)-2; newest != (w == n && n > 0) || (!newest && w != 0) {
			t.Fatalf("memory bound must admit the 2 NEWEST classes: %s warm %d/%d", u, w, n)
		}
	}
}

func l262CapacityMap(t *testing.T) map[string]any {
	t.Helper()
	m := cache.LearnedAdmissionCapacity()
	if m == nil {
		t.Fatal("no learned admission was recorded")
	}
	return m
}

// ── F5 ───────────────────────────────────────────────────────────────────────

func TestF5_262_Precision_SameGroupUsersAddNoTargets(t *testing.T) {
	const n = 1000
	secrets := make([]*corev1.Secret, 0, n+1)
	base := time.Now().Add(-48 * time.Hour)
	for i := 0; i < n; i++ {
		u := "member" + strconv.Itoa(i)
		secrets = append(secrets, l262ClientconfigSecret(t, u+"-clientconfig", u, []string{l262Group},
			base.Add(time.Duration(i)*time.Second), "1"))
	}
	// The control: ONE user with an extra binding among them.
	secrets = append(secrets, l262ClientconfigSecret(t, "hana-clientconfig", "hana", []string{l262Group}, base, "1"))
	env := l262Setup(t, l262Opts{extraUsers: []string{"hana"}, secrets: secrets})
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, n+1)

	for _, gvr := range []schema.GroupVersionResource{h1WidgetGVR, l262TargetGVR} {
		baseN := len(enumerateBasePrewarmTargetsFn(gvr, "list"))
		start := time.Now()
		all := enumeratePrewarmTargetsForGVRFn(gvr, "list")
		cost := time.Since(start)
		learned := l262LearnedTargets(gvr)
		t.Logf("F5 %s: base targets=%d learned targets=%d (registry %d classes) wrapper cost=%v",
			gvr.Resource, baseN, len(all)-baseN, n+1, cost)
		if len(learned) != 1 || learned["hana"] != 1 {
			t.Fatalf("F5 RED: %d same-group users + 1 user with an extra binding must add EXACTLY one learned "+
				"target (hana) for %s; got %v", n, gvr.Resource, learned)
		}
	}
	l262Boot(t, env, seedModeBoot)
	if seeded, unseeded := cache.LearnedAdmissionStats(); seeded != 1 || unseeded != 0 {
		t.Fatalf("F5: seeded=%d unseeded_capacity=%d, want 1/0", seeded, unseeded)
	}
	if r, s, _ := cache.LearnedClassCounts(); r != n+1 || s != n+1 {
		t.Fatalf("F5: registered=%d from_secrets=%d, want %d", r, s, n+1)
	}
	if w, k := l262Warm(t, env, l262CustomerCtx("hana", []string{l262Group})); w != k {
		t.Fatalf("F5 control: hana warm %d/%d", w, k)
	}
	if w, k := l262Warm(t, env, l262CustomerCtx("member7", []string{l262Group})); w != k {
		t.Fatalf("F5: a same-group member is served by the representative: warm %d/%d", w, k)
	}
}
