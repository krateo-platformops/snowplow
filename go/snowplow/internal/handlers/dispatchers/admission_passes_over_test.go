package dispatchers

// admission_passes_over_test.go — who of the known people is prepared.
//
// The harness is that of learned_identity_262_harness_test.go. Every decision is
// taken by the production code from the real registry and the real store; a test sets
// only the free room (in entries of the store's mean size), the cost of a unit and,
// where no seed pass runs, what was prepared before.

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// admissionRoom leaves free room for n entries of the store's mean size.
func admissionRoom(t *testing.T, n int64) {
	t.Helper()
	const limit = int64(1) << 40
	restore := cache.SetAdmissionRuntimeSeamsForTest(
		func() int64 { return limit },
		func() int64 {
			avg := max(cache.ResolvedCache().Load().MeanEntryBytes(), 1)
			return limit - limit/8 - (n*avg + avg/2)
		})
	t.Cleanup(restore)
}

func admissionSecret(t *testing.T, user string, groups []string, at time.Time, rv string) *corev1.Secret {
	t.Helper()
	return l262ClientconfigSecret(t, user+"-clientconfig", user, groups, at, rv)
}

// admissionStart signs the people in, the first of them last (so it is the first the
// decision asks), and prepares all of them. Each has 2 widgets and 2 RESTActions.
func admissionStart(t *testing.T, o l262Opts, people []string, groupsOf map[string][]string) *l262Env {
	t.Helper()
	registerS258WideningHook(t)
	t.Cleanup(cache.SetAdmissionRuntimeSeamsForTest(func() int64 { return 1 << 60 }, func() int64 { return 0 }))
	for i, u := range people {
		o.secrets = append(o.secrets, admissionSecret(t, u, groupsOf[u], time.Now().Add(-time.Duration(i+1)*time.Hour), "1"))
	}
	o.widgets, o.ras = 2, 2
	env := l262Setup(t, o)
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, len(people))
	// Twice: the first pass starts with an empty store and a guessed size per entry.
	l262Boot(t, env, seedModeBoot)
	l262Boot(t, env, seedModeBoot)
	_ = cache.DrainPendingLearnedClasses()
	for _, u := range people {
		if w, n := l262Warm(t, env, l262CustomerCtx(u, groupsOf[u])); w != n || n != 4 {
			t.Fatalf("PRECONDITION: with ample room everybody is prepared, %s has %d/%d, want 4/4", u, w, n)
		}
	}
	return env
}

// admissionBoot is admissionStart where everybody has a binding, and so rights, of
// their own.
func admissionBoot(t *testing.T, people []string, groupsOf map[string][]string, later ...string) *l262Env {
	t.Helper()
	return admissionStart(t, l262Opts{extraUsers: slices.Concat(people, later)}, people, groupsOf)
}

// admissionBind binds one more role to the subject, through the real informer and
// flush, and returns the change of rights. who is somebody whose keys must move.
func admissionBind(t *testing.T, env *l262Env, kind, subject string, who context.Context) cache.RotatedSubjectSet {
	t.Helper()
	before, _ := l262Keys(t, env, who)
	s258ResetSink()
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&rbacv1.RoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Namespace: l262XNS, Name: "admission-" + subject, UID: types.UID("uid-admission-" + subject)},
		Subjects:   []rbacv1.Subject{{Kind: kind, APIGroup: "rbac.authorization.k8s.io", Name: subject}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "l262-extra"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.dyn.Resource(l262RBGVR).Namespace(l262XNS).Create(context.Background(),
		&unstructured.Unstructured{Object: obj}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	rotatedFor := s258RotatedFor
	if kind == "Group" {
		rotatedFor = s258RotatedForGroup
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if rotated, ok := rotatedFor(subject); ok {
			if after, _ := l262Keys(t, env, who); after[0] == before[0] {
				t.Fatal("PRECONDITION: the new binding must move the keys")
			}
			return rotated
		}
		if time.Now().After(deadline) {
			t.Fatal("PRECONDITION: the new binding never produced a change of rights")
		}
		cache.RebuildRBACSnapshotForTest(env.rw)
	}
}

// admissionSeen makes user the person seen last.
func admissionSeen(t *testing.T, user string, groups []string) {
	t.Helper()
	cache.ObserveLiveIdentity(user, groups, time.Now().Add(time.Hour))
	if s := cache.LearnedIdentitiesSnapshot(); len(s) == 0 || s[0].Username != user {
		t.Fatalf("PRECONDITION: %s must be the person seen last", user)
	}
}

func admissionWantAdmitted(t *testing.T, when string, groupsOf map[string][]string, want map[string]bool) {
	t.Helper()
	for u, w := range want {
		if got := learnedClassAdmitted(cache.LearnedClassKey(u, groupsOf[u])); got != w {
			t.Errorf("RED: %s, %s admitted=%v, want %v", when, u, got, w)
		}
	}
}

// admissionReseed runs the pass a change of rights starts, and wants all of user's
// parts prepared after it.
func admissionReseed(t *testing.T, env *l262Env, rotated cache.RotatedSubjectSet, user string, groups []string) {
	t.Helper()
	if err := rePrewarmRBACShift(context.Background(), env.deps, rotated); err != nil {
		t.Fatalf("rePrewarmRBACShift: %v", err)
	}
	if w, n := l262Warm(t, env, l262CustomerCtx(user, groups)); w != n {
		t.Errorf("RED: after a change of %s's rights %d/%d of the parts are prepared again, want all", user, w, n)
	}
}

// Who is prepared stays admitted when the registry grows and no room is left, and is
// prepared again after a change of rights.
func TestAdmission_ThePreparedAreReseededAfterAChangeOfRights(t *testing.T) {
	const auditors = "admission-auditors" // held by ada, bound by nothing yet
	devs := []string{l262Group}
	groupsOf := map[string][]string{"ada": {l262Group, auditors}, "ben": devs, "cleo": devs, "nora": devs}
	env := admissionBoot(t, []string{"cleo", "ben", "ada"}, groupsOf, "nora")

	admissionRoom(t, 2) // a person needs 4
	if _, err := env.kube.CoreV1().Secrets(l262AuthnNS).Create(context.Background(),
		admissionSecret(t, "nora", devs, time.Now(), "1"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	l262WaitLearned(t, 4)
	if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
		t.Fatalf("rePrewarmLearnedClasses: %v", err)
	}
	admissionWantAdmitted(t, "with four people registered and room for none", groupsOf,
		map[string]bool{"ada": true, "ben": true, "cleo": true, "nora": false})
	if in, out := cache.LearnedAdmissionStats(); in != 3 || out != 1 {
		t.Errorf("RED: %d admitted and %d left out, want 3 and 1", in, out)
	}

	rotated := admissionBind(t, env, "Group", auditors, l262CustomerCtx("ada", groupsOf["ada"]))
	admissionReseed(t, env, rotated, "ada", groupsOf["ada"])
}

// People with the same rights share their parts: they are prepared for all of them,
// whichever of them the order names.
func TestAdmission_PeopleWithTheSameRightsShareWhatIsPrepared(t *testing.T) {
	const crew = "admission-crew"
	team := []string{l262Group, crew}
	groupsOf := map[string][]string{"ada": team, "bob": team}
	env := admissionStart(t, l262Opts{groupCohorts: []string{crew}}, []string{"ada", "bob"}, groupsOf)
	admissionWantAdmitted(t, "PRECONDITION: with ada first in the order", groupsOf, map[string]bool{"ada": true, "bob": false})

	admissionRoom(t, 2) // the team needs 4
	admissionSeen(t, "bob", team)
	l262Boot(t, env, seedModeKeepwarm)
	admissionWantAdmitted(t, "with bob first in the order", groupsOf, map[string]bool{"ada": false, "bob": true})

	admissionSeen(t, "ada", team)
	rotated := admissionBind(t, env, "Group", crew, l262CustomerCtx("bob", team))
	admissionReseed(t, env, rotated, "bob", team)
}

// A person whose rights equal a representative's is prepared through it, and stays
// prepared with a binding of their own.
func TestAdmission_APersonOfARepresentativeGetsABindingOfTheirOwn(t *testing.T) {
	devs := []string{l262Group}
	groupsOf := map[string][]string{"ada": devs}
	env := admissionStart(t, l262Opts{}, []string{"ada"}, groupsOf)
	if n := len(l262LearnedTargets(h1WidgetGVR)); n != 0 {
		t.Fatalf("PRECONDITION: ada is prepared through the representative, got %d classes of their own", n)
	}

	admissionRoom(t, 2) // ada needs 4
	rotated := admissionBind(t, env, "User", "ada", l262CustomerCtx("ada", devs))
	admissionReseed(t, env, rotated, "ada", devs)
	admissionWantAdmitted(t, "with a binding of their own", groupsOf, map[string]bool{"ada": true})
}

// Who leaves a representative that others stay on takes nothing along: its parts are
// still in use, so new ones need room, at this pass and at the next.
func TestAdmission_WhoLeavesOthersOnARepresentativeNeedsRoom(t *testing.T) {
	devs := []string{l262Group}
	groupsOf := map[string][]string{"ada": devs, "bob": devs}
	env := admissionStart(t, l262Opts{}, []string{"ada", "bob"}, groupsOf)
	if n := len(l262LearnedTargets(h1WidgetGVR)); n != 0 {
		t.Fatalf("PRECONDITION: both are prepared through the representative, got %d classes of their own", n)
	}

	admissionRoom(t, 2) // ada needs 4
	rotated := admissionBind(t, env, "User", "ada", l262CustomerCtx("ada", devs))
	if err := rePrewarmRBACShift(context.Background(), env.deps, rotated); err != nil {
		t.Fatalf("rePrewarmRBACShift: %v", err)
	}
	admissionWantAdmitted(t, "with a binding of ada's own", groupsOf, map[string]bool{"ada": false})
	l262Boot(t, env, seedModeKeepwarm)
	admissionWantAdmitted(t, "at the pass after it", groupsOf, map[string]bool{"ada": false})
	if w, n := l262Warm(t, env, l262CustomerCtx("bob", devs)); w != n {
		t.Errorf("RED: %d/%d of bob's parts are prepared, want all", w, n)
	}
}

// Who comes to a representative takes nothing along either: the parts they shared
// before stay prepared for the others.
func TestAdmission_WhoComesToARepresentativeLeavesTheOthersTheirParts(t *testing.T) {
	devs := []string{l262Group}
	groupsOf := map[string][]string{"ada": devs, "bob": devs}
	env := admissionStart(t, l262Opts{extraUsers: []string{"ada"}}, []string{"ada", "bob"}, groupsOf)
	resetLearnedAdmissionForTest()
	shared := &preparedCells{units: 4} // from when bob had ada's binding too
	for u, groups := range groupsOf {
		admissionPrepared(u, groups, shared)
	}

	admissionRoom(t, 2) // ada needs 4
	l262Boot(t, env, seedModeKeepwarm)
	admissionWantAdmitted(t, "with bob on the representative", groupsOf, map[string]bool{"ada": true, "bob": false})
}

// One set of parts counts once: when a team no longer has the same rights, its larger
// part keeps the set, and the others need room like anybody new.
func TestAdmission_ASharedSetCountsOnce(t *testing.T) {
	const crew = "admission-crew"
	team := []string{l262Group, crew}
	groupsOf := map[string][]string{"ada": team, "bob": team, "cleo": team}
	env := admissionStart(t, l262Opts{groupCohorts: []string{crew}}, []string{"cleo", "ada", "bob"}, groupsOf)

	admissionRoom(t, 2) // the team and cleo need 4 each
	rotated := admissionBind(t, env, "User", "cleo", l262CustomerCtx("cleo", team))
	if err := rePrewarmRBACShift(context.Background(), env.deps, rotated); err != nil {
		t.Fatalf("rePrewarmRBACShift: %v", err)
	}
	admissionWantAdmitted(t, "with a binding of cleo's own", groupsOf, map[string]bool{"ada": true, "cleo": false})
	if in, out := cache.LearnedAdmissionStats(); in != 1 || out != 1 {
		t.Errorf("RED: %d admitted and %d left out, want 1 and 1", in, out)
	}

	// Once cleo has had room, the parts count as prepared from then on.
	admissionRoom(t, 4)
	admissionReseed(t, env, rotated, "cleo", team)
	admissionRoom(t, 0)
	l262Boot(t, env, seedModeKeepwarm)
	admissionWantAdmitted(t, "after both were prepared", groupsOf, map[string]bool{"ada": true, "cleo": true})
}

// A new sign-in is prepared by its own pass, and needs no room at the next one.
func TestAdmission_ANewSignInIsChargedOnce(t *testing.T) {
	groupsOf := admissionGroups([]string{"ada", "nora"})
	env := admissionBoot(t, []string{"ada"}, groupsOf, "nora")
	if _, err := env.kube.CoreV1().Secrets(l262AuthnNS).Create(context.Background(),
		admissionSecret(t, "nora", groupsOf["nora"], time.Now(), "1"), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	l262WaitLearned(t, 2)

	admissionRoom(t, 4)
	if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
		t.Fatalf("rePrewarmLearnedClasses: %v", err)
	}
	if w, n := l262Warm(t, env, l262CustomerCtx("nora", groupsOf["nora"])); w != n {
		t.Fatalf("RED: %d/%d of the new parts are prepared, want all", w, n)
	}
	admissionRoom(t, 0)
	l262Boot(t, env, seedModeKeepwarm)
	admissionWantAdmitted(t, "at the next pass, with no room left", groupsOf, map[string]bool{"ada": true, "nora": true})
}

// admissionPass is one pass in which each person has the given widgets and
// RESTActions to prepare.
func admissionPass(units map[string][2]int) *learnedPass {
	lp := newLearnedPass()
	for u, n := range units {
		k := cache.LearnedClassKey(u, []string{l262Group})
		lp.wUnits[k], lp.rUnits[k], lp.pop[k] = n[0], n[1], 1
	}
	return lp
}

// admissionNames gives the people behind the decision's class keys, in its order.
func admissionNames(d learnedDecision, people []string) []string {
	out := []string{}
	for _, k := range d.order {
		for _, u := range people {
			if cache.LearnedClassKey(u, []string{l262Group}) == k {
				out = append(out, u)
			}
		}
	}
	return out
}

func admissionGroups(people []string) map[string][]string {
	m := map[string][]string{}
	for _, u := range people {
		m[u] = []string{l262Group}
	}
	return m
}

// admissionPrepared makes cells the set prepared for user.
func admissionPrepared(user string, groups []string, cells *preparedCells) {
	learnedPrepared[cache.LearnedClassKey(user, groups)] = cells
}

// admissionHeld says what is prepared, in units per person, when no seed pass wrote it.
func admissionHeld(units map[string]int) {
	resetLearnedAdmissionForTest()
	for u, n := range units {
		admissionPrepared(u, []string{l262Group}, &preparedCells{units: n})
	}
}

// admissionWork works through n units of a person, as a seed pass does.
func admissionWork(lp *learnedPass, user string, n int) {
	for range n {
		lp.room.workedThrough(cache.LearnedClassKey(user, []string{l262Group}))
	}
}

// admissionCheck takes one decision of the pass and compares who is admitted.
func admissionCheck(t *testing.T, when string, lp *learnedPass, want ...string) {
	t.Helper()
	if got := admissionNames(lp.decide(0, 0, 0, false), []string{"a", "b", "c", "d"}); !slices.Equal(got, want) {
		t.Fatalf("RED: %s: admitted %v, want %v", when, got, want)
	}
}

// One who doesn't fit is passed over and takes nothing; the order is kept, and what is
// admitted never exceeds the time or the room.
func TestAdmission_OneWhoDoesntFitIsPassedOver(t *testing.T) {
	people := []string{"a", "b", "c", "d"} // the order the decision asks them in
	admissionBoot(t, people, admissionGroups(people))
	unit := keepwarmSweepInterval() / 100 // a widget; a RESTAction costs ten

	for _, tc := range []struct {
		name       string
		room       int64
		held       map[string]int // units prepared before
		units      map[string][2]int
		unmeasured bool
		want       []string
		bound      string
	}{
		{name: "too big for the room", room: 10, units: map[string][2]int{"a": {12}, "b": {4}, "c": {8}, "d": {6}},
			want: []string{"b", "d"}, bound: "memory"},
		{name: "too much time", room: 1000, units: map[string][2]int{"a": {101}, "b": {60}, "c": {50}, "d": {40}},
			want: []string{"b", "d"}, bound: "engine"},
		{name: "too much time takes no room", room: 12, units: map[string][2]int{"a": {0, 11}, "b": {6}, "c": {2}, "d": {4}},
			want: []string{"b", "c", "d"}, bound: "engine"},
		{name: "too big for the room takes no time", room: 12, units: map[string][2]int{"a": {99}, "b": {4}, "c": {4}, "d": {4}},
			want: []string{"b", "c", "d"}, bound: "memory"},
		{name: "no room left, two already prepared", room: 0, held: map[string]int{"c": 4, "d": 4},
			units: map[string][2]int{"a": {4}, "b": {4}, "c": {4}, "d": {4}}, want: []string{"c", "d"}, bound: "memory"},
		{name: "already prepared, but too much time", room: 0, held: map[string]int{"a": 101, "b": 40, "c": 61, "d": 60},
			units: map[string][2]int{"a": {101}, "b": {40}, "c": {61}, "d": {60}}, want: []string{"b", "d"}, bound: "engine"},
		{name: "units added to the prepared take room", room: 10, held: map[string]int{"b": 4},
			units: map[string][2]int{"a": {4}, "b": {10}, "c": {4}, "d": {4}}, want: []string{"a", "b"}, bound: "memory"},
		{name: "too much time, and units added since, take no room", room: 20, held: map[string]int{"a": 2},
			units: map[string][2]int{"a": {2, 38}, "b": {4}}, want: []string{"b"}, bound: "engine"},
		{name: "units added to the prepared, no room left", room: 0, held: map[string]int{"b": 4, "c": 4},
			units: map[string][2]int{"a": {4}, "b": {5}, "c": {5}, "d": {4}}, want: []string{"b", "c"}, bound: "memory"},
		{name: "nothing measured yet: the first who fits, alone", room: 10, unmeasured: true,
			units: map[string][2]int{"a": {12}, "b": {4}, "c": {4}, "d": {4}}, want: []string{"b"}, bound: "probe"},
		{name: "nobody fits", room: 3, units: map[string][2]int{"a": {4}, "b": {4}, "c": {4}, "d": {4}},
			want: []string{}, bound: "memory"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			admissionRoom(t, tc.room)
			resetSeedUnitCostForTest()
			if !tc.unmeasured {
				widgetUnitCost.add(unit)
				raUnitCost.add(10 * unit)
			}
			admissionHeld(tc.held)

			d := admissionPass(tc.units).decide(0, 0, 0, false)
			got := admissionNames(d, people)
			if !slices.Equal(got, tc.want) || d.bound != tc.bound || d.probe != tc.unmeasured {
				t.Fatalf("RED: admitted %v, bound %q, probe %v; want %v, %q, %v",
					got, d.bound, d.probe, tc.want, tc.bound, tc.unmeasured)
			}
			if tc.unmeasured {
				return
			}
			var used time.Duration
			for _, u := range got {
				used += time.Duration(tc.units[u][0]+10*tc.units[u][1]) * unit
			}
			if d.used != used || used > d.budget {
				t.Fatalf("RED: the admitted take %v, the decision counted %v of %v", used, d.used, d.budget)
			}
		})
	}
}

// From decision to decision: the cells a pass writes don't count against the people it
// admitted, the admitted stay when the order changes, and a sign-in that ended leaves
// its place to the next who fits.
func TestAdmission_WhoIsInStaysFromDecisionToDecision(t *testing.T) {
	people := []string{"a", "b", "c", "d"}
	env := admissionBoot(t, people, admissionGroups(people))
	resetLearnedAdmissionForTest()
	units := map[string][2]int{"a": {12}, "b": {4}, "c": {4}, "d": {4}}

	admissionRoom(t, 10)
	lp := admissionPass(units)
	admissionCheck(t, "the first decision", lp, "b", "c")
	admissionWork(lp, "b", 4)
	admissionWork(lp, "c", 4)
	admissionRoom(t, 0)
	admissionCheck(t, "the same pass, after it filled the room", lp, "b", "c")
	admissionCheck(t, "the next pass", admissionPass(units), "b", "c")

	secrets := env.kube.CoreV1().Secrets(l262AuthnNS)
	if _, err := secrets.Update(context.Background(),
		admissionSecret(t, "d", []string{l262Group}, time.Now(), "2"), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	l1646WaitFor(t, "d to be the newest sign-in", func() bool {
		s := cache.LearnedIdentitiesSnapshot()
		return len(s) == len(people) && s[0].Username == "d"
	})
	admissionCheck(t, "d signed in again", admissionPass(units), "b", "c")
	admissionCheck(t, "and once more", admissionPass(units), "b", "c")

	if err := secrets.Delete(context.Background(), "b-clientconfig", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	l262WaitLearned(t, len(people)-1)
	admissionCheck(t, "b's sign-in ended, its parts still there", admissionPass(units), "c")
	admissionRoom(t, 4)
	admissionCheck(t, "b's parts gone", admissionPass(units), "d", "c")
}

// Admitted isn't prepared: room counts as used only once the parts are written, so
// decisions without a pass that writes don't give out the same room again.
func TestAdmission_TheSameRoomIsGivenOutOnce(t *testing.T) {
	people := []string{"a", "b", "c", "d"}
	admissionBoot(t, people, admissionGroups(people))
	resetLearnedAdmissionForTest()
	units := map[string][2]int{"a": {4}, "b": {4}, "c": {4}, "d": {4}}

	admissionRoom(t, 4)
	admissionCheck(t, "the first decision", admissionPass(units), "a")
	admissionCheck(t, "the second, nothing written yet", admissionPass(units), "a")
	admissionCheck(t, "the third", admissionPass(units), "a")

	admissionRoom(t, 8)
	lp := admissionPass(units)
	admissionCheck(t, "room for two", lp, "a", "b")
	admissionWork(lp, "a", 4)
	admissionWork(lp, "b", 1)
	admissionRoom(t, 3) // the pass was cut: 5 of 8 written
	admissionCheck(t, "after a pass that was cut", admissionPass(units), "a", "b")
}

// A decision without time leaves people out, but what is prepared for them stays
// prepared: the next decision with enough time doesn't ask for room again.
func TestAdmission_OneDecisionWithoutTimeMakesNobodyNew(t *testing.T) {
	people := []string{"a", "b", "c", "d"}
	admissionBoot(t, people, admissionGroups(people))
	resetSeedUnitCostForTest()
	widgetUnitCost.add(keepwarmSweepInterval() / 100)
	units := map[string][2]int{"a": {4}, "b": {4}, "c": {4}, "d": {4}}
	admissionHeld(map[string]int{"b": 4, "c": 4})

	admissionRoom(t, 0)
	if d := admissionPass(units).decide(200, 0, 0, false); len(d.order) != 0 || d.bound != "engine" {
		t.Fatalf("PRECONDITION: no time for anybody, admitted %v, bound %q", admissionNames(d, people), d.bound)
	}
	admissionCheck(t, "the next decision, with time again", admissionPass(units), "b", "c")
}

// Within one pass the order is taken once, and room that was given out stays given.
func TestAdmission_OnePassKeepsItsOrderAndItsRoom(t *testing.T) {
	people := []string{"a", "b", "c", "d"}
	admissionBoot(t, people, admissionGroups(people))
	resetLearnedAdmissionForTest()
	resetSeedUnitCostForTest()
	unit := keepwarmSweepInterval() / 100
	widgetUnitCost.add(unit)

	admissionRoom(t, 1000)
	lp := admissionPass(map[string][2]int{"a": {60}, "b": {60}})
	admissionCheck(t, "time for one", lp, "a")
	admissionSeen(t, "b", []string{l262Group})
	admissionCheck(t, "the same pass, b seen last", lp, "a")
	admissionCheck(t, "the next pass", admissionPass(map[string][2]int{"a": {60}, "b": {60}}), "b")

	admissionSeen(t, "a", []string{l262Group})
	admissionRoom(t, 4)
	lp = admissionPass(map[string][2]int{"a": {2, 2}, "b": {4}})
	admissionCheck(t, "room for one", lp, "a")
	admissionWork(lp, "a", 2)
	raUnitCost.add(60 * unit)
	admissionCheck(t, "the same pass, a needs too much time now", lp)
}

// Who has prepared parts but no time for the rest takes no room for it: only the first
// phase of a, b and c fitted the time, and at the next pass there is room for d.
func TestAdmission_NoRoomIsSetAsideForWhoHasNoTime(t *testing.T) {
	people := []string{"a", "b", "c", "d"}
	admissionBoot(t, people, admissionGroups(people))
	resetLearnedAdmissionForTest()
	resetSeedUnitCostForTest()
	unit := keepwarmSweepInterval() / 100
	widgetUnitCost.add(unit)
	units := map[string][2]int{"a": {2, 30}, "b": {2, 30}, "c": {2, 30}}

	admissionRoom(t, 100)
	lp := admissionPass(units)
	admissionCheck(t, "no RESTAction measured yet", lp, "a", "b", "c")
	for _, u := range []string{"a", "b", "c"} {
		admissionWork(lp, u, 2)
	}
	raUnitCost.add(3 * unit)
	admissionCheck(t, "the same pass, with time for one", lp, "a")
	admissionWork(lp, "a", 30)

	units["d"] = [2]int{2, 30}
	admissionSeen(t, "d", []string{l262Group})
	admissionRoom(t, 40) // d needs 32
	admissionCheck(t, "the next pass, d signed in", admissionPass(units), "d")
}
