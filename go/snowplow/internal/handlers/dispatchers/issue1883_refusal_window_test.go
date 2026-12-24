// issue1883_refusal_window_test.go — #1883: a refusal stored under an RBAC class
// is right for as long as that class can be derived, WITH NO FURTHER EVENT.
//
// A list the evaluator refused to an identity is no longer a dependency of the
// identity's cell (resolve.go, recordReadEdge). Nothing marks that cell when
// the list changes, and a tracked cell has no TTL (#1724). So the refusal in its
// body is corrected by one thing only: the change of rights moves the identity
// to another key. Two comments in the code say an evaluation can be wrong while
// the RBAC snapshot is being rebuilt (rbac/evaluate.go "a deny can be
// TRANSIENTLY WRONG under snapshot churn", internal_dispatch.go
// internalDispatchRBACSnapshotUnpublished "self-heals on the next refresh
// cycle"), and issue1458_class_property_test.go reads only once a publish has
// settled. This test reads in that window.
//
// THE PROPERTY. Over random histories of Roles, ClusterRoles, RoleBindings and
// ClusterRoleBindings, several events per rebuild, some landing INSIDE it: every
// verdict vector evaluated and "stored" under a class at any moment — before the
// rebuild reads the indexers, before it publishes, between the publish and the
// sub-generation bumps, and from free-running readers — equals the true one of
// every identity that derives that class once the writer is at rest. "Stored"
// is what every identity-bound Put does: the class is read before and after the
// evaluation and the write is dropped when it moved (identityClassDrift).
//
// The truth is this file's own model of the RBAC objects, not the evaluator.
//
// WHAT IS TRANSIENT, AND HOW FAR. The objects change before the snapshot does: a
// stored refusal is out of date until the publish that is already on its way (a
// role change moves the class in that very publish, rbac_role_rotation.go). The
// test counts those reads (they prove it looks into the window) and requires
// each to be gone when the writer rests, with no event sent for it.
//
// ALSO IN THE WORLDS: a role created after the binding that names it, a role
// deleted and created again, a binding deleted and created again under its
// name, a label-only update (moves no class), and an aggregated ClusterRole:
// the fake apiserver has no aggregation controller, so the test writes the
// parent's rules a random moment after the member's, as the controller does.
//
// Mutations, RED here: the bumps applied before the publish; the pending set
// taken at the flush instead of before the read (pre-#703); a role's ADD, UPDATE
// or DELETE not bumping.
package dispatchers

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/testsupport/fakewatch"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

var (
	i1883CRGVR  = schema.GroupVersionResource{Group: icsRBACGroup, Version: "v1", Resource: "clusterroles"}
	i1883CRBGVR = schema.GroupVersionResource{Group: icsRBACGroup, Version: "v1", Resource: "clusterrolebindings"}
)

type i1883Role struct {
	ns, name string // ns "" = ClusterRole
	res      string // the one resource it lets list, "" = nothing
	exists   bool
	label    int
	member   *i1883Role // non-nil: an aggregated ClusterRole, its rules follow member's
}

type i1883Binding struct {
	ns, name string // ns "" = ClusterRoleBinding
	uid      int
	subject  rbacv1.Subject
	role     *i1883Role
	exists   bool
}

type i1883World struct {
	t        *testing.T
	dyn      *dynamicfake.FakeDynamicClient
	mu       sync.Mutex // guards the model, r and budget
	r        *rand.Rand
	roles    []*i1883Role
	bindings []*i1883Binding
	uids     int
	budget   int // mutations the window hooks may still send in this step
	log      []string
}

func (w *i1883World) roleClient(ro *i1883Role) dynamic.ResourceInterface {
	if ro.ns == "" {
		return w.dyn.Resource(i1883CRGVR)
	}
	return w.dyn.Resource(icsRoleGVR).Namespace(ro.ns)
}

func (w *i1883World) bindingClient(b *i1883Binding) dynamic.ResourceInterface {
	if b.ns == "" {
		return w.dyn.Resource(i1883CRBGVR)
	}
	return w.dyn.Resource(icsRBGVR).Namespace(b.ns)
}

func i1883Unstructured(o any) *unstructured.Unstructured {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(o)
	if err != nil {
		panic(err)
	}
	return &unstructured.Unstructured{Object: m}
}

func (ro *i1883Role) object() *unstructured.Unstructured {
	meta := metav1.ObjectMeta{Namespace: ro.ns, Name: ro.name, Labels: map[string]string{"n": fmt.Sprint(ro.label)}}
	var rules []rbacv1.PolicyRule
	if ro.res != "" {
		rules = []rbacv1.PolicyRule{{Verbs: []string{"list"}, APIGroups: []string{""}, Resources: []string{ro.res}}}
	}
	if ro.ns == "" {
		cr := &rbacv1.ClusterRole{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "ClusterRole"}, ObjectMeta: meta, Rules: rules}
		if ro.member != nil {
			cr.AggregationRule = &rbacv1.AggregationRule{ClusterRoleSelectors: []metav1.LabelSelector{{MatchLabels: map[string]string{"m": ro.member.name}}}}
		}
		return i1883Unstructured(cr)
	}
	return i1883Unstructured(&rbacv1.Role{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "Role"}, ObjectMeta: meta, Rules: rules})
}

func (b *i1883Binding) object() *unstructured.Unstructured {
	meta := metav1.ObjectMeta{Namespace: b.ns, Name: b.name, UID: types.UID(fmt.Sprintf("uid-%s-%d", b.name, b.uid))}
	kind := "Role"
	if b.role.ns == "" {
		kind = "ClusterRole"
	}
	ref := rbacv1.RoleRef{APIGroup: icsRBACGroup, Kind: kind, Name: b.role.name}
	if b.ns == "" {
		return i1883Unstructured(&rbacv1.ClusterRoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: meta, Subjects: []rbacv1.Subject{b.subject}, RoleRef: ref})
	}
	return i1883Unstructured(&rbacv1.RoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: icsRBACGroup + "/v1", Kind: "RoleBinding"},
		ObjectMeta: meta, Subjects: []rbacv1.Subject{b.subject}, RoleRef: ref})
}

// i1883Publish is icsPublish for a world of UNSTRUCTURED objects, so the fake's
// scheme does not know the RBAC types: with them registered, the fake builds a
// typed list and cannot put an unstructured object into it (every LIST fails and
// no informer syncs), and seeding typed objects instead loses the DELETE event of
// each seed no one updated (the reflector drops a watch event of another type).
// The barrier covers the four kinds this world has, so nothing is lost between
// the list and the watch.
func i1883Publish(t *testing.T, objs []runtime.Object) *dynamicfake.FakeDynamicClient {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	cache.ResetResolvedCacheForTest()
	t.Cleanup(cache.ResetResolvedCacheForTest)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		i1883CRGVR: "ClusterRoleList", i1883CRBGVR: "ClusterRoleBindingList", icsRoleGVR: "RoleList", icsRBGVR: "RoleBindingList",
		icsRAGVR: "RESTActionList",
	}, objs...)
	watches := fakewatch.Install(dyn)
	ctx, cancel := context.WithCancel(context.Background())
	rw, err := cache.NewResourceWatcher(ctx, dyn)
	if err != nil {
		cancel()
		t.Fatalf("HARNESS: NewResourceWatcher: %v", err)
	}
	prev := cache.Global()
	t.Cleanup(func() {
		rw.Stop()
		cancel()
		cache.SetGlobal(prev)
		cache.PublishRBACSnapshotForTest(nil)
		cache.ResetPendingSubGenBumpsForTest()
		cache.ResetRBACSubGenForTest()
	})
	must := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("HARNESS: %s: %v", what, err)
		}
	}
	must("sync", rw.WaitForCacheSync(ctx, 30*time.Second))
	must("watches", watches.WaitFor(30*time.Second, i1883CRGVR.Resource, i1883CRBGVR.Resource, icsRoleGVR.Resource, icsRBGVR.Resource))
	must("first publish", rw.WaitInitialRBACPublishForTest(30*time.Second))
	cache.RebuildRBACSnapshotForTest(rw)
	must("quiesce", cache.WaitRBACRebuildQuiesceForTest(30*time.Second))
	// The state after boot, as icsPublish: the bindings index is built, the
	// sub-generations are at zero.
	cache.ResetBindingsByGVRIndexForTest()
	t.Cleanup(cache.ResetBindingsByGVRIndexForTest)
	var navigated []schema.GroupVersionResource
	for _, res := range icsResources {
		navigated = append(navigated, schema.GroupVersionResource{Version: "v1", Resource: res})
	}
	cache.SeedBindingsIndexFromSnapshotForTest(append(navigated, icsRAGVR))
	cache.ResetPendingSubGenBumpsForTest()
	cache.ResetRBACSubGenForTest()
	cache.SetGlobal(rw)
	return dyn
}

func i1883Subject(r *rand.Rand) rbacv1.Subject {
	switch r.Intn(6) {
	case 0:
		return rbacv1.Subject{Kind: "ServiceAccount", Namespace: "ns-a", Name: "sa0"}
	case 1:
		return rbacv1.Subject{Kind: "Group", APIGroup: icsRBACGroup, Name: []string{"system:serviceaccounts", "system:serviceaccounts:ns-a", "system:authenticated"}[r.Intn(3)]}
	default:
		return icsRandomSubject(r)
	}
}

func i1883Identities() []icsIdentity {
	return []icsIdentity{
		{"ics-u0", nil}, {"ics-u0", []string{"ics-g0"}}, {"ics-u0", []string{"ics-g0", "ics-g1"}},
		{"ics-u1", nil}, {"ics-u1", []string{"ics-g1"}}, {"ics-u1", []string{"ics-g2", "ics-g0"}},
		{"ics-u2", []string{"ics-g2"}}, {"ics-none", nil},
		{"system:serviceaccount:ns-a:sa0", []string{"system:serviceaccounts", "system:serviceaccounts:ns-a"}},
	}
}

var i1883Scopes = []string{"", "ns-a", "ns-b"}

// truth is the identity's vector of permitted lists from the model.
func (w *i1883World) truth(id icsIdentity) string {
	matches := func(s rbacv1.Subject) bool {
		switch s.Kind {
		case "User":
			return s.Name == id.user
		case "ServiceAccount":
			return "system:serviceaccount:"+s.Namespace+":"+s.Name == id.user
		}
		if s.Name == "system:authenticated" {
			return true
		}
		for _, g := range id.groups {
			if g == s.Name {
				return true
			}
		}
		return false
	}
	var b strings.Builder
	for _, ns := range i1883Scopes {
		for _, res := range icsResources {
			for _, bd := range w.bindings {
				if bd.exists && bd.role.exists && bd.role.res == res && (bd.ns == "" || bd.ns == ns) && matches(bd.subject) {
					fmt.Fprintf(&b, "%s/%s;", ns, res)
					break
				}
			}
		}
	}
	return b.String()
}

// i1883Vector is the same vector from the real evaluator, and whether every
// check was decided.
func i1883Vector(id icsIdentity) (string, bool) {
	var b strings.Builder
	for _, ns := range i1883Scopes {
		for _, res := range icsResources {
			ok, _, err := rbac.EvaluateRBAC(context.Background(), rbac.CollectionCheck(id.user, id.groups,
				schema.GroupVersionResource{Version: "v1", Resource: res}, ns, ""))
			if err != nil {
				return "", false
			}
			if ok {
				fmt.Fprintf(&b, "%s/%s;", ns, res)
			}
		}
	}
	return b.String(), true
}

// mutate sends one random change (the caller holds w.mu).
func (w *i1883World) mutate() {
	ctx := context.Background()
	must := func(what string, err error) {
		if err != nil {
			w.t.Errorf("%s: %v", what, err)
		}
		w.log = append(w.log, what)
	}
	put := func(ro *i1883Role, what string) {
		_, err := w.roleClient(ro).Update(ctx, ro.object(), metav1.UpdateOptions{})
		must(what+" "+ro.ns+"/"+ro.name+"="+ro.res, err)
	}
	if w.r.Intn(2) == 0 {
		ro := w.roles[w.r.Intn(len(w.roles))]
		switch {
		case !ro.exists:
			ro.exists = true
			if ro.member != nil {
				ro.res = ro.member.res
			}
			_, err := w.roleClient(ro).Create(ctx, ro.object(), metav1.CreateOptions{})
			must("create role "+ro.ns+"/"+ro.name+"="+ro.res, err)
		case w.r.Intn(4) == 0:
			ro.exists = false
			must("delete role "+ro.ns+"/"+ro.name, w.roleClient(ro).Delete(ctx, ro.name, metav1.DeleteOptions{}))
		case w.r.Intn(6) == 0:
			ro.label++
			put(ro, "label role")
		case ro.member != nil: // rules are the controller's: edit the member, then follow
			if m := ro.member; m.exists {
				m.res = append(icsResources, "")[w.r.Intn(len(icsResources)+1)]
				put(m, "edit member")
				if w.r.Intn(2) == 0 {
					time.Sleep(time.Duration(w.r.Intn(1500)) * time.Microsecond)
				}
				ro.res = m.res
				put(ro, "aggregate")
			}
		default:
			ro.res = append(icsResources, "")[w.r.Intn(len(icsResources)+1)]
			put(ro, "edit role")
		}
		return
	}
	b := w.bindings[w.r.Intn(len(w.bindings))]
	create := func() {
		w.uids++
		b.uid, b.exists = w.uids, true
		_, err := w.bindingClient(b).Create(ctx, b.object(), metav1.CreateOptions{})
		must("create binding "+b.ns+"/"+b.name+" "+b.subject.Name+"->"+b.role.name, err)
	}
	switch {
	case !b.exists:
		b.subject = i1883Subject(w.r)
		create()
	case w.r.Intn(2) == 0:
		b.subject = i1883Subject(w.r)
		_, err := w.bindingClient(b).Update(ctx, b.object(), metav1.UpdateOptions{})
		must("move binding "+b.ns+"/"+b.name+" to "+b.subject.Name, err)
	default:
		b.exists = false
		must("delete binding "+b.ns+"/"+b.name, w.bindingClient(b).Delete(ctx, b.name, metav1.DeleteOptions{}))
		if w.r.Intn(2) == 0 {
			create()
		}
	}
}

type i1883Stored struct {
	mu     sync.Mutex
	by     map[string]map[string]string // class -> vector -> where it was first stored
	reads  map[string]int               // by window
	refuse map[string]int
	// gained counts, per window, the reads that sit in a real transition of rights:
	// a refusal whose right the objects already give, or a verdict stored under a
	// class that also holds a refusal the verdict contradicts. Without these a
	// window only ever saw refusals that are right anyway.
	gained map[string]int
	torn   int
}

// i1883Lacks reports whether vector b permits something a refuses.
func i1883Lacks(a, b string) bool {
	for _, it := range strings.Split(b, ";") {
		if it != "" && !strings.Contains(";"+a, ";"+it+";") {
			return true
		}
	}
	return false
}

// read evaluates id and stores the vector under its class, as a resolve does.
func (s *i1883Stored) read(id icsIdentity, where string) (v string, stored bool) {
	ui := jwtutil.UserInfo{Username: id.user, Groups: id.groups}
	before := rbac.IdentityClassOf(ui).String()
	v, decided := i1883Vector(id)
	after := rbac.IdentityClassOf(ui).String()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !decided {
		return v, false
	}
	if before != after {
		s.torn++
		return v, false
	}
	s.reads[where]++
	if strings.Count(v, ";") < len(i1883Scopes)*len(icsResources) {
		s.refuse[where]++
	}
	if s.by[after] == nil {
		s.by[after] = map[string]string{}
	}
	if _, ok := s.by[after][v]; !ok {
		for other := range s.by[after] {
			if i1883Lacks(other, v) {
				s.gained[where]++
				break
			}
		}
		s.by[after][v] = where
	}
	return v, true
}

func TestIssue1883_ARefusalIsRightForAsLongAsItsClassCanBeDerived(t *testing.T) {
	const worlds, steps = 16, 14
	total := &i1883Stored{by: map[string]map[string]string{}, reads: map[string]int{}, refuse: map[string]int{}, gained: map[string]int{}}
	lagging, moved := 0, 0
	for seed := int64(1); seed <= worlds; seed++ {
		t.Run(fmt.Sprintf("world-%02d", seed), func(t *testing.T) {
			w := &i1883World{t: t, r: rand.New(rand.NewSource(1883000 + seed))}
			// Roles in two namespaces and cluster-wide; one aggregated from another;
			// one that starts absent. One binding per role and kind that may name it.
			for _, ns := range []string{"ns-a", "ns-b", ""} {
				for i := 0; i < 2; i++ {
					w.roles = append(w.roles, &i1883Role{ns: ns, name: fmt.Sprintf("r%s-%d", strings.TrimPrefix(ns, "ns-"), i),
						res: icsResources[w.r.Intn(len(icsResources))], exists: i == 0 || w.r.Intn(2) == 0})
				}
			}
			agg := &i1883Role{name: "agg", member: w.roles[4], exists: true, res: w.roles[4].res}
			w.roles = append(w.roles, agg)
			var objs []runtime.Object
			for i, ro := range w.roles {
				if ro.exists {
					objs = append(objs, ro.object())
				}
				for j, ns := range []string{ro.ns, "ns-a"} {
					if j == 1 && ro.ns != "" {
						continue
					}
					w.uids++
					b := &i1883Binding{ns: ns, name: fmt.Sprintf("b%d-%d", i, j), uid: w.uids, role: ro, subject: i1883Subject(w.r), exists: w.r.Intn(3) > 0}
					w.bindings = append(w.bindings, b)
					if b.exists {
						objs = append(objs, b.object())
					}
				}
			}
			w.dyn = i1883Publish(t, objs)

			s := &i1883Stored{by: map[string]map[string]string{}, reads: total.reads, refuse: total.refuse, gained: total.gained}
			ids := i1883Identities()
			lag := 0
			window := func(where string) func() {
				look := func(at string) {
					for _, id := range ids {
						v, stored := s.read(id, at)
						w.mu.Lock()
						now := w.truth(id)
						w.mu.Unlock()
						if stored && i1883Lacks(v, now) {
							s.mu.Lock()
							s.gained[where]++
							s.mu.Unlock()
						}
					}
				}
				return func() {
					look(where)
					// An event that lands inside this rebuild.
					w.mu.Lock()
					sent := false
					if w.budget > 0 && w.r.Intn(3) == 0 {
						w.budget--
						w.mutate()
						sent = true
					}
					w.mu.Unlock()
					if sent {
						time.Sleep(time.Millisecond) // most deliveries reach the indexer, some the handler
						look(where + "+event")
					}
				}
			}
			restore := cache.SetRebuildWindowsForTest(cache.RebuildWindowsForTest{
				BeforeRead: window("before-read"), BeforeStore: window("before-store"), AfterStore: window("after-store")})
			stop, readers := make(chan struct{}), sync.WaitGroup{}
			var once sync.Once
			end := func() { once.Do(func() { close(stop); readers.Wait(); restore() }) }
			t.Cleanup(end)
			for g := 0; g < 2; g++ {
				readers.Add(1)
				go func(g int) {
					defer readers.Done()
					for i := g; ; i++ {
						select {
						case <-stop:
							return
						default:
							s.read(ids[i%len(ids)], "free")
							time.Sleep(50 * time.Microsecond)
						}
					}
				}(g)
			}

			// wrong lists what is stored under a class an identity derives now and is
			// not its truth, and where the evaluator itself is not at the truth yet.
			wrong := func() (stored, evaluator []string) {
				w.mu.Lock()
				defer w.mu.Unlock()
				for _, id := range ids {
					want := w.truth(id)
					class := rbac.IdentityClassOf(jwtutil.UserInfo{Username: id.user, Groups: id.groups}).String()
					if v, _ := i1883Vector(id); v != want {
						evaluator = append(evaluator, fmt.Sprintf("%s: evaluated [%s] want [%s]", id, v, want))
					}
					s.mu.Lock()
					for v, where := range s.by[class] {
						if v != want {
							stored = append(stored, fmt.Sprintf("%s under class %s: stored [%s] (%s) want [%s]", id, class, v, where, want))
						}
					}
					s.mu.Unlock()
				}
				sort.Strings(stored)
				return stored, evaluator
			}
			settle := func(step int) {
				deadline, clean := time.Now().Add(10*time.Second), 0
				seenLag := false
				for {
					st, ev := wrong()
					if len(st) > 0 {
						seenLag = true
					}
					if err := cache.WaitRBACRebuildQuiesceForTest(10 * time.Second); err != nil {
						t.Fatalf("HARNESS: step %d: %v", step, err)
					}
					if len(st)+len(ev) == 0 {
						if clean++; clean == 4 {
							break
						}
					} else {
						clean = 0
					}
					if time.Now().After(deadline) {
						w.mu.Lock()
						history := strings.Join(w.log, "\n  ")
						w.mu.Unlock()
						if len(ev) > 0 {
							// The evaluator is not at the truth: a change never arrived. That
							// says nothing about what is stored.
							t.Fatalf("HARNESS: step %d: the evaluator does not reach the objects' state:\n  %s\nhistory:\n  %s", step, strings.Join(ev, "\n  "), history)
						}
						t.Fatalf("PROPERTY VIOLATED: step %d: with the snapshot writer at rest and no event to come, wrong and still served:\n  %s\nhistory:\n  %s",
							step, strings.Join(st, "\n  "), history)
					}
					time.Sleep(time.Millisecond)
				}
				if seenLag {
					lag++
				}
			}
			settle(0)
			last := map[string]string{}
			for step := 1; step <= steps; step++ {
				w.mu.Lock()
				w.budget = w.r.Intn(4)
				for n := 1 + w.r.Intn(3); n > 0; n-- {
					w.mutate()
				}
				w.mu.Unlock()
				settle(step)
				w.mu.Lock()
				for _, id := range ids {
					if v := w.truth(id); last[id.String()] != v {
						last[id.String()] = v
						moved++
					}
				}
				w.mu.Unlock()
			}
			end()
			lagging += lag
			total.torn += s.torn
		})
	}
	t.Logf("worlds=%d steps=%d; identities whose rights moved=%d; reads by window=%v; of them with a refusal=%v; "+
		"of them while a right was arriving=%v; "+
		"dropped because the class moved during the read=%d; steps in which a stored answer was out of date until its bump=%d",
		worlds, steps, moved, total.reads, total.refuse, total.gained, total.torn, lagging)
	for _, where := range []string{"before-read", "before-store", "after-store"} {
		if !t.Failed() && total.gained[where] == 0 {
			t.Errorf("VACUOUS: no refusal was read in window %q while the right to it was arriving", where)
		}
	}
	if !t.Failed() && (moved == 0 || lagging == 0) {
		t.Errorf("VACUOUS: moved=%d lagging=%d", moved, lagging)
	}
}
