package apiref

// first_login_share_test.go: while the first-login lane works on a person, a RESTAction's
// answer is computed once for them (cache/first_login_share.go), through the real
// apiref.Resolve and the real resolve of the RESTAction. The RESTAction has one stage, which
// the test answers and counts: one call is one computation.
//
//	S1 the parts that ask at the same moment wait for one computation; a later one takes it
//	S2 the one who computes is cut: one of those who wait takes over
//	S3 a sign-out during the job, also after a call of the person: nothing is kept or taken
//	S4 other rights: an answer computed under the old ones is not taken, nor passed on when
//	   they change while it is computed
//	S5 two people at once: each gets their own, also with the other one's memory in hand
//	S6 what is not passed on, by kind
//	S7 something that the answer was built from has changed: computed anew
//	S8 who waits leaves when their own request ends; nobody waits for a failed one, and a
//	   failure doesn't end the sharing
//	S9 a cursor page, and a resolve inside another one, stay out
//	S10 memory is short and the lane's part queues: of ten requests of the person one computes

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

const shareSource = "first-login-source"

type shareRig struct {
	*i912Harness
	computed *atomic.Int64 // stage calls: computations of the RESTAction
	waits    *atomic.Int64 // parts that have begun to wait
	before   cache.FirstLoginLaneStats
}

// shareSetup: answer plays the RESTAction's one stage, with the number of the computation.
func shareSetup(t *testing.T, answer func(ctx context.Context, n int64) (string, error)) *shareRig {
	t.Helper()
	path := "/apis/templates.krateo.io/v1/namespaces/" + edge3BackingNS + "/restactions/" + inner1902
	h := newI912Harness(t, raObj1902(shareSource, map[string]any{"filter": `{v: .first.v}`, "api": []any{
		map[string]any{"name": "first", "verb": "GET", "path": path, "resolve": true},
	}}), raObj1902(inner1902, map[string]any{}))
	r := &shareRig{i912Harness: h, computed: &atomic.Int64{}, waits: &atomic.Int64{}, before: cache.FirstLoginLaneStatsSnapshot()}
	restactionsapi.RegisterNestedCallResolver(func(ctx context.Context, _ templatesv1.ObjectReference, _, _ int, _ map[string]any) ([]byte, error) {
		body, err := answer(ctx, r.computed.Add(1))
		if err != nil {
			return nil, err
		}
		return []byte(body), nil
	})
	t.Cleanup(func() { restactionsapi.RegisterNestedCallResolver(nil) })
	t.Cleanup(cache.SetShareWaitHookForTest(func() { r.waits.Add(1) }))
	t.Cleanup(cache.ResetLearnedIdentitiesForTest)
	return r
}

// signIn makes the person one whom the lane works on, with their memory on the context.
func (r *shareRig) signIn(user string, groups ...string) (context.Context, *cache.FirstLoginShare) {
	r.t.Helper()
	cache.ObserveLiveIdentity(user, groups, time.Now().Add(time.Hour))
	key := cache.LearnedClassKey(user, groups)
	cache.SetFirstLoginLaneOwned(key, true)
	if !cache.FirstLoginLaneOwns(key) {
		r.t.Fatal("SETUP: the lane must own the person")
	}
	share := cache.OpenFirstLoginShare(user, groups)
	r.t.Cleanup(share.Close)
	return cache.WithFirstLoginShare(f6CtxWithUser(r.t, user, groups), share), share
}

// part resolves the RESTAction for one part of the page.
func (r *shareRig) part(ctx context.Context, name string) (string, error) {
	out, err := r.resolve1902(ctx, "L1-share-"+name, shareSource, 0, 0)
	v, _ := out["v"].(string)
	return v, err
}

func (r *shareRig) want(what string, ctx context.Context, name, answer string, computed int64) {
	r.t.Helper()
	got, err := r.part(ctx, name)
	if err != nil || got != answer {
		r.t.Fatalf("RED: %s: got %q (%v), want %q", what, got, err, answer)
	}
	if n := r.computed.Load(); n != computed {
		r.t.Fatalf("RED: %s: computed %d time(s) so far, want %d", what, n, computed)
	}
}

func (r *shareRig) soon(what string, ok func() bool) {
	r.t.Helper()
	for end := time.Now().Add(20 * time.Second); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			r.t.Fatalf("RED: not so after 20 seconds: %s", what)
		}
	}
}

type shareGot struct {
	v   string
	err error
}

func (r *shareRig) start(ctx context.Context, name string) <-chan shareGot {
	got := make(chan shareGot, 1)
	go func() {
		v, err := r.part(ctx, name)
		got <- shareGot{v, err}
	}()
	return got
}

func (r *shareRig) end(what string, got <-chan shareGot) shareGot {
	r.t.Helper()
	select {
	case g := <-got:
		return g
	case <-time.After(20 * time.Second):
		r.t.Fatalf("RED: %s has no answer after 20 seconds", what)
		return shareGot{}
	}
}

func numbered(_ context.Context, n int64) (string, error) { return fmt.Sprintf(`{"v":"c%d"}`, n), nil }

// heldFirst holds the first computation until free is closed or its request is cut.
func heldFirst(free <-chan struct{}) func(context.Context, int64) (string, error) {
	return func(ctx context.Context, n int64) (string, error) {
		if n == 1 {
			select {
			case <-free:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return numbered(ctx, n)
	}
}

func TestFirstLoginShare_S1_OneComputationForAllPartsOfAPage(t *testing.T) {
	free := make(chan struct{})
	r := shareSetup(t, heldFirst(free))
	ctx, share := r.signIn("admin", "system:masters")
	const parts = 8
	var got [parts]<-chan shareGot
	for i := range got {
		got[i] = r.start(ctx, fmt.Sprint(i))
	}
	r.soon("all parts but one wait for the one that computes", func() bool { return r.waits.Load() == parts-1 })
	close(free)
	for i := range got {
		if g := r.end(fmt.Sprint("part ", i), got[i]); g.err != nil || g.v != "c1" {
			t.Errorf("RED: part %d got %q (%v), want the one answer c1", i, g.v, g.err)
		}
	}
	r.want("a part that comes later", ctx, "later", "c1", 1)
	now := cache.FirstLoginLaneStatsSnapshot()
	if c, o := now.SharedComputed-r.before.SharedComputed, now.SharedTakenOver-r.before.SharedTakenOver; c != 1 || o != parts {
		t.Errorf("RED: counted %d computed and %d taken over, want 1 and %d", c, o, parts)
	}
	share.Close()
	r.want("after the job", ctx, "after", "c2", 2)
	r.want("after the job, once more", ctx, "after2", "c3", 3)
}

func TestFirstLoginShare_S2_TheOneWhoComputesIsCut_OneWhoWaitsTakesOver(t *testing.T) {
	r := shareSetup(t, heldFirst(nil))
	ctx, _ := r.signIn("admin", "system:masters")
	cut, cancel := context.WithCancel(ctx)
	defer cancel()
	first := r.start(cut, "first")
	r.soon("the first computes", func() bool { return r.computed.Load() == 1 })
	a, b := r.start(ctx, "a"), r.start(ctx, "b")
	r.soon("two wait", func() bool { return r.waits.Load() == 2 })
	cancel()
	for who, got := range map[string]<-chan shareGot{"a": a, "b": b} {
		if g := r.end(who, got); g.err != nil || g.v != "c2" {
			t.Errorf("RED: %s got %q (%v), want c2 of the one who took over", who, g.v, g.err)
		}
	}
	r.end("the one who was cut", first)
	if n := r.computed.Load(); n != 2 {
		t.Errorf("RED: computed %d times, want 2: the one that was cut and one more", n)
	}
	if n := cache.FirstLoginLaneStatsSnapshot().SharedRefusedCut - r.before.SharedRefusedCut; n != 1 {
		t.Errorf("RED: %d counted as cut, want 1", n)
	}
	r.want("a later part", ctx, "later", "c2", 2)
}

// signInSecret is what a sign-in leaves in the cluster.
func signInSecret(t *testing.T, user string, groups ...string) *corev1.Secret {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: user, Organization: groups},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	data := base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: user + "-clientconfig", ResourceVersion: "1"},
		Data: map[string][]byte{"client-certificate-data": []byte(data)}}
}

// The person has made a call of their own before they sign out, as in the usual case: their
// class lives on through the JWT of that call, the share doesn't.
func TestFirstLoginShare_S3_ASignOutDuringTheJobEndsIt(t *testing.T) {
	free := make(chan struct{})
	r := shareSetup(t, heldFirst(free))
	cache.SyncLearnedFromSecretsForTest([]*corev1.Secret{signInSecret(t, "admin", "system:masters")})
	ctx, _ := r.signIn("admin", "system:masters") // their call is noted here
	first := r.start(ctx, "first")
	r.soon("the first computes", func() bool { return r.computed.Load() == 1 })
	second := r.start(ctx, "second")
	r.soon("the second waits", func() bool { return r.waits.Load() == 1 })
	cache.SyncLearnedFromSecretsForTest(nil) // the sign-out deletes the Secret
	live := false
	for _, id := range cache.LearnedIdentitiesSnapshot() {
		live = live || id.Username == "admin"
	}
	if !live {
		t.Fatal("SETUP: the class must live on through the person's call")
	}
	close(free)
	if g := r.end("the first", first); g.err != nil || g.v != "c1" {
		t.Errorf("RED: the first got %q (%v), want its own answer", g.v, g.err)
	}
	if g := r.end("the second", second); g.err != nil || g.v != "c2" {
		t.Errorf("RED: the second got %q (%v), want an answer of its own after the sign-out", g.v, g.err)
	}
	r.want("a part after the sign-out", ctx, "later", "c3", 3)
}

// moreRights binds the user to one more role, which gives them another set of rights.
func (r *shareRig) moreRights(user string, groups ...string) {
	r.t.Helper()
	digest := func() string { return rbac.SubjectBindingSetDigest(user, groups) }
	before := digest()
	crb := &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: "crb-share-extra", UID: types.UID("crb-share-extra-uid")},
		Subjects:   []rbacv1.Subject{{Kind: "User", APIGroup: "rbac.authorization.k8s.io", Name: user}},
		RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "ClusterRole", Name: "widgets-reader"},
	}
	gvr := schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}
	if _, err := r.dyn.Resource(gvr).Create(context.Background(), i411Unstructured(r.t, crb), metav1.CreateOptions{}); err != nil {
		r.t.Fatalf("SETUP: %v", err)
	}
	i411WaitFor(r.t, "the rights to change", func() bool { return digest() != before })
}

func TestFirstLoginShare_S4_AnAnswerUnderOldRightsIsNotTaken(t *testing.T) {
	r := shareSetup(t, numbered)
	ctx, _ := r.signIn("admin", "system:masters")
	r.want("the first part", ctx, "one", "c1", 1)
	r.want("the second part", ctx, "two", "c1", 1)
	r.moreRights("admin", "system:masters")
	r.want("a part after the rights have changed", ctx, "three", "c2", 2)
	r.want("the next one", ctx, "four", "c2", 2)
}

func TestFirstLoginShare_S4_RightsThatChangeDuringTheComputation(t *testing.T) {
	free := make(chan struct{})
	r := shareSetup(t, heldFirst(free))
	ctx, _ := r.signIn("admin", "system:masters")
	first := r.start(ctx, "first")
	r.soon("the first computes", func() bool { return r.computed.Load() == 1 })
	second := r.start(ctx, "second")
	r.soon("the second waits", func() bool { return r.waits.Load() == 1 })
	r.moreRights("admin", "system:masters")
	close(free)
	r.end("the first", first)
	if g := r.end("the second", second); g.err != nil || g.v != "c2" {
		t.Errorf("RED: the second got %q (%v), want c2, computed under the new rights", g.v, g.err)
	}
	if n := cache.FirstLoginLaneStatsSnapshot().SharedRefusedRights - r.before.SharedRefusedRights; n != 1 {
		t.Errorf("RED: %d counted as computed under other rights, want 1", n)
	}
	r.want("a later part", ctx, "later", "c2", 2)
}

func TestFirstLoginShare_S5_TwoPeopleAtOnceGetTheirOwn(t *testing.T) {
	r := shareSetup(t, func(ctx context.Context, _ int64) (string, error) {
		ui, err := xcontext.UserInfo(ctx)
		return `{"v":"for ` + ui.Username + `"}`, err
	})
	admin, adminShare := r.signIn("admin", "system:masters")
	dev, _ := r.signIn("dev-1", "devs")
	var all sync.WaitGroup
	for i := range 6 {
		for who, ctx := range map[string]context.Context{"admin": admin, "dev-1": dev} {
			all.Go(func() {
				if got, err := r.part(ctx, fmt.Sprint(who, i)); err != nil || got != "for "+who {
					t.Errorf("RED: %s got %q (%v)", who, got, err)
				}
			})
		}
	}
	all.Wait()
	if n := r.computed.Load(); n != 2 {
		t.Errorf("RED: computed %d times, want once for each of the two", n)
	}
	// The key says who asks, whatever memory is on the context.
	r.want("another person with the first one's memory", cache.WithFirstLoginShare(dev, adminShare), "x", "for dev-1", 3)
}

func TestFirstLoginShare_S6_WhatIsNotPassedOn(t *testing.T) {
	for name, c := range map[string]struct {
		does  func(ctx context.Context) error
		count func(cache.FirstLoginLaneStats) uint64
		fails bool // the resolve has no answer
	}{
		"a Secret was read": {
			does:  func(ctx context.Context) error { cache.SensitiveTouchedSinkFromContext(ctx).Bump(); return nil },
			count: func(s cache.FirstLoginLaneStats) uint64 { return s.SharedRefusedSecret },
		},
		"the RESTAction writes": {
			does: func(ctx context.Context) error {
				cache.ExternalTouchedSinkFromContext(ctx).MarkDeclaredWrite()
				return nil
			},
			count: func(s cache.FirstLoginLaneStats) uint64 { return s.SharedRefusedWrite },
		},
		"it shows who asks": {
			does: func(ctx context.Context) error {
				cache.ExternalTouchedSinkFromContext(ctx).MarkRequesterIdentity()
				return nil
			},
			count: func(s cache.FirstLoginLaneStats) uint64 { return s.SharedRefusedIdentity },
		},
		"a third party was asked": {
			does: func(ctx context.Context) error {
				cache.ExternalTouchedSinkFromContext(ctx).BumpThirdParty()
				return nil
			},
			count: func(s cache.FirstLoginLaneStats) uint64 { return s.SharedRefusedOutside },
		},
		"it was built from an answer known to be old": {
			does:  func(ctx context.Context) error { cache.StaleServeSinkForWrite(ctx).Note("old"); return nil },
			count: func(s cache.FirstLoginLaneStats) uint64 { return s.SharedRefusedOld },
		},
		"a step failed": {
			does:  func(context.Context) error { return errors.New("upstream says no") },
			count: func(s cache.FirstLoginLaneStats) uint64 { return s.SharedRefusedFailed },
			fails: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := shareSetup(t, func(ctx context.Context, n int64) (string, error) {
				if err := c.does(ctx); err != nil {
					return "", err
				}
				return numbered(ctx, n)
			})
			ctx, _ := r.signIn("admin", "system:masters")
			for i := int64(1); i <= 3; i++ {
				key := fmt.Sprint("L1-share-", i)
				pctx, _ := cache.WithStaleServeSink(ctx, key, "widgets", "s")
				got, err := r.part(pctx, fmt.Sprint(i))
				if want := fmt.Sprint("c", i); !c.fails && (err != nil || got != want) {
					t.Fatalf("RED: part %d got %q (%v), want its own answer %s", i, got, err, want)
				}
				if n := r.computed.Load(); n != i {
					t.Fatalf("RED: after part %d it was computed %d time(s), want %d", i, n, i)
				}
			}
			now := cache.FirstLoginLaneStatsSnapshot()
			if c.count(now) == c.count(r.before) {
				t.Errorf("RED: the refusal isn't counted under its reason: %+v", now)
			}
			if now.SharedTakenOver != r.before.SharedTakenOver {
				t.Error("RED: an answer that can't be passed on was taken over")
			}
		})
	}
}

func TestFirstLoginShare_S7_WhatHasChangedIsComputedAnew(t *testing.T) {
	changed := func() { cache.Deps().OnUpdate(edge3BackingGVR(), edge3BackingNS, edge3BackingName) }
	reads := func(ctx context.Context) {
		cache.Deps().RecordList(ctx, cache.L1KeyFromContext(ctx), edge3BackingGVR(), edge3BackingNS)
	}
	t.Run("after it was computed", func(t *testing.T) {
		r := shareSetup(t, func(ctx context.Context, n int64) (string, error) { reads(ctx); return numbered(ctx, n) })
		ctx, _ := r.signIn("admin", "system:masters")
		r.want("the first part", ctx, "one", "c1", 1)
		r.want("the second part", ctx, "two", "c1", 1)
		changed()
		r.want("a part after the change", ctx, "three", "c2", 2)
		r.want("the next one", ctx, "four", "c2", 2)
	})
	t.Run("while it was computed", func(t *testing.T) {
		r := shareSetup(t, func(ctx context.Context, n int64) (string, error) {
			reads(ctx)
			if n == 1 {
				changed()
			}
			return numbered(ctx, n)
		})
		ctx, _ := r.signIn("admin", "system:masters")
		r.want("the first part", ctx, "one", "c1", 1)
		if n := cache.FirstLoginLaneStatsSnapshot().SharedRefusedChanged - r.before.SharedRefusedChanged; n != 1 {
			t.Errorf("RED: %d counted as changed meanwhile, want 1", n)
		}
		r.want("the second part", ctx, "two", "c2", 2)
		r.want("the third part", ctx, "three", "c2", 2)
	})
}

func TestFirstLoginShare_S8_NobodyWaitsInVain(t *testing.T) {
	free := make(chan struct{})
	r := shareSetup(t, func(ctx context.Context, n int64) (string, error) {
		if n == 1 {
			<-free
			return "", errors.New("upstream says no")
		}
		return numbered(ctx, n)
	})
	freed := sync.OnceFunc(func() { close(free) })
	defer freed()
	ctx, _ := r.signIn("admin", "system:masters")
	first := r.start(ctx, "first")
	r.soon("the first computes", func() bool { return r.computed.Load() == 1 })
	gone, leave := context.WithCancel(ctx)
	defer leave()
	left, stays := r.start(gone, "left"), r.start(ctx, "stays")
	r.soon("two wait", func() bool { return r.waits.Load() == 2 })
	leave()
	r.end("the one whose request ended", left) // while the first still computes
	freed()
	r.end("the first", first)
	if g := r.end("the one who waited for a computation that failed", stays); g.err != nil || g.v == "" || g.v == "c1" {
		t.Errorf("RED: got %q (%v), want an answer of its own", g.v, g.err)
	}
	n := r.computed.Load()
	answer := fmt.Sprint("c", n+1)
	r.want("a part after the failure", ctx, "again", answer, n+1)
	r.want("the next one, which takes that answer", ctx, "next", answer, n+1)
}

func TestFirstLoginShare_S9_ACursorPageAndANestedResolveStayOut(t *testing.T) {
	r := shareSetup(t, numbered)
	ctx, _ := r.signIn("admin", "system:masters")
	r.want("the first part", ctx, "one", "c1", 1)
	r.want("a resolve inside another one", cache.WithoutFirstLoginShare(ctx), "nested", "c2", 2)
	cctx := cache.WithL1KeyContext(ctx, "L1-share-cursor")
	if run, body, _ := joinShare(cctx, shareObject(r, cctx), ResolveOptions{Cursor: "next"}, nil); run != nil || body != nil {
		t.Error("RED: a page behind a cursor, which the key doesn't name, takes part")
	}
}

// The gate of the nested resolves is full: somebody else's computation holds it. The lane's
// part queues there, a second part of the lane waits for the first. Ten requests of the person
// need the same answer: one of them computes it, and all the others get that one.
func TestFirstLoginShare_S10_TenRequestsWhileTheLaneQueuesForMemory(t *testing.T) {
	gate, taker := make(chan struct{}), make(chan struct{})
	r := shareSetup(t, func(ctx context.Context, n int64) (string, error) {
		switch n {
		case 1:
			<-gate
		case 2:
			<-taker
		}
		return numbered(ctx, n)
	})
	freeGate, freeTaker := sync.OnceFunc(func() { close(gate) }), sync.OnceFunc(func() { close(taker) })
	defer freeGate()
	defer freeTaker()
	restactionsapi.ResetNestedResolveBoundForTest()
	t.Cleanup(restactionsapi.ResetNestedResolveBoundForTest)
	restactionsapi.SetRuntimeSeamsForTest(func() int64 { return 1 << 30 }, func() int64 { return 1 << 30 })
	begun := func() uint64 {
		return cache.FirstLoginLaneStatsSnapshot().SharedComputed - r.before.SharedComputed
	}

	dev, _ := r.signIn("dev-1", "devs")
	other := r.start(dev, "other")
	r.soon("somebody else holds the gate", func() bool { return r.computed.Load() == 1 })
	person, _ := r.signIn("admin", "system:masters")
	lane := cache.WithBackgroundResolveOrigin(person, cache.BackgroundOriginCohortSeed)
	queues := r.start(lane, "queues")
	r.soon("the lane's part has begun", func() bool { return begun() == 2 })
	part := r.start(lane, "part")
	r.soon("another part of the lane waits for it", func() bool { return r.waits.Load() == 1 })

	var got [10]<-chan shareGot
	for i := range got {
		got[i] = r.start(person, fmt.Sprint("request-", i))
	}
	r.soon("one request computes", func() bool { return r.computed.Load() == 2 })
	// The nine others, and the lane's second part a second time.
	r.soon("everybody else waits for it", func() bool { return r.waits.Load() >= 11 })
	freeTaker()
	for i := range got {
		if g := r.end(fmt.Sprint("request ", i), got[i]); g.err != nil || g.v != "c2" {
			t.Errorf("RED: request %d got %q (%v), want c2, the one that a request computed", i, g.v, g.err)
		}
	}
	if g := r.end("the lane's second part", part); g.err != nil || g.v != "c2" {
		t.Errorf("RED: the lane's second part got %q (%v), want c2", g.v, g.err)
	}
	if n := r.computed.Load(); n != 2 {
		t.Errorf("RED: computed %d times, want 2: somebody else's, and one for the ten", n)
	}
	select {
	case g := <-queues:
		t.Errorf("SETUP: the part that queues has an answer: %q (%v)", g.v, g.err)
	default:
	}

	freeGate()
	r.end("somebody else", other)
	if g := r.end("the part that queued", queues); g.err != nil || g.v != "c3" {
		t.Errorf("RED: the part that queued got %q (%v), want its own answer c3", g.v, g.err)
	}
	r.want("a later part", person, "later", "c2", 3)
	if n := begun(); n != 3 {
		t.Errorf("RED: %d counted as computed, want 3", n)
	}
}

func shareObject(r *shareRig, ctx context.Context) objects.Result {
	r.t.Helper()
	res := objects.Get(ctx, templatesv1.ObjectReference{Reference: templatesv1.Reference{Name: shareSource, Namespace: edge3BackingNS},
		Resource: "restactions", APIVersion: "templates.krateo.io/v1"})
	if res.Err != nil {
		r.t.Fatalf("SETUP: %v", res.Err)
	}
	return res
}
