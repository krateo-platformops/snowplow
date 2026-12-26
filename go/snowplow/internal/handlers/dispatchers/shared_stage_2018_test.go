package dispatchers

// shared_stage_2018_test.go — #2018: the background's ways through a stage whose elements
// each name a namespace. The stage lists the ConfigMaps of pub and x; there is one in
// "third" as well, which nobody names, and the list of every namespace is stored.
//
//	R  the refresher renews the page: the answer and the dependencies stay those of the
//	   named namespaces, and a later write in "third" makes it resolve nothing.
//	S  the seed stores what a visitor's own lists gave, byte for byte.
//	P  the content prewarm, as snowplow's own ServiceAccount: it uses the stored lists,
//	   reads and stores nothing again, records nothing and dials nobody.
//
// setup1928 has the real watcher, rights, handler, seed and refresher.
//
// RED before #2018: R and S (one list of every namespace answered every element, so the
// objects of "third" are in the answer). P is a guard.

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

const third2018 = "THIRD-2018"

// ofTwo2018 is a RESTAction whose one stage lists the ConfigMaps of pub and of x.
func ofTwo2018() *unstructured.Unstructured {
	ra := c681RAObj()
	ra.Object["spec"] = map[string]any{"api": []any{map[string]any{"name": "maps",
		"path":      `${ "/api/v1/namespaces/" + (.) + "/configmaps" }`,
		"dependsOn": map[string]any{"name": "", "iterator": `["pub","x"]`}}}}
	return ra
}

// setup2018 answers c681A's first request and returns the body. The list of every
// namespace is stored afterwards.
func setup2018(t *testing.T) (*env1928, []byte) {
	t.Helper()
	e := setup1928(t, ofTwo2018(), true)
	e.create(t, c681CMs, c681CMObj("third", "z", third2018))
	if !k547WaitFor(t, 5*time.Second, "the third ConfigMap", func() bool {
		_, ok := e.rw.GetObject(context.Background(), c681CMs, "third", "z")
		return ok
	}) {
		t.Fatal("PRECONDITION: the third ConfigMap never reached the informer")
	}
	const role = "prewarm2018" // snowplow's ServiceAccount may list the ConfigMaps everywhere
	e.create(t, c681CRGVR, c681CR(role, c681GetCM))
	e.create(t, c681CRBGVR, &rbacv1.ClusterRoleBinding{
		TypeMeta:   metav1.TypeMeta{APIVersion: c681RBAC + "/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: role, UID: "uid-" + role},
		Subjects:   []rbacv1.Subject{{Kind: "User", APIGroup: c681RBAC, Name: s425SnowplowSA}},
		RoleRef:    rbacv1.RoleRef{APIGroup: c681RBAC, Kind: "ClusterRole", Name: role},
	})
	if !k547WaitFor(t, 10*time.Second, "the ServiceAccount's right", func() bool {
		ok, _, err := rbac.EvaluateRBAC(context.Background(), rbac.CollectionCheck(s425SnowplowSA, nil, c681CMs, "", ""))
		return err == nil && ok
	}) {
		t.Fatal("PRECONDITION: snowplow's ServiceAccount may not list ConfigMaps in all namespaces")
	}

	body, _ := e.call(t, c681A)
	prewarm2018(t, listEverywhere1928())
	shared, ok := sharedCopy1928("", "")
	if !ok || !bytes.Contains(shared.Raw(), []byte(third2018)) {
		t.Fatal("PRECONDITION: the list in all namespaces is not stored, or not whole")
	}
	named2018(t, "PRECONDITION: the first answer", body)
	depends2018(t, "PRECONDITION: the page of the first answer", e.key(t, c681A))
	return e, body
}

// prewarm2018 runs the content prewarm of ra as snowplow's own ServiceAccount and returns
// how many requests it sent.
func prewarm2018(t *testing.T, ra *unstructured.Unstructured) int64 {
	t.Helper()
	prev := backgroundRESTActionGetFn
	backgroundRESTActionGetFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: ra.DeepCopy()}
	}
	defer func() { backgroundRESTActionGetFn = prev }()
	var dials atomic.Int64
	server, token := c681SAServer(t, &dials), s425SAToken()
	ctx := withContentPrewarmSAContext(context.Background(), endpoints.Endpoint{ServerURL: server.URL, Token: token},
		&rest.Config{Host: server.URL, BearerToken: token})
	ref := templatesv1.ObjectReference{Reference: templatesv1.Reference{Name: c681RA, Namespace: h1NS},
		APIVersion: h1RAGVR.Group + "/" + h1RAGVR.Version, Resource: h1RAGVR.Resource}
	size, err := prewarmOneRESTAction(ctx, ref, c681AuthnNS)
	if err != nil {
		t.Fatalf("RED: the prewarm failed: %v", err)
	}
	// The objects are in what it resolved: more than an empty answer or an error.
	if size < len(c681SecretY)+len(old1928) {
		t.Fatalf("PRECONDITION: the prewarm resolved %d bytes, which cannot hold the ConfigMaps", size)
	}
	return dials.Load()
}

// named2018 checks that body holds the objects of the named namespaces and no other.
func named2018(t *testing.T, what string, body []byte) {
	t.Helper()
	if !bytes.Contains(body, []byte(c681SecretY)) || !bytes.Contains(body, []byte(`"pub"`)) {
		t.Errorf("RED: %s lacks an object of a named namespace: %s", what, s425Trunc(body))
	}
	if bytes.Contains(body, []byte(third2018)) {
		t.Errorf("RED: %s holds an object of a namespace that nobody named: %s", what, s425Trunc(body))
	}
}

// depends2018 checks that the page depends on the ConfigMaps of the named namespaces only.
func depends2018(t *testing.T, what, key string) {
	t.Helper()
	var got []string
	for _, d := range cache.Deps().EdgesUnder(key) {
		if d.GVR == c681CMs {
			got = append(got, d.Namespace+"/"+d.Name)
		}
	}
	slices.Sort(got)
	if s := strings.Join(got, " "); s != "pub/* x/*" {
		t.Errorf("RED: %s depends on the ConfigMaps [%s], want [pub/* x/*]", what, s)
	}
}

func (e *env1928) quiet2018(t *testing.T) {
	t.Helper()
	if _, err := cache.WaitRefresherQuiescentForTest(e.base, 20*time.Second); err != nil {
		t.Fatalf("PRECONDITION: the refresher is not finished: %v", err)
	}
}

func TestSharedStage2018_R_TheRefresher(t *testing.T) {
	e, _ := setup2018(t)
	key := e.key(t, c681A)
	e.run()
	e.quiet2018(t)

	before := e.pages.Load()
	e.change(t)
	if !k547WaitFor(t, 20*time.Second, "the refresh", func() bool {
		body, ok := e.cell(c681A, t)
		return ok && bytes.Contains(body, []byte(new1928))
	}) {
		t.Fatal("RED: a write in a named namespace did not renew the page")
	}
	e.quiet2018(t)
	if e.pages.Load() == before {
		t.Fatal("PRECONDITION: the page was renewed by somebody else than the refresher")
	}
	body, _ := e.cell(c681A, t)
	named2018(t, "the renewed page", body)
	depends2018(t, "the renewed page", key)

	before = e.pages.Load()
	marks := cache.Deps().Stats().DirtyMarkTotal
	e.update(t, c681CMs, c681CMObj("third", "z", third2018+"-NEW"))
	// The stored list depends on it, and its mark is counted when every mark of the write
	// has been handed to the refresher.
	if !k547WaitFor(t, 10*time.Second, "the write in the third namespace", func() bool {
		return cache.Deps().Stats().DirtyMarkTotal > marks
	}) {
		t.Fatal("PRECONDITION: the write in the third namespace never arrived")
	}
	e.quiet2018(t)
	if n := e.pages.Load() - before; n != 0 {
		t.Errorf("RED: a write in a namespace that nobody named made the refresher resolve the page %d times", n)
	}
}

func TestSharedStage2018_S_TheSeed(t *testing.T) {
	e, visitor := setup2018(t)
	key := e.key(t, c681A)
	cache.ResolvedCache().DeleteForTest(key)
	if _, ok := e.cell(c681A, t); ok || len(cache.Deps().EdgesUnder(key)) != 0 {
		t.Fatal("PRECONDITION: the page is still there")
	}
	var dials atomic.Int64
	seeded := e.seed(t, seedTarget{Groups: c681A.groups}, c681SAServer(t, &dials).URL)
	if seeded == nil {
		t.Fatal("RED: the seed stored nothing")
	}
	named2018(t, "the seeded page", seeded)
	depends2018(t, "the seeded page", key)
	if !bytes.Equal(seeded, visitor) {
		t.Errorf("RED: the seeded page differs from the visitor's\n seeded %s\nvisitor %s", s425Trunc(seeded), s425Trunc(visitor))
	}
}

func TestSharedStage2018_P_TheContentPrewarm(t *testing.T) {
	e, _ := setup2018(t)
	stored := func() []string {
		keys := cache.ResolvedCache().KeysForTest()
		slices.Sort(keys)
		return keys
	}
	reads := func() (n uint64) {
		for _, v := range restactionsapi.ContentFillStatsSnapshot().Total {
			n += v
		}
		return n
	}
	keys, records, before := stored(), cache.Deps().Stats().TotalRecords, reads()
	dials := prewarm2018(t, e.ra)
	if now := stored(); !slices.Equal(now, keys) {
		t.Errorf("RED: the prewarm changed what is stored: %d entries before, %d after", len(keys), len(now))
	}
	if now := cache.Deps().Stats().TotalRecords; now != records {
		t.Errorf("RED: the prewarm changed the number of dependency records from %d to %d", records, now)
	}
	if n := reads() - before; n != 0 {
		t.Errorf("RED: the prewarm read %d lists again although they are stored", n)
	}
	if dials != 0 {
		t.Errorf("RED: the prewarm dialled the apiserver %d times", dials)
	}
}
