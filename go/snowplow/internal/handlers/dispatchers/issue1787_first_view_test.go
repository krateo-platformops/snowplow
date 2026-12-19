package dispatchers

// issue1787_first_view_test.go — #1787, the first view: a RESTAction api step
// reads a resource type that has no informer yet (the first read of that type
// since the pod started), so the read goes to the apiserver under the
// requester's own credential.
//
// The harness is #681's customer one (REAL restActionHandler.ServeHTTP, REAL
// key derivation and L1, REAL ResourceWatcher and RBAC; the requester's own
// apiserver is an httptest server that authorizes every dial) plus the REAL
// refresher pool. Nothing registers the cold type's informer before the first
// /call, and its LIST is held (a reactor on the fake dynamic client) until the
// arm releases it.
//
// Every arm runs for three kinds, so nothing depends on the group or on the
// type being built in: a core-group kind (configmaps, which no code registers
// at boot), a built-in kind of a named group (batch/v1 jobs) and a CRD-served
// kind (the gizmos of #1080 C8).
//
//	FV-A  a GET by name of an object that does not exist yet, created before
//	      the informer syncs (it arrives in the initial list, which records no
//	      dependency event). The first view carries a refresh key, and when
//	      the type becomes servable a refresh frame reaches the subscriber
//	      armed on that key and the cell shows the object.
//	FV-B  the same, the object created after the type became servable: the
//	      creation pushes a frame.
//	FV-G  a GET by name of an object that EXISTS (the requester's dial answers
//	      it; it changed before the informer synced). The first view carries
//	      a refresh key, and the transition pushes the frame.
//	FV-Q  a LIST of the type, the same.
//	FV-C  a provisional cell is NEVER SERVED: the same requester, a requester
//	      sharing the key and a requester with another key each resolve live,
//	      before the type is servable and after it (no refresher runs in this
//	      arm, so nothing re-resolved the cell: the read itself must not be
//	      answered from the stored answer). A live answer that differs from
//	      the last one pushes no frame while the type is cold; the first
//	      ordinary cell does. And the /refreshes arm catch-up never reports a
//	      tab behind a provisional cell (two holders of one key with different
//	      live answers, a re-open of the stream: no key).
//	FV-K  the same with the REFRESHER RUNNING, its own endpoint answering the
//	      cold type, for a type that never becomes servable: after N
//	      dependency marks the cell is still provisional, the refresher dialled
//	      nothing (refresh work is for served cells), nothing was announced,
//	      and every read still dials and shows the apiserver's latest answer.
//	FV-N  the rule is narrow: a first view with a provisional read AND a dial
//	      that failed for another reason stores nothing and arms nothing, as
//	      before.
//	FV-O  a SERVED cell whose refresh reads a type that has not synced (the
//	      refresher's own dial answers NotFound, or the object): the result is
//	      never an ordinary cell. The served cell is replaced by a provisional
//	      one, its subscribers are told, every read is live, and the
//	      transition makes it an ordinary cell again, with a frame.
//	FV-D  a SEED that meets a cold type is a deferred seed: it stores a
//	      provisional cell (never an ordinary one), a later pass does not
//	      re-dial it, and the transition fills it with no viewer involved, so
//	      the first view is a hit.
//	FV-2  two cold types that become servable at different times: the cell
//	      awaits both, the first transition re-resolves nothing, and the last
//	      one makes it an ordinary cell holding both objects.
//	FV-T  a cold type whose informer is torn down releases its cells: the
//	      record is not left waiting for a transition that will not come.
//	FV-F  OUTSIDE THE RULE: a discovery flap of a type that is servable (its
//	FV-U  informer synced, its watch healthy), and a first view during one:
//	      both as on main. issue1787_discovery_flap_test.go.
//	FV-W  the widget twin, on the #1319 widget harness.
//	FV-L  no lost wake-up: a provisional cell stored when its type has ALREADY
//	      become servable (the transition passed between the pivot's decision
//	      and the write) is handed to the refresher at once; and the record of
//	      an awaited read is the pivot's, made whatever the type did while the
//	      dial was in flight.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	fv1787Name = "late1"
	// fv1787Marker is in the object the informer comes to hold; fv1787OwnDial
	// in the answer the requester's own dial gets while the type is cold (the
	// object as it was before it changed).
	fv1787Marker  = "CREATED-1787-FV"
	fv1787OwnDial = "OWNDIAL-1787-FV"
)

// c1787Jobs is a built-in kind of a named group.
var c1787Jobs = schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"}

// fv1787Kind is one cold resource type: its GVR, the path of pub/late1 and of
// the pub collection, the object the arm creates, and the definite NotFound the
// informer answers once it is servable.
type fv1787Kind struct {
	name     string
	gvr      schema.GroupVersionResource
	path     string
	listPath string
	listKind string
	object   func(marker string) *unstructured.Unstructured
	definite string
	// typed is the object as the fake's scheme holds it, for a kind the scheme
	// knows: the tracker cannot LIST a typed and unstructured mix, so an object
	// created before the informer's first LIST is added typed.
	typed func(marker string) k8sruntime.Object
}

var fv1787Kinds = []fv1787Kind{
	{"core_configmaps", c681CMs, "/api/v1/namespaces/pub/configmaps/" + fv1787Name, "/api/v1/namespaces/pub/configmaps", "ConfigMapList",
		func(marker string) *unstructured.Unstructured { return n1080CM("pub", fv1787Name, marker) },
		`configmaps \"late1\" not found`,
		func(marker string) k8sruntime.Object { return c681CMObj("pub", fv1787Name, marker) }},
	{"batch_jobs", c1787Jobs, "/apis/batch/v1/namespaces/pub/jobs/" + fv1787Name, "/apis/batch/v1/namespaces/pub/jobs", "JobList",
		func(marker string) *unstructured.Unstructured {
			return &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "batch/v1", "kind": "Job",
				"metadata": map[string]any{"namespace": "pub", "name": fv1787Name, "labels": map[string]any{"marker": marker}},
				"spec":     map[string]any{},
			}}
		},
		`jobs.batch \"late1\" not found`, nil},
	{"crd_gizmos", c1080Gizmos, "/apis/gizmos1080.example.io/v1/namespaces/pub/gizmos/" + fv1787Name, "/apis/gizmos1080.example.io/v1/namespaces/pub/gizmos", "GizmoList",
		func(marker string) *unstructured.Unstructured { return n1080Gizmo("pub", fv1787Name, marker) },
		`gizmos.gizmos1080.example.io \"late1\" not found`, nil},
}

// fv1787EachKind runs arm once per kind.
func fv1787EachKind(t *testing.T, arm func(t *testing.T, k fv1787Kind)) {
	for _, k := range fv1787Kinds {
		t.Run(k.name, func(t *testing.T) { arm(t, k) })
	}
}

type fv1787Env struct {
	*c681Env
	kind    fv1787Kind
	key     string
	nPaths  int
	release func() // lets the cold type's informer LIST through
	// refreshes counts the refresher's re-resolves (nil with no refresher).
	refreshes *atomic.Int64
}

// fv1787Opts: the paths the RESTAction's continueOnError steps GET; whether
// the refresher pool runs, with which credential on its own endpoint ("" is one
// the harness apiserver refuses: a background re-resolve that must dial
// declines), and its first backoff step (an hour: a retry never rescues an
// arm).
type fv1787Opts struct {
	paths     []string
	refresher bool
	token     string
	backoffMS string
}

// fv1787Setup builds the harness: the RESTAction is in the tracker so the
// refresher can fetch it, and the cold type's LIST is held.
func fv1787Setup(t *testing.T, k fv1787Kind, o fv1787Opts) *fv1787Env {
	t.Helper()
	if o.backoffMS == "" {
		o.backoffMS = "3600000"
	}
	t.Setenv("RESOLVED_CACHE_REFRESHER_BASE_DELAY_MS", o.backoffMS)
	t.Setenv("RESOLVED_CACHE_REFRESHER_MAX_DELAY_MS", o.backoffMS)
	t.Setenv("RESOLVED_CACHE_REFRESHER_PARALLELISM", "1")
	t.Cleanup(cache.SetRefresherRateFloorForTest("0"))
	cache.ResetRefresherForTest()
	t.Cleanup(cache.ResetRefresherForTest)
	cache.RegisterServableRemarkExpvarForTest()
	e := &fv1787Env{c681Env: c681SetupTypes(t, k.gvr != c681CMs), kind: k, nPaths: len(o.paths)}
	e.ra = c681RAObj(o.paths...)
	ctx := context.Background()
	if _, err := e.dyn.Resource(h1RAGVR).Namespace(h1NS).Create(ctx, e.ra.DeepCopy(), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	n1080WaitServable(t, h1RAGVR)
	i1126WaitFor(t, 10*time.Second, "the RESTAction reaches its informer", func() bool {
		_, ok := e.rw.GetObject(ctx, h1RAGVR, h1NS, c681RA)
		return ok
	})
	restore := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	})
	t.Cleanup(restore)
	cache.Deps().SetStore(cache.ResolvedCache())
	if o.refresher {
		n, stop := i1126Loop(t, "restactions", &endpoints.Endpoint{ServerURL: e.user.URL, Token: o.token},
			&rest.Config{Host: e.user.URL, BearerToken: o.token})
		t.Cleanup(stop)
		e.refreshes = n
	}
	e.release = fv1787HoldColdType(t, e.c681Env, k.gvr)
	e.key = e.c681Env.key(t, c681A)
	return e
}

// fv1787HoldColdType holds gvr's informer LIST until the returned release is
// called.
func fv1787HoldColdType(t *testing.T, e *c681Env, gvr schema.GroupVersionResource) (release func()) {
	t.Helper()
	gate := make(chan struct{})
	var once sync.Once
	e.dyn.(*dynamicfake.FakeDynamicClient).PrependReactor("list", gvr.Resource,
		func(k8stesting.Action) (bool, k8sruntime.Object, error) {
			select {
			case <-gate:
			case <-time.After(60 * time.Second):
			}
			return false, nil, nil // the default tracker answers
		})
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	return release
}

// serve is one /call for id: the recorder and the dials the requester made.
// The request ctx carries the route's resolve scope, as the /call middleware
// sets it in production (the harness ctx alone carries none).
func (e *fv1787Env) serve(t *testing.T, id ident681) (*httptest.ResponseRecorder, int64) {
	t.Helper()
	d0 := e.dials.Load()
	h := &restActionHandler{authnNS: c681AuthnNS, saRC: &rest.Config{Host: e.user.URL}}
	rec := httptest.NewRecorder()
	ctx := cache.WithFallthroughScope(id.ctx(), cache.ScopeCallRestactions)
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/call", nil).WithContext(ctx))
	if rec.Code != http.StatusOK {
		t.Fatalf("/call for %s: status %d body=%s", id.user, rec.Code, rec.Body.String())
	}
	return rec, e.dials.Load() - d0
}

// firstView serves the first view and checks its preconditions: the type is
// cold, the requester's own dial answered, and the body carries that answer
// (want).
func (e *fv1787Env) firstView(t *testing.T, want string) *httptest.ResponseRecorder {
	t.Helper()
	if cache.Global().IsRegistered(e.kind.gvr) {
		t.Fatal("PRE: the cold type must have no informer before the first view")
	}
	rec, dials := e.serve(t, c681A)
	if dials != int64(e.nPaths) || !bytes.Contains(rec.Body.Bytes(), []byte(want)) {
		t.Fatalf("PRE: the first view must dial once per step and carry %s (dials %d): %s", want, dials, s425Trunc(rec.Body.Bytes()))
	}
	if !cache.Global().IsRegistered(e.kind.gvr) || cache.Global().IsServable(e.kind.gvr) {
		t.Fatal("PRE: the first view must leave the cold type registered and not yet servable")
	}
	return rec
}

const fv1787NotFound = `"reason":"NotFound"`

// createObject creates pub/late1, as the informer comes to hold it.
func (e *fv1787Env) createObject(t *testing.T) {
	t.Helper()
	fv1787Create(t, e.c681Env, e.kind)
}

// fv1787Create creates pub/late1 of k: through the client once the type's
// informer watches (the event reaches it), typed into the tracker before its
// first LIST for a kind the fake's scheme knows.
func fv1787Create(t *testing.T, e *c681Env, k fv1787Kind) {
	t.Helper()
	if k.typed != nil && !cache.Global().IsServable(k.gvr) {
		if err := e.dyn.(*dynamicfake.FakeDynamicClient).Tracker().Add(k.typed(fv1787Marker)); err != nil {
			t.Fatal(err)
		}
		return
	}
	if _, err := e.dyn.Resource(k.gvr).Namespace("pub").Create(context.Background(), k.object(fv1787Marker), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// ownDialAnswers makes the requester's apiserver answer the object (as it was
// before it changed) at its path, and a list holding it at the collection.
func (e *fv1787Env) ownDialAnswers(t *testing.T) {
	t.Helper()
	fv1787OwnDialAnswers(t, e.c681Env, e.kind, "1")
}

// fv1787OwnDialAnswers is ownDialAnswers for k at resourceVersion rv (another
// rv is another answer, byte for byte).
func fv1787OwnDialAnswers(t *testing.T, e *c681Env, k fv1787Kind, rv string) {
	t.Helper()
	u := k.object(fv1787OwnDial)
	u.SetResourceVersion(rv)
	one, err := json.Marshal(u.Object)
	if err != nil {
		t.Fatal(err)
	}
	list, err := json.Marshal(map[string]any{
		"apiVersion": k.gvr.GroupVersion().String(), "kind": k.listKind,
		"metadata": map[string]any{"resourceVersion": rv}, "items": []any{u.Object},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.served.Store(k.path, string(one))
	e.served.Store(k.listPath, string(list))
}

func (e *fv1787Env) becomeServable(t *testing.T) {
	t.Helper()
	e.release()
	i1126WaitFor(t, 20*time.Second, "the cold type becomes servable", func() bool {
		return cache.Global().IsServable(e.kind.gvr)
	})
}

// seeder returns one seed pass over the env's RESTAction for A's cohort, in the
// given mode: the production primitive (seedOneRestaction), its endpoint the
// harness apiserver under A's credential.
func (e *fv1787Env) seeder(t *testing.T) func(mode seedScopeMode) {
	t.Helper()
	prev := seedObjectsGetFn
	seedObjectsGetFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	}
	t.Cleanup(func() { seedObjectsGetFn = prev })
	tok := c681A.token()
	seedCtx := withCohortSeedContext(context.Background(), seedTarget{Groups: []string{c681All}},
		endpoints.Endpoint{ServerURL: e.user.URL, Token: tok}, &rest.Config{Host: e.user.URL, BearerToken: tok})
	ref := templatesv1.ObjectReference{Reference: templatesv1.Reference{Name: c681RA, Namespace: h1NS},
		APIVersion: h1RAGVR.Group + "/" + h1RAGVR.Version, Resource: h1RAGVR.Resource}
	return func(mode seedScopeMode) {
		t.Helper()
		if err := seedOneRestaction(seedCtx, ref, c681AuthnNS, mode); err != nil {
			t.Fatalf("a seed pass (mode %v) failed: %v", mode, err)
		}
	}
}

func fv1787WantFrame(t *testing.T, arm string, frames <-chan string, key string) {
	t.Helper()
	select {
	case k := <-frames:
		if k != key {
			t.Fatalf("%s: a frame for another key: %q", arm, k)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("%s RED: no refresh frame reached the subscriber armed on the first view's key", arm)
	}
}

func (e *fv1787Env) wantCellShowsObject(t *testing.T, arm string) {
	t.Helper()
	i1126WaitFor(t, 10*time.Second, arm+": the cell shows the object", func() bool {
		got, ok := cache.ResolvedCache().GetNoTouch(e.key)
		return ok && bytes.Contains(got.RawJSON, []byte(fv1787Marker))
	})
}

func (e *fv1787Env) wantRefreshKey(t *testing.T, arm string, rec *httptest.ResponseRecorder) {
	t.Helper()
	if got := rec.Header().Get(refreshKeyHeader); got != e.key {
		t.Errorf("%s RED: the first view of a cold type carries no refresh key (got %q): the browser opens no subscription", arm, got)
	}
}

// fv1787WantProvisional requires key's cell to be resident, provisional,
// recorded against the cold type, never served to a customer read, and (when
// answered is given) to hold the bytes its viewer was answered.
func fv1787WantProvisional(t *testing.T, arm string, gvr schema.GroupVersionResource, key string, answered []byte) {
	t.Helper()
	cell, ok := cache.ResolvedCache().GetNoTouch(key)
	if !ok {
		t.Fatalf("%s RED: the first view stored no cell: nothing can be refreshed when the type becomes servable", arm)
	}
	if !cell.Provisional() {
		t.Fatalf("%s RED: the first view's cell is an ordinary cell: an answer nothing can invalidate would be served from it", arm)
	}
	if !cache.ServableRemarkHeldForTest(gvr, key) {
		t.Fatalf("%s RED: the provisional cell is not recorded against the cold type", arm)
	}
	if answered != nil && !bytes.Equal(bytes.TrimSpace(cell.RawJSON), bytes.TrimSpace(answered)) {
		t.Fatalf("%s RED: the provisional cell does not hold what its viewer was answered:\n cell %s\n body %s", arm, s425Trunc(cell.RawJSON), s425Trunc(answered))
	}
	if _, hit := cache.ResolvedCache().Get(key); hit {
		t.Fatalf("%s RED: a customer read is served the provisional cell", arm)
	}
}

// fv1787WantOrdinary requires key's cell to become an ordinary cell, and gvr's
// record to be gone: call it after gvr became servable (a record leaves at its
// own type's transition).
func fv1787WantOrdinary(t *testing.T, arm string, gvr schema.GroupVersionResource, key string) {
	t.Helper()
	i1126WaitFor(t, 20*time.Second, arm+": the cell becomes an ordinary cell", func() bool {
		cell, ok := cache.ResolvedCache().GetNoTouch(key)
		return ok && !cell.Provisional()
	})
	// The transition hook runs just after the servable flag is set, so a write
	// can land between the two: the record leaves when the hook has run.
	i1126WaitFor(t, 10*time.Second, arm+" RED: the record outlived its type's transition", func() bool {
		return !cache.ServableRemarkHeldForTest(gvr, key)
	})
}

// fv1787EachShape runs arm per kind for a named object that does not exist yet
// for the requester's dial, and for one that exists.
func fv1787EachShape(t *testing.T, arm func(t *testing.T, k fv1787Kind, existing bool)) {
	fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
		t.Run("absent", func(t *testing.T) { arm(t, k, false) })
		t.Run("existing", func(t *testing.T) { arm(t, k, true) })
	})
}

func fv1787WantNoFrame(t *testing.T, arm string, frames <-chan string) {
	t.Helper()
	select {
	case k := <-frames:
		t.Fatalf("%s RED: a refresh frame was pushed (key %q)", arm, k)
	case <-time.After(300 * time.Millisecond):
	}
}

// wantServedFromTheCell requires the next /call to be a hit of the refreshed
// cell: no dial, the object as the informer holds it, armed.
func (e *fv1787Env) wantServedFromTheCell(t *testing.T, arm string) {
	t.Helper()
	hits0 := cache.ResolvedCache().Stats().HitTotal
	hit, dials := e.serve(t, c681A)
	if hits := cache.ResolvedCache().Stats().HitTotal; dials != 0 || hits <= hits0 ||
		!bytes.Contains(hit.Body.Bytes(), []byte(fv1787Marker)) || hit.Header().Get(refreshKeyHeader) != e.key {
		t.Fatalf("%s RED: the refreshed cell is not served (dials %d, hits %d->%d): %s", arm, dials, hits0, hits, s425Trunc(hit.Body.Bytes()))
	}
}

func TestIssue1787_FVA_FirstViewOfAColdType_ObjectCreatedBeforeSync(t *testing.T) {
	fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
		e := fv1787Setup(t, k, fv1787Opts{paths: []string{k.path}, refresher: true})
		// The object is at the apiserver before the informer lists: it arrives in
		// the initial list. (The requester's own dial still answers 404: it read
		// before the creation.)
		e.createObject(t)
		rec := e.firstView(t, fv1787NotFound)
		e.wantRefreshKey(t, "FV-A", rec)
		fv1787WantProvisional(t, "FV-A", k.gvr, e.key, rec.Body.Bytes())
		frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
		defer unsub()

		e.becomeServable(t)
		fv1787WantFrame(t, "FV-A", frames, e.key)
		e.wantCellShowsObject(t, "FV-A")
		fv1787WantOrdinary(t, "FV-A", k.gvr, e.key)
		e.wantServedFromTheCell(t, "FV-A")
	})
}

func TestIssue1787_FVB_FirstViewOfAColdType_ObjectCreatedAfterServable(t *testing.T) {
	fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
		e := fv1787Setup(t, k, fv1787Opts{paths: []string{k.path}, refresher: true})
		rec := e.firstView(t, fv1787NotFound)
		e.wantRefreshKey(t, "FV-B", rec)
		fv1787WantProvisional(t, "FV-B", k.gvr, e.key, rec.Body.Bytes())
		frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
		defer unsub()

		// The transition re-resolves the cell: the informer answers now, so it is
		// the definite NotFound of #1080 (an ordinary cell holding the
		// exact-object edge). It is the first content the key holds: one frame.
		e.becomeServable(t)
		fv1787WantOrdinary(t, "FV-B", k.gvr, e.key)
		fv1787WantFrame(t, "FV-B (the transition)", frames, e.key)
		cell, _ := cache.ResolvedCache().GetNoTouch(e.key)
		if !bytes.Contains(cell.RawJSON, []byte(k.definite)) {
			t.Fatalf("FV-B RED: the refreshed cell is not the definite NotFound: %s", s425Trunc(cell.RawJSON))
		}

		e.createObject(t)
		fv1787WantFrame(t, "FV-B (the creation)", frames, e.key)
		e.wantCellShowsObject(t, "FV-B")
	})
}

// fv1787Existing is FV-G and FV-Q: the first view reads something that EXISTS
// (path: the object, or the collection), which changed before the informer
// synced.
func fv1787Existing(t *testing.T, arm string, path func(fv1787Kind) string) {
	fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
		e := fv1787Setup(t, k, fv1787Opts{paths: []string{path(k)}, refresher: true})
		e.createObject(t)
		e.ownDialAnswers(t)
		rec := e.firstView(t, fv1787OwnDial)
		e.wantRefreshKey(t, arm, rec)
		fv1787WantProvisional(t, arm, k.gvr, e.key, rec.Body.Bytes())
		frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
		defer unsub()

		e.becomeServable(t)
		fv1787WantFrame(t, arm, frames, e.key)
		e.wantCellShowsObject(t, arm)
		fv1787WantOrdinary(t, arm, k.gvr, e.key)
		e.wantServedFromTheCell(t, arm)
	})
}

func TestIssue1787_FVG_FirstViewOfAColdType_ExistingObject(t *testing.T) {
	fv1787Existing(t, "FV-G", func(k fv1787Kind) string { return k.path })
}

func TestIssue1787_FVQ_FirstViewOfAColdType_List(t *testing.T) {
	fv1787Existing(t, "FV-Q", func(k fv1787Kind) string { return k.listPath })
}

func TestIssue1787_FVC_AProvisionalCellIsNeverServed(t *testing.T) {
	shapes := []struct {
		name     string
		existing bool
		path     func(fv1787Kind) string
		want     string
	}{
		{"absent", false, func(k fv1787Kind) string { return k.path }, fv1787NotFound},
		{"existing", true, func(k fv1787Kind) string { return k.path }, fv1787OwnDial},
		{"list", true, func(k fv1787Kind) string { return k.listPath }, fv1787OwnDial},
	}
	for _, sh := range shapes {
		t.Run(sh.name, func(t *testing.T) {
			fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
				arm := "FV-C " + sh.name
				e := fv1787Setup(t, k, fv1787Opts{paths: []string{sh.path(k)}}) // no refresher: nothing re-resolves the cell
				e.createObject(t)                                               // in the tracker only: the own dials do not see it
				if sh.existing {
					e.ownDialAnswers(t)
				}
				keyA, keyB := e.key, e.c681Env.key(t, c681B)
				if keyA != e.c681Env.key(t, c681C) || keyA == keyB {
					t.Fatal("PRE: A and C must share a key, B must have its own")
				}
				first := e.firstView(t, sh.want)
				fv1787WantProvisional(t, arm, k.gvr, keyA, first.Body.Bytes())
				frames, unsub := cache.SubscribeRefresh(map[string]struct{}{keyA: {}})
				defer unsub()

				// While the type is cold: every read is live, under its own
				// requester, and each answer differs from the one before it.
				for i, id := range []ident681{c681A, c681C, c681B} {
					if sh.existing {
						fv1787OwnDialAnswers(t, e.c681Env, k, strconv.Itoa(i+2))
					}
					rec, dials := e.serve(t, id)
					if dials != 1 || !bytes.Contains(rec.Body.Bytes(), []byte(sh.want)) {
						t.Fatalf("%s RED: %s was answered without its own dial (dials %d): a stored answer was served", arm, id.user, dials)
					}
					if sh.existing && bytes.Equal(rec.Body.Bytes(), first.Body.Bytes()) {
						t.Fatalf("PRE: %s's live answer must differ from the first view's", id.user)
					}
					key := e.c681Env.key(t, id)
					if got := rec.Header().Get(refreshKeyHeader); got != key {
						t.Fatalf("%s RED: %s's live answer carries refresh key %q, want its own %q", arm, id.user, got, key)
					}
					fv1787WantProvisional(t, arm+" "+id.user, k.gvr, key, rec.Body.Bytes())
				}
				for _, key := range []string{keyA, keyB} {
					cell, _ := cache.ResolvedCache().GetNoTouch(key)
					c681NoIdentity(t, arm+" provisional cell", cell.RawJSON)
				}
				if stored, through := cache.ProvisionalStatsForTest(); stored != 4 || through < 3 {
					t.Fatalf("provisional stored/read_through = %d/%d, want 4 stores and at least the 3 live re-reads", stored, through)
				}
				// A provisional answer over a provisional cell announces nothing,
				// whatever its bytes: a frame would make every tab refetch, resolve
				// live and write again, for as long as the type is cold.
				fv1787WantNoFrame(t, arm+" (a live re-read while the type is cold)", frames)

				// The type becomes servable and nothing has re-resolved the cells
				// (the transition's enqueue has no refresher here).
				e.becomeServable(t)
				time.Sleep(200 * time.Millisecond) // the sync waiter's hook runs just after the sync flag
				if cell, ok := cache.ResolvedCache().GetNoTouch(keyA); !ok || !cell.Provisional() {
					t.Fatal("PRE: with no refresher the cell must still be provisional after the transition")
				}
				// A read now must not be answered from the stored answer: it
				// resolves, the informer answers (no dial), and the object is as
				// the informer holds it.
				recC, dials := e.serve(t, c681C)
				if dials != 0 || !bytes.Contains(recC.Body.Bytes(), []byte(fv1787Marker)) {
					t.Fatalf("%s RED: after the type is servable the read did not show the informer's object (dials %d): the stored answer was served: %s",
						arm, dials, s425Trunc(recC.Body.Bytes()))
				}
				fv1787WantOrdinary(t, arm, k.gvr, keyA)
				// The first ordinary cell is announced to the key's subscribers,
				// whatever each of them holds.
				fv1787WantFrame(t, arm+" (the first ordinary cell)", frames, keyA)
				// That write is an ordinary cell: the next read is a hit of it.
				e.wantServedFromTheCell(t, arm)
				// B's cell is still its own provisional one until B reads.
				if cell, ok := cache.ResolvedCache().GetNoTouch(keyB); !ok || !cell.Provisional() {
					t.Fatalf("%s RED: another identity's read changed B's cell", arm)
				}
				recB, dials := e.serve(t, c681B)
				if dials != 0 || !bytes.Contains(recB.Body.Bytes(), []byte(fv1787Marker)) {
					t.Fatalf("%s RED: B's read after the transition did not show the object (dials %d)", arm, dials)
				}
			})
		})
	}
}

// FV-C (the stream's re-open) — the /refreshes arm catch-up compares what a
// tab holds with what /call would serve it now. A provisional cell is served
// to nobody: each holder of the key holds the live answer of its own /call,
// and two of them can differ (a list envelope carries the apiserver's moving
// resourceVersion). Compared against the cell, at least one of them would be
// told it is behind at every re-open of the stream, refetch live, and be told
// again. So no tab is behind a provisional cell; the tab is behind once an
// ordinary cell holds something else.
func TestIssue1787_FVC_TheArmCatchUpNeverReportsATabBehindAProvisionalCell(t *testing.T) {
	k := fv1787Kinds[1]
	e := fv1787Setup(t, k, fv1787Opts{paths: []string{k.listPath}, refresher: true})
	e.createObject(t) // in the tracker only: the dials do not see it
	e.ownDialAnswers(t)
	first := e.firstView(t, fv1787OwnDial)
	d1 := first.Header().Get(RefreshDigestHeader)
	held := func(ds ...string) map[string]HeldDigests {
		return map[string]HeldDigests{e.key: {Class: "restactions", Digests: ds}}
	}
	fv1787OwnDialAnswers(t, e.c681Env, k, "2") // the envelope's resourceVersion moved
	second, dials := e.serve(t, c681C)         // a second holder of the same key
	d2 := second.Header().Get(RefreshDigestHeader)
	if dials != 1 || d1 == "" || d2 == "" || d1 == d2 {
		t.Fatalf("PRE: two holders of the key must hold different live answers (dials %d, digests %q %q)", dials, d1, d2)
	}
	fv1787WantProvisional(t, "FV-C re-open", k.gvr, e.key, second.Body.Bytes())
	for name, h := range map[string]map[string]HeldDigests{
		"the first holder": held(d1), "the second holder": held(d2), "one tab holding both": held(d1, d2),
	} {
		if b := BehindKeys(c681A.ctx(), h); len(b) != 0 {
			t.Errorf("FV-C RED: on a re-open of the stream %s is told it is behind a cell that is served to nobody: %v", name, b)
		}
	}
	// Control: once an ordinary cell replaced it, a tab holding a live answer
	// that differs from it IS behind.
	e.becomeServable(t)
	i1126WaitFor(t, 20*time.Second, "the transition makes the cell ordinary", func() bool {
		cell, ok := cache.ResolvedCache().GetNoTouch(e.key)
		return ok && !cell.Provisional()
	})
	if b := BehindKeys(c681A.ctx(), held(d1)); len(b) != 1 || b[0] != e.key {
		t.Fatalf("control: a tab holding the cold answer must be behind the ordinary cell, got %v", b)
	}
}

// FV-D — a SEED that meets a type that has not synced yet. The seed's own
// read is answered by the apiserver and leaves nothing else on the sinks, so
// before the rule the cell was stored as an ordinary one and served. Now the
// seed is deferred: a provisional cell (the read stays live for a viewer),
// which a later pass does not resolve again, and which the transition fills
// with no viewer involved.
func TestIssue1787_FVD_ASeedOfAColdTypeIsADeferredSeed(t *testing.T) {
	shapes := []struct {
		name string
		path func(fv1787Kind) string
	}{
		{"object", func(k fv1787Kind) string { return k.path }},
		{"list", func(k fv1787Kind) string { return k.listPath }},
	}
	for _, sh := range shapes {
		t.Run(sh.name, func(t *testing.T) {
			k := fv1787Kinds[1]
			arm := "FV-D " + sh.name
			e := fv1787Setup(t, k, fv1787Opts{paths: []string{sh.path(k)}, refresher: true, token: c681A.token()})
			// The object is at the apiserver before anything reads the type: the
			// seed's dial answers it (as the harness apiserver has it), and it
			// is in the informer's first LIST.
			e.createObject(t)
			e.ownDialAnswers(t) // rv 1
			seed := e.seeder(t)

			d0 := e.dials.Load()
			seed(seedModeBoot)
			seedDials := e.dials.Load() - d0
			cell, ok := cache.ResolvedCache().GetNoTouch(e.key)
			if !ok || seedDials == 0 || cache.Global().IsServable(k.gvr) {
				t.Fatalf("PRE: the seed must have dialled the cold type and stored the cell (resident %v, dials %d)", ok, seedDials)
			}
			if !cell.Provisional() {
				t.Fatalf("%s RED: the seed stored its own answer of a type that has not synced as an ORDINARY cell, served with nothing to invalidate it: %s", arm, s425Trunc(cell.RawJSON))
			}
			fv1787WantProvisional(t, arm, k.gvr, e.key, nil)

			// A viewer is answered live, with what the apiserver answers now.
			fv1787OwnDialAnswers(t, e.c681Env, k, "9")
			rec, dials := e.serve(t, c681A)
			if dials != 1 || !bytes.Contains(rec.Body.Bytes(), []byte(`"resourceVersion":"9"`)) {
				t.Fatalf("%s RED: a viewer was answered from the seed's stored answer (dials %d): %s", arm, dials, s425Trunc(rec.Body.Bytes()))
			}
			e.wantRefreshKey(t, arm, rec)

			// Every later pass, of every kind, meets the unit again: none resolves it.
			skipped0, d1 := cache.RefreshSkippedUnservedForTest(), e.dials.Load()
			modes := []seedScopeMode{seedModeBoot, seedModeKeepwarm, seedModeGVRDiscovered, seedModeRBACShift}
			for _, mode := range modes {
				seed(mode)
			}
			if got := e.dials.Load() - d1; got != 0 {
				t.Fatalf("%s RED: later seed passes dialled %d times for a cell that still awaits its type and answers nobody", arm, got)
			}
			if got := cache.RefreshSkippedUnservedForTest() - skipped0; got != uint64(len(modes)) {
				t.Fatalf("%s RED: %d of %d later passes were skipped as work for a cell nobody is served from", arm, got, len(modes))
			}

			// The transition fills it, with no viewer involved: the first view
			// after it is a hit. The object is ALREADY THERE at the informer's
			// first LIST, as it has been at the apiserver all along, and nothing
			// about it changes afterwards: the informer delivers it in its
			// initial list, which records no dependency event (deps_watch.go).
			// So the transition's own re-resolve is the only thing that can
			// replace the seed's answer with the informer's.
			frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
			defer unsub()
			w0 := cache.DepWatchStatsSnapshot()
			e.becomeServable(t)
			fv1787WantFrame(t, arm+" (the transition)", frames, e.key)
			e.wantCellShowsObject(t, arm)
			fv1787WantOrdinary(t, arm, k.gvr, e.key)
			e.wantServedFromTheCell(t, arm)
			w1 := cache.DepWatchStatsSnapshot()
			if w1.AddPropagated != w0.AddPropagated || w1.AddDroppedPreSync == w0.AddDroppedPreSync {
				t.Fatalf("%s: the object must have reached the informer in its initial list only (live ADDs %d, initial-list ADDs %d): the arm proves nothing about the transition",
					arm, w1.AddPropagated-w0.AddPropagated, w1.AddDroppedPreSync-w0.AddDroppedPreSync)
			}
		})
	}
}

// FV-N — the rule is narrow. A provisional read beside a dial that failed for
// another reason (the apiserver answered 500 for the second object) is the
// decline it always was: nothing stored, nothing armed, every read live.
func TestIssue1787_FVN_AnotherFailureBesideAProvisionalReadStoresNothing(t *testing.T) {
	fv1787EachShape(t, func(t *testing.T, k fv1787Kind, existing bool) {
		{
			e := fv1787Setup(t, k, fv1787Opts{paths: []string{k.path, k.listPath + "/boom"}})
			if existing {
				e.ownDialAnswers(t)
			}
			for i := 0; i < 2; i++ {
				rec, dials := e.serve(t, c681A)
				if dials != 2 {
					t.Fatalf("FV-N RED (existing=%v, read %d): %d dials, want the 2 live ones: a cell was served", existing, i, dials)
				}
				if got := rec.Header().Get(refreshKeyHeader); got != "" {
					t.Fatalf("FV-N RED (existing=%v): a resolve with a failed dial is armed (%q)", existing, got)
				}
				if _, ok := cache.ResolvedCache().GetNoTouch(e.key); ok {
					t.Fatalf("FV-N RED (existing=%v): a resolve with a failed dial was stored", existing)
				}
			}
			if !cache.Global().IsRegistered(k.gvr) || cache.Global().IsServable(k.gvr) {
				t.Fatal("PRE: the type must be registered and not servable (the provisional read was one)")
			}
			if stored, _ := cache.ProvisionalStatsForTest(); stored != 0 {
				t.Fatalf("FV-N RED: %d provisional cells stored", stored)
			}
		}
	})
}

// FV-O — a SERVED cell, and a refresh of it that reads a type that is not
// servable: the refresher's own dial answers (a NotFound that is not definite,
// or the object as the apiserver has it). Before the rule the first was a
// declined refresh (the served cell stayed, known-stale) and the second was
// stored as an ORDINARY cell, served with nothing to invalidate it. Now neither
// produces a served cell: the result is a provisional cell.
func TestIssue1787_FVO_ARefreshThatReadsAColdTypeNeverProducesAServedCell(t *testing.T) {
	fv1787EachShape(t, func(t *testing.T, k fv1787Kind, existing bool) {
		// stored: what the refresher's dial leaves in the cell (its NotFound is
		// the stage's error row); want: what a viewer's own dial answers.
		arm, stored, want := "FV-O absent", `"saErr"`, fv1787NotFound
		if existing {
			arm, stored, want = "FV-O existing", fv1787OwnDial, fv1787OwnDial
		}
		// The refresher's own endpoint answers (A's credential).
		e := fv1787Setup(t, k, fv1787Opts{paths: []string{k.path}, refresher: true, token: c681A.token()})
		e.createObject(t) // in the tracker only: the dials do not see it
		if existing {
			e.ownDialAnswers(t)
		}
		_, _, in := dispatchCacheLookupKey(c681A.ctx(), "restactions",
			h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, c681RA, -1, -1, nil)
		const prior = `{"prior":true}`
		if !cache.ResolvedCache().PutResolved(fixtureStoreVerdict, e.key, &cache.ResolvedEntry{RawJSON: []byte(prior), Inputs: in}) {
			t.Fatal("PRE: the served cell was not stored")
		}
		frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
		defer unsub()
		if hit, dials := e.serve(t, c681A); dials != 0 || !bytes.Contains(hit.Body.Bytes(), []byte(`"prior"`)) {
			t.Fatalf("PRE: the cell must be served before its refresh (dials %d)", dials)
		}

		d0 := e.dials.Load()
		cache.DirtyMarkForTest(e.key) // any dependency change of the cell
		i1126WaitFor(t, 20*time.Second, arm+": the refresh replaces the served cell", func() bool {
			cell, ok := cache.ResolvedCache().GetNoTouch(e.key)
			return ok && string(cell.RawJSON) != prior
		})
		if e.dials.Load()-d0 != 1 || cache.Global().IsServable(k.gvr) {
			t.Fatalf("PRE: the refresh must have dialled the cold type once (dials %d)", e.dials.Load()-d0)
		}
		cell, _ := cache.ResolvedCache().GetNoTouch(e.key)
		if !cell.Provisional() {
			t.Fatalf("%s RED: the refresher stored its own answer of a type that has not synced as an ORDINARY cell, served with nothing to invalidate it: %s", arm, s425Trunc(cell.RawJSON))
		}
		if !bytes.Contains(cell.RawJSON, []byte(stored)) {
			t.Fatalf("PRE: the refresh must hold the dial's answer (%s): %s", stored, s425Trunc(cell.RawJSON))
		}
		fv1787WantProvisional(t, arm, k.gvr, e.key, nil)
		// The provisional answer replaced a cell that WAS served: its
		// subscribers hold the old bytes, so this one is announced.
		fv1787WantFrame(t, arm+" (the served cell was replaced)", frames, e.key)
		// Every read is live now, and shows what the apiserver answers now.
		if existing {
			fv1787OwnDialAnswers(t, e.c681Env, k, "9")
		}
		live, dials := e.serve(t, c681A)
		if dials != 1 || !bytes.Contains(live.Body.Bytes(), []byte(want)) || (existing && !bytes.Contains(live.Body.Bytes(), []byte(`"resourceVersion":"9"`))) {
			t.Fatalf("%s RED: the read while the type is cold is not live (dials %d): %s", arm, dials, s425Trunc(live.Body.Bytes()))
		}
		fv1787WantNoFrame(t, arm+" (a live read while the type is cold)", frames)

		e.becomeServable(t)
		fv1787WantFrame(t, arm+" (the transition)", frames, e.key)
		e.wantCellShowsObject(t, arm)
		fv1787WantOrdinary(t, arm, k.gvr, e.key)
		e.wantServedFromTheCell(t, arm)
	})
}

// FV-K — the never-servable type, with the refresher running and its own
// endpoint answering. Dependency marks re-resolve nothing: the cell stays
// provisional and every read stays live.
func TestIssue1787_FVK_WithTheRefresherRunningAColdCellStaysProvisionalAndEveryReadDials(t *testing.T) {
	shapes := []struct {
		name string
		path func(fv1787Kind) string
	}{
		{"object", func(k fv1787Kind) string { return k.path }},
		{"list", func(k fv1787Kind) string { return k.listPath }},
	}
	for _, sh := range shapes {
		t.Run(sh.name, func(t *testing.T) {
			fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
				arm := "FV-K " + sh.name
				e := fv1787Setup(t, k, fv1787Opts{paths: []string{sh.path(k)}, refresher: true, token: c681A.token()})
				e.ownDialAnswers(t) // rv 1
				first := e.firstView(t, fv1787OwnDial)
				fv1787WantProvisional(t, arm, k.gvr, e.key, first.Body.Bytes())
				frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
				defer unsub()

				const marks = 5
				seed := e.seeder(t)
				skipped0, enq0, d0 := cache.RefreshSkippedUnservedForTest(), cache.RefresherStatsByStat()["enqueue"], e.dials.Load()
				for i := 0; i < marks; i++ {
					cache.DirtyMarkForTest(e.key) // any dependency change of the cell
					seed(seedModeKeepwarm)        // and a background pass that meets the unit
					// The object changes at the apiserver; no informer says so.
					fv1787OwnDialAnswers(t, e.c681Env, k, strconv.Itoa(i+2))
					rec, dials := e.serve(t, c681A)
					if dials != 1 || !bytes.Contains(rec.Body.Bytes(), []byte(`"resourceVersion":"`+strconv.Itoa(i+2)+`"`)) {
						t.Fatalf("%s RED: after %d marks the read was not live (dials %d): a stored answer was served: %s", arm, i+1, dials, s425Trunc(rec.Body.Bytes()))
					}
					fv1787WantProvisional(t, arm+" after a mark", k.gvr, e.key, rec.Body.Bytes())
				}
				// Let any refresh a mark might have queued run.
				time.Sleep(500 * time.Millisecond)
				if cache.Global().IsServable(k.gvr) {
					t.Fatal("PRE: the type must still be cold")
				}
				if got := cache.RefreshSkippedUnservedForTest() - skipped0; got != 2*marks {
					t.Fatalf("%s RED: %d of the %d marks and seed passes were skipped as refresh work for a cell nobody is served from", arm, got, 2*marks)
				}
				if enq := cache.RefresherStatsByStat()["enqueue"] - enq0; enq != 0 {
					t.Fatalf("%s RED: %d refreshes of a provisional cell were queued while its type is cold", arm, enq)
				}
				// The viewer's reads dialled once each; snowplow's own work dialled nothing.
				if got := e.dials.Load() - d0; got != marks {
					t.Fatalf("%s RED: %d dials for %d live reads: the refresher or a seed pass re-dialled a cell that answers nobody", arm, got, marks)
				}
				fv1787WantProvisional(t, arm+" at the end", k.gvr, e.key, nil)
				fv1787WantNoFrame(t, arm, frames)
			})
		})
	}
}

// FV-2 — two cold types that become servable at different times. The first
// view reads pub/late1 of batch/v1 jobs and of the CRD-served gizmos; jobs
// becomes servable first. The cell awaits both: the first transition
// re-resolves nothing (the cell would still be provisional, and answers
// nobody), the last one makes it an ordinary cell.
func TestIssue1787_FV2_TwoColdTypesBecomeServableAtDifferentTimes(t *testing.T) {
	jobs, gizmos := fv1787Kinds[1], fv1787Kinds[2]
	if jobs.gvr != c1787Jobs || gizmos.gvr != c1080Gizmos {
		t.Fatal("PRE: the kinds table moved")
	}
	for _, existing := range []bool{false, true} {
		name, want := "absent", fv1787NotFound
		if existing {
			name, want = "existing", fv1787OwnDial
		}
		t.Run(name, func(t *testing.T) {
			// The refresher's own endpoint answers (A's credential): a re-resolve
			// at the first transition would get the apiserver's answer for the
			// type that is still cold, not a refusal.
			e := fv1787Setup(t, jobs, fv1787Opts{paths: []string{jobs.path, gizmos.path}, refresher: true, token: c681A.token()})
			releaseGizmos := fv1787HoldColdType(t, e.c681Env, gizmos.gvr)
			e.createObject(t)
			fv1787Create(t, e.c681Env, gizmos)
			if existing {
				e.ownDialAnswers(t)
				fv1787OwnDialAnswers(t, e.c681Env, gizmos, "1")
			}
			rec := e.firstView(t, want)
			e.wantRefreshKey(t, "FV-2", rec)
			fv1787WantProvisional(t, "FV-2 jobs", jobs.gvr, e.key, rec.Body.Bytes())
			fv1787WantProvisional(t, "FV-2 gizmos", gizmos.gvr, e.key, rec.Body.Bytes())
			frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
			defer unsub()

			skipped0, d0 := cache.RefreshSkippedUnservedForTest(), e.dials.Load()
			e.becomeServable(t) // jobs
			i1126WaitFor(t, 10*time.Second, "FV-2 RED: the jobs record outlived the jobs transition", func() bool {
				return !cache.ServableRemarkHeldForTest(jobs.gvr, e.key)
			})
			i1126WaitFor(t, 10*time.Second, "FV-2 RED: the first transition's remark was not dropped as work for a cell that still awaits a type", func() bool {
				return cache.RefreshSkippedUnservedForTest() > skipped0
			})
			time.Sleep(300 * time.Millisecond) // a refresh it might have queued would run now
			if got := e.dials.Load() - d0; got != 0 {
				t.Fatalf("FV-2 RED: the first transition re-dialled the type that is still cold (%d dials)", got)
			}
			fv1787WantProvisional(t, "FV-2 after the first transition", gizmos.gvr, e.key, nil)
			fv1787WantNoFrame(t, "FV-2 (the first transition)", frames)
			// Still never served: a read resolves live (jobs from its informer, one
			// dial for the type that is still cold).
			mid, dials := e.serve(t, c681A)
			if dials != 1 || bytes.Count(mid.Body.Bytes(), []byte(fv1787Marker)) != 1 {
				t.Fatalf("FV-2 RED: the read between the transitions is not live (dials %d): %s", dials, s425Trunc(mid.Body.Bytes()))
			}
			fv1787WantProvisional(t, "FV-2 after the live read", gizmos.gvr, e.key, mid.Body.Bytes())
			if cache.ServableRemarkHeldForTest(jobs.gvr, e.key) {
				t.Fatal("FV-2 RED: a read answered by the jobs informer recorded the cell against jobs again")
			}

			releaseGizmos()
			i1126WaitFor(t, 20*time.Second, "gizmos becomes servable", func() bool { return cache.Global().IsServable(gizmos.gvr) })
			fv1787WantFrame(t, "FV-2 (the last transition)", frames, e.key)
			i1126WaitFor(t, 10*time.Second, "FV-2 RED: the cell does not show both objects as their informers hold them", func() bool {
				cell, ok := cache.ResolvedCache().GetNoTouch(e.key)
				return ok && bytes.Count(cell.RawJSON, []byte(fv1787Marker)) == 2 && !bytes.Contains(cell.RawJSON, []byte(fv1787OwnDial))
			})
			fv1787WantOrdinary(t, "FV-2", gizmos.gvr, e.key)
			e.wantServedFromTheCell(t, "FV-2")
		})
	}
}

// FV-W — the widget twin: a widget whose RESTAction GETs pub/late1 of a cold
// type (the CRD-served one, and the built-in batch/v1 jobs; configmaps is
// servable in the widget harness), not yet created or existing.
func TestIssue1787_FVW_WidgetFirstViewOfAColdType(t *testing.T) {
	for _, k := range fv1787Kinds {
		if k.gvr == c681CMs {
			continue
		}
		for _, existing := range []bool{false, true} {
			name := k.name + "/absent"
			if existing {
				name = k.name + "/existing"
			}
			t.Run(name, func(t *testing.T) {
				cache.RegisterServableRemarkExpvarForTest()
				e := w1319Setup(t, k.path, "/api/v1/namespaces/pub/configmaps/p")
				fv1787Create(t, e.c681Env, k)
				want := fv1787NotFound
				if existing {
					fv1787OwnDialAnswers(t, e.c681Env, k, "1")
					want = fv1787OwnDial
				}
				release := fv1787HoldColdType(t, e.c681Env, k.gvr)
				if cache.Global().IsRegistered(k.gvr) {
					t.Fatal("PRE: the cold type must have no informer before the first view")
				}
				key, _, _ := e.widgetKey(e.ctx())
				// The route's resolve scope, as the /call middleware sets it.
				call := func() (*httptest.ResponseRecorder, int64) {
					return e.call(t, cache.WithFallthroughScope(e.ctx(), cache.ScopeCallWidgets))
				}

				first, dials := call()
				if dials != 1 || !cache.Global().IsRegistered(k.gvr) || cache.Global().IsServable(k.gvr) {
					t.Fatalf("PRE: the first view must dial once and leave the cold type registered and not servable (dials %d)", dials)
				}
				if got := first.Header().Get(refreshKeyHeader); got != key {
					t.Errorf("FV-W RED: the widget's first view carries no refresh key (got %q)", got)
				}
				fv1787WantProvisional(t, "FV-W", k.gvr, key, nil)
				// The answer itself is what it always was.
				if existing {
					w1319Absent(t, "FV-W first view", first)
					if !bytes.Contains(first.Body.Bytes(), []byte(want)) {
						t.Fatalf("PRE: the first view must carry the own dial's object: %s", s425Trunc(first.Body.Bytes()))
					}
				} else if r := w1319Rows(t, "FV-W first view", first)["sa"]; r.OK || r.Reason != "NotFound" {
					t.Fatalf("FV-W RED: the first view's stage outcome changed: %+v, want the NotFound it always was", r)
				}
				// Never served while cold.
				if _, dials := call(); dials != 1 {
					t.Fatalf("FV-W RED: the second view was answered without a dial (dials %d): the provisional cell was served", dials)
				}

				release()
				i1126WaitFor(t, 20*time.Second, "the cold type becomes servable", func() bool { return cache.Global().IsServable(k.gvr) })
				// The refresher's re-resolve of the cell (the transition enqueues it;
				// this harness runs the refresh itself).
				e.refresh(t, e.ctx())
				fv1787WantOrdinary(t, "FV-W", k.gvr, key)
				hit, dials := call()
				if dials != 0 || !bytes.Contains(hit.Body.Bytes(), []byte(fv1787Marker)) {
					t.Fatalf("FV-W RED: the refreshed widget cell is not served with the object (dials %d): %s", dials, s425Trunc(hit.Body.Bytes()))
				}
				w1319Served(t, "FV-W hit", hit, "fresh")
			})
		}
	}
}

// FV-L — the write itself re-checks servability, so a transition that passed
// between the pivot's decision and the store cannot strand the cell.
func TestIssue1787_FVL_AProvisionalCellStoredAfterTheTransitionIsEnqueuedAtOnce(t *testing.T) {
	// The two shapes of a provisional read whose type became servable (here:
	// configmaps, servable from the start) before the write: a named object's
	// NotFound from the own dial, and an object the own dial answered.
	shapes := map[string]func(g cache.PutGateSinks){
		"notfound": func(g cache.PutGateSinks) {
			g.Stage.Bump("s", "")
			g.External.Bump()
			g.Forbidden.BumpProvisional(c681CMs, true, true)
		},
		"object": func(g cache.PutGateSinks) {
			g.External.Bump()
			g.Forbidden.BumpProvisional(c681CMs, false, true)
		},
		"object, the background's dial": func(g cache.PutGateSinks) {
			g.Forbidden.BumpProvisional(c681CMs, false, false)
		},
	}
	for name, bump := range shapes {
		t.Run(name, func(t *testing.T) {
			c681Setup(t) // configmaps is servable
			cache.RegisterServableRemarkExpvarForTest()
			cache.Deps().SetStore(cache.ResolvedCache())
			marks := n1080CaptureMarks(t)
			_, g := cache.WithChildPutGateSinks(context.Background())
			bump(g)
			v := cache.PutGateVerdict(g, "restactions")
			if !v.Provisional() {
				t.Fatalf("PRE: not a provisional verdict: %+v", v)
			}
			in := cache.ResolvedKeyInputs{CacheEntryClass: "restactions", Name: "lw1787-" + name}
			key := cache.ComputeKey(in)
			if !cache.ResolvedCache().PutResolved(v, key, &cache.ResolvedEntry{RawJSON: []byte(`{"answer":true}`), Inputs: &in}) {
				t.Fatal("PRE: the provisional cell was not stored")
			}
			i1126WaitFor(t, 10*time.Second, "FV-L RED: a provisional cell stored after its type became servable was never handed to the refresher", func() bool {
				return marks.has(key)
			})
			if cache.ServableRemarkHeldForTest(c681CMs, key) {
				t.Fatal("FV-L RED: the record outlived the enqueue")
			}
		})
	}
}

// FV-L (the record) — the record of an awaited read is the pivot's, made where
// the pivot fell through and before the dial. A type that turned servable
// while the dial was in flight is still recorded, and fired at once; so a
// resident cell whose resolve then ends without a store (a declined refresh)
// is not left with a transition that already passed. Only a resident key is
// recorded, and an inert resolve records nothing.
func TestIssue1787_FVL_TheRecordOfAnAwaitedReadIsMadeBeforeTheDial(t *testing.T) {
	c681Setup(t) // configmaps is servable: the transition passed while the dial was in flight
	cache.RegisterServableRemarkExpvarForTest()
	cache.Deps().SetStore(cache.ResolvedCache())
	marks := n1080CaptureMarks(t)
	in := cache.ResolvedKeyInputs{CacheEntryClass: "restactions", Name: "lr1787"}
	key := cache.ComputeKey(in)
	ctx := cache.WithL1KeyContext(context.Background(), key)

	cache.RecordAwaitedRead(ctx, c681CMs)
	if rec, _, _, held := cache.ServableRemarkStatsForTest(); rec != 0 || held != 0 {
		t.Fatalf("FV-L RED: a key with no resident cell was recorded (recorded %d, held %d)", rec, held)
	}
	if !cache.ResolvedCache().PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{"served":true}`), Inputs: &in}) {
		t.Fatal("PRE: the resident cell was not stored")
	}
	cache.RecordAwaitedRead(cache.WithInert(ctx), c681CMs)
	if rec, _, _, _ := cache.ServableRemarkStatsForTest(); rec != 0 || marks.has(key) {
		t.Fatalf("FV-L RED: an inert resolve recorded an awaited read (recorded %d)", rec)
	}
	cache.RecordAwaitedRead(ctx, c681CMs)
	i1126WaitFor(t, 10*time.Second, "FV-L RED: an awaited read whose type turned servable during the dial was not recorded: the transition is lost", func() bool {
		return marks.has(key)
	})
	if rec, enq, _, held := cache.ServableRemarkStatsForTest(); rec != 1 || enq != 1 || held != 0 {
		t.Fatalf("recorded/enqueued/held = %d/%d/%d, want 1/1/0", rec, enq, held)
	}
}

// FV-T — a cold type whose informer is torn down (its CRD is deleted, or
// relisted for a schema change) releases the cells recorded against it: the
// transition they await will not come from that informer, and a cell that
// still awaits a type gets no other refresh.
func TestIssue1787_FVT_AnInformerTornDownReleasesItsCells(t *testing.T) {
	k := fv1787Kinds[2] // the CRD-served kind
	e := fv1787Setup(t, k, fv1787Opts{paths: []string{k.path}})
	first := e.firstView(t, fv1787NotFound)
	fv1787WantProvisional(t, "FV-T", k.gvr, e.key, first.Body.Bytes())
	marks := n1080CaptureMarks(t)
	skipped0 := cache.RefreshSkippedUnservedForTest()

	cache.Global().RemoveResourceType(k.gvr)
	i1126WaitFor(t, 10*time.Second, "FV-T RED: the torn-down type's cell was not handed to the refresher", func() bool {
		return marks.has(e.key)
	})
	time.Sleep(200 * time.Millisecond) // a second hand-over would land now
	marks.mu.Lock()
	n := marks.keys[e.key]
	marks.mu.Unlock()
	if _, _, _, held := cache.ServableRemarkStatsForTest(); n != 1 || held != 0 || cache.ServableRemarkHeldForTest(k.gvr, e.key) {
		t.Fatalf("FV-T RED: the release handed the cell over %d times and left %d records, want one refresh and no record", n, held)
	}
	if got := cache.RefreshSkippedUnservedForTest() - skipped0; got != 0 {
		t.Fatalf("FV-T RED: the release was dropped as work for a cell that still awaits a type (%d)", got)
	}
}
