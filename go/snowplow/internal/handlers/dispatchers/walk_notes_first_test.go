package dispatchers

// walk_notes_first_test.go — the warm-up notes the change number BEFORE it reads a widget and
// hands it to the store of the widget's answer. A widget that changes, or is deleted, after the
// read and before the store then gets a new answer, or none, whoever read it: the walk's loop
// over a page's children, the reading of the navigation roots, the drain of the later pages, the
// warm-up per person or group. The walk, the warm-up and the refresher are the real ones; the
// tests only hold them at a wanted moment. The last two tests count what it costs. Every case
// prints one line, "RESULT <case> ok|wrong ...". "HARNESS" means that the test itself did not
// work.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

const (
	walkNotesPart = "walk-notes-part"
	walkNotesActs = "walk-notes-acts" // the part's action would delete the ConfigMap "t" here
	walkNotesLong = 60 * time.Second
)

// walkNotesHold holds the first making of an answer that comes to its end, or the first reading of the part.
type walkNotesHold struct {
	at, on chan struct{}
}

type walkNotesWorld struct {
	e        *c681Env
	url      string
	saToken  string
	asPerson endpoints.Endpoint // how the person comes to the apiserver
	version  int
	key      string // of the answer that is stored for all persons
	listed   bool   // the parts show the first ConfigMap of a list that a RESTAction reads

	hold    atomic.Pointer[walkNotesHold]     // the first answer that is made
	reading atomic.Pointer[walkNotesHold]     // the part has been read, and whoever asked for it has no answer yet
	making  atomic.Pointer[func(name string)] // called when the first answer of a part has been made and is not stored
	gone    atomic.Bool                       // the part is deleted: the apiserver does not have it any more
	events  atomic.Int64                      // of the parts, taken by the worker
	acts    atomic.Int64                      // of the ConfigMap, the same

	mu      sync.Mutex
	marked  []string          // why an answer was marked again after it was stored
	renewed map[string]int    // how often the refresher made an answer again
	made    map[string]string // the title that the first answer of each part was made from
	failed  map[string]bool   // the refresher's last attempt at an answer failed: it tries again, or gives up
}

var walkNotesPath = walkNotesPathOf(walkNotesPart)

func walkNotesPathOf(name string) string {
	return "/call?" + url.Values{"apiVersion": {c1080Gizmos.GroupVersion().String()}, "resource": {c1080Gizmos.Resource},
		"namespace": {h1NS}, "name": {name}}.Encode()
}

// newWalkNotesWorld is a world in which snowplow watches the part, which has the title "old".
func newWalkNotesWorld(t *testing.T, ready bool) *walkNotesWorld {
	t.Helper()
	w := newWalkNotesUnwatched(t, ready)
	w.write(t, walkNotesPart, "setup")
	if _, ch := w.e.rw.EnsureResourceType(c1080Gizmos); ch != nil {
		select {
		case <-ch:
		case <-time.After(walkNotesLong):
			t.Fatal("HARNESS: the informer of the part did not sync")
		}
	}
	// The fake cluster forgets what is written between an informer's list and its watch:
	// write until a change has come through.
	w.until(t, "the part's watch", func() bool {
		n := w.events.Load()
		w.write(t, walkNotesPart, "setup")
		return w.soon(func() bool { return w.events.Load() > n })
	})
	if !w.e.rw.IsServable(c1080Gizmos) {
		t.Fatal("HARNESS: the part is not served from the informer")
	}
	w.quiet(t)
	w.change(t, "old")
	return w
}

// newWalkNotesUnwatched is a world in which snowplow does not watch the part's kind yet, and
// there is no part. Whoever asks the apiserver for a part gets one with the title "old".
func newWalkNotesUnwatched(t *testing.T, ready bool) *walkNotesWorld {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	i187RefresherEnv(t)
	t.Setenv("RESOLVED_CACHE_REFRESHER_PARALLELISM", "2")
	t.Setenv("WIDGET_CONTENT_L1_ENABLED", "true")
	cache.ResetRefresherForTest()
	w := &walkNotesWorld{e: c681Setup(t), saToken: s425SAToken(), version: 1000, renewed: map[string]int{}, made: map[string]string{}, failed: map[string]bool{}}
	cache.ResetPhase1DoneForTest()
	t.Cleanup(cache.ResetPhase1DoneForTest)
	if ready {
		cache.MarkPhase1Done()
	}

	// The apiserver of #681, and it also knows what every apiserver knows: which kinds there
	// are, the part, and who may read it.
	api := w.apiserver(w.e.user.Config.Handler, w.part(walkNotesPart, "old"))
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)
	w.url = srv.URL
	// The person comes over TLS: client-go sends no token over plain HTTP.
	people := httptest.NewTLSServer(api)
	t.Cleanup(people.Close)
	w.asPerson = endpoints.Endpoint{ServerURL: people.URL, Username: c681A.user, Token: c681A.token(),
		CertificateAuthorityData: base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: people.Certificate().Raw}))}

	t.Cleanup(cache.SetDepWorkerTakenHookForTest(func(gvr schema.GroupVersionResource, _, name string) {
		switch {
		case gvr == c1080Gizmos:
			w.events.Add(1)
		case gvr == c681CMs && name == "t":
			w.acts.Add(1)
		}
	}))
	t.Cleanup(cache.SetDepGenRemarkObserverForTest(func(_, reason string) {
		w.mu.Lock()
		w.marked = append(w.marked, reason)
		w.mu.Unlock()
	}))
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(_ context.Context, _ *rest.Config, obj map[string]any) error {
		name, _, _ := unstructured.NestedString(obj, "metadata", "name")
		title, _, _ := unstructured.NestedString(obj, "spec", "widgetData", "title")
		w.mu.Lock()
		_, again := w.made[name]
		if !again {
			w.made[name] = title
		}
		w.mu.Unlock()
		if making := w.making.Load(); making != nil && !again {
			(*making)(name)
		}
		if h := w.hold.Swap(nil); h != nil {
			close(h.at)
			<-h.on
		}
		return nil
	}))

	for _, class := range []string{"restactions", "widgets", cache.CacheEntryClassWidgetContent, cache.CacheEntryClassApistage} {
		cache.RegisterRefreshFunc(class, func(ctx context.Context, key string, in cache.ResolvedKeyInputs) error {
			w.mu.Lock()
			w.renewed[key]++
			w.mu.Unlock()
			err := resolveAndPopulateL1(ctx, in, &endpoints.Endpoint{ServerURL: w.url, Token: w.saToken}, w.rc())
			w.mu.Lock()
			w.failed[key] = err != nil
			w.mu.Unlock()
			return err
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { // before the hooks are taken back
		cancel()
		cache.ResetRefresherForTest()
	})
	cache.StartRefresher(ctx)

	// Rights: the account and the person read the part and may do its action.
	account := strings.Split(s425SnowplowSA, ":") // system, serviceaccount, the namespace, the name
	w.right(t, "walk-notes-account", rbacv1.Subject{Kind: "ServiceAccount", Namespace: account[2], Name: account[3]}, s425SnowplowSA, nil, true, true)
	w.person(t, true, true)
	w.until(t, "the ConfigMap's watch", func() bool {
		n := w.acts.Load()
		w.act(t)
		return w.soon(func() bool { return w.acts.Load() > n })
	})
	pg := prewarmPaginationFor(context.Background(), walkNotesPath)
	w.key, _ = widgetContentL1Key(c1080Gizmos, h1NS, walkNotesPart, pg.PerPage, pg.Page)
	if w.key == "" {
		t.Fatal("HARNESS: the answers for all persons are switched off")
	}
	return w
}

// apiserver answers what the cluster's apiserver would. It knows snowplow's own account, which
// may act for others and gets every part with the title "old", and the person, who gets a 403 for
// the part without the right to read it. The rest goes to the apiserver of #681, as before.
func (w *walkNotesWorld) apiserver(others http.Handler, old *unstructured.Unstructured) http.Handler {
	gizmos := c1080Gizmos.GroupVersion().String()
	kinds := map[string]string{
		"/api":            `{"kind":"APIVersions","versions":["v1"]}`,
		"/api/v1":         `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"v1","resources":[{"name":"configmaps","singularName":"configmap","namespaced":true,"kind":"ConfigMap","verbs":["get","list","watch","delete"]}]}`,
		"/apis":           fmt.Sprintf(`{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":%q,"versions":[{"groupVersion":%q,"version":%q}],"preferredVersion":{"groupVersion":%q,"version":%q}}]}`, c1080Gizmos.Group, gizmos, c1080Gizmos.Version, gizmos, c1080Gizmos.Version),
		"/apis/" + gizmos: fmt.Sprintf(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":%q,"resources":[{"name":%q,"singularName":"gizmo","namespaced":true,"kind":"Gizmo","verbs":["get","list","watch"]}]}`, gizmos, c1080Gizmos.Resource),
	}
	parts := "/apis/" + gizmos + "/namespaces/" + h1NS + "/" + c1080Gizmos.Resource + "/"
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		account, person := token == w.saToken, token == c681A.token()
		rw.Header().Set("Content-Type", "application/json")
		if kind, ok := kinds[r.URL.Path]; ok && r.Method == http.MethodGet && (account || person) {
			_, _ = fmt.Fprint(rw, kind)
			return
		}
		switch {
		case person && r.Method == http.MethodGet && r.URL.Path == parts+walkNotesPart && !walkNotesMay(c681A.user, c681A.groups, "get", c1080Gizmos, h1NS, walkNotesPart):
			no := apierrors.NewForbidden(c1080Gizmos.GroupResource(), walkNotesPart, fmt.Errorf("User %q cannot get resource %q in API group %q in the namespace %q",
				c681A.user, c1080Gizmos.Resource, c1080Gizmos.Group, h1NS)).Status()
			no.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}
			rw.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(rw).Encode(no)
		case !account:
			others.ServeHTTP(rw, r)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/selfsubjectaccessreviews"):
			var review map[string]any
			if err := json.NewDecoder(r.Body).Decode(&review); err != nil || review == nil {
				review = map[string]any{"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview"}
			}
			review["status"] = map[string]any{"allowed": true}
			rw.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(rw).Encode(review)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, parts) && !(r.URL.Path == parts+walkNotesPart && w.gone.Load()):
			part := old.DeepCopy()
			part.SetName(strings.TrimPrefix(r.URL.Path, parts))
			if part.GetName() == walkNotesPart {
				if h := w.reading.Swap(nil); h != nil {
					close(h.at)
					<-h.on
				}
			}
			_ = json.NewEncoder(rw).Encode(part.Object)
		default:
			rw.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprint(rw, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`)
		}
	})
}

// walkNotesMay says whether somebody has a right, as snowplow knows it.
func walkNotesMay(user string, groups []string, verb string, gvr schema.GroupVersionResource, ns, object string) bool {
	ok, _, err := rbac.EvaluateRBAC(context.Background(), rbac.EvaluateOptions{Username: user, Groups: groups, Verb: verb,
		Group: gvr.Group, Resource: gvr.Resource, Namespace: ns, Name: object})
	return err == nil && ok
}

func (w *walkNotesWorld) rc() *rest.Config {
	return &rest.Config{Host: w.url, BearerToken: w.saToken}
}

func (w *walkNotesWorld) soon(cond func() bool) bool {
	for end := time.Now().Add(100 * time.Millisecond); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if cond() {
			return true
		}
	}
	return cond()
}

func (w *walkNotesWorld) until(t *testing.T, what string, cond func() bool) {
	t.Helper()
	if !k547WaitFor(t, walkNotesLong, what, cond) {
		t.Fatalf("HARNESS: %s: not in %s", what, walkNotesLong)
	}
}

// right gives or takes the two rights of one subject, and waits until snowplow knows it.
func (w *walkNotesWorld) right(t *testing.T, name string, who rbacv1.Subject, user string, groups []string, read, act bool) {
	t.Helper()
	rules := []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets-none"}, Verbs: []string{"get"}}}
	if read {
		rules = append(rules, rbacv1.PolicyRule{APIGroups: []string{c1080Gizmos.Group}, Resources: []string{c1080Gizmos.Resource}, Verbs: []string{"get", "list"}})
	}
	if act {
		rules = append(rules, rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{c681CMs.Resource}, Verbs: []string{"delete"}})
	}
	w.until(t, "the rights of "+name, func() bool {
		w.version++
		role := c681CR(name, rules...)
		role.ResourceVersion = strconv.Itoa(w.version)
		binding := &rbacv1.ClusterRoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: c681RBAC + "/v1", Kind: "ClusterRoleBinding"},
			ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name), ResourceVersion: strconv.Itoa(w.version)},
			Subjects:   []rbacv1.Subject{who}, RoleRef: rbacv1.RoleRef{APIGroup: c681RBAC, Kind: "ClusterRole", Name: name}}
		if _, err := w.e.dyn.Resource(c681CRGVR).Get(context.Background(), name, metav1.GetOptions{}); err != nil {
			w.e.create(t, c681CRGVR, role)
			w.e.create(t, c681CRBGVR, binding)
		} else {
			w.e.update(t, c681CRGVR, role)
			w.e.update(t, c681CRBGVR, binding)
		}
		return w.soon(func() bool {
			return walkNotesMay(user, groups, "get", c1080Gizmos, h1NS, walkNotesPart) == read && walkNotesMay(user, groups, "delete", c681CMs, walkNotesActs, "t") == act
		})
	})
}

func (w *walkNotesWorld) person(t *testing.T, read, act bool) {
	t.Helper()
	w.right(t, "walk-notes-person", rbacv1.Subject{Kind: "User", APIGroup: c681RBAC, Name: c681A.user}, c681A.user, c681A.groups, read, act)
}

// part is the part of this name with this title, in a new version.
func (w *walkNotesWorld) part(name, title string) *unstructured.Unstructured {
	w.version++
	part := h1WidgetUnstructured(map[string]any{"widgetData": map[string]any{"title": title},
		"resourcesRefs": map[string]any{"items": []any{map[string]any{"id": "act", "apiVersion": "v1", "resource": c681CMs.Resource,
			"namespace": walkNotesActs, "name": "t", "verb": http.MethodDelete}}}})
	if w.listed {
		spec := part.Object["spec"].(map[string]any)
		spec["apiRef"] = map[string]any{"name": c681RA, "namespace": h1NS, "resource": h1RAGVR.Resource, "apiVersion": h1RAGVR.GroupVersion().String()}
		spec["widgetDataTemplate"] = []any{map[string]any{"forPath": "title", "expression": "${ .sa.items[0].data.v }"}}
	}
	part.SetAPIVersion(c1080Gizmos.GroupVersion().String())
	part.SetKind("Gizmo")
	part.SetName(name)
	part.SetResourceVersion(strconv.Itoa(w.version))
	return part
}

// write writes the part of this name with this title.
func (w *walkNotesWorld) write(t *testing.T, name, title string) {
	t.Helper()
	ri := w.e.dyn.Resource(c1080Gizmos).Namespace(h1NS)
	_, err := ri.Get(context.Background(), name, metav1.GetOptions{})
	if err == nil {
		_, err = ri.Update(context.Background(), w.part(name, title), metav1.UpdateOptions{})
	} else {
		_, err = ri.Create(context.Background(), w.part(name, title), metav1.CreateOptions{})
	}
	if err != nil {
		t.Fatalf("HARNESS: writing the part: %v", err)
	}
}

// watched is the title of the part as snowplow's watch has it, "none" for no part.
func (w *walkNotesWorld) watched() string {
	obj, ok := w.e.rw.GetObject(context.Background(), c1080Gizmos, h1NS, walkNotesPart)
	if !ok || obj == nil {
		return "none"
	}
	title, _, _ := unstructured.NestedString(obj.Object, "spec", "widgetData", "title")
	return title
}

// change writes the part and waits until snowplow has it, has counted the change and has worked it through.
func (w *walkNotesWorld) change(t *testing.T, title string) {
	t.Helper()
	n, seq := w.events.Load(), cache.DepGenEpochNow()
	w.write(t, walkNotesPart, title)
	w.until(t, "the change to "+title, func() bool {
		return w.events.Load() > n && cache.DepGenEpochNow() > seq && cache.DepWatchStatsSnapshot().DeleteQueueDepth == 0 && w.watched() == title
	})
}

// delete deletes the part and waits as change does.
func (w *walkNotesWorld) delete(t *testing.T) {
	t.Helper()
	seq := cache.DepGenEpochNow()
	w.gone.Store(true)
	if err := w.e.dyn.Resource(c1080Gizmos).Namespace(h1NS).Delete(context.Background(), walkNotesPart, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("HARNESS: deleting the part: %v", err)
	}
	w.until(t, "the deletion", func() bool {
		return cache.DepGenEpochNow() > seq && cache.DepWatchStatsSnapshot().DeleteQueueDepth == 0 && w.watched() == "none"
	})
}

// act writes the ConfigMap that the part's action names. Its content is in no answer.
func (w *walkNotesWorld) act(t *testing.T) {
	t.Helper()
	w.version++
	v := strconv.Itoa(w.version)
	cm := &corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Namespace: walkNotesActs, Name: "t", ResourceVersion: v}, Data: map[string]string{"n": v}}
	if _, err := w.e.dyn.Resource(c681CMs).Namespace(walkNotesActs).Get(context.Background(), "t", metav1.GetOptions{}); err != nil {
		w.e.create(t, c681CMs, cm)
	} else {
		w.e.update(t, c681CMs, cm)
	}
}

// quiet waits until nobody computes and nothing waits, ten looks in a row.
func (w *walkNotesWorld) quiet(t *testing.T) {
	t.Helper()
	calm := 0
	w.until(t, "quiet", func() bool {
		if cache.DepWatchStatsSnapshot().DeleteQueueDepth > 0 || cache.RefresherWorkSnapshot().Outstanding > 0 || cache.RefreshCoalesceWindowsForTest() > 0 ||
			cache.DemandRevalidationsInFlight()+cache.BackgroundRevalidationsInFlight() > 0 || cache.StaleRetryStatsSnapshot().ChainsActive > 0 {
			calm = 0
			return false
		}
		calm++
		return calm >= 10
	})
}

// ctx is the context of a walk.
func (w *walkNotesWorld) ctx() context.Context {
	return withPhase1SAContext(context.Background(), endpoints.Endpoint{ServerURL: w.url, Token: w.saToken}, w.rc())
}

// walk is one walk over the parts of these names, as the children of a page; without a name, over the part.
func (w *walkNotesWorld) walk(names ...string) {
	if len(names) == 0 {
		names = []string{walkNotesPart}
	}
	var children []navChildRef
	for _, name := range names {
		children = append(children, navChildRef{ID: name, Path: walkNotesPathOf(name), Verb: http.MethodGet})
	}
	page := h1WidgetUnstructured(nil)
	page.SetName("walk-notes-page")
	_ = newPhase1Walker(w.rc(), c681AuthnNS).descendChildren(w.ctx(), h1WidgetGVR, page, 0, children)
}

// held starts do and returns when it is at the place that slot names: an answer has been made
// and is not stored, or the part has been read. end lets it go on and waits for its end.
func (w *walkNotesWorld) held(t *testing.T, slot *atomic.Pointer[walkNotesHold], do func()) (end func()) {
	t.Helper()
	h := &walkNotesHold{at: make(chan struct{}), on: make(chan struct{})}
	goOn := sync.OnceFunc(func() { close(h.on) })
	t.Cleanup(goOn)
	slot.Store(h)
	done := make(chan struct{})
	go func() {
		defer close(done)
		do()
	}()
	wait := func(c <-chan struct{}, what string) {
		select {
		case <-c:
		case <-time.After(walkNotesLong):
			t.Fatalf("HARNESS: %s: not in %s", what, walkNotesLong)
		}
	}
	wait(h.at, "the place to hold at")
	return func() {
		goOn()
		wait(done, "the end of what was held")
	}
}

// stored is the title in the answer that is stored under w.key for all persons, "none" for no answer.
func (w *walkNotesWorld) stored() string {
	return walkNotesStored(w.key)
}

func walkNotesStored(key string) string {
	entry, ok := cache.ResolvedCache().GetNoTouch(key)
	if !ok || entry == nil {
		return "none"
	}
	title, _ := walkNotesRead(entry.RawJSON)
	return title
}

func walkNotesRead(raw []byte) (string, string) {
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		return "unreadable", "unreadable"
	}
	title, ok, _ := unstructured.NestedString(body, "status", "widgetData", "title")
	if !ok {
		title = "no-title"
	}
	allowed := "no-action"
	if items, _, _ := unstructured.NestedSlice(body, "status", "resourcesRefs", "items"); len(items) == 1 {
		if item, ok := items[0].(map[string]any); ok {
			allowed = fmt.Sprint(item["allowed"])
		}
	}
	return title, allowed
}

// walkNotesTitle is what no refusal may contain.
var walkNotesTitle = regexp.MustCompile(`\b(old|new|newest)\b|widgetData`)

type walkNotesAnswer struct {
	status                     int
	title, allowed, class, key string
	refusal                    string // the whole text of an answer that is not a 200
}

func (a walkNotesAnswer) String() string {
	return fmt.Sprintf("%d/%s/%s/%s", a.status, a.title, a.allowed, a.class)
}

// call is the person's reading of the part.
func (w *walkNotesWorld) call() walkNotesAnswer {
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithLogger(slog.Default()),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: c681A.user, Groups: c681A.groups}),
		xcontext.WithUserConfig(w.asPerson))
	rec := httptest.NewRecorder()
	(&widgetsHandler{authnNS: c681AuthnNS, saRC: w.rc()}).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, walkNotesPath, nil).WithContext(ctx))
	a := walkNotesAnswer{status: rec.Code, title: "-", allowed: "-", class: "-", refusal: "none"}
	if rec.Code == http.StatusOK {
		a.title, a.allowed = walkNotesRead(rec.Body.Bytes())
		a.class, a.key = rec.Header().Get(refreshClassHeader), rec.Header().Get(refreshKeyHeader)
	} else {
		a.refusal = rec.Body.String()
	}
	return a
}

// start brings the store into the situation: "empty" for no answer, "resident" for the old
// one, and forgets what was counted until now.
func (w *walkNotesWorld) start(t *testing.T, situation string) {
	t.Helper()
	want := "none"
	if situation == "resident" {
		want = "old"
		w.walk()
	}
	w.quiet(t)
	if got := w.stored(); got != want {
		t.Fatalf("HARNESS: %s: stored is %q, want %q", situation, got, want)
	}
	w.forget()
}

func (w *walkNotesWorld) failing(key string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failed[key]
}

func (w *walkNotesWorld) forget() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.marked, w.renewed, w.made = nil, map[string]int{}, map[string]string{}
}

// madeFrom stops the test if the part's first answer was not made from the title want.
func (w *walkNotesWorld) madeFrom(t *testing.T, want string) {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	if got := w.made[walkNotesPart]; got != want {
		t.Fatalf("HARNESS: the answer was made from %q, want %q", got, want)
	}
}

func walkNotesResult(t *testing.T, ok bool, format string, args ...any) {
	t.Helper()
	word, detail := "ok", fmt.Sprintf(format, args...)
	if !ok {
		word = "wrong"
		t.Errorf("WRONG: %s", detail)
	}
	fmt.Printf("RESULT %s %s %s\n", t.Name(), word, detail)
}

// newInTheEnd wants the new answer in the store and for the person, and that the part's next
// change is seen as well.
func (w *walkNotesWorld) newInTheEnd(t *testing.T) {
	t.Helper()
	w.quiet(t)
	w.madeFrom(t, "old")
	after := w.stored()
	w.mu.Lock()
	marked := strings.Join(w.marked, ",")
	w.mu.Unlock()
	cache.MarkPhase1Done() // people read only then
	person := w.call()
	w.change(t, "newest")
	w.quiet(t)
	last := w.stored()
	walkNotesResult(t, after == "new" && person.status == http.StatusOK && person.title == "new" && last == "newest",
		"stored=%s person=%s after_the_next_change=%s marked=%s", after, person, last, marked)
}

// TestWalkNotes_Between: the part changes after the walk has read it and before it stores.
// "resident": an answer was stored before, and the refresher has stored the new one by then.
func TestWalkNotes_Between(t *testing.T) {
	for _, situation := range []string{"empty", "resident"} {
		for _, ready := range []string{"before-ready", "after-ready"} {
			t.Run(situation+"/"+ready, func(t *testing.T) {
				w := newWalkNotesWorld(t, ready == "after-ready")
				w.start(t, situation)
				end := w.held(t, &w.hold, func() { w.walk() })
				w.change(t, "new")
				if situation == "resident" {
					w.until(t, "the refresher stores the new answer", func() bool { return w.stored() == "new" })
				}
				w.quiet(t)
				end()
				w.newInTheEnd(t)
			})
		}
	}
}

// newWalkNotesKind is a world in which the part's kind is not watched yet. The cluster has the part
// with the title "new", the apiserver that is asked for it still says "old", and the watch's
// first list waits for list, which returns when that list is over and worked through. No
// event tells that the part has changed, only that the kind is watched now (#1787).
func newWalkNotesKind(t *testing.T, ready bool) (w *walkNotesWorld, list func()) {
	t.Helper()
	w = newWalkNotesUnwatched(t, ready)
	w.write(t, walkNotesPart, "new")
	now := make(chan struct{})
	open := sync.OnceFunc(func() { close(now) })
	t.Cleanup(open)
	w.e.dyn.(*dynamicfake.FakeDynamicClient).PrependReactor("list", c1080Gizmos.Resource, func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		<-now
		return false, nil, nil
	})
	w.start(t, "empty")
	if w.e.rw.IsServable(c1080Gizmos) {
		t.Fatal("HARNESS: the kind is watched already")
	}
	return w, func() {
		t.Helper()
		open()
		w.until(t, "the first list", func() bool { return w.e.rw.IsServable(c1080Gizmos) && w.watched() == "new" })
		w.e.rw.WaitQuietForTest(t) // and the event that it is over
		w.quiet(t)
	}
}

// kindNewInTheEnd is newInTheEnd without the next change: the fake cluster may forget what is
// written right after a first list.
func (w *walkNotesWorld) kindNewInTheEnd(t *testing.T) {
	t.Helper()
	w.quiet(t)
	w.madeFrom(t, "old")
	after := w.stored()
	cache.MarkPhase1Done()
	person := w.call()
	walkNotesResult(t, after == "new" && person.status == http.StatusOK && person.title == "new", "stored=%s person=%s", after, person)
}

// TestWalkNotes_NewKind: the walk is the first to meet the part's kind.
func TestWalkNotes_NewKind(t *testing.T) {
	for _, order := range []string{"list-during-the-read", "list-before-the-store", "list-after-the-store"} {
		t.Run(order, func(t *testing.T) {
			w, list := newWalkNotesKind(t, false)
			slot := &w.hold
			if order == "list-during-the-read" {
				slot = &w.reading
			}
			end := w.held(t, slot, func() { w.walk() })
			if order != "list-after-the-store" {
				list()
			}
			end()
			if order == "list-after-the-store" {
				list()
			}
			w.kindNewInTheEnd(t)
		})
	}
}

// roots makes the frontend's ConfigMap with two navigation roots, "walk-notes-first" and the
// part, and gives back the real reading of the roots and the walk over them in turn.
func (w *walkNotesWorld) roots(t *testing.T) (read func() []navigationRoot, walk func([]navigationRoot)) {
	t.Helper()
	config, err := json.Marshal(map[string]any{"api": map[string]any{"INIT": walkNotesPathOf("walk-notes-first"), "ROUTES_LOADER": walkNotesPath}})
	if err != nil {
		t.Fatalf("HARNESS: %v", err)
	}
	w.version++
	w.e.create(t, c681CMs, &corev1.ConfigMap{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Namespace: h1NS, Name: frontendConfigConfigMapName(), ResourceVersion: strconv.Itoa(w.version)},
		Data:       map[string]string{frontendConfigDataKey: string(config)}})
	lister := phase1RootsLister(endpoints.Endpoint{ServerURL: w.url, Token: w.saToken}, w.rc(), w.e.dyn, h1NS)
	return func() []navigationRoot {
			found, err := lister(context.Background())
			if err != nil {
				fmt.Printf("HARNESS: the roots: %v\n", err)
			}
			return found
		}, func(found []navigationRoot) {
			for _, root := range found {
				_ = newPhase1Walker(w.rc(), c681AuthnNS).walkRoot(w.ctx(), root)
			}
		}
}

// TestWalkNotes_Root: the part is the second navigation root. All roots are read first and
// walked in turn. The part changes while the first root is walked, or while it is read.
func TestWalkNotes_Root(t *testing.T) {
	t.Run("while-the-first-is-walked", func(t *testing.T) {
		w := newWalkNotesWorld(t, false)
		w.write(t, "walk-notes-first", "old")
		w.until(t, "the first root", func() bool {
			_, ok := w.e.rw.GetObject(context.Background(), c1080Gizmos, h1NS, "walk-notes-first")
			return ok
		})
		read, walk := w.roots(t)
		w.start(t, "empty")
		found := read()
		if len(found) != 2 {
			t.Fatalf("HARNESS: %d roots, want 2", len(found))
		}
		end := w.held(t, &w.hold, func() { walk(found) })
		w.change(t, "new")
		w.quiet(t)
		end()
		w.newInTheEnd(t)
	})
	t.Run("list-during-the-read", func(t *testing.T) {
		w, list := newWalkNotesKind(t, false)
		w.write(t, "walk-notes-first", "old")
		read, walk := w.roots(t)
		var found []navigationRoot
		end := w.held(t, &w.reading, func() { found = read() })
		list()
		end()
		if len(found) != 2 {
			t.Fatalf("HARNESS: %d roots, want 2", len(found))
		}
		walk(found)
		w.kindNewInTheEnd(t)
	})
}

// TestWalkNotes_LaterPage: the drain of a widget's later pages reads the widget again for each
// page, and the children that a page brings. The part is the widget, or such a child.
func TestWalkNotes_LaterPage(t *testing.T) {
	seams := func(t *testing.T) {
		paginationTestMu.Lock()
		t.Cleanup(paginationTestMu.Unlock)
		drainAllCustomerInFlight()
		fetch, resolve, most := paginationFetchPageFn, paginationResolvePageFn, phase1MaxApiRefPagesForTest
		t.Cleanup(func() {
			paginationFetchPageFn, paginationResolvePageFn, phase1MaxApiRefPagesForTest = fetch, resolve, most
		})
		phase1MaxApiRefPagesForTest = 2
	}
	pg := newPrewarmPagination(5, 1)
	drain := func(w *walkNotesWorld, in *unstructured.Unstructured, gvr schema.GroupVersionResource) {
		iterateApiRefPages(w.ctx(), newPhase1Walker(w.rc(), c681AuthnNS), in, gvr, fakePage1Driven(), 1, pg, c681AuthnNS)
	}
	// The part has no apiRef: a page of a widget with an apiRef and a template is not stored
	// for all persons today. The drain itself is the real one.
	t.Run("the-page", func(t *testing.T) {
		seams(t)
		w := newWalkNotesWorld(t, true)
		w.start(t, "empty")
		next := pg.pageAfter(1)
		w.key, _ = widgetContentL1Key(c1080Gizmos, h1NS, walkNotesPart, next.PerPage, next.Page)
		fetch, reads := paginationFetchPageFn, 0
		paginationFetchPageFn = func(ctx context.Context, ref templatesv1.ObjectReference) objects.Result {
			got := fetch(ctx, ref)
			if reads++; reads == 1 {
				w.change(t, "new")
			}
			return got
		}
		drain(w, w.part(walkNotesPart, "old"), c1080Gizmos)
		w.quiet(t)
		w.madeFrom(t, "old")
		after := w.stored()
		walkNotesResult(t, reads == 1 && after == "new", "stored=%s reads=%d", after, reads)
	})
	t.Run("its-child", func(t *testing.T) {
		seams(t)
		w, list := newWalkNotesKind(t, true)
		page := h1WidgetUnstructured(nil)
		page.SetName("walk-notes-page")
		paginationFetchPageFn = func(context.Context, templatesv1.ObjectReference) objects.Result {
			return objects.Result{GVR: h1WidgetGVR, Unstructured: page.DeepCopy()}
		}
		paginationResolvePageFn = func(context.Context, widgets.ResolveOptions) (*unstructured.Unstructured, error) {
			res := page.DeepCopy()
			res.Object["status"] = map[string]any{"resourcesRefs": map[string]any{"items": []any{
				map[string]any{"id": "part", "path": walkNotesPath, "verb": http.MethodGet, "allowed": true}}}}
			return res, nil
		}
		end := w.held(t, &w.reading, func() { drain(w, page, h1WidgetGVR) })
		list()
		end()
		w.kindNewInTheEnd(t)
	})
}

const walkNotesGroup = "walk-notes-group"

// warmFor is for whom the warm-up makes an answer: the person, or a group that has the same rights.
func (w *walkNotesWorld) warmFor(t *testing.T, who string) seedTarget {
	t.Helper()
	if who == "person" {
		return seedTarget{Username: c681A.user, Groups: c681A.groups}
	}
	w.right(t, walkNotesGroup, rbacv1.Subject{Kind: "Group", APIGroup: c681RBAC, Name: walkNotesGroup}, "", []string{walkNotesGroup}, true, true)
	return seedTarget{Groups: []string{walkNotesGroup}}
}

// warm is the warm-up of the widget of this name for one person or group, and the key that it stores under.
func (w *walkNotesWorld) warm(t *testing.T, who seedTarget, name string) (do func(), key string) {
	t.Helper()
	ctx := withCohortSeedContext(context.Background(), who, endpoints.Endpoint{ServerURL: w.url, Token: w.saToken}, w.rc())
	pg := prewarmPaginationFor(ctx, walkNotesPathOf(name))
	entry := navWidgetEntry{GVR: c1080Gizmos, Namespace: h1NS, Name: name, Pagination: pg}
	key, _, _, _ = seedWidgetKey(ctx, entry, w.part(name, "old"), pg)
	if key == "" {
		t.Fatal("HARNESS: no key")
	}
	return func() {
		if err := seedOneWidget(ctx, entry, c681AuthnNS, seedModeBoot); err != nil {
			fmt.Printf("HARNESS: the warm-up: %v\n", err)
		}
	}, key
}

// walkNotesNoRoom takes the room in memory that the warm-up asks for, until end. waiting is how many wait for it.
func walkNotesNoRoom(t *testing.T) (waiting func() int, end func()) {
	t.Helper()
	resetSeedBoundForTest()
	restore, _ := tightHeadroomSeams(t, 64<<20, 1)
	release, err := enterSeedUnit(context.Background(), "walk-notes")
	if err != nil {
		t.Fatalf("HARNESS: %v", err)
	}
	end = sync.OnceFunc(func() {
		restore()
		release()
	})
	t.Cleanup(func() {
		end()
		resetSeedBoundForTest()
	})
	b := seedBound()
	return func() int {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.waiting
	}, end
}

// warmHeld starts the warm-up of the part and returns when it waits at this place. end lets it
// go on and waits for its end.
func (w *walkNotesWorld) warmHeld(t *testing.T, who seedTarget, place string) (end func()) {
	t.Helper()
	do, key := w.warm(t, who, walkNotesPart)
	w.key = key
	if place == "just-read" {
		read := liveWidgetReadFn
		t.Cleanup(func() { liveWidgetReadFn = read })
		liveWidgetReadFn = func(gvr schema.GroupVersionResource, ns, name string) (*unstructured.Unstructured, cache.ObjectPresence) {
			obj, found := read(gvr, ns, name)
			if h := w.reading.Swap(nil); h != nil {
				close(h.at)
				<-h.on
			}
			return obj, found
		}
		return w.held(t, &w.reading, do)
	}
	if place == "in-the-making" {
		return w.held(t, &w.hold, do)
	}
	waiting, goOn := func() int { return int(buildJoinWaiting.Load()) }, func() {}
	if place == "no-room" {
		waiting, goOn = walkNotesNoRoom(t)
	} else { // somebody-computes the same answer, and stores none in the end
		mine := false
		if goOn, mine = beginBuild(key); !mine {
			t.Fatal("HARNESS: the answer is in the making already")
		}
		t.Cleanup(goOn)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		do()
	}()
	w.until(t, "the warm-up waits", func() bool { return waiting() == 1 })
	return func() {
		goOn()
		select {
		case <-done:
		case <-time.After(walkNotesLong):
			t.Fatalf("HARNESS: the warm-up: no end in %s", walkNotesLong)
		}
	}
}

// TestWalkNotes_PerPerson: the warm-up for one person or group reads the widget first and can
// wait then, for another computation of the same answer and for room in memory. The part
// changes right after the read, while it waits, or while its answer is in the making.
func TestWalkNotes_PerPerson(t *testing.T) {
	for _, who := range []string{"person", "group"} {
		for _, place := range []string{"just-read", "somebody-computes", "no-room", "in-the-making"} {
			t.Run(who+"/"+place, func(t *testing.T) {
				w := newWalkNotesWorld(t, who == "person")
				target := w.warmFor(t, who)
				w.start(t, "empty")
				end := w.warmHeld(t, target, place)
				w.change(t, "new")
				w.quiet(t)
				end()
				w.newInTheEnd(t)
			})
		}
	}
}

// changeList writes the one ConfigMap of the list that the part shows, and waits until
// snowplow has it, has counted the change and has worked it through.
func (w *walkNotesWorld) changeList(t *testing.T, v string) {
	t.Helper()
	seq := cache.DepGenEpochNow()
	w.version++
	cm := c681CMObj("pub", "p", v)
	cm.ResourceVersion = strconv.Itoa(w.version)
	w.e.update(t, c681CMs, cm)
	w.until(t, "the list's change to "+v, func() bool {
		obj, ok := w.e.rw.GetObject(context.Background(), c681CMs, "pub", "p")
		if !ok || obj == nil {
			return false
		}
		got, _, _ := unstructured.NestedString(obj.Object, "data", "v")
		return got == v && cache.ContentCoordinateMovedSince(c681CMs, "pub", "p", seq) && cache.DepWatchStatsSnapshot().DeleteQueueDepth == 0
	})
}

// TestWalkNotes_ListInTheWait: the warm-up for a person has read a widget and waits for room in
// memory. Meanwhile a list changes that the widget reads when its answer is made. The answer
// is right at once, and nothing is made again. The list's next change makes it again.
func TestWalkNotes_ListInTheWait(t *testing.T) {
	w := newWalkNotesWorld(t, true)
	w.version++
	action := c681RAObj("/api/v1/namespaces/pub/configmaps")
	action.SetResourceVersion(strconv.Itoa(w.version))
	w.e.create(t, h1RAGVR, action)
	if _, ch := w.e.rw.EnsureResourceType(h1RAGVR); ch != nil {
		select {
		case <-ch:
		case <-time.After(walkNotesLong):
			t.Fatal("HARNESS: the informer of the RESTAction did not sync")
		}
	}
	w.until(t, "the RESTAction", func() bool {
		_, ok := w.e.rw.GetObject(context.Background(), h1RAGVR, h1NS, c681RA)
		return ok && w.e.rw.IsServable(h1RAGVR)
	})
	w.listed = true
	w.change(t, "old")
	target := w.warmFor(t, "person")
	w.start(t, "empty")
	end := w.warmHeld(t, target, "no-room")
	w.changeList(t, "new")
	w.quiet(t)
	end()
	w.quiet(t)
	w.madeFrom(t, "old")
	after, person := w.stored(), w.call()
	w.mu.Lock()
	refreshes, marked := w.renewed[w.key], len(w.marked)
	w.mu.Unlock()
	w.changeList(t, "newest")
	w.quiet(t)
	last := w.stored()
	walkNotesResult(t, after == "new" && person.status == http.StatusOK && person.title == "new" && person.key == w.key && refreshes == 0 && last == "newest",
		"stored=%s person=%s same_answer=%t refreshes=%d remarks=%d after_the_next_change=%s", after, person, person.key == w.key, refreshes, marked, last)
}

// TestWalkNotes_OutsideSource: the walk remembers that a widget shows an outside source, and
// does not ask that source again while the widget is the same. No stored answer is made from
// the widget. "another": a different widget of its kind changes, and the next walk asks
// nothing. "itself": the widget changes, and the next walk asks again.
func TestWalkNotes_OutsideSource(t *testing.T) {
	for _, changed := range []string{"another", "itself"} {
		t.Run(changed, func(t *testing.T) {
			b2StubSeeds(t)
			tree := (&b2Tree{}).
				panel("walk-notes-outside", "walk-notes-outside-ra", true, nil, "").
				panel("walk-notes-another", "walk-notes-another-ra", false, nil, "")
			env := b2Setup(t, 1, "walk-notes-outside", tree)
			walk := func() int { return env.pass(prewarmScope{kind: scopeKindGVRDiscovered}) }
			first, again := env.pass(prewarmScope{kind: scopeKindBoot}), walk()
			if first == 0 || again != 0 {
				t.Fatalf("HARNESS: before the change the walks asked %d and %d times, want some and 0", first, again)
			}
			name, want := "walk-notes-another", 0
			if changed == "itself" {
				name, want = "walk-notes-outside", first
			}
			seq := cache.DepGenEpochNow()
			b2Update(t, env, h643WidgetGVR, name, func(u *unstructured.Unstructured) {
				u.SetLabels(map[string]string{"walk-notes": "changed"})
			})
			h643WaitFor(t, "HARNESS: the change is counted", func() bool {
				return cache.ContentCoordinateMovedSince(h643WidgetGVR, h643NS, name, seq)
			})
			after, later := walk(), walk()
			walkNotesResult(t, after == want && later == 0, "first=%d after_the_change=%d later=%d", first, after, later)
		})
	}
}

// TestWalkNotes_Deleted: the part is deleted between the read and the store. In the end there is no answer.
func TestWalkNotes_Deleted(t *testing.T) {
	end := func(t *testing.T, w *walkNotesWorld) {
		w.quiet(t)
		w.madeFrom(t, "old")
		// The refresher asks some times before it believes that the part is gone. With no
		// failed attempt behind it there is nothing to wait for.
		for until := time.Now().Add(walkNotesLong); w.stored() != "none" && w.failing(w.key) && time.Now().Before(until); time.Sleep(5 * time.Millisecond) {
		}
		w.quiet(t)
		after := w.stored()
		cache.MarkPhase1Done()
		person := w.call()
		walkNotesResult(t, after == "none" && person.status != http.StatusOK, "stored=%s person=%s", after, person)
	}
	for _, situation := range []string{"empty", "resident"} {
		for _, ready := range []string{"before-ready", "after-ready"} {
			t.Run(situation+"/"+ready, func(t *testing.T) {
				w := newWalkNotesWorld(t, ready == "after-ready")
				w.start(t, situation)
				goOn := w.held(t, &w.hold, func() { w.walk() })
				w.delete(t)
				w.quiet(t)
				goOn()
				end(t, w)
			})
		}
	}
	t.Run("per-person", func(t *testing.T) {
		w := newWalkNotesWorld(t, true)
		target := w.warmFor(t, "person")
		w.start(t, "empty")
		goOn := w.warmHeld(t, target, "no-room")
		w.delete(t)
		w.quiet(t)
		goOn()
		end(t, w)
	})
}

// TestWalkNotes_Around: the counter-test. The same steps and the same hold, but the change
// comes before the walk reads, or after it has stored.
func TestWalkNotes_Around(t *testing.T) {
	for _, order := range []string{"before-the-read", "after-the-store"} {
		for _, situation := range []string{"empty", "resident"} {
			t.Run(order+"/"+situation, func(t *testing.T) {
				w := newWalkNotesWorld(t, false)
				w.start(t, situation)
				want := "old"
				if order == "before-the-read" {
					w.change(t, "new")
					w.quiet(t)
					w.forget()
					want = "new"
				}
				end := w.held(t, &w.hold, func() { w.walk() })
				w.quiet(t)
				end()
				if order == "after-the-store" {
					w.change(t, "new")
				}
				w.quiet(t)
				w.madeFrom(t, want)
				after := w.stored()
				cache.MarkPhase1Done()
				person := w.call()
				walkNotesResult(t, after == "new" && person.title == "new", "stored=%s person=%s", after, person)
			})
		}
	}
}

// TestWalkNotes_Person: a person's own call, held at the same place. It has always taken its
// number before it reads.
func TestWalkNotes_Person(t *testing.T) {
	w := newWalkNotesWorld(t, true)
	w.start(t, "empty")
	var slow walkNotesAnswer
	end := w.held(t, &w.hold, func() { slow = w.call() })
	w.change(t, "new")
	w.quiet(t)
	end()
	w.quiet(t)
	w.madeFrom(t, "old")
	after, next := walkNotesStored(slow.key), w.call()
	walkNotesResult(t, after == "new" && next.title == "new", "slow=%s stored=%s next=%s", slow, after, next)
}

// TestWalkNotes_Rights: with the change of the part the person loses a right, "read" the part
// or "act" as its action does. The answer that is stored for all does not give it back.
func TestWalkNotes_Rights(t *testing.T) {
	for _, lost := range []string{"read", "act"} {
		t.Run(lost, func(t *testing.T) {
			w := newWalkNotesWorld(t, true)
			w.start(t, "resident")
			if before := w.call(); before.status != http.StatusOK || before.allowed != "true" || before.class != cache.CacheEntryClassWidgetContent {
				t.Fatalf("HARNESS: before: %s", before)
			}
			end := w.held(t, &w.hold, func() { w.walk() })
			w.change(t, "new")
			w.person(t, lost != "read", lost != "act")
			w.quiet(t)
			end()
			first := w.call()
			w.quiet(t)
			second := w.call()
			ok := true
			for _, a := range []walkNotesAnswer{first, second} {
				if lost == "read" {
					ok = ok && a.status == http.StatusForbidden && !walkNotesTitle.MatchString(a.refusal)
				} else {
					ok = ok && a.status == http.StatusOK && a.allowed == "false"
				}
			}
			walkNotesResult(t, ok, "person=%s person_later=%s refusal=%s", first, second, url.QueryEscape(first.refusal))
		})
	}
}

const walkNotesMany = 300

// TestWalkNotes_Price: a walk over 300 widgets of one kind. How many answers does the
// refresher make again, and does it end? step says which widgets change when the walk has
// made its answer number i and has not stored it. Then the walk goes again, without a change.
func TestWalkNotes_Price(t *testing.T) {
	const half = walkNotesMany / 2
	for _, c := range []struct {
		name      string
		newKind   bool // the walk is the first to meet the kind
		step      func(i int) []int
		refreshes int // at most, in the first walk
		each      int // at most, for one widget
		remarks   int // at most: answers that were marked again because of what the walk noted
	}{
		{name: "no-change"},
		// The end of the kind's first list marks every answer that is stored by then; new is the one in the making.
		// An answer stored in the middle of that marking can be marked twice.
		{name: "no-change-new-kind", newKind: true, refreshes: walkNotesMany + 1, each: 2, remarks: 1},
		{name: "one-in-the-making", step: func(i int) []int { return walkNotesIf(i == half, i) }, refreshes: 1, each: 1, remarks: 1},
		{name: "one-already-stored", step: func(i int) []int { return walkNotesIf(i == half, 10) }, refreshes: 2, each: 1, remarks: 1},
		{name: "each-in-the-making", step: func(i int) []int { return []int{i} }, refreshes: walkNotesMany, each: 1, remarks: walkNotesMany},
		// The worst case: every widget changes when it is stored already, and another one is in the making.
		// A change that comes during a refresh of the same widget asks for one more, as ever.
		{name: "each-already-stored", step: func(i int) []int { return walkNotesIf(i > 0, i-1) }, refreshes: 3 * walkNotesMany, each: 3, remarks: 2 * walkNotesMany},
		{name: "all-at-once", step: func(i int) []int {
			var all []int
			for n := 0; i == half && n < walkNotesMany; n++ {
				all = append(all, n)
			}
			return all
		}, refreshes: half + 1, each: 1, remarks: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			var w *walkNotesWorld
			if c.newKind {
				w = newWalkNotesUnwatched(t, false)
			} else {
				w = newWalkNotesWorld(t, false)
			}
			names, keys, titles := make([]string, walkNotesMany), make([]string, walkNotesMany), make([]string, walkNotesMany)
			// The fake API server's watch holds 100 events that nobody has taken yet, and panics at the next one.
			write := func(title string, which ...int) {
				for some := range slices.Chunk(which, 50) {
					n, seq := w.events.Load(), cache.DepGenEpochNow()
					for _, i := range some {
						w.write(t, names[i], title)
						titles[i] = title
					}
					if w.e.rw.IsServable(c1080Gizmos) {
						w.until(t, "the changes", func() bool {
							return w.events.Load() >= n+int64(len(some)) && cache.DepGenEpochNow() >= seq+uint64(len(some))
						})
					}
				}
			}
			var all []int
			for i := range names {
				names[i] = fmt.Sprintf("walk-notes-%03d", i)
				pg := prewarmPaginationFor(context.Background(), walkNotesPathOf(names[i]))
				keys[i], _ = widgetContentL1Key(c1080Gizmos, h1NS, names[i], pg.PerPage, pg.Page)
				all = append(all, i)
			}
			write("old", all...)
			w.start(t, "empty")
			if c.step != nil {
				i := 0
				making := func(string) {
					which := c.step(i)
					i++
					if len(which) > 0 {
						write("new", which...)
					}
				}
				w.making.Store(&making)
			}
			sum := func() (refreshes, each, remarks int) {
				w.mu.Lock()
				defer w.mu.Unlock()
				for _, n := range w.renewed {
					refreshes, each = refreshes+n, max(each, n)
				}
				return refreshes, each, len(w.marked)
			}
			wrong := func() (n int) {
				for i, key := range keys {
					if walkNotesStored(key) != titles[i] {
						n++
					}
				}
				return n
			}
			begin := time.Now()
			w.walk(names...)
			walked := time.Since(begin)
			w.quiet(t)
			settled := time.Since(begin)
			w.mu.Lock()
			made := len(w.made)
			w.mu.Unlock()
			if made != walkNotesMany {
				t.Fatalf("HARNESS: the walk made %d answers, want %d", made, walkNotesMany)
			}
			refreshes, each, remarks := sum()
			old := wrong()
			time.Sleep(300 * time.Millisecond)
			w.quiet(t)
			later, _, _ := sum()
			w.walk(names...)
			w.quiet(t)
			second, _, secondRemarks := sum()
			ok := old == 0 && wrong() == 0 && refreshes <= c.refreshes && each <= c.each && remarks <= c.remarks &&
				later == refreshes && second == later && secondRemarks == remarks
			walkNotesResult(t, ok, "widgets=%d old_answers=%d refreshes=%d most_for_one=%d remarks=%d refreshes_after_quiet=%d refreshes_second_walk=%d remarks_second_walk=%d walk_us=%d settled_us=%d",
				walkNotesMany, old, refreshes, each, remarks, later-refreshes, second-later, secondRemarks-remarks, walked.Microseconds(), settled.Microseconds())
		})
	}
}

func walkNotesIf(yes bool, i int) []int {
	if yes {
		return []int{i}
	}
	return nil
}

const walkNotesFew = 20

// TestWalkNotes_PricePerPerson: the warm-up of 20 widgets of one kind for one person or group.
// All of them have been read and wait for room in memory. What does one change cost that comes
// meanwhile? "known": there is a stored answer of each widget already, the one for all persons.
func TestWalkNotes_PricePerPerson(t *testing.T) {
	for _, who := range []string{"person", "group"} {
		for _, c := range []struct {
			name               string
			known, change      bool
			refreshes, remarks int // at most
		}{
			{name: "no-change"},
			{name: "one-changes", change: true, refreshes: walkNotesFew, remarks: walkNotesFew},
			{name: "one-changes-known", known: true, change: true, refreshes: 2, remarks: 1},
		} {
			t.Run(who+"/"+c.name, func(t *testing.T) {
				w := newWalkNotesWorld(t, who == "person")
				target := w.warmFor(t, who)
				var names, keys, titles []string
				var work []func()
				n, seq := w.events.Load(), cache.DepGenEpochNow()
				for i := range walkNotesFew {
					name := fmt.Sprintf("walk-notes-%03d", i)
					w.write(t, name, "old")
					do, key := w.warm(t, target, name)
					names, keys, titles, work = append(names, name), append(keys, key), append(titles, "old"), append(work, do)
				}
				w.until(t, "the widgets", func() bool {
					return w.events.Load() >= n+walkNotesFew && cache.DepGenEpochNow() >= seq+walkNotesFew
				})
				w.start(t, "empty")
				if c.known {
					w.walk(names...)
					for _, name := range names {
						pg := prewarmPaginationFor(context.Background(), walkNotesPathOf(name))
						key, _ := widgetContentL1Key(c1080Gizmos, h1NS, name, pg.PerPage, pg.Page)
						keys, titles = append(keys, key), append(titles, "old")
					}
					w.quiet(t)
					w.forget()
				}
				all := func() (wait func()) {
					var wg sync.WaitGroup
					for _, do := range work {
						wg.Add(1)
						go func() {
							defer wg.Done()
							do()
						}()
					}
					return wg.Wait
				}
				waiting, goOn := walkNotesNoRoom(t)
				wait := all()
				w.until(t, "all wait", func() bool { return waiting() == walkNotesFew })
				if c.change {
					n, seq := w.events.Load(), cache.DepGenEpochNow()
					w.write(t, names[0], "new")
					w.until(t, "the change", func() bool { return w.events.Load() > n && cache.DepGenEpochNow() > seq })
					for i := 0; i < len(titles); i += walkNotesFew {
						titles[i] = "new"
					}
				}
				w.quiet(t)
				begin := time.Now()
				goOn()
				wait()
				walked := time.Since(begin)
				w.quiet(t)
				settled := time.Since(begin)
				sum := func() (made, refreshes, each, remarks, old int) {
					w.mu.Lock()
					for _, n := range w.renewed {
						refreshes, each = refreshes+n, max(each, n)
					}
					made, remarks = len(w.made), len(w.marked)
					w.mu.Unlock()
					for i, key := range keys {
						if walkNotesStored(key) != titles[i] {
							old++
						}
					}
					return made, refreshes, each, remarks, old
				}
				made, refreshes, each, remarks, old := sum()
				if made != walkNotesFew {
					t.Fatalf("HARNESS: %d answers were made, want %d", made, walkNotesFew)
				}
				time.Sleep(300 * time.Millisecond)
				w.quiet(t)
				_, later, _, _, _ := sum()
				all()()
				w.quiet(t)
				_, second, _, secondRemarks, secondOld := sum()
				ok := old == 0 && secondOld == 0 && refreshes <= c.refreshes && each <= 1 && remarks <= c.remarks &&
					later == refreshes && second == later && secondRemarks == remarks
				walkNotesResult(t, ok, "widgets=%d old_answers=%d refreshes=%d most_for_one=%d remarks=%d refreshes_after_quiet=%d refreshes_second_walk=%d remarks_second_walk=%d walk_us=%d settled_us=%d",
					walkNotesFew, old, refreshes, each, remarks, later-refreshes, second-later, secondRemarks-remarks, walked.Microseconds(), settled.Microseconds())
			})
		}
	}
}
