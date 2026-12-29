package dispatchers

// refreshes_not_stored_world_test.go — what refreshes_not_stored_test.go needs from inside
// this package: one widget over a RESTAction in the #681 cluster, read through the real /call
// handler, and one person who has a binding for the object behind it or has none, which
// changes the widget's key. The test itself is in dispatchers_test, because the stream is in
// internal/handlers, which imports this package.

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
)

const (
	NotStoredService = "not-stored-service" // the endpointRef of a service that is not Kubernetes
	NotStoredObject  = c681SecretY          // the content of configmap y in namespace x: only with the binding
	NotStoredEvent   = "EVENT-OF-THE-SERVICE"

	notStoredName  = "not-stored"
	notStoredGrant = "not-stored-reads-x"
)

var notStoredPerson = c681A // reads RESTActions and the ConfigMaps of pub through a group

// NotStoredPart is a widget, by what its RESTAction does. The widget shows .rows.
type NotStoredPart struct {
	Steps     []any
	Filter    string
	Reference bool // to the object that .gvr names, as a button has one to the object it acts on
}

// NotStoredAnswer is an answer of /call, with what a page keeps of it.
type NotStoredAnswer struct {
	Status                   int
	Body, Key, Class, Digest string
}

type NotStoredWorld struct {
	e      *c681Env
	asked  atomic.Int64 // requests to the service
	grants int
}

func NewNotStoredWorld(t *testing.T, p NotStoredPart) *NotStoredWorld {
	t.Helper()
	t.Setenv("REFRESH_COALESCE_WINDOW_MS", "20")
	cache.ResetRefreshBroadcasterForTest()
	t.Cleanup(cache.ResetRefreshBroadcasterForTest)
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	w := &NotStoredWorld{e: c681Setup(t)}
	t.Cleanup(widgets.SetValidateObjectStatusForTest(func(context.Context, *rest.Config, map[string]any) error { return nil }))
	t.Cleanup(api.SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: w.e.user.URL, Token: s425SAToken()}, nil
	}))
	cache.MarkPhase1Done()
	t.Cleanup(cache.ResetPhase1DoneForTest)

	service := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		w.asked.Add(1)
		rw.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(rw, `{"event":%q}`, NotStoredEvent)
	}))
	t.Cleanup(service.Close)
	own := kubeutil.MakeDNS1123Compatible(notStoredPerson.user) + "-clientconfig"
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		own: {ObjectMeta: authnMeta(c681AuthnNS, own, notStoredPerson.user),
			Data: map[string][]byte{"server-url": []byte(w.e.user.URL), "token": []byte(notStoredPerson.token())}},
		NotStoredService: {ObjectMeta: metav1.ObjectMeta{Namespace: c681AuthnNS, Name: NotStoredService},
			Data: map[string][]byte{"server-url": []byte(service.URL)}},
	}})

	w.e.create(t, h1RAGVR, ra1902(notStoredName, map[string]any{"api": p.Steps, "filter": p.Filter}))
	spec := map[string]any{
		"apiRef":             map[string]any{"name": notStoredName, "namespace": h1NS, "resource": h1RAGVR.Resource, "apiVersion": h1RAGVR.GroupVersion().String()},
		"widgetDataTemplate": []any{map[string]any{"forPath": "rows", "expression": "${ .rows }"}},
	}
	if p.Reference {
		spec["resourcesRefsTemplate"] = []any{map[string]any{"template": map[string]any{"id": "act", "verb": "DELETE",
			"apiVersion": "${ .gvr.apiVersion }", "resource": "${ .gvr.resource }", "name": "${ .gvr.name }", "namespace": "${ .gvr.namespace }"}}}
	}
	widget := h1WidgetUnstructured(spec)
	widget.SetName(notStoredName)
	w.e.create(t, h1WidgetGVR, widget)
	for _, gvr := range []schema.GroupVersionResource{h1RAGVR, h1WidgetGVR} {
		w.e.rw.EnsureResourceType(gvr)
		if !k547WaitFor(t, 10*time.Second, gvr.Resource, func() bool {
			_, ok := w.e.rw.GetObject(context.Background(), gvr, h1NS, notStoredName)
			return ok && w.e.rw.IsServable(gvr)
		}) {
			t.Fatalf("HARNESS: the %s never reached the informer", gvr.Resource)
		}
	}

	w.arrives(t, c681CRGVR, c681CR(notStoredName, rbacv1.PolicyRule{APIGroups: []string{h1WidgetGVR.Group}, Resources: []string{h1WidgetGVR.Resource}, Verbs: []string{"get", "list"}}),
		func() bool { return cache.LiveRBACSnapshot().ClusterRolesByName[notStoredName] != nil })
	w.arrives(t, c681CRBGVR, &rbacv1.ClusterRoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: c681RBAC + "/v1", Kind: "ClusterRoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Name: notStoredName, UID: "uid-not-stored-widgets"}, Subjects: notStoredSubject(),
		RoleRef: rbacv1.RoleRef{APIGroup: c681RBAC, Kind: "ClusterRole", Name: notStoredName}},
		func() bool { return w.may(h1WidgetGVR, h1NS) })
	w.arrives(t, c681RBGVR, w.grant(), func() bool { return w.may(c681CMs, "x") })
	w.settled(t, "", true)
	return w
}

func notStoredSubject() []rbacv1.Subject {
	return []rbacv1.Subject{{Kind: "User", APIGroup: c681RBAC, Name: notStoredPerson.user}}
}

// grant is the binding for the ConfigMaps of x: a new one each time.
func (w *NotStoredWorld) grant() *rbacv1.RoleBinding {
	w.grants++
	return &rbacv1.RoleBinding{TypeMeta: metav1.TypeMeta{APIVersion: c681RBAC + "/v1", Kind: "RoleBinding"},
		ObjectMeta: metav1.ObjectMeta{Namespace: "x", Name: notStoredGrant, UID: types.UID(fmt.Sprintf("uid-not-stored-%d", w.grants))},
		Subjects:   notStoredSubject(), RoleRef: rbacv1.RoleRef{APIGroup: c681RBAC, Kind: "Role", Name: "cm"}}
}

// arrives writes an object until the informer has it: the fake cluster forgets what is
// written between an informer's list and its watch. After that the watch of its kind stands.
func (w *NotStoredWorld) arrives(t *testing.T, gvr schema.GroupVersionResource, obj interface {
	runtime.Object
	metav1.Object
}, seen func() bool) {
	t.Helper()
	w.e.create(t, gvr, obj)
	for again := range 100 {
		if k547WaitFor(t, 100*time.Millisecond, gvr.Resource, seen) {
			return
		}
		obj.SetAnnotations(map[string]string{"written-again": fmt.Sprint(again)})
		w.e.update(t, gvr, obj)
	}
	t.Fatalf("HARNESS: the %s never reached the informer", gvr.Resource)
}

func (w *NotStoredWorld) may(gvr schema.GroupVersionResource, ns string) bool {
	ok, _, err := rbac.EvaluateRBAC(context.Background(), rbac.EvaluateOptions{Username: notStoredPerson.user, Groups: notStoredPerson.groups,
		Verb: "list", Group: gvr.Group, Resource: gvr.Resource, Namespace: ns})
	return err == nil && ok
}

// ChangeKey changes the widget's key: it creates the binding for the object behind the widget,
// or deletes it, and returns when snowplow judges by that.
func (w *NotStoredWorld) ChangeKey(t *testing.T, on bool) {
	t.Helper()
	before := w.KeyNow()
	if on {
		w.e.create(t, c681RBGVR, w.grant())
	} else if err := w.e.dyn.Resource(c681RBGVR).Namespace("x").Delete(context.Background(), notStoredGrant, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("HARNESS: %v", err)
	}
	w.settled(t, before, on)
}

// settled waits until snowplow judges by the binding and the widget's key is another one than
// before and stays: one change can move it twice.
func (w *NotStoredWorld) settled(t *testing.T, before string, on bool) {
	t.Helper()
	last, since := before, time.Now()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if now := w.KeyNow(); now != last {
			last, since = now, time.Now()
		}
		if last != before && time.Since(since) > 250*time.Millisecond && w.may(c681CMs, "x") == on {
			return
		}
	}
	t.Fatalf("HARNESS: the binding (want %t) did not arrive, or the key does not stay", on)
}

func (w *NotStoredWorld) ctx() context.Context {
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: notStoredPerson.user, Groups: notStoredPerson.groups}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: w.e.user.URL, Token: notStoredPerson.token()}))
}

// Coordinate is what a subscription names the widget by.
func (w *NotStoredWorld) Coordinate(class string) map[string]any {
	return map[string]any{"class": class, "group": h1WidgetGVR.Group, "version": h1WidgetGVR.Version, "resource": h1WidgetGVR.Resource,
		"namespace": h1NS, "name": notStoredName, "perPage": -1, "page": -1}
}

// KeyNow is the key that a stream opened now is on for the widget.
func (w *NotStoredWorld) KeyNow() string {
	key, _ := DeriveSubscriptionKey(cache.WithInformerOnlyReads(w.ctx()), SubscriptionCoordinates{Class: "widgets",
		Group: h1WidgetGVR.Group, Version: h1WidgetGVR.Version, Resource: h1WidgetGVR.Resource, Namespace: h1NS, Name: notStoredName, PerPage: -1, Page: -1})
	return key
}

// Call reads the widget as the person.
func (w *NotStoredWorld) Call() NotStoredAnswer {
	q := url.Values{"apiVersion": {h1WidgetGVR.GroupVersion().String()}, "resource": {h1WidgetGVR.Resource}, "namespace": {h1NS}, "name": {notStoredName}}
	rec := httptest.NewRecorder()
	(&widgetsHandler{authnNS: c681AuthnNS, saRC: &rest.Config{Host: w.e.user.URL, BearerToken: s425SAToken()}}).
		ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/call?"+q.Encode(), nil).WithContext(w.ctx()))
	h := rec.Header()
	return NotStoredAnswer{Status: rec.Code, Body: rec.Body.String(), Key: h.Get(refreshKeyHeader), Class: h.Get(refreshClassHeader), Digest: h.Get(RefreshDigestHeader)}
}

// Declined is how many answers of widgets were not stored because a step or a reference had failed.
func (w *NotStoredWorld) Declined() (n uint64) {
	for _, c := range CustomerDeclinedServesSnapshot() {
		if c.Handler == "widgets" && c.DeclineReason == cache.DeclineStageError.String() {
			n += c.Count
		}
	}
	return n
}

// Asked is how many requests the service has had.
func (w *NotStoredWorld) Asked() int64 { return w.asked.Load() }

// NotStoredPerson is what the person's token says: the name and the groups.
func NotStoredPerson() (string, []string) { return notStoredPerson.user, notStoredPerson.groups }
