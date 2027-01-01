//go:build integration

package api

// issue1896_discovery_kind_test.go — #1896: the discovery documents snowplow builds against
// the ones of a REAL API server (the kind cluster of this package's TestMain), group by
// group and version by version, after every kind of change.
//
// The API server is asked as an ordinary signed-in person, with the same path. /apis and
// /apis/<group> must be equal in every field and in order. For /apis/<group>/<version> the
// API server lists the types in no fixed order, so its answer is sorted by name first, and
// it is read as snowplow read it until now (dispatchViaDiscovery).
//
// Both sides follow a change with a delay of their own, so each comparison waits until they
// agree. What it may not do is agree on nothing: every step also says what the answer must
// contain or lack.
//
// The API server's schema document of every version of a group of CRDs must be recognised as
// the one of the CRDs snowplow watches (schema_document.go), and the one from before a change
// must not.
//
// The extension API server is a TLS server of this test, reached from the cluster over the
// container network. So it can be up, down, and up again.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

const (
	k1896Group = "issue1896.example.com"
	k1896Ext   = "ext1896.example.com"
	k1896None  = "none1896.example.com"
)

var (
	k1896CRDs = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	k1896APIs = schema.GroupVersionResource{Group: "apiregistration.k8s.io", Version: "v1", Resource: "apiservices"}
	k1896CRBs = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}
)

type k1896 struct {
	t      *testing.T
	ctx    context.Context // the person's, as a request of theirs carries it
	dyn    dynamic.Interface
	cs     *kubernetes.Clientset
	person *http.Client
	host   string
}

func TestIssue1896_Kind_TheAPIServersOwnDocuments(t *testing.T) {
	testenv.Test(t, features.New("1896-discovery").
		Assess("group by group, after every change", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			k1896Run(t, cfg.Client().RESTConfig())
			return ctx
		}).Feature())
}

func k1896Run(t *testing.T, rc *rest.Config) {
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("RESOLVED_CACHE_ENABLED", "true")
	k := &k1896{t: t, host: rc.Host}
	var err error
	if k.dyn, err = dynamic.NewForConfig(rc); err != nil {
		t.Fatal(err)
	}
	if k.cs, err = kubernetes.NewForConfig(rc); err != nil {
		t.Fatal(err)
	}
	as := rest.CopyConfig(rc)
	as.Impersonate = rest.ImpersonationConfig{UserName: "person-1896", Groups: []string{"system:authenticated"}}
	if k.person, err = rest.HTTPClientFor(as); err != nil {
		t.Fatal(err)
	}
	k.ctx = ownClusterCtx(xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: "person-1896"})))
	prev := saRESTConfigForDiscoveryFn
	saRESTConfigForDiscoveryFn = func() (*rest.Config, error) { return rc, nil }
	resetDiscoveryClientCacheForTest()
	t.Cleanup(func() { saRESTConfigForDiscoveryFn = prev; resetDiscoveryClientCacheForTest() })

	rw, err := cache.NewResourceWatcher(context.Background(), k.dyn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rw.Stop)
	sctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := rw.WaitForCacheSync(sctx, time.Minute); err != nil {
		t.Fatal(err)
	}
	cache.SetGlobal(rw)
	t.Cleanup(func() { cache.SetGlobal(nil) })
	rw.EnsureResourceType(k1896CRDs)
	rw.EnsureResourceType(k1896APIs)
	k.until("the two informers", func() error {
		if !rw.IsServable(k1896CRDs) || !rw.IsServable(k1896APIs) {
			return errors.New("not servable yet")
		}
		return nil
	})
	t.Cleanup(k.clean)
	k.clean()

	k.step("a fresh cluster", nil, []string{k1896Group, k1896Ext, k1896None})

	k.crd("gadgets", "Gadget", "Namespaced", []any{"gd", "gdg"}, k1896V("v1alpha1", true, false), k1896V("v1", true, true), k1896V("v2beta1", false, false))
	k.step("a CRD with two served versions", []string{k1896Group + "/v1", k1896Group + "/v1alpha1"}, []string{k1896Group + "/v2beta1"})

	k.crd("widgets", "Widget", "Cluster", nil, k1896V("v1", true, true))
	k.step("a cluster-wide type in the same group", []string{`"name":"widgets"`, `"name":"gadgets/scale"`}, nil)

	k.crd("gadgets", "Gadget", "Namespaced", []any{"gx"}, k1896V("v1alpha1", false, false), k1896V("v1", true, true), k1896V("v2beta1", true, false))
	k.step("another version is served, one is not any more, a new short name",
		[]string{k1896Group + "/v2beta1", `"gx"`}, []string{k1896Group + "/v1alpha1", `"gdg"`})

	k.crd("rivals", "Gadget", "Namespaced", nil, k1896V("v1", true, true))
	k.until("the names of the rival to be refused", func() error {
		o, err := k.dyn.Resource(k1896CRDs).Get(context.Background(), "rivals."+k1896Group, metav1.GetOptions{})
		if err == nil && !strings.Contains(fmt.Sprint(o.Object["status"]), "KindConflict") {
			err = errors.New("no KindConflict yet")
		}
		return err
	})
	k.step("a CRD whose names are refused", nil, []string{`"name":"rivals"`})

	gv := schema.GroupVersion{Group: k1896Group, Version: "v1"}
	old, err := k.schemas(gv)
	if err != nil {
		t.Fatal(err)
	}
	k.crd("widgets", "Widget", "Cluster", nil, k1896Rich())
	k.step("another schema", []string{`"name":"widgets/status"`}, []string{`"name":"widgets/scale"`})
	if cache.SchemaDocumentIsCurrent(gv, old) {
		t.Error("RED: the schema document from before the change still counts as current")
	}

	ext := k.extension()
	k.step("an extension API server that is down", []string{k1896Ext + "/v1"}, nil)
	ext.up.Store(true)
	k.available(true)
	k.step("it is up", []string{k1896Ext + "/v1"}, nil)
	ext.up.Store(false)
	k.available(false)
	k.step("it is down again", []string{k1896Ext + "/v1"}, nil)
	k.patch(k1896APIs, "v1."+k1896Ext, `{"spec":{"groupPriorityMinimum":19000}}`)
	k.step("its group comes first now", []string{k1896Ext + "/v1"}, nil)

	gadgets := k.dyn.Resource(schema.GroupVersionResource{Group: k1896Group, Version: "v1", Resource: "gadgets"}).Namespace("default")
	k.until("a gadget that nobody can delete", func() error {
		_, err := gadgets.Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": k1896Group + "/v1", "kind": "Gadget",
			"metadata": map[string]any{"name": "one", "finalizers": []any{k1896Group + "/keep"}}}}, metav1.CreateOptions{})
		return err
	})
	k.delete(k1896CRDs, "gadgets."+k1896Group)
	k.until("the CRD to be terminating", func() error {
		o, err := k.dyn.Resource(k1896CRDs).Get(context.Background(), "gadgets."+k1896Group, metav1.GetOptions{})
		if err == nil && o.GetDeletionTimestamp() == nil {
			err = errors.New("not yet")
		}
		return err
	})
	k.step("a CRD that is being deleted", []string{`"name":"gadgets","singularName":"gadget","namespaced":true,"kind":"Gadget","verbs":["delete","deletecollection","get","list","watch"]`}, nil)
	k.until("the gadget to go", func() error {
		_, err := gadgets.Patch(context.Background(), "one", types.MergePatchType, []byte(`{"metadata":{"finalizers":null}}`), metav1.PatchOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	})
	for _, name := range []string{"rivals", "widgets"} {
		k.delete(k1896CRDs, name+"."+k1896Group)
	}
	k.delete(k1896APIs, "v1."+k1896Ext)
	k.step("everything is gone again", nil, []string{k1896Group, k1896Ext})

	// Who may read it. The API server's own binding lets every signed-in person; without it
	// the person is refused, and snowplow must say the same of them.
	k.rights(true)
	crb, err := k.dyn.Resource(k1896CRBs).Get(context.Background(), "system:discovery", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	k.delete(k1896CRBs, "system:discovery")
	crb.SetResourceVersion("")
	crb.SetUID("")
	restore := func() {
		if _, err := k.dyn.Resource(k1896CRBs).Create(context.Background(), crb, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Errorf("the binding is not back: %v", err)
		}
	}
	t.Cleanup(restore)
	k.rights(false)
	restore()
	k.rights(true)
}

// ── one comparison ───────────────────────────────────────────────────────────

// step waits until every document is the API server's own, and until all of them together
// contain has and not lacks.
func (k *k1896) step(what string, has, lacks []string) {
	k.t.Helper()
	var groups, versions, asked int
	k.until(what, func() error {
		groups, versions, asked = 0, 0, 0
		var all strings.Builder
		same := func(path string, want []byte, sortTypes bool) error {
			got, state, err := k.built(path)
			if err != nil || state != cache.Installed {
				return fmt.Errorf("%s: snowplow has no document (%v, %v); the API server says %s", path, state, err, want)
			}
			all.Write(got)
			var a, b map[string]any
			if err := errors.Join(json.Unmarshal(got, &a), json.Unmarshal(want, &b)); err != nil {
				return err
			}
			if sortTypes {
				k1896Sort(b)
			}
			if !reflect.DeepEqual(a, b) {
				bs, _ := json.Marshal(b)
				return fmt.Errorf("%s\nsnowplow       %s\nthe API server %s", path, got, bs)
			}
			return nil
		}
		code, root := k.asPerson("/apis")
		if code != http.StatusOK {
			return fmt.Errorf("/apis: %d %s", code, root)
		}
		if err := same("/apis", root, false); err != nil {
			return err
		}
		var list metav1.APIGroupList
		if err := json.Unmarshal(root, &list); err != nil {
			return err
		}
		managed, err := k.managed()
		if err != nil {
			return err
		}
		for _, g := range list.Groups {
			groups++
			path := "/apis/" + g.Name
			if g.Name == k1896APIs.Group { // the aggregator's own: asked, as before
				if _, state, _ := k.built(path); state != cache.InstallUnknown {
					return fmt.Errorf("%s: %v, want unknown", path, state)
				}
			} else {
				code, want := k.asPerson(path)
				if code != http.StatusOK {
					return fmt.Errorf("%s: %d %s", path, code, want)
				}
				if err := same(path, want, false); err != nil {
					return err
				}
			}
			for _, v := range g.Versions {
				path := "/apis/" + v.GroupVersion
				if !managed[v.Version+"."+g.Name] {
					asked++
					if _, state, _ := k.built(path); state != cache.InstallUnknown {
						return fmt.Errorf("%s: %v, want unknown: nothing watched says which types it has", path, state)
					}
					continue
				}
				versions++
				want, _, err := dispatchViaDiscovery(k.ctx, buildCall(http.MethodGet, path))
				if err != nil {
					return fmt.Errorf("%s: %w", path, err)
				}
				if err := same(path, want, true); err != nil {
					return err
				}
				gv := schema.GroupVersion{Group: g.Name, Version: v.Version}
				if doc, err := k.schemas(gv); err != nil || !cache.SchemaDocumentIsCurrent(gv, doc) {
					return fmt.Errorf("%s: %d bytes are not recognised as the document of the CRDs (%v)", cache.SchemaDocumentPath(gv), len(doc), err)
				}
			}
		}
		// What the API server says of a group and of a version that nobody has.
		code, body := k.asPerson("/apis/" + k1896None)
		if _, state, _ := k.built("/apis/" + k1896None); state != cache.NotInstalled || code != http.StatusNotFound || string(body) != noSuchGroupText {
			return fmt.Errorf("a missing group: %v, the API server says %d %q", state, code, body)
		}
		_, _, err = dispatchViaDiscovery(k.ctx, buildCall(http.MethodGet, "/apis/"+k1896None+"/v1"))
		if _, state, _ := k.built("/apis/" + k1896None + "/v1"); state != cache.NotInstalled || err == nil || itemErrorValue(err) != any(notInstalledMessage) {
			return fmt.Errorf("a missing version: %v, the API server says %v", state, err)
		}
		for _, s := range has {
			if !strings.Contains(all.String(), s) {
				return fmt.Errorf("both agree, and neither has %s", s)
			}
		}
		for _, s := range lacks {
			if strings.Contains(all.String(), s) {
				return fmt.Errorf("both agree, and both still have %s", s)
			}
		}
		return nil
	})
	k.t.Logf("RUN #1896 %s: %d groups and %d versions of CRDs equal to the API server's; %d other versions are asked", what, groups, versions, asked)
}

// built is snowplow's document for path.
func (k *k1896) built(path string) ([]byte, cache.InstallState, error) {
	d, ok := discoveryReadOf(k.ctx, buildCall(http.MethodGet, path))
	if !ok {
		return nil, cache.InstallUnknown, fmt.Errorf("%s is no discovery read", path)
	}
	doc, state := d.document()
	raw, err := json.Marshal(doc)
	return raw, state, err
}

// schemas is the API server's schema document of gv, read as readSchemaDocument does.
func (k *k1896) schemas(gv schema.GroupVersion) ([]byte, error) {
	return k.cs.RESTClient().Get().AbsPath(cache.SchemaDocumentPath(gv)).SetHeader("Accept", "application/json").DoRaw(context.Background())
}

func (k *k1896) asPerson(path string) (int, []byte) {
	k.t.Helper()
	res, err := k.person.Get(k.host + path)
	if err != nil {
		k.t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		k.t.Fatal(err)
	}
	return res.StatusCode, body
}

// managed are the APIServices the API server keeps for CRDs, asked of it here.
func (k *k1896) managed() (map[string]bool, error) {
	l, err := k.dyn.Resource(k1896APIs).List(context.Background(), metav1.ListOptions{LabelSelector: "kube-aggregator.kubernetes.io/automanaged=true"})
	if err != nil {
		return nil, err
	}
	out := map[string]bool{}
	for _, o := range l.Items {
		out[o.GetName()] = true
	}
	return out, nil
}

// rights waits until the API server and snowplow say the same about the person: may they
// read a group's document?
func (k *k1896) rights(want bool) {
	k.t.Helper()
	k.until(fmt.Sprintf("the person may read discovery: %v", want), func() error {
		code, _ := k.asPerson("/apis/apps")
		allowed, decided := requesterMayRead(k.ctx, buildCall(http.MethodGet, "/apis/apps"))
		if (code == http.StatusOK) != want || (code == http.StatusForbidden) == want || allowed != want || !decided {
			return fmt.Errorf("the API server says %d, snowplow says %v (decided: %v)", code, allowed, decided)
		}
		return nil
	})
	k.t.Logf("RUN #1896 rights: the API server and snowplow both say %v", want)
}

func k1896Sort(list map[string]any) {
	rows, _ := list["resources"].([]any)
	at := func(i int) string { return fmt.Sprint(rows[i].(map[string]any)["name"]) }
	sort.SliceStable(rows, func(i, j int) bool { // a type before its own subresources, as they come
		a, _, _ := strings.Cut(at(i), "/")
		b, _, _ := strings.Cut(at(j), "/")
		return a < b
	})
}

func (k *k1896) until(what string, ok func() error) {
	k.t.Helper()
	var err error
	for end := time.Now().Add(90 * time.Second); time.Now().Before(end); time.Sleep(250 * time.Millisecond) {
		if err = ok(); err == nil {
			return
		}
	}
	k.t.Fatalf("RED #1896: %s: after 90 s: %v", what, err)
}

// ── what happens to the cluster ──────────────────────────────────────────────

func k1896V(name string, served, storage bool) any {
	return map[string]any{"name": name, "served": served, "storage": storage,
		"subresources": map[string]any{"status": map[string]any{},
			"scale": map[string]any{"specReplicasPath": ".spec.replicas", "statusReplicasPath": ".status.replicas"}},
		"schema": map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "x-kubernetes-preserve-unknown-fields": true}}}
}

// k1896Rich is a version whose schema has what the API server publishes in another way than
// the CRD has it.
func k1896Rich() any {
	str, obj := map[string]any{"type": "string"}, func(props map[string]any) map[string]any {
		return map[string]any{"type": "object", "properties": props}
	}
	embedded := obj(map[string]any{"kind": str, "x": str})
	embedded["x-kubernetes-embedded-resource"] = true
	return map[string]any{"name": "v1", "served": true, "storage": true, "subresources": map[string]any{"status": map[string]any{}},
		"schema": map[string]any{"openAPIV3Schema": obj(map[string]any{
			"metadata": map[string]any{"type": "object"},
			"spec": obj(map[string]any{
				"port":     map[string]any{"x-kubernetes-int-or-string": true},
				"size":     map[string]any{"type": "integer", "default": int64(3), "minimum": int64(1)},
				"color":    map[string]any{"type": "string", "enum": []any{"red", "blue"}, "nullable": true},
				"labels":   map[string]any{"type": "object", "additionalProperties": str},
				"template": embedded,
				"list":     map[string]any{"type": "array", "items": embedded},
			})})}}
}

func (k *k1896) crd(plural, kind, scope string, short []any, versions ...any) {
	k.t.Helper()
	names := map[string]any{"plural": plural, "singular": strings.TrimSuffix(plural, "s"), "kind": kind, "listKind": kind + "List", "categories": []any{"c1896"}}
	if short != nil {
		names["shortNames"] = short
	}
	o := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": plural + "." + k1896Group},
		"spec":     map[string]any{"group": k1896Group, "scope": scope, "names": names, "versions": versions}}}
	k.until("write the CRD "+plural, func() error {
		cur, err := k.dyn.Resource(k1896CRDs).Get(context.Background(), o.GetName(), metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			_, err = k.dyn.Resource(k1896CRDs).Create(context.Background(), o, metav1.CreateOptions{})
			return err
		}
		if err != nil {
			return err
		}
		cur.Object["spec"] = o.Object["spec"]
		_, err = k.dyn.Resource(k1896CRDs).Update(context.Background(), cur, metav1.UpdateOptions{})
		return err
	})
}

func (k *k1896) patch(gvr schema.GroupVersionResource, name, patch string) {
	k.t.Helper()
	if _, err := k.dyn.Resource(gvr).Patch(context.Background(), name, types.MergePatchType, []byte(patch), metav1.PatchOptions{}); err != nil {
		k.t.Fatal(err)
	}
}

func (k *k1896) delete(gvr schema.GroupVersionResource, name string) {
	k.t.Helper()
	if err := k.dyn.Resource(gvr).Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		k.t.Fatal(err)
	}
}

// clean takes away what a run leaves.
func (k *k1896) clean() {
	for _, plural := range []string{"gadgets", "widgets", "rivals"} {
		k.delete(k1896CRDs, plural+"."+k1896Group)
	}
	k.delete(k1896APIs, "v1."+k1896Ext)
	_ = k.cs.CoreV1().Services("default").Delete(context.Background(), "ext1896", metav1.DeleteOptions{})
}

type k1896Server struct{ up atomic.Bool }

// extension registers an API server of this test for k1896Ext. It starts down.
func (k *k1896) extension() *k1896Server {
	k.t.Helper()
	s := &k1896Server{}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !s.up.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"%s/v1","resources":[{"name":"things","singularName":"thing","namespaced":true,"kind":"Thing","verbs":["get","list"]}]}`, k1896Ext)
	}))
	l, err := net.Listen("tcp", net.JoinHostPort(k.gateway(), "0"))
	if err != nil {
		k.t.Fatal(err)
	}
	_ = srv.Listener.Close()
	srv.Listener = l
	srv.StartTLS()
	k.t.Cleanup(srv.Close)
	addr := l.Addr().(*net.TCPAddr)
	port := int32(addr.Port)
	ctx := context.Background()
	if _, err := k.cs.CoreV1().Services("default").Create(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "ext1896"},
		Spec: corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 443, TargetPort: intstr.FromInt32(port)}}}}, metav1.CreateOptions{}); err != nil {
		k.t.Fatal(err)
	}
	// Which object says where the Service leads depends on the version of the cluster: the
	// aggregator asks for the Endpoints up to Kubernetes 1.33 and for the EndpointSlices since
	// 1.34, and kube-proxy reads the slices in both. Without a selector no controller makes
	// either of them, so the test makes both; the label keeps the one from being copied into
	// a second slice.
	points := k.cs.CoreV1().Endpoints("default")
	_ = points.Delete(ctx, "ext1896", metav1.DeleteOptions{})
	if _, err := points.Create(ctx, &corev1.Endpoints{
		ObjectMeta: metav1.ObjectMeta{Name: "ext1896", Labels: map[string]string{"endpointslice.kubernetes.io/skip-mirror": "true"}},
		Subsets: []corev1.EndpointSubset{{Addresses: []corev1.EndpointAddress{{IP: addr.IP.String()}},
			Ports: []corev1.EndpointPort{{Port: port, Protocol: corev1.ProtocolTCP}}}}}, metav1.CreateOptions{}); err != nil {
		k.t.Fatal(err)
	}
	k.t.Cleanup(func() { _ = points.Delete(context.Background(), "ext1896", metav1.DeleteOptions{}) })
	slice := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "discovery.k8s.io/v1", "kind": "EndpointSlice",
		"metadata":    map[string]any{"name": "ext1896", "labels": map[string]any{"kubernetes.io/service-name": "ext1896"}},
		"addressType": "IPv4", "ports": []any{map[string]any{"name": "", "port": int64(port), "protocol": "TCP"}},
		"endpoints": []any{map[string]any{"addresses": []any{addr.IP.String()}, "conditions": map[string]any{"ready": true}}}}}
	slices := k.dyn.Resource(schema.GroupVersionResource{Group: "discovery.k8s.io", Version: "v1", Resource: "endpointslices"}).Namespace("default")
	_ = slices.Delete(ctx, "ext1896", metav1.DeleteOptions{})
	if _, err := slices.Create(ctx, slice, metav1.CreateOptions{}); err != nil {
		k.t.Fatal(err)
	}
	k.t.Cleanup(func() { _ = slices.Delete(context.Background(), "ext1896", metav1.DeleteOptions{}) })
	if _, err := k.dyn.Resource(k1896APIs).Create(ctx, &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiregistration.k8s.io/v1", "kind": "APIService", "metadata": map[string]any{"name": "v1." + k1896Ext},
		"spec": map[string]any{"group": k1896Ext, "version": "v1", "groupPriorityMinimum": int64(500), "versionPriority": int64(10),
			"insecureSkipTLSVerify": true, "service": map[string]any{"name": "ext1896", "namespace": "default", "port": int64(443)}}}}, metav1.CreateOptions{}); err != nil {
		k.t.Fatal(err)
	}
	k.available(false)
	return s
}

// gateway is this machine's own address on the network of the kind node.
func (k *k1896) gateway() string {
	k.t.Helper()
	nodes, err := k.cs.CoreV1().Nodes().List(context.Background(), metav1.ListOptions{})
	if err != nil || len(nodes.Items) == 0 {
		k.t.Fatalf("no node: %v", err)
	}
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		k.t.Fatal(err)
	}
	for _, na := range nodes.Items[0].Status.Addresses {
		node := net.ParseIP(na.Address)
		if na.Type != corev1.NodeInternalIP || node == nil || node.To4() == nil {
			continue
		}
		for _, a := range addrs {
			if n, ok := a.(*net.IPNet); ok && n.Contains(node) {
				return n.IP.String()
			}
		}
	}
	k.t.Fatal("this machine has no address on the kind node's network: the test needs Docker on Linux")
	return ""
}

// available waits until the API server has marked the extension's APIService so. Not
// available must mean that the API server asked the extension and got no good answer: with
// any other reason, such as missing endpoints, it would never become available either.
func (k *k1896) available(want bool) {
	k.t.Helper()
	k.until(fmt.Sprintf("the extension's APIService to be available: %v", want), func() error {
		o, err := k.dyn.Resource(k1896APIs).Get(context.Background(), "v1."+k1896Ext, metav1.GetOptions{})
		if err != nil {
			return err
		}
		conds, _, _ := unstructured.NestedSlice(o.Object, "status", "conditions")
		for _, c := range conds {
			if m, _ := c.(map[string]any); m["type"] == "Available" && m["status"] == map[bool]string{true: "True", false: "False"}[want] &&
				(want || m["reason"] == "FailedDiscoveryCheck") {
				return nil
			}
		}
		return fmt.Errorf("conditions %v", conds)
	})
}
