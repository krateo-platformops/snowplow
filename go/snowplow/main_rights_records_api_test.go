package main

// main_rights_records_api_test.go: the API server main_rights_records_test.go
// gives the whole program. It serves discovery, lists and watches (streamed
// ones too) of what it holds, and stores the writes; every type it does not
// hold is empty.

import (
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	rightsRBAC      = "rbac.authorization.k8s.io/v1"
	rightsTemplates = "templates.krateo.io/v1"
	rightsAccounts  = "basic.authn.krateo.io/v1alpha1"
	// rightsRefused starts the name of an object the API server refuses to create.
	rightsRefused = "okapi-refused"
)

// rightsKinds are the kinds whose name is not the plural's without its s. A list of
// another kind than its type's is not read, and the program's start waits 30 seconds
// for each group of types it lists.
var rightsKinds = map[string]string{
	"rolebindings": "RoleBinding", "clusterroles": "ClusterRole", "clusterrolebindings": "ClusterRoleBinding",
	"restactions": "RESTAction", "customresourcedefinitions": "CustomResourceDefinition", "configmaps": "ConfigMap",
	"statefulsets": "StatefulSet", "daemonsets": "DaemonSet", "apiservices": "APIService",
	"endpoints": "Endpoints", "mutatingwebhookconfigurations": "MutatingWebhookConfiguration",
	"validatingwebhookconfigurations": "ValidatingWebhookConfiguration",
}

func rightsKind(resource string) string {
	if k, ok := rightsKinds[resource]; ok {
		return k
	}
	return strings.ToUpper(resource[:1]) + strings.TrimSuffix(resource[1:], "s")
}

type rightsEvent struct {
	rv  int
	typ string
	obj map[string]any
}

// rightsAPI holds its objects by group, version and plural. A stored object is
// never changed, only replaced, so a reader needs the lock for the map alone.
type rightsAPI struct {
	jwks []byte

	mu      sync.Mutex
	rv      int
	objs    map[string]map[string]map[string]any
	events  map[string][]rightsEvent
	changed chan struct{} // closed at the next change
	writes  int           // answered writes to RBAC objects and accounts
}

func newRightsAPI(jwks []byte) *rightsAPI {
	return &rightsAPI{jwks: jwks, rv: 100, objs: map[string]map[string]map[string]any{},
		events: map[string][]rightsEvent{}, changed: make(chan struct{})}
}

func rightsMeta(o map[string]any) map[string]any {
	m, _ := o["metadata"].(map[string]any)
	return m
}

// store keeps o as the next version of the type's object and returns it. The
// caller holds the lock.
func (s *rightsAPI) store(gvr, typ string, o map[string]any) map[string]any {
	s.rv++
	o, meta := maps.Clone(o), maps.Clone(rightsMeta(o))
	meta["resourceVersion"] = strconv.Itoa(s.rv)
	if meta["uid"] == nil {
		meta["uid"] = "uid-" + strconv.Itoa(s.rv)
	}
	o["metadata"] = meta
	ns, _ := meta["namespace"].(string)
	name, _ := meta["name"].(string)
	if s.objs[gvr] == nil {
		s.objs[gvr] = map[string]map[string]any{}
	}
	if typ == "DELETED" {
		delete(s.objs[gvr], ns+"/"+name)
	} else {
		s.objs[gvr][ns+"/"+name] = o
	}
	s.events[gvr] = append(s.events[gvr], rightsEvent{s.rv, typ, o})
	close(s.changed)
	s.changed = make(chan struct{})
	return o
}

// seed stores an object the cluster has before the program starts.
func (s *rightsAPI) seed(t *testing.T, gv, resource string, object any) {
	t.Helper()
	raw, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	var o map[string]any
	if err := json.Unmarshal(raw, &o); err != nil {
		t.Fatal(err)
	}
	o["apiVersion"], o["kind"] = gv, rightsKind(resource)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.store(gv+"/"+resource, "ADDED", o)
}

func rightsAnswer(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func rightsStatus(w http.ResponseWriter, code int, reason, message string) {
	rightsAnswer(w, code, map[string]any{"kind": "Status", "apiVersion": "v1", "metadata": map[string]any{},
		"status": "Failure", "reason": reason, "message": message, "code": code})
}

// discover answers the discovery paths, and says whether path is one.
func (s *rightsAPI) discover(w http.ResponseWriter, path string) bool {
	types := map[string][]string{
		"/api/v1":                  {"namespaces", "secrets", "configmaps"},
		"/apis/" + rightsRBAC:      {"roles", "rolebindings", "clusterroles", "clusterrolebindings"},
		"/apis/" + rightsTemplates: {"restactions"},
		"/apis/" + rightsAccounts:  {"users"},
	}
	if plurals, ok := types[path]; ok {
		list := []any{}
		for _, p := range plurals {
			list = append(list, map[string]any{"name": p, "singularName": "", "kind": rightsKind(p),
				"namespaced": p != "namespaces" && !strings.HasPrefix(p, "cluster"),
				"verbs":      []string{"create", "delete", "get", "list", "patch", "update", "watch"}})
		}
		rightsAnswer(w, http.StatusOK, map[string]any{"kind": "APIResourceList", "apiVersion": "v1",
			"groupVersion": strings.TrimPrefix(strings.TrimPrefix(path, "/apis/"), "/api/"), "resources": list})
		return true
	}
	switch path {
	case "/api":
		rightsAnswer(w, http.StatusOK, map[string]any{"kind": "APIVersions", "versions": []string{"v1"}, "serverAddressByClientCIDRs": []any{}})
	case "/apis":
		groups := []any{}
		for _, gv := range []string{rightsRBAC, rightsTemplates, rightsAccounts} {
			group, version, _ := strings.Cut(gv, "/")
			v := map[string]any{"groupVersion": gv, "version": version}
			groups = append(groups, map[string]any{"name": group, "versions": []any{v}, "preferredVersion": v})
		}
		rightsAnswer(w, http.StatusOK, map[string]any{"kind": "APIGroupList", "apiVersion": "v1", "groups": groups})
	default:
		return false
	}
	return true
}

func (s *rightsAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimSuffix(r.URL.Path, "/")
	if path == "/jwks" {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(s.jwks)
		return
	}
	if s.discover(w, path) {
		return
	}
	seg := strings.Split(strings.TrimPrefix(path, "/"), "/")
	var gv string
	switch {
	case seg[0] == "api" && len(seg) >= 3:
		gv, seg = seg[1], seg[2:]
	case seg[0] == "apis" && len(seg) >= 4:
		gv, seg = seg[1]+"/"+seg[2], seg[3:]
	default:
		rightsStatus(w, http.StatusNotFound, "NotFound", "not served")
		return
	}
	namespace, name := "", ""
	if len(seg) >= 3 && seg[0] == "namespaces" {
		namespace, seg = seg[1], seg[2:]
	}
	if len(seg) > 1 {
		name = seg[1]
	}
	switch resource := seg[0]; {
	case strings.HasPrefix(gv, "authorization.k8s.io/"):
		rightsAnswer(w, http.StatusCreated, map[string]any{"apiVersion": gv, "metadata": map[string]any{}, "spec": map[string]any{},
			"kind": map[string]string{"selfsubjectaccessreviews": "SelfSubjectAccessReview", "subjectaccessreviews": "SubjectAccessReview",
				"selfsubjectrulesreviews": "SelfSubjectRulesReview"}[resource],
			"status": map[string]any{"allowed": true, "resourceRules": []any{}, "nonResourceRules": []any{}, "incomplete": true}})
	case r.Method != http.MethodGet:
		s.write(w, r, gv+"/"+resource, namespace, name)
	case name == "" && (r.URL.Query().Get("watch") == "true" || r.URL.Query().Get("watch") == "1"):
		s.watch(w, r, gv, resource, namespace)
	default:
		s.read(w, r, gv, resource, namespace, name)
	}
}

// rightsView is o as the reader asked for it: whole, or its metadata.
func rightsView(r *http.Request, o map[string]any) map[string]any {
	if !strings.Contains(r.Header.Get("Accept"), "as=PartialObjectMetadata") {
		return o
	}
	return map[string]any{"kind": "PartialObjectMetadata", "apiVersion": "meta.k8s.io/v1", "metadata": o["metadata"]}
}

func (s *rightsAPI) read(w http.ResponseWriter, r *http.Request, gv, resource, namespace, name string) {
	s.mu.Lock()
	rv, held := s.rv, maps.Clone(s.objs[gv+"/"+resource])
	s.mu.Unlock()
	if name != "" {
		o, ok := held[namespace+"/"+name]
		if !ok {
			rightsStatus(w, http.StatusNotFound, "NotFound", "not found")
			return
		}
		rightsAnswer(w, http.StatusOK, rightsView(r, o))
		return
	}
	items := []any{}
	for _, o := range held {
		if ns, _ := rightsMeta(o)["namespace"].(string); namespace == "" || ns == namespace {
			items = append(items, rightsView(r, o))
		}
	}
	list := map[string]any{"kind": rightsKind(resource) + "List", "apiVersion": gv,
		"metadata": map[string]any{"resourceVersion": strconv.Itoa(rv)}, "items": items}
	if strings.Contains(r.Header.Get("Accept"), "as=PartialObjectMetadata") {
		list["kind"], list["apiVersion"] = "PartialObjectMetadataList", "meta.k8s.io/v1"
	}
	rightsAnswer(w, http.StatusOK, list)
}

func (s *rightsAPI) watch(w http.ResponseWriter, r *http.Request, gv, resource, namespace string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	enc := json.NewEncoder(w)
	send := func(typ string, o map[string]any) {
		if ns, _ := rightsMeta(o)["namespace"].(string); namespace == "" || ns == namespace || typ == "BOOKMARK" {
			_ = enc.Encode(map[string]any{"type": typ, "object": rightsView(r, o)})
		}
	}
	gvr := gv + "/" + resource
	cursor, _ := strconv.Atoi(r.URL.Query().Get("resourceVersion"))
	if r.URL.Query().Get("sendInitialEvents") == "true" {
		s.mu.Lock()
		rv, held := s.rv, maps.Clone(s.objs[gvr])
		s.mu.Unlock()
		for _, o := range held {
			send("ADDED", o)
		}
		cursor = rv
		send("BOOKMARK", map[string]any{"kind": rightsKind(resource), "apiVersion": gv, "metadata": map[string]any{
			"resourceVersion": strconv.Itoa(rv), "annotations": map[string]any{metav1.InitialEventsAnnotationKey: "true"}}})
	}
	for {
		s.mu.Lock()
		events, changed := s.events[gvr], s.changed
		s.mu.Unlock()
		for _, e := range events {
			if e.rv > cursor {
				send(e.typ, e.obj)
				cursor = e.rv
			}
		}
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-changed:
		case <-r.Context().Done():
			return
		}
	}
}

// write creates, replaces, merges or deletes one object. What it refuses it
// refuses as Kubernetes does, with the text of what was asked in the message.
func (s *rightsAPI) write(w http.ResponseWriter, r *http.Request, gvr, namespace, name string) {
	body, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.HasPrefix(gvr, rightsRBAC) || strings.HasPrefix(gvr, rightsAccounts) {
		s.writes++
	}
	var o map[string]any
	if r.Method != http.MethodDelete {
		if err := json.Unmarshal(body, &o); err != nil || rightsMeta(o) == nil && r.Method != http.MethodPatch {
			rightsStatus(w, http.StatusBadRequest, "BadRequest", "not an object")
			return
		}
	}
	if r.Method == http.MethodPost {
		name, _ = rightsMeta(o)["name"].(string)
	}
	held, there := s.objs[gvr][namespace+"/"+name]
	switch {
	case strings.HasPrefix(name, rightsRefused):
		rightsStatus(w, http.StatusForbidden, "Forbidden", "attempting to grant permissions not currently held: "+string(body))
	case r.Method == http.MethodPost && there:
		rightsStatus(w, http.StatusConflict, "AlreadyExists", "already exists")
	case r.Method == http.MethodPost:
		if namespace != "" {
			rightsMeta(o)["namespace"] = namespace
		}
		rightsAnswer(w, http.StatusCreated, s.store(gvr, "ADDED", o))
	case !there:
		rightsStatus(w, http.StatusNotFound, "NotFound", "not found")
	case r.Method == http.MethodDelete:
		s.store(gvr, "DELETED", held)
		rightsAnswer(w, http.StatusOK, map[string]any{"kind": "Status", "apiVersion": "v1", "metadata": map[string]any{}, "status": "Success",
			"details": map[string]any{"name": name, "uid": rightsMeta(held)["uid"]}})
	default: // a replacement and a merge patch: neither renames anything
		next := map[string]any{}
		if r.Method == http.MethodPatch {
			next = maps.Clone(held)
		}
		maps.Copy(next, o)
		next["metadata"] = rightsMeta(held)
		rightsAnswer(w, http.StatusOK, s.store(gvr, "MODIFIED", next))
	}
}

func (s *rightsAPI) written() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}
