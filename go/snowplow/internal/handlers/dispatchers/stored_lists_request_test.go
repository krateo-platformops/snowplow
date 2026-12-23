package dispatchers

// stored_lists_request_test.go — a RESTAction sent with a request (POST
// /call/read, #443) leaves the cached list items as they are.
//
// Such a RESTAction stores nothing, but it reads the same cached lists as every
// other request, and its own stages accumulate their values. The api package holds
// that rule for the resolver (stored_lists_test.go); this holds it for the route:
// the real middleware, handler, resolver, store, informer and RBAC evaluation.
//
//	OnePerson    one person's request, then another person reads the same list: the
//	             reply is what it was, and the cached items are unchanged, looked at
//	             through their arrays' whole capacity.
//	TwoAtOnce    two people's requests in parallel (for -race): each reply holds its
//	             own values, and the same checks.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/ptr"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
)

const (
	storedReqList = "/api/v1/namespaces/" + psTargetNS + "/configmaps"
	storedReqName = "listed"
)

var storedReqValues = []string{"example.com/a", "example.com/b", "example.com/c"}

// storedReqState is what must be the same after the requests under test.
type storedReqState struct {
	items  []any  // the cached items
	memory string // storedReqMemory of them
	reply  string // bob's reply over the same list
}

// storedReqSetup is the inline harness with one more object, which carries an
// array, with both people allowed to list its type, and with the list stored.
func storedReqSetup(t *testing.T) (*in443API, storedReqState) {
	t.Helper()
	f := in443Setup(t,
		&corev1.ConfigMap{
			TypeMeta:   psTypeMeta(in443Arm, "ConfigMap"),
			ObjectMeta: metav1.ObjectMeta{Namespace: psTargetNS, Name: storedReqName, Finalizers: storedReqValues},
		},
		&rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Namespace: psTargetNS, Name: "bob-target", UID: types.UID("uid-rb-bob-target")},
			Subjects:   []rbacv1.Subject{{Kind: "User", APIGroup: "rbac.authorization.k8s.io", Name: psBob}},
			RoleRef:    rbacv1.RoleRef{APIGroup: "rbac.authorization.k8s.io", Kind: "Role", Name: "target-reader"},
		})
	st := storedReqState{items: storedReqItems(t, f), reply: storedReqRead(t, f, "read-before")}
	for _, v := range storedReqValues {
		if !strings.Contains(st.reply, v) {
			t.Fatalf("SETUP: bob's reply does not show %s: %s", v, st.reply)
		}
	}
	st.memory = storedReqMemory(st.items)
	f.reset()
	return f, st
}

// storedReqItems is the list's items as every resolve is handed them.
func storedReqItems(t *testing.T, f *in443API) []any {
	t.Helper()
	get := func() ([]any, map[string]any) {
		ctx := cache.WithInternalEndpoint(in443Ctx(f, psBob), &endpoints.Endpoint{ServerURL: f.srv.URL})
		l, _ := api.Resolve(ctx, api.ResolveOptions{
			RC:                  &rest.Config{},
			Items:               []*templatesv1.API{{Name: "list", Path: storedReqList, Filter: ptr.To(".list.items")}},
			RESTActionNamespace: h1NS,
			RESTActionName:      "stored-items",
		})["list"].([]any)
		for _, it := range l {
			m, _ := it.(map[string]any)
			if meta, _ := m["metadata"].(map[string]any); meta["name"] == storedReqName {
				return l, meta
			}
		}
		t.Fatalf("SETUP: the list does not hold %s: %v", storedReqName, l)
		return nil, nil
	}
	get() // fills the store
	items, meta := get()
	if _, again := get(); reflect.ValueOf(meta).Pointer() != reflect.ValueOf(again).Pointer() {
		t.Fatal("SETUP: two resolves are not handed the same stored item; the arms would prove nothing")
	}
	values, _ := meta["finalizers"].([]any)
	if len(values) != len(storedReqValues) || cap(values) == len(values) {
		t.Fatalf("SETUP: the stored array must have room behind its last element: len %d, cap %d", len(values), cap(values))
	}
	return items
}

// storedReqMemory renders v with every array through its full capacity.
func storedReqMemory(v any) string {
	var b strings.Builder
	var walk func(any)
	walk = func(v any) {
		switch t := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(t))
			for k := range t {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			b.WriteByte('{')
			for _, k := range keys {
				fmt.Fprintf(&b, "%q:", k)
				walk(t[k])
				b.WriteByte(',')
			}
			b.WriteByte('}')
		case []any:
			fmt.Fprintf(&b, "[len %d:", len(t))
			for _, e := range t[:cap(t)] {
				walk(e)
				b.WriteByte(',')
			}
			b.WriteByte(']')
		default:
			fmt.Fprintf(&b, "%T(%v)", v, v)
		}
	}
	walk(v)
	return b.String()
}

// storedReqDraft is a RESTAction whose stage has two values: what part takes from
// the listed object's array, and one of its own.
func storedReqDraft(name, part, own string) map[string]any {
	return in443RA(name, "",
		map[string]any{"name": "src", "continueOnError": true, "path": storedReqList, "filter": `[.src.items[].metadata.name]`},
		map[string]any{"name": "take", "continueOnError": true,
			"dependsOn": map[string]any{"name": "src", "iterator": `[{"name": ""}, {"name": "` + psTargetObj + `"}]`},
			"path":      `${ "` + storedReqList + `" + (if .name == "" then "" else "/" + .name end) }`,
			"filter": `if .take.items then (.take.items[] | select(.metadata.name == "` + storedReqName + `") | .metadata.finalizers` + part +
				`) else ["` + own + `"] end`})
}

// storedReqTake sends a draft and returns its stage's value.
func storedReqTake(t *testing.T, f *in443API, ctx context.Context, draft map[string]any) (int, []string) {
	t.Helper()
	rec := serveInline(t, f, ctx, draft)
	var body struct {
		Status struct {
			Take []string `json:"take"`
		} `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Errorf("code %d, not the expected reply: %v: %s", rec.Code, err, psTrunc(rec.Body.String(), 400))
	}
	return rec.Code, body.Status.Take
}

// storedReqRead is what bob gets from a stored RESTAction over the same list. Each
// call names another RESTAction, so the reply is resolved, not read from its cell.
func storedReqRead(t *testing.T, f *in443API, name string) string {
	t.Helper()
	rec := serveStored(t, f, in443Ctx(f, psBob), in443RA(name, "", map[string]any{"name": "read", "continueOnError": true,
		"path": storedReqList, "filter": `[.read.items[] | {name: .metadata.name, values: .metadata.finalizers}] | sort_by(.name)`}))
	if rec.Code != http.StatusOK {
		t.Fatalf("SETUP: bob's read: %d %s", rec.Code, psTrunc(rec.Body.String(), 400))
	}
	return statusOf443(t, rec.Body.Bytes())
}

var storedReqParts = []struct {
	what, part string
	n          int // elements the filter takes from the stored array
}{
	{"an array inside an item", ``, 3},
	{"a part of an array inside an item", `[:1]`, 1},
}

func storedReqWant(n int, own string) []string {
	return append(append([]string{}, storedReqValues[:n]...), own)
}

// storedReqUnchanged is the check after the requests under test.
func storedReqUnchanged(t *testing.T, f *in443API, st storedReqState) {
	t.Helper()
	if now := storedReqItems(t, f); reflect.ValueOf(now[0]).Pointer() != reflect.ValueOf(st.items[0]).Pointer() {
		t.Fatal("SETUP: the list was stored again meanwhile; the items looked at are not the ones served")
	}
	for _, r := range f.requests() {
		if r.path == storedReqList {
			t.Fatal("SETUP: a request read the list from the apiserver, not from the store")
		}
	}
	if got := storedReqRead(t, f, "read-after"); got != st.reply {
		t.Errorf("RED: another person's reply changed:\nbefore %s\nafter  %s", st.reply, got)
	}
	if after := storedReqMemory(st.items); after != st.memory {
		t.Errorf("RED: the cached items changed:\nbefore %s\nafter  %s", st.memory, after)
	}
}

func TestStoredLists_ARequestsOwnRESTActionLeavesThemUnchanged(t *testing.T) {
	for _, p := range storedReqParts {
		t.Run(p.what, func(t *testing.T) {
			f, st := storedReqSetup(t)
			code, got := storedReqTake(t, f, in443Ctx(f, psAlice), storedReqDraft("draft", p.part, "own-alice"))
			if want := storedReqWant(p.n, "own-alice"); code != http.StatusOK || !reflect.DeepEqual(got, want) {
				t.Errorf("the reply = %d %v, want %v", code, got, want)
			}
			storedReqUnchanged(t, f, st)
		})
	}
}

func TestStoredLists_TwoRequestsOwnRESTActionsAtOnceKeepTheirOwnValues(t *testing.T) {
	f, st := storedReqSetup(t)
	const rounds = 40
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, user := range []string{psAlice, psBob} {
		ctx, own := in443Ctx(f, user), "own-"+user
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := range rounds {
				p := storedReqParts[i%len(storedReqParts)]
				code, got := storedReqTake(t, f, ctx, storedReqDraft("draft", p.part, own))
				if want := storedReqWant(p.n, own); code != http.StatusOK || !reflect.DeepEqual(got, want) {
					t.Errorf("RED: %s's reply = %d %v, want %v", user, code, got, want)
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	storedReqUnchanged(t, f, st)
}
