package dispatchers

// issue1882_not_installed_entry_test.go — #1882: what a page reads under errorKey for a
// type that isn't installed, next to what it read before.
//
//	T   snowplow can't be sure and asks, as before #1882: a visitor gets a Status with
//	    code 404, whoever's credentials the stage is sent with; only the background,
//	    whose answer was never stored, had a text
//	N1  the answer without a request: that Status, also per item for one object by name.
//	    It names no object, as before
//	N2  fresh, stored and refreshed in the background: the same entry
//	N3  the portal's own filter (composition-architecture, from the deployed corpus)
//	    shows an object of a missing type as before #1882, and still tells a missing
//	    object of a type that is there

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func n1882ObjectPath(gvr schema.GroupVersionResource, name string) string {
	return "/apis/" + gvr.Group + "/" + gvr.Version + "/namespaces/team/" + gvr.Resource + "/" + name
}

func n1882Entries(t *testing.T, p n1882Part) []any {
	t.Helper()
	l, ok := p.Error.([]any)
	if !ok {
		t.Fatalf("SETUP: the errorKey holds no list: %v", p.Error)
	}
	return l
}

func n1882Entry(message string) map[string]any {
	return map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": float64(404), "message": message}
}

// n1882BothSenders are the two kinds of stage: sent with the visitor's credentials, and sent by
// snowplow and narrowed afterwards.
func n1882BothSenders() map[string]map[string]any {
	return map[string]map[string]any{
		"one object, as the caller":                   n1882Stage("agents", n1882ObjectPath(n1882Agents, "one")),
		"a list, sent by snowplow (userAccessFilter)": n1882UAF(n1882Agents),
	}
}

// background resolves the page of id as the background does, and returns the entry of
// stage. The answer itself may be refused by the store.
func (e *n1882Env) background(id ident681, stage string) []any {
	e.t.Helper()
	_, _, in := dispatchCacheLookupKey(id.ctx(), "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, n1882RA, -1, -1, nil)
	in.RepresentativeUsername, in.RepresentativeGroups = id.user, id.groups
	var raw []byte
	defer setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
		b, err := resolveOnceProd(ctx, in)
		raw = b
		return b, err
	})()
	if err := resolveAndPopulateL1(context.Background(), *in, &e.saEP, e.saRC); err != nil {
		e.t.Fatalf("SETUP: the refresh failed: %v", err)
	}
	return n1882Entries(e.t, n1882Parse(e.t, string(raw))[stage])
}

func TestIssue1882N_T_TheEntryWhenItIsAsked(t *testing.T) {
	for name, stage := range n1882BothSenders() {
		t.Run(name, func(t *testing.T) {
			e := n1882Setup(t)
			for _, gvr := range []schema.GroupVersionResource{n1882CRDs, n1882APIs} {
				e.set(e.refused, gvr, true) // snowplow never knows, and always asks
			}
			e.page(stage)
			e.watch(h1RAGVR)

			a := e.visit(n1882Alice)
			got := n1882Entries(t, a.parts["agents"])
			for _, g := range got {
				if m, ok := g.(map[string]any); ok {
					m["message"] = strings.TrimSpace(fmt.Sprint(m["message"]))
				}
			}
			if want := []any{n1882Entry("404 page not found")}; a.reads != 1 || !reflect.DeepEqual(got, want) {
				t.Errorf("a visit (%d requests): %v, want %v", a.reads, got, want)
			}
			// The background asks through client-go, whose error is a text.
			before := e.count()
			if got := e.background(n1882Alice, "agents"); e.count() == before || !reflect.DeepEqual(got, []any{n1882Text}) {
				t.Errorf("the background (%d requests): %v, want the text %q", e.count()-before, got, n1882Text)
			}
			if _, ok := e.stored(n1882Alice); ok {
				t.Error("an answer nobody is sure of was stored")
			}
		})
	}
}

func TestIssue1882N_N1_TheEntryPerObject(t *testing.T) {
	e := n1882Setup(t)
	e.install(n1882Proposals)
	e.object(n1882Proposals, "two")
	item := func(gvr schema.GroupVersionResource, name string) string {
		return fmt.Sprintf(`{"g":%q,"v":%q,"r":%q,"n":%q}`, gvr.Group, gvr.Version, gvr.Resource, name)
	}
	s := n1882Stage("objs", `${ "/apis/" + .g + "/" + .v + "/namespaces/team/" + .r + "/" + .n }`)
	s["dependsOn"] = map[string]any{"name": "", "iterator": "[" + item(n1882Agents, "one") + "," + item(n1882Proposals, "two") + "," + item(n1882Servers, "three") + "]"}
	e.page(s, n1882Stage("list", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, n1882Proposals)

	a := e.visit(n1882Alice)
	entry := n1882Entry(n1882Text)
	if got := n1882Entries(t, a.parts["objs"]); a.reads != 0 || !reflect.DeepEqual(got, []any{entry, entry}) {
		t.Errorf("RED #1882: one object per item, the second is there (%d requests): %v, want twice %v", a.reads, got, entry)
	}
	if got := n1882Entries(t, a.parts["list"]); !reflect.DeepEqual(got, []any{entry}) {
		t.Errorf("RED #1882: a list: %v, want %v", got, entry)
	}
}

func TestIssue1882N_N2_TheEntryIsTheSameHoweverItWasMade(t *testing.T) {
	for name, stage := range n1882BothSenders() {
		t.Run(name, func(t *testing.T) {
			e := n1882Setup(t)
			e.page(stage)
			e.watch(n1882CRDs, n1882APIs, h1RAGVR)
			want := []any{n1882Entry(n1882Text)}
			fresh, stored := e.visit(n1882Alice), e.visit(n1882Alice)
			if got := n1882Entries(t, fresh.parts["agents"]); !reflect.DeepEqual(got, want) || stored.raw != fresh.raw {
				t.Errorf("RED #1882: fresh %v, want %v; the stored one is the same: %v", got, want, stored.raw == fresh.raw)
			}
			if got := e.background(n1882Alice, "agents"); !reflect.DeepEqual(got, want) {
				t.Errorf("RED #1882: made in the background: %v, want %v", got, want)
			}
			if got, ok := e.stored(n1882Alice); !ok || !reflect.DeepEqual(n1882Entries(t, got["agents"]), want) {
				t.Errorf("RED #1882: stored by the background (%v): %v, want %v", ok, got["agents"].Error, want)
			}
		})
	}
}

func TestIssue1882N_N3_ThePortalsPictureStaysAsItWas(t *testing.T) {
	raw, err := os.ReadFile("../../resolvers/restactions/api/testdata/portal_deployed_1.8.84_corpus.json")
	if err != nil {
		t.Fatal(err)
	}
	var corpus struct {
		RESTActions []struct {
			Name   string `json:"name"`
			Filter string `json:"filter"`
		} `json:"restactions"`
	}
	if err := json.Unmarshal(raw, &corpus); err != nil {
		t.Fatal(err)
	}
	filter := ""
	for _, r := range corpus.RESTActions {
		if r.Name == "composition-architecture" {
			filter = r.Filter
		}
	}
	if filter == "" {
		t.Fatal("SETUP: no composition-architecture in the corpus")
	}
	// A composition of one object, which its last render produced, and the entry its read got.
	read := func(entry any) string {
		t.Helper()
		gv := n1882Agents.GroupVersion().String()
		out, err := jqsupport.Eval(context.Background(), jqsupport.EvalOptions{Query: filter, ModuleLoader: jqsupport.ModuleLoader(), Data: map[string]any{
			"arch": map[string]any{"compositionId": "", "graph": map[string]any{"v": 1, "chart": "c", "composition": map[string]any{"name": "x"}, "states": []any{"s0"},
				"nodes": []any{map[string]any{"id": "agent", "kind": "Agent", "apiVersion": gv, "class": "k", "level": 0, "present": true, "names": []any{"one"}, "dependsOn": []any{}}}}},
			"comp": []any{map[string]any{"uid": "", "conditions": []any{}, "managed": []any{map[string]any{"apiVersion": gv, "name": "one", "path": n1882ObjectPath(n1882Agents, "one")}}}},
			"objs": []any{}, "objErr": []any{entry}}})
		if err != nil {
			t.Fatalf("the portal's filter: %v", err)
		}
		var pic struct {
			Nodes []struct {
				Instances []struct {
					Read string `json:"read"`
				} `json:"instances"`
			} `json:"nodes"`
		}
		if err := json.Unmarshal([]byte(out), &pic); err != nil || len(pic.Nodes) != 1 || len(pic.Nodes[0].Instances) != 1 {
			t.Fatalf("SETUP: the picture has not one object (%v): %s", err, out)
		}
		return pic.Nodes[0].Instances[0].Read
	}
	// Before #1882: what T shows, a visitor's entry and the background's.
	for _, entry := range []any{n1882Entry("404 page not found\n"), n1882Text} {
		if got := read(entry); got != "unavailable" {
			t.Fatalf("SETUP: before #1882 the picture showed the object as unavailable, not %q: %v", got, entry)
		}
	}

	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882ObjectPath(n1882Agents, "one")))
	e.watch(n1882CRDs, n1882APIs)
	entries := n1882Entries(t, e.visit(n1882Alice).parts["agents"])
	if got := read(entries[0]); got != "unavailable" {
		t.Errorf("the type is missing: the picture shows its object as %q, and before #1882 as unavailable: %v", got, entries[0])
	}

	e = n1882Setup(t)
	e.install(n1882Agents)
	e.page(n1882Stage("agents", n1882ObjectPath(n1882Agents, "one")))
	e.watch(n1882CRDs, n1882APIs, n1882Agents)
	entries = n1882Entries(t, e.visit(n1882Alice).parts["agents"])
	entry, _ := entries[0].(map[string]any)
	details, _ := entry["details"].(map[string]any)
	if got := read(entries[0]); got != "missing" || details["name"] != "one" {
		t.Errorf("the type is there and the object is not: the picture shows it as %q, want missing, with its name: %v", got, entries[0])
	}
}
