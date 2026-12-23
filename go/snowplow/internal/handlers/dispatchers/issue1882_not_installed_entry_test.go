package dispatchers

// issue1882_not_installed_entry_test.go — #1882: what a page reads under errorKey when it
// asks for ONE object of a type that isn't installed. The portal's picture of a composition
// reads each object by name, one per item, and must say which one is missing.
//
//	T   what the entry is when snowplow can't be sure and asks (as before #1882): it
//	    names no object, neither a visitor's nor the background's
//	N1  the entry names the object, per item; a list names none; a name that is a
//	    person's stays out
//	N2  stored, fresh and refreshed in the background: the same entry
//	N3  the portal's own filter (composition-architecture, from the deployed corpus)
//	    marks that object as missing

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

func n1882Entry(gvr schema.GroupVersionResource, name string) map[string]any {
	e := map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": float64(404), "message": n1882Text}
	if name != "" {
		e["details"] = map[string]any{"name": name, "group": gvr.Group, "kind": gvr.Resource}
	}
	return e
}

func TestIssue1882N_T_TheEntryWhenItIsAsked(t *testing.T) {
	e := n1882Setup(t)
	for _, gvr := range []schema.GroupVersionResource{n1882CRDs, n1882APIs} {
		e.set(e.refused, gvr, true) // snowplow never knows, and always asks
	}
	e.page(n1882Stage("agents", n1882ObjectPath(n1882Agents, "one")))
	e.watch(h1RAGVR)

	a := e.visit(n1882Alice)
	got := n1882Entries(t, a.parts["agents"])
	want := map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure", "reason": "NotFound", "code": float64(404), "message": "404 page not found"}
	if len(got) == 1 {
		if m, ok := got[0].(map[string]any); ok {
			m["message"] = strings.TrimSpace(fmt.Sprint(m["message"]))
		}
	}
	if a.reads != 1 || !reflect.DeepEqual(got, []any{want}) {
		t.Errorf("a visitor's own request (%d requests): %v, want %v", a.reads, got, want)
	}

	// The background asks as snowplow, through client-go, whose error is a text.
	_, _, in := dispatchCacheLookupKey(n1882Alice.ctx(), "restactions", h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, n1882RA, -1, -1, nil)
	in.RepresentativeUsername, in.RepresentativeGroups = n1882Alice.user, n1882Alice.groups
	var raw []byte
	t.Cleanup(setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
		b, err := resolveOnceProd(ctx, in)
		raw = b
		return b, err
	}))
	before := e.count()
	if err := resolveAndPopulateL1(context.Background(), *in, &e.saEP, e.saRC); err != nil {
		t.Fatalf("SETUP: the refresh failed: %v", err)
	}
	if got := n1882Entries(t, n1882Parse(t, string(raw))["agents"]); e.count() == before || !reflect.DeepEqual(got, []any{n1882Text}) {
		t.Errorf("the background's request (%d requests): %v, want the text %q", e.count()-before, got, n1882Text)
	}
}

func TestIssue1882N_N1_TheEntryNamesTheObject(t *testing.T) {
	e := n1882Setup(t)
	e.install(n1882Proposals)
	e.object(n1882Proposals, "two")
	item := func(gvr schema.GroupVersionResource, name string) string {
		return fmt.Sprintf(`{"g":%q,"v":%q,"r":%q,"n":%q}`, gvr.Group, gvr.Version, gvr.Resource, name)
	}
	s := n1882Stage("objs", `${ "/apis/" + .g + "/" + .v + "/namespaces/team/" + .r + "/" + .n }`)
	secret := n1882Alice.user + "-clientconfig" // a name that says who somebody is (#1811)
	s["dependsOn"] = map[string]any{"name": "", "iterator": "[" + strings.Join([]string{
		item(n1882Agents, "one"), item(n1882Proposals, "two"), item(n1882Servers, "three"), item(n1882Agents, secret)}, ",") + "]"}
	e.page(s, n1882Stage("list", n1882Path(n1882Agents)))
	e.watch(n1882CRDs, n1882APIs, n1882Proposals)

	a := e.visit(n1882Alice)
	want := []any{n1882Entry(n1882Agents, "one"), n1882Entry(n1882Servers, "three"), n1882Entry(n1882Agents, "")}
	if got := n1882Entries(t, a.parts["objs"]); a.reads != 0 || !reflect.DeepEqual(got, want) {
		t.Errorf("RED #1882: one object per item, the second is there (%d requests):\n got %v\nwant %v", a.reads, got, want)
	}
	if got := n1882Entries(t, a.parts["list"]); !reflect.DeepEqual(got, []any{n1882Entry(n1882Agents, "")}) {
		t.Errorf("RED #1882: a list names no object: %v", got)
	}
}

func TestIssue1882N_N2_TheEntryIsTheSameHoweverItWasMade(t *testing.T) {
	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882ObjectPath(n1882Agents, "one")))
	e.watch(n1882CRDs, n1882APIs, h1RAGVR)
	want := []any{n1882Entry(n1882Agents, "one")}
	fresh, stored := e.visit(n1882Alice), e.visit(n1882Alice)
	if got := n1882Entries(t, fresh.parts["agents"]); !reflect.DeepEqual(got, want) || stored.raw != fresh.raw {
		t.Fatalf("RED #1882: fresh %v, want %v; the stored one is the same: %v", got, want, stored.raw == fresh.raw)
	}
	cell, ok := cache.ResolvedCache().GetNoTouch(e.key(n1882Alice))
	if !ok {
		t.Fatal("RED #1882: the page is not stored")
	}
	in := *cell.Inputs
	cache.ResolvedCache().PutResolved(fixtureStoreVerdict, e.key(n1882Alice), &cache.ResolvedEntry{RawJSON: []byte(`{"status":{}}`), Inputs: &in})
	if err := resolveAndPopulateL1(context.Background(), in, &e.saEP, e.saRC); err != nil {
		t.Fatalf("the refresh failed: %v", err)
	}
	if got, _ := e.stored(n1882Alice); !reflect.DeepEqual(n1882Entries(t, got["agents"]), want) {
		t.Errorf("RED #1882: refreshed in the background: %v, want %v", got["agents"].Error, want)
	}
}

func TestIssue1882N_N3_ThePortalsPictureSaysMissing(t *testing.T) {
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
	if got := read(n1882Entry(n1882Agents, "")); got != "unavailable" {
		t.Fatalf("CONTROL: an entry that names no object reads as %q, want unavailable", got)
	}

	e := n1882Setup(t)
	e.page(n1882Stage("agents", n1882ObjectPath(n1882Agents, "one")))
	e.watch(n1882CRDs, n1882APIs)
	entries := n1882Entries(t, e.visit(n1882Alice).parts["agents"])
	if got := read(entries[0]); got != "missing" {
		t.Errorf("RED #1882: the picture shows the object as %q, want missing: %v", got, entries[0])
	}
}
