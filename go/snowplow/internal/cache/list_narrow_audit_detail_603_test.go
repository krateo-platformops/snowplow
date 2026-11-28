// list_narrow_audit_detail_603_test.go — #603 audit detail arms.
//
//	D1  FirstDiffPath: objects, arrays, type changes, equal, unparseable.
//	D2  diffObjectPaths: array collapse, depth cut, secrets cut, bounds.
//	D3  narrowAuditDetail: dedupe, bounds, truncation, mergeFrom.
//	D4  END TO END through the real informer, DepTracker and refresher: a
//	    would_change line carries class, cell resource and ref, the avoided
//	    edge, the trigger GVR and paths, the first differing path.
//	D5  the same run with a canary in a changed value: no value text of the
//	    object or of either body is in the line.
//	D6  the identical branch writes no line and computes no detail.
package cache

import (
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func gvrOf(g, v, r string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: g, Version: v, Resource: r}
}

// testPathSchema compiles a CRD-style openAPIV3Schema for the arms.
func testPathSchema(t *testing.T, js string) *pathSchema {
	t.Helper()
	var m map[string]interface{}
	if err := json.Unmarshal([]byte(js), &m); err != nil {
		t.Fatal(err)
	}
	return mergeRootSchema(compilePathSchema(m, 0))
}

const testSchemaJSON = `{"type":"object","properties":{
  "spec":{"type":"object","properties":{
     "phase":{"type":"string"},
     "items":{"type":"array","items":{"type":"object","properties":{"k":{"type":"string"}}}},
     "free":{"type":"object","x-kubernetes-preserve-unknown-fields":true},
     "byUser":{"type":"object","additionalProperties":{"type":"object","properties":{"n":{"type":"integer"}}}}}},
  "status":{"type":"object","properties":{"c":{"type":"array","items":{"type":"object","properties":{"t":{"type":"string"},"s":{"type":"string"}}}}}}}}`

func TestAuditDetail603_D1_FirstDiffPath(t *testing.T) {
	sc := testPathSchema(t, testSchemaJSON)
	cases := []struct {
		name, a, b string
		root       *pathSchema
		want       string
	}{
		{"equal bytes", `{"a":1}`, `{"a":1}`, nil, FirstDiffJSONEqual},
		{"whitespace only", `{"a": 1}`, `{"a":1}`, nil, FirstDiffJSONEqual},
		{"key order only", `{"a":1,"b":2}`, `{"b":2,"a":1}`, nil, FirstDiffJSONEqual},
		{"no schema: key is a placeholder", `{"a":1,"b":2}`, `{"a":1,"b":3}`, nil, "$[*]"},
		{"no schema: nested structure kept", `{"a":{"b":{"c":"x"}}}`, `{"a":{"b":{"c":"y"}}}`, nil, "$[*][*][*]"},
		{"key only in rebuilt", `{"a":1}`, `{"a":1,"z":0}`, nil, "$[*]"},
		{"array element", `{"l":[1,2,3]}`, `{"l":[1,9,3]}`, nil, "$[*][]"},
		{"array longer", `{"l":[1,2]}`, `{"l":[1,2,3]}`, nil, "$[*][]"},
		{"root array", `[1,2]`, `[1,3]`, nil, "$[]"},
		{"type change object to array", `{"a":{"x":1}}`, `{"a":[1]}`, nil, "$[*]"},
		{"null vs value", `{"a":null}`, `{"a":0}`, nil, "$[*]"},
		{"number spelling is not folded", `{"a":1}`, `{"a":1.0}`, nil, "$[*]"},
		{"root scalar", `1`, `2`, nil, "$"},
		{"declared keys appear", `{"spec":{"phase":"a"}}`, `{"spec":{"phase":"b"}}`, sc, "$.spec.phase"},
		{"declared array item key", `{"spec":{"items":[{"k":"a"},{"k":"b"}]}}`, `{"spec":{"items":[{"k":"a"},{"k":"c"}]}}`, sc, "$.spec.items[].k"},
		{"declared status condition", `{"status":{"c":[{"t":"A","s":"1"}]}}`, `{"status":{"c":[{"t":"A","s":"2"}]}}`, sc, "$.status.c[].s"},
		{"free-form map key is a placeholder", `{"spec":{"free":{"alice@corp.com":1}}}`, `{"spec":{"free":{"alice@corp.com":2}}}`, sc, "$.spec.free[*]"},
		{"additionalProperties key placeholder, declared value key kept", `{"spec":{"byUser":{"cn=bob,ou=x":{"n":1}}}}`, `{"spec":{"byUser":{"cn=bob,ou=x":{"n":2}}}}`, sc, "$.spec.byUser[*].n"},
		{"labels are a map: placeholder", `{"metadata":{"labels":{"owner/alice":"1"}}}`, `{"metadata":{"labels":{"owner/alice":"2"}}}`, sc, "$.metadata.labels[*]"},
		{"undeclared top-level key", `{"user-bob":1}`, `{"user-bob":2}`, sc, "$[*]"},
		{"prior not json", `nope`, `{"a":1}`, nil, FirstDiffUnparseable},
		{"rebuilt not json", `{"a":1}`, `{"a":`, nil, FirstDiffUnparseable},
		{"trailing garbage", `{"a":1} x`, `{"a":1}`, nil, FirstDiffUnparseable},
	}
	for _, c := range cases {
		if got := FirstDiffPath([]byte(c.a), []byte(c.b), c.root); got != c.want {
			t.Errorf("D1 %s: FirstDiffPath(%s, %s) = %q, want %q", c.name, c.a, c.b, got, c.want)
		}
	}
	// A deep, long, all-declared path is cut.
	long := strings.Repeat("k", 400)
	deep := &pathSchema{props: map[string]*pathSchema{long: nil}}
	got := FirstDiffPath([]byte(`{"`+long+`":1}`), []byte(`{"`+long+`":2}`), deep)
	if len(got) > auditMaxPathLen+len("…") {
		t.Errorf("D1: a path must be cut at %d bytes, got %d", auditMaxPathLen, len(got))
	}
}

func TestAuditDetail603_D2_DiffObjectPaths(t *testing.T) {
	obj := func(js string) map[string]interface{} {
		var m map[string]interface{}
		if err := json.Unmarshal([]byte(js), &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	sc := testPathSchema(t, testSchemaJSON)
	got := diffObjectPaths(
		obj(`{"metadata":{"labels":{"a":"1"}},"spec":{"phase":"x"},"status":{"c":[{"t":"a","s":"1"},{"t":"b","s":"1"}]}}`),
		obj(`{"metadata":{"labels":{"a":"2"}},"spec":{"phase":"x"},"status":{"c":[{"t":"a","s":"2"},{"t":"b","s":"2"}]}}`), sc)
	want := []string{"$.metadata.labels[*]", "$.status.c[].s"}
	if !reflect.DeepEqual(got.paths, want) || got.truncated {
		t.Fatalf("D2: got %v (truncated=%v), want %v", got.paths, got.truncated, want)
	}
	if g := diffObjectPaths(obj(`{"a":1}`), obj(`{"a":1}`), sc); len(g.paths) != 0 || g.truncated {
		t.Fatalf("D2: equal objects have no path, got %+v", g)
	}
	// A built-in kind (no schema): only metadata's fixed fields are named.
	base := baseObjectSchema()
	g := diffObjectPaths(
		obj(`{"data":{"user-bob":"A"},"metadata":{"name":"n","annotations":{"owner/alice":"1"},"resourceVersion":"1"}}`),
		obj(`{"data":{"user-bob":"B"},"metadata":{"name":"n","annotations":{"owner/alice":"2"},"resourceVersion":"2"}}`), base)
	if !reflect.DeepEqual(g.paths, []string{"$[*][*]", "$.metadata.annotations[*]", "$.metadata.resourceVersion"}) {
		t.Fatalf("D2: built-in kind paths, got %v", g.paths)
	}
	if g := diffObjectPaths(obj(`{"a":{"b":{"c":{"d":1}}}}`), obj(`{"a":{"b":{"c":{"d":2}}}}`), nil); !reflect.DeepEqual(g.paths, []string{"$[*][*][*][*]"}) {
		t.Fatalf("D2: structure kept, got %+v", g)
	}
	// Bound: more distinct differing paths than the cap (all declared).
	props := map[string]*pathSchema{}
	a, b := map[string]interface{}{}, map[string]interface{}{}
	for i := 0; i < auditMaxTriggerPaths+5; i++ {
		k := "k" + string(rune('a'+i))
		props[k] = nil
		a[k], b[k] = 1, 2
	}
	g = diffObjectPaths(a, b, &pathSchema{props: props})
	if len(g.paths) != auditMaxTriggerPaths || !g.truncated {
		t.Fatalf("D2: the cap must bound the set and say it truncated, got %d paths truncated=%v", len(g.paths), g.truncated)
	}
	// Reflection-derived metadata: labels/annotations are maps, name is declared.
	m := baseObjectSchema().props["metadata"]
	if seg, _ := m.key("name"); seg != ".name" {
		t.Fatalf("D2: metadata.name must be declared, got %q", seg)
	}
	if seg, _ := m.key("alice"); seg != "[*]" {
		t.Fatalf("D2: an undeclared metadata key must be a placeholder, got %q", seg)
	}
	if seg, ch := m.key("labels"); seg != ".labels" {
		t.Fatalf("D2: metadata.labels is declared, got %q", seg)
	} else if s2, _ := ch.key("anything"); s2 != "[*]" {
		t.Fatalf("D2: label KEYS must be placeholders, got %q", s2)
	}
}

// D2b: the CRD lifecycle registry feeds the schema; a forgotten CRD falls back.
func TestAuditDetail603_D2b_CRDRegistry(t *testing.T) {
	gvr := gvrOf("g.example", "v1", "things")
	t.Cleanup(func() { crdPathSchemas.Delete(gvr) })
	crd := map[string]interface{}{"spec": map[string]interface{}{
		"group": "g.example", "names": map[string]interface{}{"plural": "things"},
		"versions": []interface{}{map[string]interface{}{"name": "v1", "schema": map[string]interface{}{
			"openAPIV3Schema": map[string]interface{}{"properties": map[string]interface{}{
				"spec": map[string]interface{}{"properties": map[string]interface{}{"phase": map[string]interface{}{}}}}}}}}}}
	registerCRDPathSchemas(crd)
	if seg, _ := triggerSchemaFor(gvr).key("spec"); seg != ".spec" {
		t.Fatalf("D2b: a registered CRD declares spec, got %q", seg)
	}
	if seg, _ := bodySchemaFor("widgets", gvr).key("spec"); seg != ".spec" {
		t.Fatalf("D2b: a widget body uses the CRD schema, got %q", seg)
	}
	if bodySchemaFor("restactions", gvr) != nil || bodySchemaFor("apistage", gvr) != nil {
		t.Fatalf("D2b: only widget bodies have a schema")
	}
	forgetCRDPathSchemas(crd)
	if seg, _ := triggerSchemaFor(gvr).key("spec"); seg != "[*]" {
		t.Fatalf("D2b: a forgotten CRD falls back to the base fields, got %q", seg)
	}
}

func TestAuditDetail603_D3_DetailBoundsAndMerge(t *testing.T) {
	gvr := gvrOf("g", "v1", "flexes")
	d := &narrowAuditDetail{}
	n := &narrowAuditNote{class: "widgets", gvr: gvr, nedge: 2,
		edges: [2]auditEdge{{gvr: gvr, ns: "a"}, {gvr: gvr, ns: ""}},
		paths: changedPaths{paths: []string{"$.spec.x", "$.status.y"}}}
	d.addNote(n)
	d.addNote(n) // duplicates fold
	if len(d.edges) != 2 || len(d.triggers) != 1 || !reflect.DeepEqual(d.triggers[0].paths, []string{"$.spec.x", "$.status.y"}) || d.truncated {
		t.Fatalf("D3: dedupe: %+v", d)
	}
	if d.class != "widgets" {
		t.Fatalf("D3: class lost: %+v", d)
	}
	// Edge bound.
	for i := 0; i < auditMaxEdges+3; i++ {
		d.addEdge(auditEdge{gvr: gvr, ns: "ns" + string(rune('a'+i))})
	}
	if len(d.edges) != auditMaxEdges || !d.truncated {
		t.Fatalf("D3: edges must be bounded at %d and flag truncation, got %d truncated=%v", auditMaxEdges, len(d.edges), d.truncated)
	}
	// Path bound across GVRs.
	e := &narrowAuditDetail{}
	for i := 0; i < 4; i++ {
		g := gvrOf("g", "v1", "r"+string(rune('a'+i)))
		var ps []string
		for j := 0; j < 8; j++ {
			ps = append(ps, "$.f"+string(rune('a'+j)))
		}
		e.addPaths(g, ps)
	}
	if e.npaths != auditMaxTriggerPaths || !e.truncated {
		t.Fatalf("D3: total paths must be bounded at %d and flag truncation, got %d truncated=%v", auditMaxTriggerPaths, e.npaths, e.truncated)
	}
	// An event with no path still names its GVR.
	f := &narrowAuditDetail{}
	f.addPaths(gvr, nil)
	if len(f.triggers) != 1 || len(f.triggers[0].paths) != 0 {
		t.Fatalf("D3: a pathless event must still record its GVR, got %+v", f)
	}
	// mergeFrom keeps everything and the truncated flag.
	m := &narrowAuditDetail{}
	m.mergeFrom(e)
	if m.npaths != e.npaths || !m.truncated {
		t.Fatalf("D3: mergeFrom lost paths or the truncated flag: %+v", m)
	}
}

func TestAuditDetail603_D3b_SnapRestoreKeepsDetail(t *testing.T) {
	a := &narrowAudit{}
	gvr := gvrOf("g", "v1", "flexes")
	a.tokenBegin("k", &narrowAuditNote{gvr: gvr, paths: changedPaths{paths: []string{"$.a"}}})
	a.onEnqueue("k")
	s := a.take("k")
	if !s.avoidOnly() || s.detail == nil || len(s.detail.triggers) != 1 {
		t.Fatalf("D3b: take must hand over the detail, got %+v", s)
	}
	if s2 := a.take("k"); s2.detail != nil || s2.avoided {
		t.Fatalf("D3b: take must clear the cell, got %+v", s2)
	}
	a.tokenBegin("k", &narrowAuditNote{gvr: gvr, paths: changedPaths{paths: []string{"$.b"}}})
	a.onEnqueue("k")
	a.restore("k", s)
	s3 := a.take("k")
	if s3.detail == nil || !reflect.DeepEqual(s3.detail.triggers[0].paths, []string{"$.b", "$.a"}) {
		t.Fatalf("D3b: restore must merge the detail back, got %+v", s3.detail)
	}
}

// --- end to end ----------------------------------------------------------------

const detailCanary = "CANARY-VALUE-9f3a"

// wouldChangeLines runs the S1 scenario (a too-narrow cell, phase changed to
// phaseValue) and returns the raw log and the parsed would_change lines.
func wouldChangeRun(t *testing.T, phaseValue string) (string, []map[string]any) {
	t.Helper()
	return wouldChangeRunWith(t, true, setPhase(phaseValue))
}

// flexCRD is the CRD the end-to-end arms register for the Flex GVR: spec.phase
// is declared, spec.byUser and spec.free are free-form maps.
func flexCRD(gvr schema.GroupVersionResource) map[string]interface{} {
	var oa map[string]interface{}
	_ = json.Unmarshal([]byte(testSchemaJSON), &oa)
	return map[string]interface{}{"spec": map[string]interface{}{
		"group": gvr.Group, "names": map[string]interface{}{"plural": gvr.Resource},
		"versions": []interface{}{map[string]interface{}{"name": gvr.Version,
			"schema": map[string]interface{}{"openAPIV3Schema": oa}}}}}
}

// wouldChangeRunWith runs the S1 scenario with the given mutation of the
// object; withCRD registers the Flex CRD schema (else the base fields only).
func wouldChangeRunWith(t *testing.T, withCRD bool, mutate func(*unstructured.Unstructured)) (string, []map[string]any) {
	t.Helper()
	if withCRD {
		registerCRDPathSchemas(flexCRD(gvrFlexes()))
		t.Cleanup(func() { forgetCRDPathSchemas(flexCRD(gvrFlexes())) })
	}
	sink := &lockedLog765{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(sink, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	h := newAuditHarness(t)
	const key = "L1_d4_too_narrow"
	narrowCreate(t, h.rw, h.dyn, h.gvr, narrowObj(h.gvr, "a", "p1", "n1"))
	waitQueueIdle(t, harnessWaitBound)
	h.cell(t, key, filterNameOnly) // body shows spec.phase; interest cut to {metadata.name}
	narrowUpdate(t, h.dyn, h.gvr, "a", mutate)
	h.waitRefreshed(t, key, 1)
	out := sink.String()
	var lines []map[string]any
	for _, l := range strings.Split(out, "\n") {
		if !strings.Contains(l, `"msg":"deps.list_narrow.would_change"`) {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("unparseable log line %q: %v", l, err)
		}
		lines = append(lines, m)
	}
	return out, lines
}

func TestAuditDetail603_D4_WouldChangeCarriesTheCase(t *testing.T) {
	_, lines := wouldChangeRun(t, "p2")
	if len(lines) != 1 {
		t.Fatalf("D4: want exactly one would_change line, got %d", len(lines))
	}
	l := lines[0]
	gvr := gvrFlexes()
	eq := func(field string, want any) {
		t.Helper()
		if !reflect.DeepEqual(l[field], want) {
			t.Errorf("D4 RED: %s = %#v, want %#v (line %v)", field, l[field], want, l)
		}
	}
	eq("cell_class", "widgets")
	eq("cell_resource", gvr.String())
	eq("cell_ref", narrowNS+"/L1_d4_too_narrow")
	eq("avoided_edges", []any{map[string]any{"gvr": gvr.String(), "namespace": narrowNS}})
	eq("detail_truncated", false)
	eq("first_diff_path", "$[]")
	trig, _ := l["triggers"].([]any)
	if len(trig) != 1 {
		t.Fatalf("D4 RED: want one trigger, got %v", l["triggers"])
	}
	tm := trig[0].(map[string]any)
	if tm["gvr"] != gvr.String() {
		t.Errorf("D4 RED: trigger gvr = %v, want %v", tm["gvr"], gvr.String())
	}
	paths, _ := tm["paths"].([]any)
	found := false
	for _, p := range paths {
		if p == "$.spec.phase" {
			found = true
		}
	}
	if !found {
		t.Errorf("D4 RED: trigger paths must include $.spec.phase, got %v", paths)
	}
	for _, f := range []string{"key_hash", "prior_sha256", "rebuilt_sha256", "prior_bytes", "rebuilt_bytes"} {
		if _, ok := l[f]; !ok {
			t.Errorf("D4: the line lost its existing field %s", f)
		}
	}
}

func TestAuditDetail603_D5_NoValueTextInTheLine(t *testing.T) {
	out, lines := wouldChangeRun(t, detailCanary)
	if len(lines) != 1 {
		t.Fatalf("D5: want exactly one would_change line, got %d", len(lines))
	}
	// The canary is in the changed object's value AND in the rebuilt body.
	if strings.Contains(out, detailCanary) {
		t.Fatalf("D5 RED: a value leaked into the log:\n%s", out)
	}
	for _, v := range []string{"p1", `"n1"`} { // values of the old object / old body
		if strings.Contains(out, "="+v) {
			t.Fatalf("D5 RED: body text %q leaked into the log:\n%s", v, out)
		}
	}
	if !strings.Contains(out, "$.spec.phase") {
		t.Fatalf("D5: the path must be there (a vacuous canary check otherwise):\n%s", out)
	}
}

func TestAuditDetail603_D6_IdenticalBranchWritesNothing(t *testing.T) {
	sink := &lockedLog765{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(sink, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	resetRefresherForTest()
	t.Cleanup(resetRefresherForTest)
	t.Setenv("CACHE_ENABLED", "true")
	prior := &ResolvedEntry{RawJSON: []byte(`{"v":1}`)}
	ctx := WithNarrowAuditAvoidOnlyForTest(context.Background(), "L1_d6")
	NoteNarrowAuditWrite(ctx, "L1_d6", prior, true, []byte(`{"v":1}`), true)
	if strings.Contains(sink.String(), "would_change") {
		t.Fatalf("D6: an identical rebuild wrote a line: %s", sink.String())
	}
}

// D7: key canaries. Keys of free-form maps of the watched object (an email, a
// cn=, a username-like key, an annotation key) must not reach the line; the
// schema-declared key must.
func TestAuditDetail603_D7_DataDerivedKeysNeverReachTheLine(t *testing.T) {
	keys := []string{"alice@corp.com", "cn=carol,ou=eng", "user-bob", "owner/dave"}
	mutate := func(u *unstructured.Unstructured) {
		_ = unstructured.SetNestedField(u.Object, map[string]interface{}{keys[0]: map[string]interface{}{"n": int64(1)}}, "spec", "byUser")
		_ = unstructured.SetNestedField(u.Object, map[string]interface{}{keys[1]: int64(1)}, "spec", "free")
		_ = unstructured.SetNestedField(u.Object, keys[3], "metadata", "annotations", keys[3])
		_ = unstructured.SetNestedField(u.Object, int64(1), "spec", keys[2])
		setPhase("p-changed")(u)
	}
	out, lines := wouldChangeRunWith(t, true, mutate)
	if len(lines) != 1 {
		t.Fatalf("D7: want one would_change line, got %d:\n%s", len(lines), out)
	}
	for _, k := range keys {
		if strings.Contains(out, k) {
			t.Fatalf("D7 RED: the data-derived key %q reached the log:\n%s", k, out)
		}
	}
	for _, want := range []string{"$.spec.byUser", "$.spec.free", "$.metadata.annotations[*]", "$.spec[*]", "$.spec.phase"} {
		if !strings.Contains(out, want) {
			t.Fatalf("D7: want the placeholder path %s in the line:\n%s", want, out)
		}
	}
	forgetCRDPathSchemas(flexCRD(gvrFlexes()))
	// No CRD known for the GVR: only the base fields are declared, the rest is [*].
	out, lines = wouldChangeRunWith(t, false, mutate)
	if len(lines) != 1 {
		t.Fatalf("D7b: want one would_change line, got %d:\n%s", len(lines), out)
	}
	for _, k := range keys {
		if strings.Contains(out, k) {
			t.Fatalf("D7b RED: the data-derived key %q reached the log:\n%s", k, out)
		}
	}
	if strings.Contains(out, "$.spec") || strings.Contains(out, "phase") {
		t.Fatalf("D7b RED: without a schema no spec key may be named:\n%s", out)
	}
}

// D8: a body key canary. A body with identity-keyed maps: no schema (a
// RESTAction body) gives structure only; a widget CRD gives declared names only.
func TestAuditDetail603_D8_BodyKeysNeverReachFirstDiffPath(t *testing.T) {
	gvr := gvrOf("g.example", "v1", "cards")
	crd := flexCRD(gvr)
	registerCRDPathSchemas(crd)
	t.Cleanup(func() { forgetCRDPathSchemas(crd) })
	a := `{"status":{"byUser":{"alice@corp.com":{"n":1}},"cn=carol,ou=eng":1},"spec":{"phase":"x"}}`
	b := `{"status":{"byUser":{"alice@corp.com":{"n":2}},"cn=carol,ou=eng":1},"spec":{"phase":"x"}}`
	mk := func(class string) *ResolvedEntry {
		return &ResolvedEntry{Inputs: &ResolvedKeyInputs{CacheEntryClass: class, Group: gvr.Group, Version: gvr.Version, Resource: gvr.Resource}}
	}
	for _, class := range []string{"restactions", "apistage", "raFullList"} {
		got := FirstDiffPath([]byte(a), []byte(b), auditBodySchema(mk(class)))
		if got != "$[*][*][*][*]" || strings.Contains(got, "alice") || strings.Contains(got, "carol") {
			t.Fatalf("D8 RED: a %s body has no schema: structure only, got %q", class, got)
		}
	}
	// A widget body whose CRD declares status.c and spec only: byUser is undeclared.
	got := FirstDiffPath([]byte(a), []byte(b), auditBodySchema(mk("widgets")))
	if got != "$.status[*][*].n" && got != "$.status[*][*][*]" {
		t.Fatalf("D8 RED: widget body path = %q", got)
	}
	if strings.Contains(got, "alice") || strings.Contains(got, "carol") {
		t.Fatalf("D8 RED: body key leaked: %q", got)
	}
	a2 := `{"spec":{"byUser":{"alice@corp.com":{"n":1}}}}`
	b2 := `{"spec":{"byUser":{"alice@corp.com":{"n":2}}}}`
	if got := FirstDiffPath([]byte(a2), []byte(b2), auditBodySchema(mk("widgets"))); got != "$.spec.byUser[*].n" {
		t.Fatalf("D8: declared names (spec, byUser, n) must appear, got %q", got)
	}
}
