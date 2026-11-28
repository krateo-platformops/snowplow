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

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func gvrOf(g, v, r string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: g, Version: v, Resource: r}
}

func TestAuditDetail603_D1_FirstDiffPath(t *testing.T) {
	cases := []struct {
		name, a, b, want string
	}{
		{"equal bytes", `{"a":1}`, `{"a":1}`, FirstDiffJSONEqual},
		{"whitespace only", `{"a": 1}`, `{"a":1}`, FirstDiffJSONEqual},
		{"key order only", `{"a":1,"b":2}`, `{"b":2,"a":1}`, FirstDiffJSONEqual},
		{"scalar", `{"a":1,"b":2}`, `{"a":1,"b":3}`, "$.b"},
		{"nested", `{"a":{"b":{"c":"x"}}}`, `{"a":{"b":{"c":"y"}}}`, "$.a.b.c"},
		{"first in sorted order", `{"b":1,"a":1}`, `{"b":2,"a":2}`, "$.a"},
		{"key only in rebuilt", `{"a":1}`, `{"a":1,"z":0}`, "$.z"},
		{"key only in prior", `{"a":1,"z":0}`, `{"a":1}`, "$.z"},
		{"array element", `{"l":[1,2,3]}`, `{"l":[1,9,3]}`, "$.l[1]"},
		{"array longer", `{"l":[1,2]}`, `{"l":[1,2,3]}`, "$.l[2]"},
		{"array shorter", `{"l":[1,2,3]}`, `{"l":[1]}`, "$.l[1]"},
		{"array of objects", `{"l":[{"k":1},{"k":2}]}`, `{"l":[{"k":1},{"k":3}]}`, "$.l[1].k"},
		{"root array", `[1,2]`, `[1,3]`, "$[1]"},
		{"type change object to array", `{"a":{"x":1}}`, `{"a":[1]}`, "$.a"},
		{"type change scalar to object", `{"a":1}`, `{"a":{"x":1}}`, "$.a"},
		{"null vs value", `{"a":null}`, `{"a":0}`, "$.a"},
		{"bool vs string", `{"a":true}`, `{"a":"true"}`, "$.a"},
		{"number spelling is not folded", `{"a":1}`, `{"a":1.0}`, "$.a"},
		{"root scalar", `1`, `2`, "$"},
		{"dotted key is quoted", `{"app.k8s.io/n":1}`, `{"app.k8s.io/n":2}`, `$["app.k8s.io/n"]`},
		{"prior not json", `nope`, `{"a":1}`, FirstDiffUnparseable},
		{"rebuilt not json", `{"a":1}`, `{"a":`, FirstDiffUnparseable},
		{"trailing garbage", `{"a":1} x`, `{"a":1}`, FirstDiffUnparseable},
	}
	for _, c := range cases {
		if got := FirstDiffPath([]byte(c.a), []byte(c.b)); got != c.want {
			t.Errorf("D1 %s: FirstDiffPath(%s, %s) = %q, want %q", c.name, c.a, c.b, got, c.want)
		}
	}
	long := strings.Repeat("k", 400)
	got := FirstDiffPath([]byte(`{"`+long+`":1}`), []byte(`{"`+long+`":2}`))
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
	got := diffObjectPaths(
		obj(`{"metadata":{"labels":{"a":"1"}},"spec":{"p":"x"},"status":{"c":[{"t":"a","s":"1"},{"t":"b","s":"1"}]}}`),
		obj(`{"metadata":{"labels":{"a":"2"}},"spec":{"p":"x"},"status":{"c":[{"t":"a","s":"2"},{"t":"b","s":"2"}]}}`),
		auditMaxPathDepth)
	want := []string{"$.metadata.labels.a", "$.status.c[].s"}
	if !reflect.DeepEqual(got.paths, want) || got.truncated {
		t.Fatalf("D2: array elements collapse to []: got %v (truncated=%v), want %v", got.paths, got.truncated, want)
	}
	if g := diffObjectPaths(obj(`{"a":1}`), obj(`{"a":1}`), auditMaxPathDepth); len(g.paths) != 0 || g.truncated {
		t.Fatalf("D2: equal objects have no path, got %+v", g)
	}
	if g := diffObjectPaths(obj(`{"a":1}`), obj(`{"a":1,"b":2}`), auditMaxPathDepth); !reflect.DeepEqual(g.paths, []string{"$.b"}) {
		t.Fatalf("D2: an added key is a path, got %+v", g)
	}
	if g := diffObjectPaths(obj(`{"a":{"b":{"c":{"d":1}}}}`), obj(`{"a":{"b":{"c":{"d":2}}}}`), 2); !reflect.DeepEqual(g.paths, []string{"$.a.b"}) {
		t.Fatalf("D2: a difference below the depth cut is reported at its ancestor, got %+v", g)
	}
	// The core secrets GVR is cut to the first segment: no data key names.
	g := diffObjectPaths(obj(`{"data":{"password":"A"},"metadata":{"x":1}}`),
		obj(`{"data":{"password":"B"},"metadata":{"x":2}}`), triggerPathDepth(gvrOf("", "v1", "secrets")))
	if !reflect.DeepEqual(g.paths, []string{"$.data", "$.metadata"}) {
		t.Fatalf("D2: secrets paths must stop at the first segment, got %v", g.paths)
	}
	if triggerPathDepth(gvrOf("apps", "v1", "secrets")) != auditMaxPathDepth {
		t.Fatalf("D2: only the CORE secrets group is cut")
	}
	// Bound: more distinct differing keys than the cap.
	a, b := map[string]interface{}{}, map[string]interface{}{}
	for i := 0; i < auditMaxTriggerPaths+5; i++ {
		k := "k" + string(rune('a'+i))
		a[k], b[k] = 1, 2
	}
	g = diffObjectPaths(a, b, auditMaxPathDepth)
	if len(g.paths) != auditMaxTriggerPaths || !g.truncated {
		t.Fatalf("D2: the cap must bound the set and say it truncated, got %d paths truncated=%v", len(g.paths), g.truncated)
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
	sink := &lockedLog765{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(sink, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	h := newAuditHarness(t)
	const key = "L1_d4_too_narrow"
	narrowCreate(t, h.rw, h.dyn, h.gvr, narrowObj(h.gvr, "a", "p1", "n1"))
	waitQueueIdle(t, harnessWaitBound)
	h.cell(t, key, filterNameOnly) // body shows spec.phase; interest cut to {metadata.name}
	narrowUpdate(t, h.dyn, h.gvr, "a", setPhase(phaseValue))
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
	eq("first_diff_path", "$[0]")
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
