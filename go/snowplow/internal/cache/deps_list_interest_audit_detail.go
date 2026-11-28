// deps_list_interest_audit_detail.go — #603 audit detail: what a
// deps.list_narrow.would_change line needs so that EVERY case can be
// classified from stored data (class, cell, avoided edge, trigger, first
// differing path of the body).
//
// PATHS ONLY, NEVER VALUES. Nothing here reads a value into an output: the
// functions compare values and emit the PATH where they differ. The one
// data-dependent part of a path is an object key (a label or annotation key, a
// map key in a body); array positions are indexes, and a path is cut at
// auditMaxPathLen bytes. For the core secrets GVR the trigger paths are cut to
// their first segment, so no Secret data key name is recorded either.
//
// BOUNDS (fixed, documented, never env knobs):
//
//	auditMaxTriggerPaths  distinct (trigger GVR, path) pairs a cell carries
//	                      between two accepted Puts, and per event mask;
//	auditMaxEdges         distinct avoided edges a cell carries between Puts;
//	auditMaxPathDepth     path segments kept (a deeper difference is reported
//	                      at its depth-8 ancestor);
//	auditMaxPathLen       bytes of one path.
//
// A bound that cuts anything sets detail_truncated on the line, so a short
// list can never read as a complete one.
package cache

import (
	"bytes"
	"encoding/json"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	auditMaxTriggerPaths = 16
	auditMaxEdges        = 8
	auditMaxPathDepth    = 8
	auditMaxPathLen      = 256
)

// FirstDiffPath results that are not a path.
const (
	FirstDiffUnparseable = "(unparseable)"
	FirstDiffJSONEqual   = "(json_equal)"
)

// FirstDiffPath returns the path of the first difference between two JSON
// documents, in sorted-key order for objects and index order for arrays:
//
//	$.status.conditions[2].type
//
// A key present on one side only, an array longer on one side (the first extra
// index), a type change or an unequal scalar each end the walk at their own
// path. It returns FirstDiffUnparseable when either side is not JSON and
// FirstDiffJSONEqual when the bytes differ but the documents do not
// (whitespace; number spelling is NOT folded: 1 and 1.0 differ). It never
// returns a value.
func FirstDiffPath(a, b []byte) string {
	av, ok := decodeJSONNumber(a)
	if !ok {
		return FirstDiffUnparseable
	}
	bv, ok := decodeJSONNumber(b)
	if !ok {
		return FirstDiffUnparseable
	}
	if p, found := firstDiff("$", av, bv); found {
		return clipPath(p)
	}
	return FirstDiffJSONEqual
}

func decodeJSONNumber(b []byte) (interface{}, bool) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	if dec.More() {
		return nil, false
	}
	return v, true
}

func firstDiff(p string, a, b interface{}) (string, bool) {
	switch av := a.(type) {
	case map[string]interface{}:
		bv, ok := b.(map[string]interface{})
		if !ok {
			return p, true
		}
		for _, k := range sortedUnionKeys(av, bv) {
			x, inA := av[k]
			y, inB := bv[k]
			if inA != inB {
				return pathKey(p, k), true
			}
			if q, found := firstDiff(pathKey(p, k), x, y); found {
				return q, true
			}
		}
		return "", false
	case []interface{}:
		bv, ok := b.([]interface{})
		if !ok {
			return p, true
		}
		n := len(av)
		if len(bv) < n {
			n = len(bv)
		}
		for i := 0; i < n; i++ {
			if q, found := firstDiff(p+"["+strconv.Itoa(i)+"]", av[i], bv[i]); found {
				return q, true
			}
		}
		if len(av) != len(bv) {
			return p + "[" + strconv.Itoa(n) + "]", true
		}
		return "", false
	default:
		if reflect.TypeOf(a) != reflect.TypeOf(b) || a != b {
			return p, true
		}
		return "", false
	}
}

func sortedUnionKeys(a, b map[string]interface{}) []string {
	keys := make([]string, 0, len(a)+len(b))
	for k := range a {
		keys = append(keys, k)
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

// pathKey appends an object key: ".key", or ["key"] (JSON-quoted) when the key
// has a character that would make the path ambiguous.
func pathKey(p, k string) string {
	if k != "" && !strings.ContainsAny(k, ".[]\"") && isPrintable(k) {
		return p + "." + k
	}
	q, _ := json.Marshal(k)
	return p + "[" + string(q) + "]"
}

func isPrintable(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f || r == utf8.RuneError {
			return false
		}
	}
	return true
}

func clipPath(p string) string {
	if len(p) <= auditMaxPathLen {
		return p
	}
	p = p[:auditMaxPathLen]
	for !utf8.ValidString(p) {
		p = p[:len(p)-1]
	}
	return p + "…"
}

// changedPaths is a bounded set of distinct paths.
type changedPaths struct {
	paths     []string
	truncated bool
}

// add records p; false once the bound is hit (the walk stops).
func (c *changedPaths) add(p string) bool {
	p = clipPath(p)
	for _, q := range c.paths {
		if q == p {
			return true
		}
	}
	if len(c.paths) >= auditMaxTriggerPaths {
		c.truncated = true
		return false
	}
	c.paths = append(c.paths, p)
	return true
}

func (c *changedPaths) merge(o changedPaths) {
	if o.truncated {
		c.truncated = true
	}
	for _, p := range o.paths {
		if !c.add(p) {
			return
		}
	}
}

// diffObjectPaths returns the field paths at which two decoded objects differ,
// as a bounded set. Arrays are descended with their index collapsed to [] (so
// a rewritten list is one path, not one per element); paths deeper than
// maxDepth segments are reported at their ancestor. Values are compared, never
// recorded.
func diffObjectPaths(old, cur map[string]interface{}, maxDepth int) changedPaths {
	var out changedPaths
	diffWalk("$", 0, maxDepth, old, cur, &out)
	return out
}

func diffWalk(p string, depth, maxDepth int, a, b interface{}, out *changedPaths) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	if depth >= maxDepth {
		return out.add(p)
	}
	switch av := a.(type) {
	case map[string]interface{}:
		bv, ok := b.(map[string]interface{})
		if !ok {
			return out.add(p)
		}
		for _, k := range sortedUnionKeys(av, bv) {
			x, inA := av[k]
			y, inB := bv[k]
			if inA != inB {
				if !out.add(pathKey(p, k)) {
					return false
				}
				continue
			}
			if !diffWalk(pathKey(p, k), depth+1, maxDepth, x, y, out) {
				return false
			}
		}
		return true
	case []interface{}:
		bv, ok := b.([]interface{})
		if !ok || len(av) != len(bv) {
			return out.add(p)
		}
		for i := range av {
			if !diffWalk(p+"[]", depth+1, maxDepth, av[i], bv[i], out) {
				return false
			}
		}
		return true
	default:
		return out.add(p)
	}
}

// isCoreSecretsGVR: the one GVR whose object keys (data.<name>) are themselves
// sensitive, so its trigger paths are cut to the first segment.
func isCoreSecretsGVR(gvr schema.GroupVersionResource) bool {
	return gvr.Group == "" && gvr.Resource == "secrets"
}

func triggerPathDepth(gvr schema.GroupVersionResource) int {
	if isCoreSecretsGVR(gvr) {
		return 1
	}
	return auditMaxPathDepth
}

// --- per-cell detail ------------------------------------------------------------

type auditEdge struct {
	gvr schema.GroupVersionResource
	ns  string
}

type auditTrigger struct {
	gvr   schema.GroupVersionResource
	paths []string
}

// narrowAuditDetail is what a cell has collected from its avoided marks since
// its last accepted Put. Bounded by the constants above; owned by the cell
// (mutated under narrowAuditCell.mu) until take moves it onto the snapshot.
type narrowAuditDetail struct {
	class     string
	edges     []auditEdge
	triggers  []auditTrigger
	npaths    int
	truncated bool
}

// narrowAuditNote is what ONE avoided mark contributes (built by
// onObjectEventMasked). paths is shared read-only with the event's mask.
type narrowAuditNote struct {
	class string
	gvr   schema.GroupVersionResource
	edges [2]auditEdge
	nedge int
	paths changedPaths
}

func (d *narrowAuditDetail) addNote(n *narrowAuditNote) {
	if n.class != "" && d.class == "" {
		d.class = n.class
	}
	for i := 0; i < n.nedge; i++ {
		d.addEdge(n.edges[i])
	}
	if n.paths.truncated {
		d.truncated = true
	}
	d.addPaths(n.gvr, n.paths.paths)
}

func (d *narrowAuditDetail) addEdge(e auditEdge) {
	for _, x := range d.edges {
		if x == e {
			return
		}
	}
	if len(d.edges) >= auditMaxEdges {
		d.truncated = true
		return
	}
	d.edges = append(d.edges, e)
}

func (d *narrowAuditDetail) addPaths(gvr schema.GroupVersionResource, paths []string) {
	idx := -1
	for i := range d.triggers {
		if d.triggers[i].gvr == gvr {
			idx = i
			break
		}
	}
	if idx < 0 {
		// The trigger GVR is a fact even when the event carried no path (an
		// identical resync): keep it, within the same bound.
		if len(d.triggers) >= auditMaxTriggerPaths {
			d.truncated = true
			return
		}
		d.triggers = append(d.triggers, auditTrigger{gvr: gvr})
		idx = len(d.triggers) - 1
	}
	for _, p := range paths {
		if containsString(d.triggers[idx].paths, p) {
			continue
		}
		if d.npaths >= auditMaxTriggerPaths {
			d.truncated = true
			return
		}
		d.triggers[idx].paths = append(d.triggers[idx].paths, p)
		d.npaths++
	}
}

func (d *narrowAuditDetail) mergeFrom(o *narrowAuditDetail) {
	if o == nil {
		return
	}
	if d.class == "" {
		d.class = o.class
	}
	if o.truncated {
		d.truncated = true
	}
	for _, e := range o.edges {
		d.addEdge(e)
	}
	for _, t := range o.triggers {
		d.addPaths(t.gvr, t.paths)
	}
}

func containsString(s []string, x string) bool {
	for _, y := range s {
		if y == x {
			return true
		}
	}
	return false
}

// --- log shapes -----------------------------------------------------------------

type auditEdgeOut struct {
	GVR       string `json:"gvr"`
	Namespace string `json:"namespace"`
}

type auditTriggerOut struct {
	GVR   string   `json:"gvr"`
	Paths []string `json:"paths"`
}

func (d *narrowAuditDetail) edgesOut() []auditEdgeOut {
	out := make([]auditEdgeOut, 0, len(d.edges))
	for _, e := range d.edges {
		out = append(out, auditEdgeOut{GVR: e.gvr.String(), Namespace: e.ns})
	}
	return out
}

func (d *narrowAuditDetail) triggersOut() []auditTriggerOut {
	out := make([]auditTriggerOut, 0, len(d.triggers))
	for _, t := range d.triggers {
		ps := t.paths
		if ps == nil {
			ps = []string{}
		}
		out = append(out, auditTriggerOut{GVR: t.gvr.String(), Paths: ps})
	}
	return out
}
