// deps_list_interest_audit_detail.go — #603 audit detail: what a
// deps.list_narrow.would_change line needs so that EVERY case can be
// classified from stored data (class, cell, avoided edge, trigger, first
// differing path of the body).
//
// PATHS ONLY, NEVER VALUES, AND NEVER DATA-DERIVED KEYS.
//
// Nothing here reads a value into an output: the functions compare values and
// emit the PATH where they differ. A path segment that is an object key is
// emitted ONLY if it is a property name DECLARED in a schema snowplow already
// holds for that object (pathSchema, below). Every other key, which includes
// every key of a free-form or map-typed field (labels, annotations, data, a
// status map keyed by user, ...) becomes the placeholder "[*]". Array
// positions are "[]". So a path says WHERE in the structure two documents
// differ, never WHICH data-chosen key differs.
//
// Where the schema comes from (no list of field names anywhere):
//
//   - Watched objects (trigger paths): a custom resource uses its CRD's
//     structural schema (registered by the CRD lifecycle bridge,
//     crd_discovery_side_effect.go, per served version). apiVersion, kind and
//     metadata are always declared, derived by reflection from the typed
//     metav1.TypeMeta / metav1.ObjectMeta (so labels, annotations and the
//     like are map-typed: "[*]"). A built-in kind has no schema in snowplow
//     (no OpenAPI document is held for built-ins): only those fixed fields are
//     declared and everything else is "[*]". A CRD not (yet) seen is the same.
//   - Cell bodies (first_diff_path): a widget body uses its widget CRD's
//     schema the same way (the dispatched CR's GVR on the entry's Inputs). A
//     RESTAction or apistage body has no schema, so every key is "[*]" and only
//     the structure (depth, object or array) is kept.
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
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	auditMaxTriggerPaths = 16
	auditMaxEdges        = 8
	auditMaxPathDepth    = 8
	auditMaxPathLen      = 256
	// pathSchemaMaxDepth bounds the compiled schema tree (a deeper node is
	// unknown: its keys read "[*]").
	pathSchemaMaxDepth = 16
	// pathKeyPlaceholder replaces every object key a schema does not declare.
	pathKeyPlaceholder = "[*]"
)

// FirstDiffPath results that are not a path.
const (
	FirstDiffUnparseable = "(unparseable)"
	FirstDiffJSONEqual   = "(json_equal)"
)

// --- the schema of declared names -----------------------------------------------

// pathSchema is a names-only projection of a structural schema: the property
// names a schema DECLARES, the value schema of additionalProperties, and the
// item schema. A nil *pathSchema is "unknown": every key under it is
// undeclared. It holds no value and no default.
type pathSchema struct {
	props map[string]*pathSchema
	addl  *pathSchema
	items *pathSchema
}

// key returns the path segment for object key k under s and the schema of its
// value: ".k" when s declares k, "[*]" otherwise.
func (s *pathSchema) key(k string) (string, *pathSchema) {
	if s == nil {
		return pathKeyPlaceholder, nil
	}
	if c, ok := s.props[k]; ok {
		return "." + k, c
	}
	return pathKeyPlaceholder, s.addl
}

func (s *pathSchema) elem() *pathSchema {
	if s == nil {
		return nil
	}
	return s.items
}

// compilePathSchema projects a CRD openAPIV3Schema (decoded JSON) onto a
// pathSchema. Composition keywords (allOf, oneOf, anyOf) are not followed: a
// structural schema has its properties at the node itself, and what is not
// declared there reads "[*]".
func compilePathSchema(m map[string]interface{}, depth int) *pathSchema {
	if m == nil || depth > pathSchemaMaxDepth {
		return nil
	}
	out := &pathSchema{}
	if props, ok := m["properties"].(map[string]interface{}); ok {
		out.props = make(map[string]*pathSchema, len(props))
		for name, v := range props {
			child, _ := v.(map[string]interface{})
			out.props[name] = compilePathSchema(child, depth+1)
		}
	}
	if a, ok := m["additionalProperties"].(map[string]interface{}); ok {
		out.addl = compilePathSchema(a, depth+1)
	}
	if it, ok := m["items"].(map[string]interface{}); ok {
		out.items = compilePathSchema(it, depth+1)
	}
	return out
}

// reflectPathSchema derives a pathSchema from a typed Go object by its json
// tags: a struct declares its tagged fields, a map has no declared key (its
// value type is the addl schema), a slice has items.
func reflectPathSchema(t reflect.Type, depth int) *pathSchema {
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if depth > pathSchemaMaxDepth {
		return nil
	}
	switch t.Kind() {
	case reflect.Struct:
		out := &pathSchema{props: map[string]*pathSchema{}}
		reflectStructProps(t, out.props, depth)
		return out
	case reflect.Map:
		return &pathSchema{addl: reflectPathSchema(t.Elem(), depth+1)}
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return nil
		}
		return &pathSchema{items: reflectPathSchema(t.Elem(), depth+1)}
	}
	return nil
}

func reflectStructProps(t reflect.Type, into map[string]*pathSchema, depth int) {
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		if name == "" && f.Anonymous && (strings.Contains(opts, "inline") || tag == "") {
			ft := f.Type
			for ft.Kind() == reflect.Ptr {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				reflectStructProps(ft, into, depth)
			}
			continue
		}
		if name == "" || !f.IsExported() {
			continue
		}
		into[name] = reflectPathSchema(f.Type, depth+1)
	}
}

var (
	baseRootOnce   sync.Once
	baseRootSchema *pathSchema
)

// baseObjectSchema is what every Kubernetes object declares: apiVersion, kind
// (metav1.TypeMeta) and metadata (metav1.ObjectMeta), by reflection.
func baseObjectSchema() *pathSchema {
	baseRootOnce.Do(func() {
		root := &pathSchema{props: map[string]*pathSchema{}}
		reflectStructProps(reflect.TypeOf(metav1.TypeMeta{}), root.props, 0)
		root.props["metadata"] = reflectPathSchema(reflect.TypeOf(metav1.ObjectMeta{}), 1)
		baseRootSchema = root
	})
	return baseRootSchema
}

// crdSchemaRegistry maps a served GVR to its compiled root schema (base fields
// + the CRD's declared properties). Readers are lock-free: they Load an
// immutable snapshot map. Writers (the CRD lifecycle bridge) serialise on mu,
// copy the snapshot, change it and publish it in one atomic store, so a reader
// sees either the whole old set of a CRD's versions or the whole new one.
// Bounded by the number of served CRD versions.
type crdSchemaRegistry struct {
	mu   sync.Mutex
	snap atomic.Pointer[map[schema.GroupVersionResource]*pathSchema]
}

var crdPathSchemas crdSchemaRegistry

// Load returns the schema registered for gvr.
func (r *crdSchemaRegistry) Load(gvr schema.GroupVersionResource) (interface{}, bool) {
	m := r.snap.Load()
	if m == nil {
		return nil, false
	}
	v, ok := (*m)[gvr]
	return v, ok
}

// Delete drops one GVR.
func (r *crdSchemaRegistry) Delete(gvr schema.GroupVersionResource) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.replace(nil, func(k schema.GroupVersionResource) bool { return k == gvr })
}

// replace publishes a copy of the snapshot without every entry drop selects,
// plus add, in one atomic store. The caller holds mu.
func (r *crdSchemaRegistry) replace(add map[schema.GroupVersionResource]*pathSchema, drop func(schema.GroupVersionResource) bool) {
	old := r.snap.Load()
	n := len(add)
	if old != nil {
		n += len(*old)
	}
	next := make(map[schema.GroupVersionResource]*pathSchema, n)
	if old != nil {
		for k, v := range *old {
			if !drop(k) {
				next[k] = v
			}
		}
	}
	for k, v := range add {
		next[k] = v
	}
	r.snap.Store(&next)
}

// registerCRDPathSchemas makes the CRD's registry entries exactly the served
// versions of the decoded CRD: it adds the new ones and removes any version
// the object no longer lists or no longer serves (a CRD update).
func registerCRDPathSchemas(crd map[string]interface{}) {
	group, _ := nestedStr(crd, "spec", "group")
	plural, _ := nestedStr(crd, "spec", "names", "plural")
	spec, _ := crd["spec"].(map[string]interface{})
	versions, _ := spec["versions"].([]interface{})
	if group == "" || plural == "" {
		return
	}
	add := map[schema.GroupVersionResource]*pathSchema{}
	for _, v := range versions {
		vm, ok := v.(map[string]interface{})
		if !ok {
			continue
		}
		name, _ := vm["name"].(string)
		if name == "" {
			continue
		}
		if served, has := vm["served"].(bool); has && !served {
			continue
		}
		gvr := schema.GroupVersionResource{Group: group, Version: name, Resource: plural}
		sch, _ := vm["schema"].(map[string]interface{})
		oa, _ := sch["openAPIV3Schema"].(map[string]interface{})
		add[gvr] = mergeRootSchema(compilePathSchema(oa, 0))
	}
	crdPathSchemas.mu.Lock()
	defer crdPathSchemas.mu.Unlock()
	crdPathSchemas.replace(add, func(k schema.GroupVersionResource) bool {
		return k.Group == group && k.Resource == plural
	})
}

// forgetCRDPathSchemas drops every version of a deleted CRD.
func forgetCRDPathSchemas(crd map[string]interface{}) {
	group, _ := nestedStr(crd, "spec", "group")
	plural, _ := nestedStr(crd, "spec", "names", "plural")
	crdPathSchemas.mu.Lock()
	defer crdPathSchemas.mu.Unlock()
	crdPathSchemas.replace(nil, func(k schema.GroupVersionResource) bool {
		return k.Group == group && k.Resource == plural
	})
}

func nestedStr(m map[string]interface{}, path ...string) (string, bool) {
	var cur interface{} = m
	for _, p := range path {
		mm, ok := cur.(map[string]interface{})
		if !ok {
			return "", false
		}
		cur = mm[p]
	}
	s, ok := cur.(string)
	return s, ok
}

// mergeRootSchema is the base object fields plus the CRD's declared
// properties (the CRD does not override apiVersion, kind or metadata).
func mergeRootSchema(crd *pathSchema) *pathSchema {
	base := baseObjectSchema()
	root := &pathSchema{props: make(map[string]*pathSchema, len(base.props))}
	if crd != nil {
		for k, v := range crd.props {
			root.props[k] = v
		}
	}
	for k, v := range base.props {
		root.props[k] = v
	}
	return root
}

// triggerSchemaFor is the schema of a watched object of gvr: its CRD's when
// one is registered, the base object fields otherwise.
func triggerSchemaFor(gvr schema.GroupVersionResource) *pathSchema {
	if v, ok := crdPathSchemas.Load(gvr); ok {
		return v.(*pathSchema)
	}
	return baseObjectSchema()
}

// bodySchemaFor is the schema of a cell body: a widget's CRD schema, nothing
// (every key "[*]") for any other class or an unregistered widget CRD.
func bodySchemaFor(class string, gvr schema.GroupVersionResource) *pathSchema {
	if class != "widgets" {
		return nil
	}
	if v, ok := crdPathSchemas.Load(gvr); ok {
		return v.(*pathSchema)
	}
	return nil
}

// --- first differing path of two bodies -----------------------------------------

// FirstDiffPath returns the path of the first difference between two JSON
// documents, in sorted-key order for objects and index order for arrays:
//
//	$.status.conditions[].type      (declared names; arrays as [])
//	$.status.byUser[*].n            (an undeclared key as [*])
//
// A key present on one side only, an array longer on one side, a type change
// or an unequal scalar each end the walk at their own path. root is the body's
// schema (nil: every key is "[*]"). It returns FirstDiffUnparseable when
// either side is not JSON and FirstDiffJSONEqual when the bytes differ but the
// documents do not (whitespace; number spelling is NOT folded: 1 and 1.0
// differ). It never returns a value or an undeclared key.
func FirstDiffPath(a, b []byte, root *pathSchema) string {
	av, ok := decodeJSONNumber(a)
	if !ok {
		return FirstDiffUnparseable
	}
	bv, ok := decodeJSONNumber(b)
	if !ok {
		return FirstDiffUnparseable
	}
	if p, found := firstDiff("$", root, av, bv); found {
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

func firstDiff(p string, sc *pathSchema, a, b interface{}) (string, bool) {
	switch av := a.(type) {
	case map[string]interface{}:
		bv, ok := b.(map[string]interface{})
		if !ok {
			return p, true
		}
		for _, k := range sortedUnionKeys(av, bv) {
			x, inA := av[k]
			y, inB := bv[k]
			seg, child := sc.key(k)
			if inA != inB {
				return p + seg, true
			}
			if q, found := firstDiff(p+seg, child, x, y); found {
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
			if q, found := firstDiff(p+"[]", sc.elem(), av[i], bv[i]); found {
				return q, true
			}
		}
		if len(av) != len(bv) {
			return p + "[]", true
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
	keys := make([]string, 0, len(a)) // append grows for b: no len(a)+len(b) size sum (CodeQL overflow)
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
// as a bounded set. Object keys the schema does not declare read "[*]", array
// positions "[]"; paths deeper than auditMaxPathDepth segments are reported at
// their ancestor. Values are compared, never recorded.
func diffObjectPaths(old, cur map[string]interface{}, root *pathSchema) changedPaths {
	var out changedPaths
	diffWalk("$", 0, root, old, cur, &out)
	return out
}

func diffWalk(p string, depth int, sc *pathSchema, a, b interface{}, out *changedPaths) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	if depth >= auditMaxPathDepth {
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
			seg, child := sc.key(k)
			if inA != inB {
				if !out.add(p + seg) {
					return false
				}
				continue
			}
			if !diffWalk(p+seg, depth+1, child, x, y, out) {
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
			if !diffWalk(p+"[]", depth+1, sc.elem(), av[i], bv[i], out) {
				return false
			}
		}
		return true
	default:
		return out.add(p)
	}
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
