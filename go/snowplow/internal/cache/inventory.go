// inventory.go — Step 3 / Tag 0.30.6 binding: walk every RestAction in
// the cluster and derive the deduped GroupVersionResource set that the
// informer factory must eager-register before the first /call lands.
//
// Per implementation plan §"Tag 0.30.6 — What's implemented" bullet 1:
//   CollectResourceTypesFromRestActions(ctx, dynClient): walks
//   RestActions, extracts spec.api[*].path + kind + apiVersion to
//   derive (Group, Version, Resource) tuples, dedupes, returns sorted
//   list.
//
// We only emit GVRs derived from Kubernetes apiserver-style paths
// (`/api/v1/...` and `/apis/<group>/<version>/<resource>...`). Entries
// with `endpointRef` set are external HTTP calls (e.g. GitHub) and have
// no informer to register. Entries whose path isn't recognisable as an
// apiserver URL are skipped silently — the lazy fallback in watcher.go
// will catch them with the WARN log line.

package cache

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"

	"github.com/krateo-platformops/snowplow/internal/apicall"
)

// restActionGVR is the GroupVersionResource of the RESTAction custom
// resource itself. We hard-code it rather than importing the typed
// package to keep this file free of build-time coupling to apis/templates.
//
// Per feedback_no_special_cases.md: this is NOT a per-resource policy.
// It's the bare anchor needed to discover OTHER GVRs — the inventory is
// a meta-query, not a per-resource gate.
var restActionGVR = schema.GroupVersionResource{
	Group:    "templates.krateo.io",
	Version:  "v1",
	Resource: "restactions",
}

// CollectResourceTypesFromRestActions walks every RestAction in the
// cluster via dynClient, extracts apiserver-style paths from each
// spec.api[*].path, and returns the deduped, sorted GVR set.
//
// The returned slice MAY include restActionGVR itself if the cache=on
// path needs to read RestActions through the informer. The caller is
// responsible for unioning this slice with whatever other GVRs it needs
// (typically RBACResourceTypes for cache=on RBAC evaluation).
//
// Errors from the LIST call are returned to the caller; the watcher
// then decides whether to fall through to lazy registration or fail
// startup hard. Per the plan, the caller treats LIST errors as soft
// (log + continue with empty inventory; lazy fallback catches misses).
func CollectResourceTypesFromRestActions(ctx context.Context, dynClient dynamic.Interface) ([]schema.GroupVersionResource, error) {
	if dynClient == nil {
		return nil, fmt.Errorf("cache.inventory: dynClient must be non-nil")
	}

	// Page through every RestAction cluster-wide. We use the dynamic
	// client directly (not the informer) because the informer for
	// RestActions itself may not be registered yet at startup — this
	// is the bootstrap step.
	var (
		all      = map[schema.GroupVersionResource]struct{}{}
		continueToken string
	)
	for {
		opts := metav1.ListOptions{
			Limit:    listPageLimit,
			Continue: continueToken,
		}
		list, err := dynClient.Resource(restActionGVR).Namespace(metav1.NamespaceAll).List(ctx, opts)
		if err != nil {
			return nil, fmt.Errorf("cache.inventory: list RestActions: %w", err)
		}

		for i := range list.Items {
			ra := &list.Items[i]
			// spec.api is []map[string]any in unstructured form.
			apis, found, err := unstructuredSliceField(ra.Object, "spec", "api")
			if err != nil || !found {
				continue
			}
			for _, entry := range apis {
				m, ok := entry.(map[string]any)
				if !ok {
					continue
				}
				// Skip external-endpoint entries — those have no
				// apiserver-side GVR to register.
				if _, hasEndpointRef := m["endpointRef"]; hasEndpointRef {
					continue
				}
				pathRaw, _ := m["path"].(string)
				if pathRaw == "" {
					continue
				}
				gvr, ok := ParseAPIServerPathToGVR(pathRaw)
				if !ok {
					continue
				}
				all[gvr] = struct{}{}
			}
		}

		continueToken = list.GetContinue()
		if continueToken == "" {
			break
		}
	}

	out := make([]schema.GroupVersionResource, 0, len(all))
	for gvr := range all {
		out = append(out, gvr)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Group != out[j].Group {
			return out[i].Group < out[j].Group
		}
		if out[i].Version != out[j].Version {
			return out[i].Version < out[j].Version
		}
		return out[i].Resource < out[j].Resource
	})

	slog.Info("cache.inventory.collected",
		slog.String("subsystem", "cache"),
		slog.Int("resource_types", len(out)),
	)

	return out, nil
}

// ParseAPIServerPathToGVR extracts (Group, Version, Resource) from a
// Kubernetes apiserver URL path. Supports both shapes:
//
//   /api/v1/...                     -> core group   ({"", "v1", <resource>})
//   /apis/<group>/<version>/...     -> named group  ({<group>, <version>, <resource>})
//
// Returns ok=false for anything else (external endpoints, JQ-templated
// fragments that still carry `${...}` etc.).
//
// The function strips any query string and JQ expression suffix before
// parsing. A path like
//
//   ${ "/api/v1/namespaces/" + (.) + "/pods" }
//
// will NOT be parsed because the leading `${` breaks the prefix match;
// the lazy fallback in watcher.go is expected to catch these at
// dispatch time. This is deliberate: the inventory walker is a
// "best-effort eager" — we don't try to evaluate JQ at startup.
//
// 0.30.92 widening: exported so the resolver's inner-call path
// (internal/resolvers/restactions/api/resolve.go) can derive the GVR
// from the JQ-evaluated apiserver path and call EnsureResourceType
// BEFORE the httpcall.Do dispatch — closing the gap that left
// downstream GVRs (e.g. compositions) without an informer at 0.30.91.
func ParseAPIServerPathToGVR(path string) (schema.GroupVersionResource, bool) {
	// Strip query string.
	path, _, _ = apicall.SplitURI(path) // fragment too, as the apiserver receives it (#1073 F1)
	// Strip trailing slash.
	path = strings.TrimRight(path, "/")

	// Reject paths with unresolved JQ template fragments.
	if strings.Contains(path, "${") {
		return schema.GroupVersionResource{}, false
	}

	switch {
	case strings.HasPrefix(path, "/api/"):
		// /api/<version>/<resource>[/...]
		rest := strings.TrimPrefix(path, "/api/")
		parts := strings.Split(rest, "/")
		if len(parts) < 2 {
			return schema.GroupVersionResource{}, false
		}
		version := parts[0]
		// Namespaced form: /api/v1/namespaces/<ns>/<resource>[/...]
		if parts[1] == "namespaces" && len(parts) >= 4 {
			return schema.GroupVersionResource{
				Group:    "",
				Version:  version,
				Resource: parts[3],
			}, true
		}
		// Cluster-scoped form: /api/v1/<resource>[/...]
		return schema.GroupVersionResource{
			Group:    "",
			Version:  version,
			Resource: parts[1],
		}, true

	case strings.HasPrefix(path, "/apis/"):
		// /apis/<group>/<version>/<resource>[/...]
		// or:  /apis/<group>/<version>/namespaces/<ns>/<resource>[/...]
		rest := strings.TrimPrefix(path, "/apis/")
		parts := strings.Split(rest, "/")
		if len(parts) < 3 {
			return schema.GroupVersionResource{}, false
		}
		group := parts[0]
		version := parts[1]
		if parts[2] == "namespaces" && len(parts) >= 5 {
			return schema.GroupVersionResource{
				Group:    group,
				Version:  version,
				Resource: parts[4],
			}, true
		}
		return schema.GroupVersionResource{
			Group:    group,
			Version:  version,
			Resource: parts[2],
		}, true
	}

	return schema.GroupVersionResource{}, false
}

// ParseAPIServerPathToDep extracts (gvr, namespace, name) from a fully-
// resolved apiserver path. Returns name="" when the path is a LIST form
// (caller must use cache.Deps().RecordList). Returns ok=false for
// non-apiserver paths, unresolved JQ fragments, or malformed shapes.
//
// Path shapes recognised (after query-string + trailing-slash stripping):
//
//	/api/v1/<resource>                              -> {core/v1, ns="",  name=""}
//	/api/v1/<resource>/<name>                       -> {core/v1, ns="",  name=<name>}
//	/api/v1/namespaces/<ns>/<resource>              -> {core/v1, ns=<ns>,name=""}
//	/api/v1/namespaces/<ns>/<resource>/<name>       -> {core/v1, ns=<ns>,name=<name>}
//	/apis/<g>/<v>/<resource>                        -> {g/v,     ns="",  name=""}
//	/apis/<g>/<v>/<resource>/<name>                 -> {g/v,     ns="",  name=<name>}
//	/apis/<g>/<v>/namespaces/<ns>/<resource>        -> {g/v,     ns=<ns>,name=""}
//	/apis/<g>/<v>/namespaces/<ns>/<resource>/<name> -> {g/v,     ns=<ns>,name=<name>}
//
// Subresource suffixes (e.g. ".../status", ".../scale") are accepted
// and recorded against the parent resource — subresource changes are
// indistinguishable from parent-object UPDATEs from a dep-tracking
// standpoint, and over-recording on the parent GVR is the conservative
// safe direction (extra dep, not missing dep).
//
// Per plan §0.30.94 "Concrete file:line changes — internal/cache/inventory.go".
// Sibling of ParseAPIServerPathToGVR; shares the ${...}-rejection +
// trailing-slash logic.
func ParseAPIServerPathToDep(path string) (gvr schema.GroupVersionResource, namespace, name string, ok bool) {
	// The single definition lives in internal/apicall, so the jqinterest
	// analysis (#603) reads the same shape the resolver serves (#683).
	return apicall.ParsePath(path)
}

// ParseAPIServerDiscoveryPath recognises a BARE group-discovery
// apiserver path and returns its GroupVersion in the canonical
// "<group>/<version>" (or bare "<version>" for the core group) form
// that discovery.ServerResourcesForGroupVersion consumes.
//
// It is the discovery-shape sibling of ParseAPIServerPathToDep (shares
// its ${...}-rejection + trailing-slash strip) and is the load-bearing
// shape predicate for the discovery dispatch branch (dispatchViaDiscovery,
// resolvers/restactions/api). It returns true ONLY for the two bare
// group-discovery shapes:
//
//   - /apis/<group>/<version>   — exactly 2 segments after "/apis/"
//   - /api/<version>            — exactly 1 segment after "/api/" (core group)
//
// It returns FALSE for EVERY resource path — anything with a resource
// segment (≥3 segments after "/apis/", ≥2 after "/api/"), namespaced or
// cluster-scoped, GET-by-name or LIST. This is the code-enforced RBAC
// boundary: the discovery branch SA-serves the discovery SHAPE only;
// SA-serving a resource path would be a cross-user leak, so a resource
// path MUST never be classified here as discovery (it keeps its existing
// per-user-token dispatch branch unchanged). It also returns FALSE for
// non-apiserver paths (external URLs, unresolved ${...}), the bare
// "/apis" / "/api" roots (a multi-group discovery index, not a single
// GroupVersion), and any malformed shape.
//
// No special-cases (feedback_no_special_cases.md): the predicate is keyed
// purely on path SHAPE — segment count under the apiserver prefix — never
// on a literal group/version/resource value.
func ParseAPIServerDiscoveryPath(path string) (groupVersion string, ok bool) {
	// Strip query string.
	path, _, _ = apicall.SplitURI(path) // fragment too, as the apiserver receives it (#1073 F1)
	// Strip trailing slash.
	path = strings.TrimRight(path, "/")

	// Reject paths with unresolved JQ template fragments.
	if strings.Contains(path, "${") {
		return "", false
	}

	switch {
	case strings.HasPrefix(path, "/apis/"):
		// Bare group discovery: /apis/<group>/<version> — EXACTLY two
		// segments. parts==1 is the bare /apis/<group> (a group's
		// version list, not a single GroupVersion) → reject. parts>=3
		// carries a resource segment → reject (RBAC boundary).
		rest := strings.TrimPrefix(path, "/apis/")
		if rest == "" {
			return "", false
		}
		parts := strings.Split(rest, "/")
		if len(parts) != 2 {
			return "", false
		}
		group := parts[0]
		version := parts[1]
		if group == "" || version == "" {
			return "", false
		}
		return group + "/" + version, true

	case strings.HasPrefix(path, "/api/"):
		// Core-group discovery: /api/<version> — EXACTLY one segment.
		// parts>=2 carries a resource segment → reject (RBAC boundary).
		// The core-group GroupVersion is the bare version ("v1").
		rest := strings.TrimPrefix(path, "/api/")
		if rest == "" {
			return "", false
		}
		parts := strings.Split(rest, "/")
		if len(parts) != 1 {
			return "", false
		}
		version := parts[0]
		if version == "" {
			return "", false
		}
		return version, true
	}

	return "", false
}

// ParseAPIServerDiscoveryRoot returns ok=true for EXACTLY the two bare
// discovery ROOTS the apiserver serves as multi-group indexes:
//   - "/api"  → the core-group *metav1.APIVersions index
//   - "/apis" → the *metav1.APIGroupList index
//
// (#74 Class 1) These are the discovery shape ParseAPIServerDiscoveryPath
// deliberately rejects (a multi-group index, not a single GroupVersion). A
// seed/discovery api-step with a BARE `/api` (or `/apis`) path needs the SAME
// CA-bearing SA transport the #18/#19 group-discovery dispatch uses — without
// it the bare-root call falls to the external plumbing branch whose token-auth
// TLS drops the cluster CA → x509 unknown-authority. This sibling lets
// dispatchViaDiscovery serve the roots via the discovery client's
// RESTClient().AbsPath(root) (raw apiserver wire bytes — no JQ-contract change).
//
// RBAC posture identical to #19: `/api` and `/apis` are anonymous-readable via
// the system:discovery ClusterRole and carry NO tenant data, so SA-serving them
// leaks nothing. The predicate matches ONLY the two exact roots (any extra
// segment → a GroupVersion/resource path → not a root), so the resource-path
// RBAC boundary the #19 doc relies on is untouched. No special-case
// (feedback_no_special_cases): keyed on the structural "bare discovery root"
// shape, never a literal resource/group value.
func ParseAPIServerDiscoveryRoot(path string) (root string, ok bool) {
	// Strip query string + trailing slash (so "/api/" and "/apis/?x=1" match).
	path, _, _ = apicall.SplitURI(path) // fragment too, as the apiserver receives it (#1073 F1)
	path = strings.TrimRight(path, "/")

	// Reject unresolved JQ template fragments.
	if strings.Contains(path, "${") {
		return "", false
	}

	switch path {
	case "/api", "/apis":
		return path, true
	}
	return "", false
}

// ParseAPIServerDiscoveryGroup returns the group of a path that is EXACTLY
// /apis/<group>, the document that lists a group's versions (#1896). A query is
// ignored, as the apiserver ignores it for this document. A trailing slash is not: the
// apiserver authorizes the path as it is written, and RBAC may allow one form alone.
func ParseAPIServerDiscoveryGroup(path string) (group string, ok bool) {
	path, _, _ = apicall.SplitURI(path)
	group, ok = strings.CutPrefix(path, "/apis/")
	if !ok || len(validation.IsDNS1123Subdomain(group)) > 0 {
		return "", false
	}
	return group, true
}

// ParseAPIServerSchemaPath returns the group and version of a path that is EXACTLY
// /openapi/v3/apis/<group>/<version>, the document with the schemas of a group's types. A
// path with a query is another request (?hash=), and the apiserver authorizes the path as it
// is written.
func ParseAPIServerSchemaPath(path string) (gv schema.GroupVersion, ok bool) {
	path, _, hasQuery := apicall.SplitURI(path)
	rest, ok := strings.CutPrefix(path, schemaDocumentRoot)
	group, version, two := strings.Cut(rest, "/")
	if !ok || hasQuery || !two || len(validation.IsDNS1123Subdomain(group)) > 0 || len(validation.IsDNS1123Label(version)) > 0 {
		return schema.GroupVersion{}, false
	}
	return schema.GroupVersion{Group: group, Version: version}, true
}

// unstructuredSliceField pulls obj[fields...] as []any. Returns
// (nil, false, nil) when the path is missing or the leaf is not a
// slice. An error is returned only when an intermediate node has the
// wrong type — that's a malformed RestAction and the caller logs it.
func unstructuredSliceField(obj map[string]any, fields ...string) ([]any, bool, error) {
	cur := any(obj)
	for i, f := range fields[:len(fields)-1] {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false, fmt.Errorf("cache.inventory: %q is not an object", strings.Join(fields[:i], "."))
		}
		v, found := m[f]
		if !found {
			return nil, false, nil
		}
		cur = v
	}
	last := fields[len(fields)-1]
	m, ok := cur.(map[string]any)
	if !ok {
		return nil, false, nil
	}
	v, found := m[last]
	if !found {
		return nil, false, nil
	}
	s, ok := v.([]any)
	if !ok {
		return nil, false, nil
	}
	return s, true, nil
}
