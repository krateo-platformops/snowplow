package api

import (
	"slices"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
)

// narrow_rights.go: the record side of cache/marks_by_rights.go. For each list edge
// of the resolve it says whether EVERY call behind it went through the stage's
// userAccessFilter, and what that filter asks about an object.

// rightsStat is what the filter did with the calls of one stage on one list.
type rightsStat struct {
	filtered int
	v        cache.RightsVerdict
}

// verdict is the edge's, for recorded calls.
func (s rightsStat) verdict(recorded int) cache.RightsVerdict {
	if s.filtered == 0 || s.filtered < recorded {
		return cache.RightsKept(cache.RightsUnfiltered)
	}
	return s.v
}

// noteRightsFiltered records that the response of one call went through uaf. A resolve
// that must leave nothing behind has no narrowRun and notes nothing.
func (r *resolveRun) noteRightsFiltered(stage, path string, uaf *templates.UserAccessFilterSpec, rf refilterResult) {
	n := r.narrow
	if n == nil || uaf == nil {
		return
	}
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(path)
	if !ok || name != "" {
		return
	}
	var v cache.RightsVerdict
	switch {
	case !rf.Finished:
		v = cache.RightsKept(cache.RightsFilterCut)
	case !planListQuery(path, true, ns != "").applicable:
		// The filter saw only what this query let through. A selector asks each object
		// for itself, so an object the filter would drop changes nothing. With limit or
		// continue that object still takes a place on the page, and what a query unknown
		// here does is not known.
		v = cache.RightsKept(cache.RightsQuery)
	case !metadataField(uaf.NamespaceFrom, "namespace"),
		rbac.IsNameSpecificVerb(uaf.Verb) && !metadataField(uaf.NameFrom, "name"):
		v = cache.RightsKept(cache.RightsOtherField)
	default:
		v = cache.RightsFiltered(cache.RightsFilter{Verb: uaf.Verb, Group: uaf.Group, Resources: rf.Checked})
	}
	k := narrowEdgeKey{stage: stage, dk: cache.DepKey{GVR: gvr, Namespace: ns, Name: "*"}}
	n.mu.Lock()
	defer n.mu.Unlock()
	st := n.rights[k]
	if st.filtered > 0 {
		v = st.v.And(v)
	}
	if n.rights == nil {
		n.rights = map[narrowEdgeKey]rightsStat{}
	}
	n.rights[k] = rightsStat{filtered: st.filtered + 1, v: v}
}

// metadataField reports whether a filter expression is .metadata.<field>, the default
// of an empty one (compileNamespaceFrom, compileNameFrom).
func metadataField(expr, field string) bool {
	if expr == "" {
		return true
	}
	path, plain := plainFieldPath(expr)
	return plain && slices.Equal(path, []string{"metadata", field})
}

// A CALL THAT FAILED (cache.RightsPart.Failed). A stored answer can hold the text of a
// failed call. The question is what could change that text:
//
//   - a refusal by snowplow's own check of the rights: only the rights, and they are in the
//     key. Nothing to keep;
//   - the 403 of the API server, when snowplow's own check refuses the read, too: the same.
//     When it does not, the reason is one snowplow cannot see: every mark is kept, since
//     nothing else asks again;
//   - the 404 of one object by its name: its creation is an event of the part's dependency
//     on that name, and such a mark is always made;
//   - a type that is not installed: the dependency on what would install it;
//   - everything else (a 500, a limit, a break, an answer that cannot be read, a jq error,
//     a resolve that stopped): it can be over at any time and no event says so. The store
//     refuses such an answer already (cache.DenialOnly); it is kept here all the same, so
//     that this does not lean on that.
//
// A failure that ends the resolve is none of these, whatever its reason: what comes after
// it was not read. So every failure counts against the part unless its site says that it
// is explained.

// explainFailure takes back the last failure of taintNarrow: it is one of those above that
// the key or a dependency covers.
func (r *resolveRun) explainFailure() {
	if r.narrow != nil {
		r.narrow.unexplained.Add(-1)
	}
}

// noteDiscoveryRead is noteCoverage for a read of what is installed: watched only once
// answerDiscovery has answered it from what snowplow watches.
func (r *resolveRun) noteDiscoveryRead() {
	if n := r.narrow; n != nil {
		n.scope.MarkUntrackedButAnswered()
		n.discovery.Add(1)
	}
}

func (r *resolveRun) noteDiscoveryAnswered() {
	if r.narrow != nil {
		r.narrow.discovery.Add(-1)
	}
}

// RightsPart says what holds for the whole part, from this resolve.
func (n *narrowRun) RightsPart() cache.RightsPart {
	return cache.RightsPart{
		Clock:     narrowChainRA(n.run.opts.Items, n.run.opts.SpecFilter).ReadsClock(),
		Failed:    n.unexplained.Load() != 0,
		Unwatched: n.discovery.Load() != 0 || n.typeUnwatched(),
	}
}

// typeUnwatched is NarrowRegistryMissing without the types that are not installed: the part
// depends on what would install them (readGaps.installs).
func (n *narrowRun) typeUnwatched() bool {
	rw, reads := cache.Global(), &n.run.reads
	reads.mu.Lock()
	defer reads.mu.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	for gvr := range n.covered {
		if _, installs := reads.installs[gvr]; !installs && !rw.IsRegistered(gvr) {
			return true
		}
	}
	return false
}
