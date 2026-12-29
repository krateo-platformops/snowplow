// role_rules.go: reads what a write to a Role or ClusterRole allows now and did
// not before, and what it no longer allows. Pure functions with the rules of
// role_binding.go: what cannot be read is "not known", never "nothing changed".
//
// THE DIFFERENCE is between the rules after the write (the API server's answer,
// or the body of a write that was not accepted) and those before it (the copy
// in memory from before the call; none when the write made the role). It
// compares permissions as a set, so the same one from two rules counts once and
// a rule that is only written differently is no change. What a wildcard covers
// is not worked out. The names a permission is limited to are counted, never
// written.
//
// The rules of an aggregated ClusterRole are filled in by the cluster later:
// this is the write, not what aggregation makes of it.
package audit

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	kjson "sigs.k8s.io/json"
)

// maxPermissions is the contract's limit of the single permissions on either
// side: above it the difference is not worked out, and marked (see
// permissionsOf for what else is).
const maxPermissions = yamlbody.MaxEntries

// RoleCopy is a role as the caller held it before the call.
type RoleCopy struct {
	UID, ResourceVersion string
	// Rules nil means that the role has none. A caller that could not read them
	// must pass no copy at all.
	Rules []rbacv1.PolicyRule
}

// RoleRequest is one write to a role and what came of it. The fields are those
// of RoleBindingRequest.
type RoleRequest struct {
	Resource            string // roles or clusterroles
	Method, ContentType string
	Body                []byte
	Code                int
	Answer              []byte
	Before              *RoleCopy
}

// RoleWrite is what a RoleRequest changed. Known false says nothing else.
type RoleWrite struct {
	Known bool
	// Added and Removed are permissions: "<verb> <group>/<resource>" or
	// "<verb> url:<path>", with " (N named)" when limited to N objects.
	Added, Removed []string
	// NamesChanged: a permission limited to named objects on both sides is
	// limited to others now.
	NamesChanged bool
	Source       BindingSource // of the rules after the write; a delete's: of the role

	// namesKey is the same for two writes only when the names behind their "(N named)"
	// and NamesChanged are. It is for comparing in memory: never on a record or in a log.
	namesKey func() string
}

// IsRole reports whether group and resource name the Roles or the ClusterRoles.
func IsRole(group, resource string) bool {
	return group == rbacv1.GroupName && roleKind(resource) != ""
}

func roleKind(resource string) string {
	switch resource {
	case "roles":
		return "Role"
	case "clusterroles":
		return "ClusterRole"
	}
	return ""
}

type roleBody struct {
	objectHead
	Rules []rbacv1.PolicyRule `json:"rules"`
}

// ReadRoleWrite reads what one write to a role changed.
func ReadRoleWrite(r RoleRequest) RoleWrite {
	kind := roleKind(r.Resource)
	accepted := r.Code >= 200 && r.Code < 300
	switch {
	case kind == "":
		return RoleWrite{}
	case r.Method == http.MethodDelete:
		return deletedRole(r, kind, accepted)
	case r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodPatch:
		return RoleWrite{}
	case !accepted:
		after, ok := requestedRules(r, kind)
		switch {
		case !ok:
			return RoleWrite{}
		case r.Method == http.MethodPost:
			return difference(nil, after, BindingFromRequest)
		case r.Before == nil: // there may be none, or it was not read
			return RoleWrite{}
		}
		return difference(r.Before.Rules, after, BindingFromRequest)
	}
	after, ok := decodeObject[roleBody](r.Answer)
	if !ok || !after.isWhole(kind) {
		return RoleWrite{}
	}
	if r.Method == http.MethodPost || r.Code == http.StatusCreated {
		return difference(nil, after.Rules, BindingFromAnswer)
	}
	if r.Before == nil {
		return RoleWrite{}
	}
	copied := objectVersion{r.Before.UID, r.Before.ResourceVersion}
	if same, _ := replaced(r.Method, r.ContentType, r.Body, copied, after.Metadata); !same {
		return RoleWrite{}
	}
	return difference(r.Before.Rules, after.Rules, BindingFromAnswer)
}

// deletedRole: everything the role allowed, by the rules of deletedBinding.
func deletedRole(r RoleRequest, kind string, accepted bool) RoleWrite {
	if accepted {
		if b, ok := decodeObject[roleBody](r.Answer); ok && b.isWhole(kind) {
			return difference(b.Rules, nil, BindingFromAnswer)
		}
		if uid := deletedUID(r.Answer); r.Before == nil || uid == "" || uid != r.Before.UID {
			return RoleWrite{}
		}
	}
	if r.Before == nil || r.Code == http.StatusNotFound {
		return RoleWrite{}
	}
	return difference(r.Before.Rules, nil, BindingFromCopy)
}

// requestedRules are the rules in the body of a write that was not accepted: of
// a patch only when it holds the whole list (it is replaced as a whole).
func requestedRules(r RoleRequest, kind string) ([]rbacv1.PolicyRule, bool) {
	body, ok := requestJSON(r.Method, r.ContentType, r.Body)
	if !ok {
		return nil, false
	}
	b, ok := decodeObject[roleBody](body)
	if !ok || !b.fits(kind) {
		return nil, false
	}
	if r.Method == http.MethodPatch {
		var keys map[string]any
		if kjson.UnmarshalCaseSensitivePreserveInts(body, &keys) != nil || hasDirective(keys, "rules") {
			return nil, false
		}
		if _, stated := keys["rules"]; !stated {
			return nil, false
		}
	}
	return b.Rules, true
}

func difference(before, after []rbacv1.PolicyRule, from BindingSource) RoleWrite {
	ids := map[string]int{}
	was, ok := permissionsOf(before, ids)
	is, ok2 := permissionsOf(after, ids)
	if !ok || !ok2 {
		return RoleWrite{}
	}
	wasText, isText := was.entries(), is.entries()
	return RoleWrite{Known: true, Added: without(isText, wasText), Removed: without(wasText, isText), NamesChanged: namesChanged(was, is), Source: from,
		namesKey: func() string { return namesKeyOf(was, is, ids) }}
}

// namesChanged compares two sets of names once, however many permissions share
// them.
func namesChanged(was, is permissions) bool {
	equal := map[[2]*nameSet]bool{}
	for p, names := range is.named {
		old := was.named[p]
		pair := [2]*nameSet{old, names}
		if old == nil || equal[pair] {
			continue
		}
		if !slices.Equal(*old, *names) {
			return true
		}
		equal[pair] = true
	}
	return false
}

// namesKeyOf are the hashes, sorted, of every permission that is not limited to the
// same names on both sides, each with its side and its names. A set of names is read
// once, however many permissions share it.
func namesKeyOf(was, is permissions, ids map[string]int) string {
	byID := make([]string, len(ids))
	for name, id := range ids {
		byID[id] = name
	}
	sums := map[*nameSet][sha256.Size]byte{}
	sumOf := func(set *nameSet) [sha256.Size]byte {
		if sum, ok := sums[set]; ok {
			return sum
		}
		names := make([]string, len(*set))
		for i, id := range *set {
			names[i] = byID[id]
		}
		slices.Sort(names) // the ids are in the order this write names them
		h := sha256.New()
		for _, name := range names {
			_, _ = fmt.Fprintf(h, "%d %s ", len(name), name)
		}
		sum := [sha256.Size]byte(h.Sum(nil))
		sums[set] = sum
		return sum
	}
	var keys []string
	add := func(side string, all, other permissions) {
		for p, names := range all.named {
			sum := sumOf(names)
			if same := other.named[p]; same != nil && sumOf(same) == sum {
				continue
			}
			key := sha256.Sum256(fmt.Appendf(nil, "%s %q %q %q %t %x", side, p.verb, p.group, p.resource, p.url, sum))
			keys = append(keys, string(key[:]))
		}
	}
	add("was", was, is)
	add("is", is, was)
	slices.Sort(keys)
	return strings.Join(keys, "")
}

// without is all that is not in other, sorted, never nil.
func without(all, other map[string]bool) []string {
	left := []string{}
	for p := range all {
		if !other[p] {
			left = append(left, p)
		}
	}
	slices.Sort(left)
	return left
}

// permission is one entry of a role, in the rule's own strings. With url the
// resource is a path, and there is no group.
type permission struct {
	verb, group, resource string
	url                   bool
}

// nameSet is a sorted set of names, each as its number in the ids both sides of a
// difference share.
type nameSet []int

// permissions are the single permissions of a role: those without a limit, and
// those limited to named objects with the names. One can be both.
type permissions struct {
	free  map[permission]bool
	named map[permission]*nameSet
}

// permissionsOf is false when the rules hold too much to work out.
//
// THE WORK GROWS WITH THE SIZE OF THE RULES, NOT WITH WHAT THEY STAND FOR: verbs
// times resources times names. So nothing is multiplied before
// it is known to fit (fits), a rule's names are one set that all its permissions
// share, and sets are joined, for a permission that several rules limit, only as
// long as that is no more work than reading the rules.
func permissionsOf(rules []rbacv1.PolicyRule, ids map[string]int) (permissions, bool) {
	if !fits(rules) {
		return permissions{}, false
	}
	out := permissions{free: map[permission]bool{}, named: map[permission]*nameSet{}}
	sets := make([]nameSet, len(rules))
	limits := map[permission][]int{} // the rules that limit it, in order
	work := maxPermissions
	for i, r := range rules {
		if len(r.Resources) == 0 {
			r.APIGroups = nil // they allow nothing, and fits counts nothing
		}
		for _, verb := range r.Verbs {
			for _, url := range r.NonResourceURLs {
				out.free[permission{verb: verb, resource: url, url: true}] = true
			}
			for _, group := range r.APIGroups {
				for _, resource := range r.Resources {
					p := permission{verb: verb, group: group, resource: resource}
					if len(r.ResourceNames) == 0 {
						out.free[p] = true
						continue
					}
					if sets[i] == nil {
						sets[i] = namesOf(r.ResourceNames, ids)
						work += len(sets[i])
					}
					if by := limits[p]; len(by) == 0 || by[len(by)-1] != i {
						limits[p] = append(by, i)
					}
				}
			}
		}
	}
	joined := map[string]*nameSet{}
	for p, by := range limits {
		if len(by) == 1 {
			out.named[p] = &sets[by[0]]
			continue
		}
		key := fmt.Sprint(by)
		if joined[key] == nil {
			for _, i := range by {
				work -= len(sets[i])
			}
			if work < 0 {
				return permissions{}, false
			}
			var all nameSet
			for _, i := range by {
				all = append(all, sets[i]...)
			}
			slices.Sort(all)
			all = slices.Compact(all)
			joined[key] = &all
		}
		out.named[p] = joined[key]
	}
	return out, true
}

// fits reports whether the rules hold no more than maxPermissions, and those no
// more text than as many of the longest names Kubernetes takes. In floating
// point, so that no number of verbs and resources overflows.
func fits(rules []rbacv1.PolicyRule) bool {
	size := func(list []string) (n, text float64) {
		for _, s := range list {
			text += float64(len(s))
		}
		return float64(len(list)), text
	}
	var count, text float64
	for _, r := range rules {
		verbs, verbText := size(r.Verbs)
		groups, groupText := size(r.APIGroups)
		resources, resourceText := size(r.Resources)
		urls, urlText := size(r.NonResourceURLs)
		count += verbs * (groups*resources + urls)
		text += verbText*(groups*resources+urls) + verbs*(groupText*resources+resourceText*groups+urlText)
	}
	return count <= maxPermissions && text <= float64(maxPermissions*validation.DNS1123SubdomainMaxLength)
}

func namesOf(names []string, ids map[string]int) nameSet {
	set := make(nameSet, 0, len(names))
	for _, name := range names {
		id, seen := ids[name]
		if !seen {
			id = len(ids)
			ids[name] = id
		}
		set = append(set, id)
	}
	slices.Sort(set)
	return slices.Compact(set)
}

// String is the entry as the shared writer takes it. One that would read as
// another permission (a space or a slash where none can be) starts with a space
// and holds every part, quoted: as subjectText's slash, for the same reasons.
func (p permission) String() string {
	what, parts := p.group+"/"+p.resource, []string{p.verb, p.group, p.resource}
	if p.url {
		what, parts = "url:"+p.resource, []string{p.verb, p.resource}
	}
	if strings.Contains(p.verb+what, " ") || strings.ContainsAny(p.group, "/:") {
		return " " + fmt.Sprintf("%q", parts)
	}
	return p.verb + " " + what
}

func (p permissions) entries() map[string]bool {
	all := map[string]bool{}
	for one := range p.free {
		all[one.String()] = true
	}
	for one, names := range p.named {
		all[fmt.Sprintf("%s (%d named)", one, len(*names))] = true
	}
	return all
}
