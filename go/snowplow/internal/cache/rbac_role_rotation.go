// rbac_role_rotation.go — a role's rules and the keys of the people bound to it
// move in one publish.
//
// THE GAP THIS CLOSES. A binding change moves the requester's key at the publish
// itself: the key folds the SubjectBindingSet digest, which is read from the
// snapshot. A change of a ROLE's rules is not in that digest; the key learned of
// it only from a sub-generation bump, and the bump came from the informer's
// event handler. The handler and the rebuild are two goroutines: the rebuild
// reads the indexer, which client-go writes before it calls the handler, so it
// could publish the new rules while the handler had not recorded yet whose key
// has to move. Until it did, the evaluator already answered by the new rules and
// the key still named the old ones, so a body made under the old rules was
// served.
//
// HOW. The rebuild does not ask the handlers. It compares the roles it is about
// to publish with the roles this writer published last, finds the subjects bound
// to every role that differs, and publishes their new state INSIDE the snapshot
// (RBACSnapshot.rotated). One atomic Store makes the new rules and the new keys
// visible together. The role event handlers record no bump any more.
//
//   - A new key always comes with a snapshot that holds the change, and the new
//     rules always come with a new key: both are the same pointer.
//   - No event is needed after the change, and none can be late or lost. A
//     rebuild that panics before it is done with its publish does not count as
//     the last one, so the next rebuild finds the same difference.
//   - A role that differs in labels only, or in the order of its rules, is no
//     difference (policyRulesEqual, #257).
//   - A role the snapshot leaves out because it cannot be converted is a role
//     that went away: the evaluator denies through it, and the keys move.
//
// WHICH SUBJECTS. Those of the bindings that name the role in the new snapshot,
// and those of the bindings that named it in the last one. Whoever is bound to it
// only in the last one lost the binding in this same publish; the change of the
// role counts for them too.
//
// WHAT REMAINS. When several changes to the same person's rights follow each other
// closely, a short delay can remain before the key moves; it ends by itself (#1208).
//
// COST. One map lookup and one pointer comparison per role and rebuild: the
// indexer hands out the same object until an event replaces it. The rules are
// compared only where the pointer differs: for every role after a relist. The
// bindings of both snapshots are walked once, only when a role did change. All of
// it on the rebuild goroutine.
package cache

import (
	"sync"

	rbacv1 "k8s.io/api/rbac/v1"
)

// rbacStateMu makes "take the next state of the clock and publish it" one step.
// A rebuild does it for the subjects its snapshot moves, the #682 rotation for
// everybody. One at a time, so that a snapshot's state is above every earlier one.
var rbacStateMu sync.Mutex

// roleID names a role: namespace "" for a ClusterRole.
type roleID struct{ namespace, name string }

// changedRoles returns the roles whose rules differ between two snapshots, and
// how: created, edited or deleted.
func changedRoles(prev, next *RBACSnapshot) map[roleID]subGenBumpSource {
	changed := map[roleID]subGenBumpSource{}
	kept := 0
	for name, now := range next.ClusterRolesByName {
		was, ok := prev.ClusterRolesByName[name]
		if !ok {
			changed[roleID{name: name}] = bumpSrcRoleAdd
			continue
		}
		kept++
		if was != now && !policyRulesEqual(was.Rules, now.Rules) {
			changed[roleID{name: name}] = bumpSrcRoleUpdate
		}
	}
	if kept < len(prev.ClusterRolesByName) {
		for name := range prev.ClusterRolesByName {
			if _, ok := next.ClusterRolesByName[name]; !ok {
				changed[roleID{name: name}] = bumpSrcRoleDelete
			}
		}
	}
	kept = 0
	for key, now := range next.RolesByNSName {
		was, ok := prev.RolesByNSName[key]
		if !ok {
			changed[roleID{now.Namespace, now.Name}] = bumpSrcRoleAdd
			continue
		}
		kept++
		if was != now && !policyRulesEqual(was.Rules, now.Rules) {
			changed[roleID{now.Namespace, now.Name}] = bumpSrcRoleUpdate
		}
	}
	if kept < len(prev.RolesByNSName) {
		for key, was := range prev.RolesByNSName {
			if _, ok := next.RolesByNSName[key]; !ok {
				changed[roleID{was.Namespace, was.Name}] = bumpSrcRoleDelete
			}
		}
	}
	return changed
}

// withRoleChanges adds to taken, the subjects whose bindings changed, every
// subject bound, in prev or in next, to a role whose rules differ between the two.
//
// prev is the snapshot THIS writer published last. Nil, or one from before every
// RBAC informer had its initial list: there is nothing to compare with, and no
// key to move either. The store admits no write before a complete snapshot is
// live (#1233), so no answer was stored under a class of prev.
func (taken takenSubGenBumps) withRoleChanges(prev, next *RBACSnapshot) takenSubGenBumps {
	if prev == nil || !prev.Synced {
		return taken
	}
	changed := changedRoles(prev, next)
	if len(changed) == 0 {
		return taken
	}
	moved := make(map[subjectKey]subGenBumpSource, len(taken.subjects))
	for i, s := range taken.subjects {
		moved[s] = taken.masks[i]
	}
	visit := func(namespace string, ref rbacv1.RoleRef, subjects []rbacv1.Subject) {
		id := roleID{name: ref.Name}
		switch ref.Kind {
		case "ClusterRole":
		case "Role":
			if namespace == "" {
				return // a ClusterRoleBinding cannot name a Role
			}
			id.namespace = namespace
		default:
			return
		}
		source, ok := changed[id]
		if !ok {
			return
		}
		for _, s := range subjects {
			if k, ok := bindingSubjectKey(s); ok {
				moved[k] |= source
			}
		}
	}
	for _, snap := range []*RBACSnapshot{next, prev} {
		for _, b := range snap.ClusterRoleBindings {
			visit("", b.RoleRef, b.Subjects)
		}
		for namespace, bindings := range snap.RoleBindingsByNS {
			for _, b := range bindings {
				visit(namespace, b.RoleRef, b.Subjects)
			}
		}
	}
	out := takenSubGenBumps{
		subjects: make([]subjectKey, 0, len(moved)),
		masks:    make([]subGenBumpSource, 0, len(moved)),
	}
	for s, m := range moved {
		out.subjects = append(out.subjects, s)
		out.masks = append(out.masks, m)
	}
	return out
}

// stampRotation gives the subjects of t the next state of the RBAC clock in snap,
// which is not published yet, and returns that state (0: nobody moves). The
// caller holds rbacStateMu until snap is published.
func (snap *RBACSnapshot) stampRotation(t takenSubGenBumps) uint64 {
	if len(t.subjects) == 0 {
		return 0
	}
	snap.rotatedState = nextRBACState()
	snap.rotated = make(map[subjectKey]struct{}, len(t.subjects))
	for _, s := range t.subjects {
		snap.rotated[s] = struct{}{}
	}
	return snap.rotatedState
}

// rotationOf returns the state this snapshot's publish gave the subject, 0 if it
// did not move it.
func (snap *RBACSnapshot) rotationOf(s subjectKey) uint64 {
	if snap == nil {
		return 0
	}
	if _, ok := snap.rotated[s]; !ok {
		return 0
	}
	return snap.rotatedState
}
