// unread_lists.go — #1883: the lists a resolve names and does not depend on.
//
// A dependency edge means "this cell's body can change when that object
// changes". A RESTAction stage can name a list the body does not depend on:
//
//   - the requester may not list it. snowplow decided that from the RBAC rules
//     alone (filterListByRBAC step 1) and put a refusal in the body, built from
//     the request's coordinates. No item of the list is in it, or can be. What
//     can change it is a change of the requester's rights, and that moves the
//     requester to another key (IdentityClass);
//   - no request was sent for it: the stage's iterator yielded nothing. What can
//     change that is what the iterator was computed from.
//
// Such a list gets no edge (restactions/api/read_edges.go). Edges are only ever
// ADDED under a key, so a cell can still hold one an earlier resolve of the same
// key recorded: while the type's informer could not answer yet, or before a
// change of its source emptied the iterator. The edge is harmless to the
// content and costs a refresh per event. This file counts the resident cells
// that hold one (snowplow_resolved_cache unneeded_list_edge_resident), so the
// cost is known; it removes nothing.
//
// The note rides the key's own depGenSink, like the edges themselves, and is
// copied onto the entry at its Put (putPreamble).

package cache

import (
	"context"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// NoteUnreadList notes that the resolve of l1Key carried by ctx names the list
// (gvr, namespace) and does not depend on it. A no-op without that resolve's
// sink and on an inert one.
func NoteUnreadList(ctx context.Context, l1Key string, gvr schema.GroupVersionResource, namespace string) {
	if l1Key == "" || Inert(ctx) {
		return
	}
	for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
		if s.key != l1Key {
			continue
		}
		s.mu.Lock()
		if s.unread == nil {
			s.unread = map[DepKey]struct{}{}
		}
		s.unread[DepKey{GVR: gvr, Namespace: namespace, Name: listWildcard}] = struct{}{}
		s.mu.Unlock()
		return
	}
}

// UnreadLists is what NoteUnreadList noted for l1Key on ctx, as one string (""
// = none), for the resolve memo to hand to the widgets it serves.
func UnreadLists(ctx context.Context, l1Key string) string {
	var out []string
	for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
		if s.key != l1Key || l1Key == "" {
			continue
		}
		s.mu.Lock()
		for dk := range s.unread {
			out = append(out, strings.Join([]string{dk.GVR.Group, dk.GVR.Version, dk.GVR.Resource, dk.Namespace}, "|"))
		}
		s.mu.Unlock()
		break
	}
	sort.Strings(out)
	return strings.Join(out, "\n")
}

// ReplayUnreadLists notes on l1Key's resolve what the resolve that produced
// stored (UnreadLists) had noted on its own.
func ReplayUnreadLists(ctx context.Context, l1Key, stored string) {
	if stored == "" {
		return
	}
	for _, line := range strings.Split(stored, "\n") {
		if p := strings.Split(line, "|"); len(p) == 4 {
			NoteUnreadList(ctx, l1Key, schema.GroupVersionResource{Group: p[0], Version: p[1], Resource: p[2]}, p[3])
		}
	}
}

// unreadOnly is the noted lists no stage of the same resolve DID read (one
// stage may be refused the list another reads under userAccessFilter).
func (s *depGenSink) unreadOnly() []DepKey {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []DepKey
	for dk := range s.unread {
		if !s.seen[dk] {
			out = append(out, dk)
		}
	}
	return out
}

// unneededListEdges is how many edges key holds to lists its body does not
// depend on. Lock-free (sync.Map loads), so it is safe under the store lock.
func unneededListEdges(key string, e *ResolvedEntry) int {
	if e == nil || len(e.unreadLists) == 0 {
		return 0
	}
	n := 0
	for _, dk := range e.unreadLists {
		if Deps().hasExactEdge(key, dk) {
			n++
		}
	}
	return n
}

// UnneededListEdges is unneededListEdges for /debug/deps.
func UnneededListEdges(key string, e *ResolvedEntry) int { return unneededListEdges(key, e) }

// UnreadLists returns how many lists the entry's resolve names without
// depending on them: metadata for /debug/deps. Nil-safe.
func (e *ResolvedEntry) UnreadLists() int {
	if e == nil {
		return 0
	}
	return len(e.unreadLists)
}
