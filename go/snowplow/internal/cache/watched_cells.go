// watched_cells.go — #1887: a full store keeps the cells open pages watch.
//
// THE DEFECT. A quiet cell an open page was watching aged to the tail of the LRU
// like any other. It was evicted for memory, its dep edges went with it, nothing
// told the tab, and the page stayed stale until navigation.
//
// THE RULE, on the store's own order (resolved.go, evictUntilUnderCapsLocked):
//
//   - The oldest cell goes, unless an open page watches it: then it moves to the
//     front and the next one is looked at. So a watched cell goes only when there is
//     nothing else to take. Each round of the order moves it once, so an eviction
//     costs on average watched / unwatched steps more.
//   - WHERE AT LEAST AS MANY CELLS ARE WATCHED AS THE STORE HOLDS, there may be
//     nothing else. A customer's write then takes, from the old end, the first cell
//     nobody watches or whose watchers ALL watch more cells than the writer, the one
//     being written included; those pages are told. Without such a cell the written one itself goes: the answer is
//     served and not stored, so it carries no refresh key (#548). A background write
//     takes nothing from anybody. Whether anybody watches more than the writer is
//     asked first, so a write that can take nothing walks nothing.
//
// WHY IT ENDS. A place only ever passes from people who watch more to somebody who
// watches less, and losing a cell does not change how many somebody watches. So the
// page that lost it cannot take it back, and one person with very many open pages
// cannot keep the store from the others.
//
// A page subscribes when it is complete. A cell evicted before that is found gone by
// the catch-up of the subscription (#1324).

package cache

import (
	"container/list"
	"context"

	xcontext "github.com/krateo-platformops/plumbing/context"
)

func transientItem(el *list.Element) bool {
	item := el.Value.(*lruItem)
	return item.entry == nil || !item.entry.Pinned
}

// memoryVictimLocked returns the cell memory pressure takes next, by the rule above,
// and whether an open page watches it. written is the cell the running write is about
// (nil: none), ctx its resolve's context. nil: every cell is pinned. c.mu is held; it
// takes h.mu for reading, and calls nothing that takes it again.
func (c *ResolvedCacheStore) memoryVictimLocked(ctx context.Context, written *list.Element) (victim *list.Element, watched bool) {
	h := refreshHub()
	if h == nil { // no live refresh: nobody watches anything
		for el := c.order.Back(); el != nil; el = el.Prev() {
			if transientItem(el) {
				return el, false
			}
		}
		return nil, false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	others := c.order.Len() - c.residentEntries
	if written != nil && transientItem(written) {
		others--
	}
	crowded := len(h.keySubs) >= others // else at least one of the others is unwatched
	own, may := 0, true
	if crowded {
		own, may = h.mayTakeFromLocked(ctx, written)
	}
	if may {
		for el := c.order.Back(); el != nil; {
			older := el.Prev() // before el moves
			if transientItem(el) {
				subs := h.keySubs[el.Value.(*lruItem).key]
				switch {
				case len(subs) == 0:
					return el, false
				case !crowded:
					c.order.MoveToFront(el)
				case el != written && h.allWatchMoreLocked(subs, own):
					return el, true
				}
			}
			el = older
		}
	}
	if written == nil || !transientItem(written) {
		return nil, false
	}
	return written, len(h.keySubs[written.Value.(*lruItem).key]) > 0
}

// mayTakeFromLocked reports whether the write of ctx may take a watched cell from
// anybody: only a customer's own, and only if somebody watches more cells than they do.
// own is how many that is, the written one included: their page is about to watch it.
// h.mu is held.
func (h *refreshBroadcaster) mayTakeFromLocked(ctx context.Context, written *list.Element) (own int, may bool) {
	if o := NonCustomerWriteOrigin(ctx); written == nil || (o != "" && o != NonCustomerExport) {
		return 0, false
	}
	ui, err := xcontext.UserInfo(ctx)
	if err != nil || ui.Username == "" {
		return 0, false
	}
	writer := StaleSubject(ui.Username)
	own = h.armedBy[writer] + 1
	for _, s := range h.keySubs[written.Value.(*lruItem).key] {
		if s.subject == writer {
			own-- // counted already
			break
		}
	}
	for _, n := range h.armedBy {
		if n > own {
			return own, true
		}
	}
	return own, false
}

// allWatchMoreLocked reports whether each of subs belongs to a person who watches
// more than n cells. h.mu is held.
func (h *refreshBroadcaster) allWatchMoreLocked(subs map[uint64]*refreshSub, n int) bool {
	for _, s := range subs {
		if h.armedBy[s.subject] <= n {
			return false
		}
	}
	return true
}

// unlockAndTell releases c.mu, then tells the open pages whose cells this critical
// section evicted for memory.
func (c *ResolvedCacheStore) unlockAndTell() {
	told := c.tell
	c.tell = nil
	c.mu.Unlock()
	for _, k := range told {
		publishEvictionFn(k)
	}
}

// notStored ends a write whose own cell was the one to go: nothing was stored.
func (c *ResolvedCacheStore) notStored(ctx context.Context, key string) PutOutcome {
	c.roomRefusedTotal.Add(1)
	c.unlockAndTell()
	NoteRefreshWrite(ctx, key, false)
	return PutRefused
}
