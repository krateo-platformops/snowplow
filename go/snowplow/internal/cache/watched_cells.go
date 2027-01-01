// watched_cells.go — #1887: a full store keeps the cells open pages watch.
//
// THE DEFECT. A quiet cell an open page was watching aged to the tail of the LRU
// like any other. It was evicted for memory, its dep edges went with it, nothing
// told the tab, and the page stayed stale until navigation.
//
// THE RULE, on the store's own order (resolved.go, evictUntilUnderCapsLocked):
//
//   - The oldest cell goes, unless an open page watches it: then it moves to the
//     front and the next one is looked at. While fewer cells are watched than the
//     store holds, no watched cell goes. Each round of the order moves it once, so an
//     eviction costs on average watched / unwatched steps more; moved cells stay
//     together, so one eviction a round pays for all of them.
//   - FROM THE THRESHOLD ON, where at least as many keys are watched as the store
//     holds cells, there may be nothing else. A customer's write then takes, from the
//     old end, the first cell nobody watches or whose watchers ALL watch more cells
//     than the writer, the one being written included; those pages are told. Without
//     such a cell the written one itself goes: the answer is served and not stored, so
//     it carries no refresh key (#548). A background write takes nothing from anybody.
//     Whether anybody watches more than the writer is asked first, so a write that can
//     take nothing walks nothing.
//
// WHY IT ENDS. A place only ever passes from people who watch more to somebody who
// watches less. What a page watches changes when it opens, closes or subscribes again,
// never by a write, and a page whose refetch was not stored subscribes again with less.
// So the page that lost a cell cannot take it back from whoever got it, and one person
// with very many open pages cannot keep the store from the others.
//
// KNOWN LIMITS, all at or near the threshold (run 35e: 3,270 keys watched, 100,000
// cells). They cost builds, and the first and third name a case that leaves a page
// stale.
//
//   - JUST BELOW IT, A PAGE THAT LOADS PUSHES OUT ITS OWN CELLS. A page subscribes when
//     it is complete, so until then its cells are the unwatched ones. The catch-up of
//     its subscription (#1324) finds them gone and they are built again, now at the
//     expense of whoever watches more: about twice the builds. A client that does not
//     say what it holds (the portal does) is not told.
//   - ONE LOST CELL CAN TRAVEL. While a page loads, its person counts as watching what
//     they watched before. So they can take a cell from somebody with a little more, who
//     takes one from somebody with more again. Each step is a build and a frame, and
//     there are at most as many steps as there are different counts.
//   - KEYS WITHOUT A CELL COUNT TOO: just evicted, or of permissions that changed. So
//     the threshold can be reached while unwatched cells exist. Then a watched cell
//     nearer the old end goes first, and background writes are not stored. Counting only
//     keys that have a cell would take a lookup of every watched key at each such write,
//     under the lock every customer waits for, or the hub and the store telling each
//     other of every subscription, insert and eviction. If the refetch of whoever
//     watches the most is not stored, their page stays as it is until they navigate.
//   - ONE LARGE WRITE, where bytes are what is short, can take several watched cells and
//     then find no more and go itself. The cells it took are not put back; their pages
//     were told.
//   - A PAGE THAT CLOSES AT THE THRESHOLD. How many keys are watched is read once, before
//     the hub's lock is taken, and not again. If a page closes in between, that one write
//     still follows the rule for a store that is watched completely: a watched cell can go
//     (its page is told), or a background write is not stored, although unwatched cells
//     exist.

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
// (nil: none), ctx its resolve's context. nil: every cell is pinned. c.mu is held.
//
// Below the threshold it takes no lock of the hub: it asks which keys are watched, not
// by whom (refreshBroadcaster.watched). A page that opens during the walk is seen or
// not, as if the write had come a moment earlier; the catch-up of its subscription
// (#1324) tells it of a cell that went just before.
func (c *ResolvedCacheStore) memoryVictimLocked(ctx context.Context, written *list.Element) (victim *list.Element, watched bool) {
	h := refreshHubCurrent.Load()
	others := c.order.Len() - c.residentEntries
	if written != nil && transientItem(written) {
		others--
	}
	if h == nil || h.watchedKeys.Load() < int64(others) { // at least one of the others is unwatched
		var turned *list.Element // the first cell moved: met again, every cell came to be watched meanwhile
		for el := c.order.Back(); el != nil && el != turned; {
			older := el.Prev() // before el moves
			if transientItem(el) {
				if h == nil {
					return el, false
				}
				if _, open := h.watched.Load(el.Value.(*lruItem).key); !open {
					return el, false
				}
				c.order.MoveToFront(el)
				if turned == nil {
					turned = el
				}
			}
			el = older
		}
	}
	if h == nil {
		return nil, false
	}
	return c.crowdedVictimLocked(ctx, h, written)
}

// crowdedVictimLocked is memoryVictimLocked from the threshold on. c.mu is held; it
// takes h.mu for reading, and calls nothing that takes it again.
func (c *ResolvedCacheStore) crowdedVictimLocked(ctx context.Context, h *refreshBroadcaster, written *list.Element) (victim *list.Element, watched bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if own, may := h.mayTakeFromLocked(ctx, written); may {
		for el := c.order.Back(); el != nil; el = el.Prev() {
			if !transientItem(el) {
				continue
			}
			subs := h.keySubs[el.Value.(*lruItem).key]
			if len(subs) == 0 {
				return el, false
			}
			if el != written && h.allWatchMoreLocked(subs, own) {
				return el, true
			}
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

// tellIfWatchedLocked notes that key's cell is leaving, if an open page watches it:
// unlockAndTell then tells the page. The cell's dependency records go with it, so no
// later change would reach that page, and the change that finds the cell too old would
// itself get lost. A cell is told at most once: it must be stored again before it can
// leave again. c.mu is held; it takes no other lock.
func (c *ResolvedCacheStore) tellIfWatchedLocked(key string) {
	h := refreshHubCurrent.Load()
	if h == nil {
		return
	}
	if _, open := h.watched.Load(key); open {
		c.tell = append(c.tell, key)
	}
}

// tellTooOld is the same for a read that found the cell too old and removed it. It runs
// after c.mu is released, so a read that finds a live cell does nothing for it.
func (r LookupResult) tellTooOld(key string) {
	if r.tooOld {
		publishEvictionFn(key)
	}
}

// unlockAndTell releases c.mu, then tells the open pages whose cells this critical
// section evicted, and the check of the marks which answers it stored (marks_check.go). The
// caller must hold no lock of the HUB (refresh_broadcaster.go); another one, like the retry
// chain's (stale_retry.go), is fine: the hub never waits for it.
func (c *ResolvedCacheStore) unlockAndTell() {
	told, written := c.tell, c.written
	c.tell, c.written = nil, nil
	c.mu.Unlock()
	for _, k := range told {
		publishEvictionFn(k)
	}
	for _, w := range written {
		noteMarksWrite(w)
	}
}

// notStored ends a write whose own cell was the one to go: nothing was stored.
func (c *ResolvedCacheStore) notStored(ctx context.Context, key string) PutOutcome {
	c.roomRefusedTotal.Add(1)
	c.unlockAndTell()
	NoteRefreshWrite(ctx, key, false)
	return PutRefused
}
