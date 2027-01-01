// marks_check.go — would the answers have stayed right without the marks that
// marks_by_rights.go calls "leave_out"?
//
// Every such mark is made all the same, so its part is computed again. If EVERY enqueue the
// part got since its last stored answer came from such marks, the next answer is one that
// would not have been made for them, and it says whether leaving them out would have been
// right. Each refresh with such a mark has exactly one outcome:
//
//	same                     fine: the same answer, and the change came after the old one
//	wrong                    another answer, and nothing below explains it
//	wrong_after_failed       the same, and a refresh for these marks had stored nothing before
//	changed_by_time          another answer, and the new one reads the clock
//	changed_by_outside_data  another answer, and the new one read what no event covers, or a call failed
//	undecided_other_mark     the refresh had another cause too, so it would have run anyway
//	undecided_older_copy     the answer, or one just before it, was made from a stored one that may not hold the change yet
//	undecided_already_in     the same answer, but the old one may have held the change already
//	undecided_on_its_way     another answer, but the new one may hold a change whose mark is still to come
//	no_earlier_answer        there was nothing to compare with
//	not_stored               nothing was stored; what the refresh was for is kept for the next one
//
// WHOEVER STORES THE ANSWER. Not only a refresh from the queue renews a stored part: so do
// the retry after a failed one, the request of a person who reads a part known to be old,
// and the replacement of an answer that was made from an old copy. The check therefore
// stands at the store's one write (putCoreLocked, storedLocked), and the first answer that
// began to be computed after the marks decides about them. For an answer that nobody began a
// check for, "refresh" above means the computation that stored it.
//
// WHATEVER THE OUTCOME, an answer that is another one is counted as such. It also writes
// one line, unless another cause was there as well: with a cause of its own such a refresh
// is ordinary, it is the most common one under load, and nothing in it points to a mistake.
// Those are counted by type of object and kind of change. So there are as many lines as
// answers that changed for no known reason, and no limit is needed.
//
// WOULD A MISTAKE BE SEEN? "Same" can also mean that the object changed in a way this part
// does not show. So the marks of people who MAY see the object ("allowed") are followed in
// the same way, as the control: how often their answers really differ is how often a wrong
// "leave_out" would have been found. There "wrong" is called "different" and is no fault.
//
// WHY "ALREADY IN". A refresh reads the objects of now. One that ran for another reason can
// have read a change before its event was handled. If leaving out that change's mark was a
// mistake, the next refresh gives the same answer all the same and the mistake would count
// as fine. So "same" wants that the object was decoded after the old answer was stored: it
// cannot be read before it is decoded. And if an answer that began before the marks is
// another one than before, that is remembered until an answer decides about them (remember).
//
// WHY "OLDER COPY". A page of a list is cut from the stored full list (ServeCell), also from
// one that is itself marked and not refreshed yet. Then the refresh did not look at the
// change at all, and the same answer says nothing. Every other stored input is taken only
// if it is as new as the change (content_stamp.go). What an answer was cut from goes along
// with it: a page that takes the cut of another page (MarksCopies, with the resolve memo and
// the memory of a sign-in), and one that is cut from a list which was itself cut from an old
// one (olderCopies), did not look at the change either.
//
// An answer that is given at once from a copy known to be old (StaleDerived) decides
// nothing: the one that replaces it does. If it is another answer than before, nobody knows
// which of its parts was old, so the next one proves nothing either: "older copy", and when
// marks were waiting it counts as another answer and has its line (madeOld).
//
// HOW THE CAUSES ARE KNOWN. Every enqueue goes through the refresher's one hook
// (onEnqueueAudit). Around the enqueue of a mark that is followed the event worker says
// which one it is (expect); the hook takes that, and an enqueue nobody spoke for (a
// real mark, a re-mark after a Put) is another cause. If two enqueues of one part cross,
// both causes are noted, never only the first.
//
// AFTER A FAILURE. The next mark of a part whose refresh failed is made because somebody
// waits for that refresh ("awaited"), and not because the part shows the object. Such a mark,
// a retry and a part that only moves to another queue ask AGAIN for what is marked already.
// They explain no other answer, so they are no other cause (askedAgain). A mistake often
// comes together with a failure: what is new is what fails first.
//
// A refresh whose person got other rights meanwhile stores nothing (resolve_populate.go), so
// other rights are never the reason of a "wrong".
//
// It counts only: no answer, no mark and nothing in the store depends on it.
package cache

import (
	"container/list"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	checkSame = iota
	checkWrong
	checkWrongAfterFailed
	checkTime
	checkOutside
	checkOtherMark
	checkOlderCopy
	checkAlreadyIn
	checkOnItsWay
	checkNoEarlier
	checkNotStored
	checkOutcomes
)

// The two sides that are followed. A mark of one is another cause for the other.
const (
	sideLeaveOut = iota // marks that could be left out
	sideControl         // marks of people who may see the object
	checkSides
)

var checkOutcomeNames = [checkSides][checkOutcomes]string{
	{"same", "wrong", "wrong_after_failed", "changed_by_time", "changed_by_outside_data", "undecided_other_mark",
		"undecided_older_copy", "undecided_already_in", "undecided_on_its_way", "no_earlier_answer", "not_stored"},
	{"same", "different", "different_after_failed", "changed_by_time", "changed_by_outside_data", "undecided_other_mark",
		"undecided_older_copy", "undecided_already_in", "undecided_on_its_way", "no_earlier_answer", "not_stored"},
}

// followed says on which side the marks with this reason are followed, if on any.
func (r RightsReason) followed() (side int, ok bool) {
	switch r {
	case RightsLeaveOut:
		return sideLeaveOut, true
	case RightsAllowed:
		return sideControl, true
	}
	return 0, false
}

// markNote is the event behind the marks of one side, or says that a mark only asks again.
type markNote struct {
	side  int
	cell  *markCell // where its outcomes are counted
	event depEventKey
	// decoded: when the object was decoded, and with it the first moment in which somebody
	// could read it. Zero: not known.
	decoded time.Time
	// seq: what began to be computed at this number or later has seen the event.
	seq uint64
	// again: for what is marked already; side, cell and decoded say nothing then. failed: a
	// refresh for that has failed.
	again, failed bool
	// compared: an answer was compared that one of its marks was for (rightsCount.outcome).
	compared atomic.Bool
}

// marksSeen is what the next answer of a key is for (depSet.seen). It goes with the key's
// edge set. mu is a leaf.
type marksSeen struct {
	mu       sync.Mutex
	expected *markNote   // the next enqueue is this one's
	running  *marksCheck // the refresh from the queue that runs now and has stored nothing yet
	marksWaiting
}

type marksWaiting struct {
	sides [checkSides]*sideWaiting // nil: no such mark
	other bool                     // an enqueue nobody spoke for
	// again and failed: see markNote. failed is also true when a refresh gave back what it was for.
	again, failed bool
	asked         *markNote // the last mark that asked again and had an event; nil: none
	seq           uint64    // what began to be computed here or later is an answer to all of it
	// changed: an answer that began before the last of these marks was another one than
	// before, at path.
	changed bool
	path    string
	// older: an answer that was made from an old copy was another one than before.
	older bool
}

// sideWaiting is the marks of one side that wait for one refresh.
type sideWaiting struct {
	last    *markNote
	decoded time.Time // the earliest of them; zero as soon as one is not known
	seq     uint64    // the latest of them
	marks   []cellMarks
	room    [1]cellMarks // most keys wait for one kind of change of one type
}

type cellMarks struct {
	cell *markCell
	n    uint64
	last *markNote // the last event behind them
}

// followed reports whether a mark of either side waits.
func (w *marksWaiting) followed() bool {
	return w.sides[sideLeaveOut] != nil || w.sides[sideControl] != nil
}

// otherFor reports whether there is another cause than the marks of side.
func (w *marksWaiting) otherFor(side int) bool { return w.other || w.sides[1-side] != nil }

// remember notes that an answer which decides nothing about w was another one than before.
// explained: by a cause that is not in w.
func (w *marksWaiting) remember(path string, explained bool) {
	if !w.changed {
		w.changed, w.path = true, path
	}
	w.other = w.other || explained
}

// madeOld notes an answer that was made from an old copy and is another one than before, at
// path. compared: there was one before.
func (w *marksWaiting) madeOld(path string, compared bool) {
	w.older = true
	if compared && w.followed() {
		w.remember(path, false)
	}
}

// of is the side of note, made with it when nothing waited there yet.
func (w *marksWaiting) of(note *markNote) *sideWaiting {
	s := w.sides[note.side]
	if s == nil {
		s = &sideWaiting{last: note, decoded: note.decoded, seq: note.seq}
		s.marks = s.room[:0]
		w.sides[note.side] = s
	}
	return s
}

// add: n marks of one cell, the last of them those of the event last.
func (s *sideWaiting) add(decoded time.Time, seq uint64, cell *markCell, n uint64, last *markNote) {
	if decoded.Before(s.decoded) {
		s.decoded = decoded
	}
	s.seq = max(s.seq, seq)
	for i := range s.marks {
		if s.marks[i].cell == cell {
			s.marks[i].n += n
			if last.seq > s.marks[i].last.seq { // not what a refresh that stored nothing gives back
				s.marks[i].last = last
			}
			return
		}
	}
	s.marks = append(s.marks, cellMarks{cell: cell, n: n, last: last})
}

// seenOf is nil for a key without an edge set. A stored key always has one (noteStored).
func (d *DepTracker) seenOf(l1Key string) *marksSeen {
	if v, ok := d.reverse.Load(l1Key); ok {
		return &v.(*depSet).seen
	}
	return nil
}

// expect: the next enqueue is note's. One that only asks again never takes the place of a
// mark that is on its way.
func (s *marksSeen) expect(note *markNote) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expected == nil || !note.again {
		s.expected = note
	}
}

// expectNoMore: a mark that reached no queue must not excuse the next enqueue.
func (s *marksSeen) expectNoMore(note *markNote) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.expected == note {
		s.expected = nil
	}
}

// enqueueAs makes the mark that note is about, and says so on its way.
func (s *marksSeen) enqueueAs(note *markNote, enqueue func()) {
	if s == nil {
		enqueue()
		return
	}
	s.expect(note)
	defer s.expectNoMore(note)
	enqueue()
}

// askedAgain makes an enqueue of key that is for no new change. failed: a refresh of it has
// failed.
func askedAgain(key string, failed bool, enqueue func()) {
	Deps().seenOf(key).enqueueAs(&markNote{again: true, failed: failed, seq: depEventSeq.Load()}, enqueue)
}

// enqueued is called for every enqueue of the key.
func (s *marksSeen) enqueued() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	note := s.expected
	if note == nil {
		s.other = true
		s.seq = max(s.seq, depEventSeq.Load())
		return
	}
	s.expected = nil
	s.seq = max(s.seq, note.seq)
	if note.again {
		s.again, s.failed = true, s.failed || note.failed
		if note.event != (depEventKey{}) {
			s.asked = note
		}
		return
	}
	w := s.of(note)
	w.last = note
	w.add(note.decoded, note.seq, note.cell, 1, note)
}

// take hands what waits to the answer that decides about it.
func (s *marksSeen) take() marksWaiting {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.takeLocked()
}

func (s *marksSeen) takeLocked() marksWaiting {
	w := s.marksWaiting
	s.marksWaiting = marksWaiting{}
	return w
}

// giveBackLocked adds what a refresh was for that stored nothing. It copies: that refresh
// may still look at w.
func (s *marksSeen) giveBackLocked(w marksWaiting) {
	s.failed = true
	s.other, s.again, s.older = s.other || w.other, s.again || w.again, s.older || w.older
	s.seq = max(s.seq, w.seq)
	if s.asked == nil {
		s.asked = w.asked
	}
	if w.changed {
		s.changed, s.path = true, w.path // the earlier one
	}
	for _, was := range w.sides {
		if was == nil {
			continue
		}
		now := s.of(was.last) // keeps a newer last
		for _, m := range was.marks {
			now.add(was.decoded, was.seq, m.cell, m.n, m.last)
		}
	}
}

// --- one answer -------------------------------------------------------------------

type ctxKeyMarksCheck struct{}

// marksCheck is what ONE answer is for. That of a refresh from the queue is made when it
// begins and rides its ctx; that of any other answer is made when it is stored.
type marksCheck struct {
	key    string
	rights *rightsCount
	ds     *depSet
	marksWaiting
	// decided: an answer has decided about it, or none will. What it was for does not change
	// any more then, and only who set it looks at it.
	decided atomic.Bool
	// What came after it began, when it was decided: marked says for each side whether another
	// cause did, and events are those whose marks are known.
	marked [checkSides]bool
	events [checkSides + 2]depEventKey
}

// beginMarksCheck is called where a dequeue begins to compute. nil: the key has no edges.
func beginMarksCheck(ctx context.Context, key string) (context.Context, *marksCheck) {
	d := Deps()
	v, ok := d.reverse.Load(key)
	if !ok {
		return ctx, nil
	}
	ds := v.(*depSet)
	c := &marksCheck{key: key, rights: d.rights, ds: ds}
	ds.seen.mu.Lock()
	c.marksWaiting = ds.seen.takeLocked()
	ds.seen.running = c
	ds.seen.mu.Unlock()
	c.begun()
	return context.WithValue(ctx, ctxKeyMarksCheck{}, c), c
}

// decideLocked: an answer is there. seen.mu is held.
func (c *marksCheck) decideLocked(seen *marksSeen) {
	if seen.running == c {
		seen.running = nil
	}
	for i, asked := range [...]*markNote{c.asked, seen.asked} {
		if asked != nil {
			c.events[checkSides+i] = asked.event
		}
	}
	for side, s := range seen.sides {
		c.marked[side] = seen.otherFor(side)
		if s != nil {
			c.events[side] = s.last.event
		}
	}
}

func (c *marksCheck) begun() {
	for side, s := range c.sides {
		if s != nil {
			c.rights.refreshes[side].Add(1)
		}
	}
}

// end is called when that refresh is over. If no answer has decided about what it was for,
// it gives that back, so that the next answer is never compared as if only the later marks
// were behind it.
func (c *marksCheck) end() {
	if c == nil || !c.decided.CompareAndSwap(false, true) {
		return
	}
	for side, s := range c.sides {
		if s != nil {
			c.rights.outcome(side, checkNotStored, s, false)
		}
	}
	seen := &c.ds.seen
	seen.mu.Lock()
	defer seen.mu.Unlock()
	if seen.running == c {
		seen.running = nil
	}
	seen.giveBackLocked(c.marksWaiting)
}

// marksCopy is a stored answer that another one was cut from as it is.
type marksCopy struct {
	key    string
	start  uint64 // where its own computation began …
	known  bool   // … if that is known
	covers []DepKey
}

// and is one copy that stands for two of the same key: as old as the older one, with what
// either of them depends on.
func (m marksCopy) and(o marksCopy) marksCopy {
	m.start, m.known = min(m.start, o.start), m.known && o.known
	if len(m.covers) == 0 || len(o.covers) == 0 {
		m.covers = nil // nobody knows what one of them has
		return m
	}
	has := make(map[DepKey]bool, len(m.covers))
	for _, dk := range m.covers {
		has[dk] = true
	}
	m.covers = slices.Clone(m.covers)
	for _, dk := range o.covers {
		if !has[dk] {
			m.covers = append(m.covers, dk)
		}
	}
	return m
}

// noteMarksCopy is told of each stored answer e, the one of key, that the resolve in ctx is
// cut from as it is. covers is what e depends on.
func noteMarksCopy(ctx context.Context, key string, e *ResolvedEntry, covers []DepKey) {
	noteMarksCopies(ctx, marksCopy{key: key, start: e.resolveStart, known: e.hasResolveStart, covers: covers})
	noteMarksCopies(ctx, e.olderCopies...)
}

func noteMarksCopies(ctx context.Context, copies ...marksCopy) {
	if len(copies) == 0 {
		return
	}
	for s := depGenSinkFromContext(ctx); s != nil; s = s.parent {
		s.mu.Lock()
		s.copies = append(s.copies, copies...)
		s.mu.Unlock()
	}
}

// outdatedCopies are those of the copies which something has changed for since they were
// begun, or may have: an answer that is cut from the one made here may miss that change too,
// however late this one was begun. Usually none, and one for each key: an answer that is cut
// from its own earlier one would else hold one more each time.
func (s *depGenSink) outdatedCopies() (out []marksCopy) {
	s.mu.Lock()
	copies := s.copies // only ever appended to
	s.mu.Unlock()
	for _, m := range copies {
		if !m.known || len(m.covers) == 0 || DepsMovedSince(m.covers, m.start) {
			if i := slices.IndexFunc(out, func(o marksCopy) bool { return o.key == m.key }); i >= 0 {
				out[i] = out[i].and(m)
			} else {
				out = append(out, m)
			}
		}
	}
	return out
}

// MarksCopies is what an answer was cut from, for whoever takes that answer over instead of
// computing it: it goes along in PutGateEffects. Immutable; nil is nothing.
type MarksCopies struct{ copies []marksCopy }

// MarksCopiesMark is the place from which MarksCopiesSince collects.
func MarksCopiesMark(ctx context.Context) int {
	s := depGenSinkFromContext(ctx)
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.copies)
}

// MarksCopiesSince is what the resolve in ctx was cut from since mark.
func MarksCopiesSince(ctx context.Context, mark int) *MarksCopies {
	s := depGenSinkFromContext(ctx)
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if mark >= len(s.copies) {
		return nil
	}
	return &MarksCopies{copies: slices.Clone(s.copies[mark:])}
}

// replay notes them on the resolve in ctx, which takes the answer over.
func (m *MarksCopies) replay(ctx context.Context) {
	if m != nil {
		noteMarksCopies(ctx, m.copies...)
	}
}

// mayMiss reports whether the copy may have been computed before one of the events and
// depends on objects of its type.
func (s *sideWaiting) mayMiss(m marksCopy) bool {
	if m.known && m.start >= s.seq {
		return false
	}
	for _, dk := range m.covers {
		for _, was := range s.marks {
			if was.cell.holds(dk.GVR) {
				return true
			}
		}
	}
	return len(m.covers) == 0 // nothing is known of it
}

// marksWrite is one answer that the store took: next, where prior was. prior is nil when
// there was none.
type marksWrite struct {
	ctx         context.Context
	key         string
	prior, next *ResolvedEntry
}

// storedLocked ends the store's one write (putCoreLocked): it reports whether the entry is
// there, and if so keeps it for the check, which looks at it once the lock is released
// (unlockAndTell). c.mu is held.
func (c *ResolvedCacheStore) storedLocked(ctx context.Context, el *list.Element, prior *ResolvedEntry) bool {
	item := el.Value.(*lruItem)
	if c.index[item.key] != el {
		return false
	}
	c.written = append(c.written, marksWrite{ctx: ctx, key: item.key, prior: prior, next: item.entry})
	return true
}

// noteMarksWrite looks at one stored answer. It runs before the store marks the key again
// for what changed while the answer was computed. A panic costs the count and no answer.
func noteMarksWrite(w marksWrite) {
	d := Deps()
	defer func() {
		if rec := recover(); rec != nil {
			d.rights.panics.Add(1)
			slog.WarnContext(w.ctx, "deps.marks_by_rights.panic",
				slog.String("subsystem", "cache"),
				slog.String("key_hash", w.key),
				slog.Any("panic", rec),
				slog.String("effect", "the answer was stored, and its marks were not looked at"))
		}
	}()
	if c := d.checkOf(w); c != nil {
		c.judge(w)
	}
}

// checkOf finds what the answer decides about; nil: nothing. That is what its own refresh
// was for, what the refresh that still runs is for, or what waits, whichever it is an answer
// to: it must have begun after the last of those marks. If it decides nothing, or not about
// everything, and is another answer than before, the rest remembers that.
func (d *DepTracker) checkOf(w marksWrite) *marksCheck {
	if c, _ := w.ctx.Value(ctxKeyMarksCheck{}).(*marksCheck); c != nil && c.key == w.key && c.decided.CompareAndSwap(false, true) {
		c.ds.seen.mu.Lock()
		defer c.ds.seen.mu.Unlock()
		c.decideLocked(&c.ds.seen)
		return c
	}
	v, ok := d.reverse.Load(w.key)
	if !ok {
		return nil
	}
	ds := v.(*depSet)
	changed, path := false, ""
	if looked, strict := ds.seen.looked(); looked || w.next.StaleDerived {
		changed = !SameAnswer(w.prior, w.next)
		if changed && strict {
			path = w.firstDiff()
		}
	}
	answers := func(seq uint64) bool { return !w.next.hasResolveStart || w.next.resolveStart >= seq }
	seen := &ds.seen
	seen.mu.Lock()
	defer seen.mu.Unlock()
	c := seen.running
	switch {
	case w.next.StaleDerived:
		// The one that replaces it may be another for an earlier reason, unless this one
		// says the same as the one before.
		if changed {
			seen.madeOld(path, w.prior != nil)
			if c != nil {
				c.madeOld(path, w.prior != nil)
			}
		}
		return nil
	case c == nil && answers(seen.seq):
		c = &marksCheck{key: w.key, rights: d.rights, ds: ds, marksWaiting: seen.takeLocked()}
		c.decided.Store(true)
		c.decideLocked(seen)
		c.begun()
		return c
	}
	decides := c != nil && answers(c.seq) && c.decided.CompareAndSwap(false, true)
	if decides {
		c.decideLocked(seen)
	}
	if changed && w.prior != nil {
		if seen.followed() {
			seen.remember(path, c != nil && (c.other || c.followed()))
		}
		if c != nil && !decides {
			c.remember(path, false)
		}
	}
	if !decides {
		return nil
	}
	return c
}

// looked reports whether a followed mark waits or is being refreshed, and strict whether
// there are marks that could be left out and no other cause beside them.
func (s *marksSeen) looked() (looked, strict bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	strict = s.sides[sideLeaveOut] != nil && !s.otherFor(sideLeaveOut)
	if c := s.running; c != nil {
		return s.followed() || c.followed(), strict || c.sides[sideLeaveOut] != nil && !c.otherFor(sideLeaveOut)
	}
	return s.followed(), strict
}

// judge gives the marks of each side their outcome.
func (c *marksCheck) judge(w marksWrite) {
	if !c.followed() {
		return
	}
	compared := w.prior != nil && w.prior.RawLen() > 0 && !c.ds.gone.Load() // gone: the key left the store meanwhile
	different := compared && (c.changed || !SameAnswer(w.prior, w.next))
	for side, s := range c.sides {
		if s == nil {
			continue
		}
		outcome, waits := c.outcome(side, s, w, compared, different)
		c.rights.outcome(side, outcome, s, different)
		if different && side == sideLeaveOut && outcome != checkOtherMark {
			c.log(s, w, outcome, waits)
		}
	}
}

// outcome is what came of the marks of one side; waits says what is on its way.
func (c *marksCheck) outcome(side int, s *sideWaiting, w marksWrite, compared, different bool) (outcome int, waits string) {
	switch {
	case c.otherFor(side):
		return checkOtherMark, ""
	case c.again && !different: // it would have been computed anyway, and nothing speaks against the marks
		return checkOtherMark, ""
	case !compared:
		return checkNoEarlier, ""
	case c.older: // marksWaiting.older
		return checkOlderCopy, ""
	case w.mayMiss(s):
		return checkOlderCopy, ""
	case !different:
		if s.decoded.After(w.prior.CreatedAt) {
			return checkSame, ""
		}
		return checkAlreadyIn, ""
	}
	part, known := c.partOf(w)
	switch {
	case known && part.Clock:
		return checkTime, ""
	case known && (part.Unwatched || part.Failed):
		return checkOutside, ""
	}
	if waits = c.onItsWay(side, s, w); waits != "" {
		return checkOnItsWay, waits
	}
	if c.failed {
		return checkWrongAfterFailed, ""
	}
	return checkWrong, ""
}

// mayMiss reports whether the answer may not hold the changes behind the marks of s,
// because it was cut from a copy that may not, or because nobody knows when it was begun.
func (w marksWrite) mayMiss(s *sideWaiting) bool {
	sink := depGenSinkFromContext(w.ctx)
	if sink == nil {
		_, own := w.ctx.Value(ctxKeyMarksCheck{}).(*marksCheck)
		return !own && !w.next.hasResolveStart
	}
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return slices.ContainsFunc(sink.copies, s.mayMiss)
}

// firstDiff is the place of the first difference, "" when there is nothing to compare. It
// decodes both answers.
func (w marksWrite) firstDiff() string {
	if w.prior == nil || w.prior.RawLen() == 0 {
		return ""
	}
	return FirstDiffPath(w.prior.Raw(), w.next.Raw(), auditBodySchema(w.prior))
}

// log writes the one line of an answer that is another one and has no other cause than
// marks that could be left out. Names of types, counts and fixed words only.
func (c *marksCheck) log(s *sideWaiting, w marksWrite, outcome int, waits string) {
	class, path := "", c.path
	if w.next.Inputs != nil {
		class = w.next.Inputs.CacheEntryClass
	}
	if path == "" {
		path = w.firstDiff()
	}
	marks := make([]string, len(s.marks))
	for i, m := range s.marks {
		marks[i] = fmt.Sprintf("%s %s: %d", m.cell.typeName(), rightsKindNames[m.cell.kind], m.n)
	}
	slog.WarnContext(w.ctx, "deps.marks_by_rights.different",
		slog.String("subsystem", "cache"),
		slog.String("outcome", checkOutcomeNames[sideLeaveOut][outcome]),
		slog.String("gvr", s.last.event.gvr.String()),
		slog.String("kind", rightsKindNames[s.last.cell.kind]),
		slog.String("reason", RightsLeaveOut.String()),
		slog.String("marks", strings.Join(marks, ", ")),
		slog.String("waiting", waits),
		slog.Bool("after_failed", c.failed),
		slog.String("entry_class", class),
		slog.String("key_hash", w.key),
		slog.String("first_diff_path", path),
		slog.String("effect", "counted only, nothing was left out: this refresh had marks that the rights do not need, and the answer changed"))
}

// partOf is what holds for the answer in w, if that is known. Its computation settles that
// only after the check (remarkIfDepsMoved), so it is asked itself.
func (c *marksCheck) partOf(w marksWrite) (RightsPart, bool) {
	if sc := NarrowScopeFromContext(w.ctx, w.key); sc != nil {
		_, _, runners, _ := sc.snapshot()
		_, part := sc.rightsOf(runners, nil)
		return part, true
	}
	return c.ds.rights.storedPart()
}

// storedPart is what holds for the answer that was stored last, if that is known.
func (kr *keyRights) storedPart() (RightsPart, bool) {
	kr.mu.Lock()
	defer kr.mu.Unlock()
	return kr.part, kr.known
}

// moved reports whether something that the resolve read has changed since it began. Then
// the store marks the key again, for a change that the answer may hold already.
func (s *depGenSink) moved(d *DepTracker) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	deps, asOf := slices.Clone(s.deps), maps.Clone(s.asOf)
	s.mu.Unlock()
	return slices.ContainsFunc(deps, func(dk DepKey) bool {
		seq := s.startSeq
		if f, ok := asOf[dk]; ok {
			seq = min(seq, f) // as remarkIfDepsMovedFrom
		}
		return d.depMovedSince(dk, seq)
	})
}

// onItsWay says what else may be in the answer: another cause came since this refresh began
// or will come now ("marked_again"), or an event that the part depends on is still to be
// handled ("in_hand", "queued"). "" is nothing. The event worker may still be busy with the
// event behind the marks of this refresh, or behind later ones of the same side or that only
// ask again, too: those explain nothing.
func (c *marksCheck) onItsWay(side int, s *sideWaiting, w marksWrite) string {
	if c.marked[side] || depGenSinkFromContext(w.ctx).moved(Deps()) {
		return "marked_again"
	}
	dw := depWatchSingleton()
	dw.maskMu.Lock()
	defer dw.maskMu.Unlock()
	for k := range dw.processing {
		if k != s.last.event && !slices.Contains(c.events[:], k) && c.ds.dependsOn(k) {
			return "in_hand"
		}
	}
	if c.ds.awaits(dw.queued) {
		return "queued"
	}
	return ""
}

// dependsOn reports whether the event marks the key. What a CRD or an APIService changes is
// not looked up: any of them counts.
func (ds *depSet) dependsOn(k depEventKey) bool {
	if k.mark != nil { // no event, only a mark behind the earlier ones
		return false
	}
	if isInstallGVR(k.gvr) {
		return true
	}
	for _, dk := range [...]DepKey{{GVR: k.gvr, Namespace: k.namespace, Name: k.name},
		{GVR: k.gvr, Namespace: k.namespace, Name: listWildcard}, {GVR: k.gvr, Name: listWildcard}} {
		if _, ok := ds.deps.Load(dk); ok {
			return true
		}
	}
	return false
}

// awaits reports whether one of the queued events marks the key. It goes through what the
// key depends on, not through the events: the handlers wait for the lock its caller holds,
// and under load the events are many. Only for a list of one namespace are the events of
// that type looked through.
func (ds *depSet) awaits(queued map[schema.GroupVersionResource]map[depEventKey]struct{}) (waits bool) {
	for gvr, events := range queued {
		if len(events) > 0 && isInstallGVR(gvr) {
			return true
		}
	}
	ds.deps.Range(func(key, _ any) bool {
		dk := key.(DepKey)
		events := queued[dk.GVR]
		switch {
		case len(events) == 0:
		case dk.Name != listWildcard:
			_, waits = events[depEventKey{gvr: dk.GVR, namespace: dk.Namespace, name: dk.Name}]
		case dk.Namespace == "":
			waits = true
		default:
			for k := range events {
				if k.namespace == dk.Namespace {
					waits = true
					break
				}
			}
		}
		return !waits
	})
	return waits
}
