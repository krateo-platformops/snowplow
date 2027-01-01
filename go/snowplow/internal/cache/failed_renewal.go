// failed_renewal.go: an answer whose renewal keeps failing says that it may be old, and an
// open page that shows it is told when that begins and when it is over.
//
// A stored answer whose refresh has failed is given as before (known_stale.go) and is tried
// again while a page shows it (stale_retry.go). Two can renew it: the refresher, by a retry
// under its own identity, and a person, by a request of their own. Often only one of them can:
// the refresher may be refused what the person may read, and one person's request may fail for
// a reason of theirs. So an answer is FAILING, and says that it may be old, only when everybody
// who can renew it has tried in vain since the refresh failed:
//
//   - one that belongs to an identity (RESTActions, widgets): a retry of the refresher's AND
//     an attempt of a person's;
//   - one without an identity (the shared widget shell), which no request of a person's ever
//     renews: a retry of the refresher's.
//
// A failed refresh alone is nobody's retry. The first retry comes a second after it, or as long
// after it as the failed try took (at once when a page opens on an answer that nobody watched),
// and then waits in the line of refresh_retry.go: when many sources hang, that can take
// minutes. And a refresh that was not refused counts as failed only after five more tries,
// about 16 s. Until all that is through, the answer says nothing. Nothing here waits or counts.
//
// ASKING THE PAGE. When the refresher's retry has failed and no person has tried, the open pages
// are asked once to read the answer again (one refresh frame). What they read does not say that
// it may be old: that read starts a revalidation as its person (dispatchers/demand_revalidate.go).
// If it succeeds, the page gets the new answer and never showed a note, which is how every
// ordinary change goes where only a person can renew. If it fails, the answer is failing. One that
// succeeds while the refresher's next retry runs has renewed the answer all the same: that retry can
// fail and leaves no window open (dirtyStamp.covered). Else the question would bring the read that
// brings the next question, although nothing has changed. That can still happen, once for each such
// overlap, while the request is given a part that is known to be old: it has not renewed the answer.
//
// The shared shell has no question: its first frame is the one that says that it is failing.
//
// The question has a number (failedRenewal.question), a new one each time that an answer has
// become known-stale and the refresher's retry fails. Each stream is asked each number once: when
// it is told, or at its first look, because the retry can have failed while no stream was open and
// the frame can have been lost with the stream that a page has just replaced. Nobody is asked
// while a person's request is under way or is retried: a page that opens its stream anew with
// each frame would be asked again and again for as long as that request hangs. So a page that
// reads is asked once, however often it opens its stream in one lasting failure; one that never
// reads is asked once by each stream.
//
// What a retry does not show: one that found nobody viewing, or a refresh of the same answer
// under way, one whose person is signed out, or whose write was refused because something
// newer was stored. None of these counts. Neither does one of an answer that no refresh can
// replace (RefreshSuppressedReason): nobody tries again.
//
// The state is kept on the known-stale stamp (dirtyStamp.failed) and lives as long as that:
//
//   - any accepted write ends it, whoever made it, also one that stores the same bytes again, or
//     one made from a part that is known to be old (NOT COVERED);
//   - so does the removal of the answer. A known-stale answer is under the store's lifetime
//     again (tracked.go: an hour by default, from its last write). One that is older than that
//     is removed by the next retry or read, whether it says that it may be old or not, so an
//     answer that had not changed for an hour is removed by its FIRST retry. The page gets the
//     frame of the removal and reads live: the person then sees what the source says now, the
//     failure itself or an answer with a part missing, and no old answer with a note.
//
// While it lasts, what is read says it as for a type that nothing is heard of: the ending
// ".old" of X-Snowplow-Refresh-Digest (dispatchers/refresh_digest.go). A page can not tell
// the two reasons apart, and has no need to.
//
// THE FRAMES. The streams armed on the key are told that the state has moved (tellRenewal), and
// each one works out for itself what it owes its page (WatchSignNotes): one frame when the
// first of the two reasons begins, one when the last is over. A write that changes the bytes
// and a removal have a frame of their own (put_outcome.go, PublishEviction), and that one is
// the end's: no second one is owed. The question is sent the same way. With no stream armed on
// the key nothing is sent.
//
// NOT COVERED: an answer made from an older one that was given at once (StaleDerived), whose
// replacement fails (restactions/api/apistage_stale_debt.go). It is retried, and says only
// X-Snowplow-Serve-Outcome: stale. If its own refresh has failed too, it is known-stale, and
// all of the above holds: the refresher has retries of its own beside the replacement's.
//
// And: a page that opens its stream anew lets go of the person's request that is retried
// (stale_retry.go), as it always did. If a person has failed before that, the answer goes on saying
// that it may be old, and until somebody reads it only the refresher tries.
//
// THE COST. When a source fails, an answer costs each page that shows it at most two frames at
// the beginning, the question and the mark, and each frame one read: a hit in the store. A read
// starts a revalidation of the answer. Those that come while one runs share one more after it
// (claimRevalSlot); one that comes later starts its own, because it may be another person's,
// whose request succeeds. So V pages cost at most 2 V reads and as many attempts, never two
// persons' at once for one answer, and none of them repeats by itself. After that the answer has
// its two chains (stale_retry.go), each at most once a minute: the person's request is retried as
// if there were no other, and the refresher's own retry waits in its line. One of each can run
// at the same time.
package cache

import (
	"sync/atomic"
	"time"
)

// failedRenewal is what the known-stale stamp notes of the tries to renew its answer.
type failedRenewal struct {
	by renewers
	// question numbers the question to the open pages; 0: a person had tried before the
	// refresher's retry failed, or that has not failed.
	question uint64
}

var renewalQuestions atomic.Uint64

// renewers says who has tried to renew an answer.
type renewers uint8

const (
	refresherRenews renewers = 1 << iota // under its own identity
	personRenews                         // with a request of their own
	everybodyRenews = refresherRenews | personRenews
)

// failing reports that everybody who can renew the answer has tried in vain.
func (s *dirtyStamp) failing() bool { return s.failed.by == everybodyRenews }

// NotePersonsRenewalFailed notes that a person's request has failed to renew key. t0 is the
// known-stale window that it was for: a later one is not marked.
func NotePersonsRenewalFailed(key string, t0 time.Time) { noteRenewalFailed(key, t0, personRenews) }

// noteRenewalFailed notes that by have failed to renew key's known-stale answer of the window t0.
// The caller holds no lock of the store.
func noteRenewalFailed(key string, t0 time.Time, by renewers) {
	r := refresherPeek()
	if r == nil {
		return
	}
	if _, suppressed := RefreshSuppressedReason(key); suppressed {
		return
	}
	for {
		s, ok := knownStaleStamp(key)
		if !ok || s.failed.by&by == by || !s.t0.Equal(t0) {
			return
		}
		next := *s
		next.failed.by |= by
		if next.failed.by == refresherRenews {
			next.failed.question = renewalQuestions.Add(1)
		}
		if !r.dirty.CompareAndSwap(key, s, &next) {
			continue
		}
		if next.failed.by != personRenews {
			tellRenewal(key, false)
		}
		return
	}
}

// renewalQuestion is the number of the question that the open pages of key are to be asked now
// (ASKING THE PAGE); 0: none.
func renewalQuestion(key string) uint64 {
	s, ok := knownStaleStamp(key)
	if !ok || s.failed.by != refresherRenews {
		return 0
	}
	if _, suppressed := RefreshSuppressedReason(key); suppressed {
		return 0 // a read would start nothing
	}
	if _, runs := DemandSlotDone(key); runs || StaleRetryHolds(key, StaleRetryDemand) {
		return 0
	}
	return s.failed.question
}

// renewalFails reports whether key's stored answer is one whose renewal keeps failing.
func renewalFails(key string) bool {
	s, ok := knownStaleStamp(key)
	return ok && s.failing()
}

// RenewalFails reports it of the very answer that this lookup returned (as InputsMoved).
func (r LookupResult) RenewalFails() bool { return r.dirty != nil && r.dirty.failing() }

// tellRenewal wakes the streams armed on key: its renewal has begun to fail, or that is over, or
// there is a question.
// The caller holds no lock of the store: a hub lock is never taken under one.
func tellRenewal(key string, over bool) {
	h := refreshHubCurrent.Load()
	if h == nil {
		return
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, s := range h.keySubs[key] {
		s.offerRenewal(key, over)
	}
}

// offerRenewal keeps key for the stream's next look, and wakes it. Any number of moves before
// that look are one: over says that the state has ended at some moment among them.
func (s *refreshSub) offerRenewal(key string, over bool) {
	s.pmu.Lock()
	defer s.pmu.Unlock()
	if s.closed || s.resynced {
		return
	}
	s.renewals[key] = s.renewals[key] || over
	select {
	case s.renewalMoved <- struct{}{}:
	default: // it is awake already
	}
}

// takeRenewals hands over what has moved since the last call.
func (s *refreshSub) takeRenewals() map[string]bool {
	s.pmu.Lock()
	defer s.pmu.Unlock()
	if len(s.renewals) == 0 {
		return nil
	}
	moved := s.renewals
	s.renewals = map[string]bool{}
	return moved
}
