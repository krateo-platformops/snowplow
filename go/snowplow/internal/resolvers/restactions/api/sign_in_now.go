// sign_in_now.go — whether a person's sign-in stands at this moment, for whoever is told
// so and relies on it (middleware.RefreshesAuth;
// docs/howto-frontend-live-refresh-sse.md §12).
//
// MEMORY FIRST. The published copy of the Secrets answers while snowplow follows them
// (cache.SecretsCurrent) and holds one of the person's. An end that was read is final and
// is a refusal from any copy.
//
// THE APISERVER WHEN MEMORY ISN'T SURE: before the first complete list, after a break of
// the watch, and when no Secret of the person is there (a sign-in that has just been
// written). Then the person's own Secrets, two to four names, are read with GET and judged
// by the same rules. A GET without a resourceVersion is answered with the current state.
// Nothing that was read is kept.
//
// ONE READ FOR ONE PERSON (signInReads). Questions about a person that come while a read
// is under way wait together for the next one, and never take the result of the one that
// was sent before they came: it can be older than an end that the asker already knows of.
// So there are at most two reads for a person: one under way and one to come.
//
// HOW MANY READS AT ONCE: iterParallelism, the width of a resolve's own calls. The places
// are the questions' own: no /call takes one, so a question never waits for a call.
package api

import (
	"context"
	"errors"
	"expvar"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
)

// The two answers of CheckSignInNow that CheckSignInFromMemory doesn't know.
var (
	ErrSignInBlocked  = errors.New("the person is blocked, and the end of the sign-in is not there yet")
	ErrSignInNotFound = errors.New("nothing is known about this sign-in")
)

// signInAnswerWithin is how long a question may wait for the apiserver, its place included.
// Who asks waits 2 s for the answer (sse-proxy's SIGN_IN_CHECK_TIMEOUT): half of that leaves
// time for the answer that nobody knows.
const signInAnswerWithin = time.Second

// CheckSignInNow is nil if the sign-in behind cred stands, by the file header's rules. Else
// it is a *credsecret.RefusedError (ended), ErrSignInBlocked, ErrSignInNotFound, or
// ErrSignInUnknown: also with the cache off or without a namespace to read.
func CheckSignInNow(ctx context.Context, cred credsecret.Credential) error {
	if cache.Disabled() || cache.SecretsCacheNamespace() == "" {
		return ErrSignInUnknown
	}
	current := cache.SecretsCurrent() // before the copy is read
	snap := cache.SecretsSnapshotLoad()
	if err := signInOf(snap, cred); err != nil {
		return err
	}
	if current && snap != nil {
		if err := judgeSignIn(snap.ByName, cred); !errors.Is(err, ErrSignInNotFound) {
			return err
		}
	}
	byName, err := signInReads.ask(ctx, cred)
	if err != nil {
		return ErrSignInUnknown
	}
	return judgeSignIn(byName, cred)
}

// judgeSignIn is what byName, all there is, says about the sign-in behind cred.
func judgeSignIn(byName map[string]*corev1.Secret, cred credsecret.Credential) error {
	if err := refusedBy(cred.SignIn(byName)); err != nil {
		return err
	}
	switch found, blocked := cred.Known(byName); {
	case blocked:
		return ErrSignInBlocked
	case !found:
		return ErrSignInNotFound
	}
	return nil
}

// signInReadCounts counts the reads of one person's Secrets, and those that failed.
var signInReadCounts = new(expvar.Map).Init()

func init() {
	if cache.Disabled() {
		return // with the cache off CheckSignInNow reads nothing
	}
	signInReadCounts.Add("read", 0)
	signInReadCounts.Add("failed", 0)
	expvar.Publish("snowplow_sign_in_check_reads", signInReadCounts)
}

// signInPlaces are the places of the reads that are under way.
var signInPlaces = sync.OnceValue(func() chan struct{} {
	return make(chan struct{}, iterParallelism(context.Background()))
})

// signInRead is one read of a person's Secrets. byName and err are valid once done is
// closed. until, under the table's lock, is when the last who wait for it give up.
type signInRead struct {
	done   chan struct{}
	until  time.Time
	byName map[string]*corev1.Secret
	err    error
}

// signInLine is a person's reads: next has not been sent yet, or is nil.
type signInLine struct{ next *signInRead }

type signInTable struct {
	mu    sync.Mutex
	lines map[string]*signInLine // by username; a line is there while its goroutine runs
}

var signInReads = &signInTable{lines: map[string]*signInLine{}}

// ask waits for a read of the person's Secrets that is sent after this call. The result is
// shared: do not change it.
func (t *signInTable) ask(ctx context.Context, cred credsecret.Credential) (map[string]*corev1.Secret, error) {
	ctx, cancel := context.WithTimeout(ctx, signInAnswerWithin)
	defer cancel()
	until, _ := ctx.Deadline()

	t.mu.Lock()
	line := t.lines[cred.Username()]
	if line == nil {
		line = &signInLine{}
		t.lines[cred.Username()] = line
		go t.run(line, cred)
	}
	if line.next == nil {
		line.next = &signInRead{done: make(chan struct{})}
	}
	r := line.next
	if until.After(r.until) {
		r.until = until
	}
	t.mu.Unlock()

	select {
	case <-r.done:
		return r.byName, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// run makes the reads of a line, one after the other, until nobody waits for another.
func (t *signInTable) run(line *signInLine, cred credsecret.Credential) {
	for places := signInPlaces(); ; {
		places <- struct{}{}
		t.mu.Lock()
		r := line.next
		line.next = nil // who comes from here on waits for another
		until := r.until
		t.mu.Unlock()
		r.byName, r.err = readSignInNow(until, cred)
		close(r.done)
		<-places

		t.mu.Lock()
		if line.next == nil {
			delete(t.lines, cred.Username())
			t.mu.Unlock()
			return
		}
		t.mu.Unlock()
	}
}

// readSignInNow reads the person's Secrets, or takes them from memory when that has become
// sure meanwhile. After until nobody waits any more, and nothing is sent.
func readSignInNow(until time.Time, cred credsecret.Credential) (map[string]*corev1.Secret, error) {
	ctx, cancel := context.WithDeadline(context.Background(), until)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cache.SecretsCurrent() {
		if snap := cache.SecretsSnapshotLoad(); snap != nil {
			if found, _ := cred.Known(snap.ByName); found {
				return snap.ByName, nil
			}
		}
	}
	signInReadCounts.Add("read", 1)
	rc, err := credhttp.InClusterConfig()
	if err == nil {
		var byName map[string]*corev1.Secret
		if byName, err = getSignInSecrets(ctx, rc, cred); err == nil {
			return byName, nil
		}
	}
	signInReadCounts.Add("failed", 1)
	return nil, err
}

// SignInReadsUnderWayForTest is the number of people about whom the apiserver is being
// asked. TEST-ONLY.
func SignInReadsUnderWayForTest() int {
	signInReads.mu.Lock()
	defer signInReads.mu.Unlock()
	return len(signInReads.lines)
}
