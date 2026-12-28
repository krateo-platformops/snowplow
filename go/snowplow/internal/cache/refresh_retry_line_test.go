package cache

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// While people use every core, attempts of retry chains wait in their line: one of them stands
// in the admission, so a core that changes hands wakes one attempt and not thousands. When the
// cores are free, all of them are admitted.
func TestRefreshRetry_OneAttemptOfManyWaitsInTheAdmission(t *testing.T) {
	resetRefresherForTest()
	t.Cleanup(resetRefresherForTest)
	var people atomic.Int64
	people.Store(int64(runtime.GOMAXPROCS(0)))
	SetCustomerDemandHook(func() int { return int(people.Load()) })
	t.Cleanup(func() { SetCustomerDemandHook(nil) })

	const attempts = 20
	r, admitted := refresherSingleton(), make(chan struct{}, attempts)
	for range attempts {
		go func() {
			defer r.admitAttempt(context.Background())()
			admitted <- struct{}{}
		}()
	}
	time.Sleep(time.Second) // less than the admission's own limit
	if running, waiting := RefreshAdmissionForTest(); running != 0 || waiting != 1 {
		t.Errorf("RED: %d attempts hold a core and %d wait in the admission, want 0 and 1", running, waiting)
	}
	people.Store(0)
	NoteCustomerDemandChanged()
	for i := range attempts {
		select {
		case <-admitted:
		case <-time.After(10 * time.Second):
			t.Fatalf("RED: %d of %d attempts were admitted", i, attempts)
		}
	}
}

// Attempts that hang on every core hold back no refresh, viewed or not, also while a person
// uses a core. A further attempt waits for them, and for refreshes that use every core.
func TestRefreshRetry_AttemptsThatHangHoldBackNoRefresh(t *testing.T) {
	const cores = 4
	prev := runtime.GOMAXPROCS(cores)
	t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
	resetRefresherForTest()
	t.Cleanup(resetRefresherForTest)
	var people atomic.Int64
	SetCustomerDemandHook(func() int { return int(people.Load()) })
	t.Cleanup(func() { SetCustomerDemandHook(nil) })
	r := refresherSingleton()

	soon := func(what string, admit func() func()) func() {
		t.Helper()
		got := make(chan func(), 1)
		go func() { got <- admit() }()
		select {
		case release := <-got:
			return release
		case <-time.After(time.Second): // less than the admission's own limit
			t.Errorf("RED: %s waits", what)
			return <-got // after the limit
		}
	}
	attempt := func() func() { return r.admitAttempt(context.Background()) }
	waits := func(why string) (release func()) {
		t.Helper()
		got := make(chan func(), 1)
		go func() { got <- attempt() }()
		select {
		case release := <-got:
			t.Errorf("RED: an attempt starts although %s", why)
			return release
		case <-time.After(300 * time.Millisecond):
			return func() { (<-got)() }
		}
	}

	var hang, refreshes []func()
	for range cores {
		hang = append(hang, soon("one of the first attempts", attempt))
	}
	last := waits("attempts hang on every core")
	people.Store(1)
	for i := range cores - 1 {
		refreshes = append(refreshes, soon("a refresh", func() func() { return r.admitRefresh(context.Background(), i%2 == 0) }))
	}
	for _, release := range hang {
		release()
	}
	last() // people and refreshes still use every core: it ends with the admission's limit
	last = waits("people and refreshes use every core")
	for _, release := range refreshes {
		release()
	}
	last()
	if running, waiting := RefreshAdmissionForTest(); running != 0 || waiting != 0 || RetryAttemptsRunningForTest() != 0 {
		t.Errorf("RED: %d refreshes and %d attempts still hold a core, %d wait", running, RetryAttemptsRunningForTest(), waiting)
	}
}
