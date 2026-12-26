// sign_in_unknown.go — how many requests were answered 503 because nobody could
// say whether their sign-in still stands (middleware.signInUnknown). Published
// as snowplow_sign_in_unknown_total on /debug/vars and OTLP, present at 0 from
// process start: absent and zero are different readings. No label.

package cache

import (
	"expvar"
	"sync"
	"sync/atomic"
)

var signInUnknownTotal atomic.Uint64

// BumpSignInUnknown counts one such request and returns the count.
func BumpSignInUnknown() uint64 { return signInUnknownTotal.Add(1) }

// SignInUnknownTotal returns the count.
func SignInUnknownTotal() uint64 { return signInUnknownTotal.Load() }

func init() {
	// CFG-1: with the cache off there are no Secrets to wait for, so the key is
	// absent, like every other cache-side publisher.
	if Disabled() {
		return
	}
	registerSignInUnknownExpvar()
}

var signInUnknownExpvarOnce sync.Once

func registerSignInUnknownExpvar() {
	signInUnknownExpvarOnce.Do(func() {
		expvar.Publish("snowplow_sign_in_unknown_total", expvar.Func(func() any { return SignInUnknownTotal() }))
	})
}

// ResetSignInUnknownForTest clears the count. TEST-ONLY.
func ResetSignInUnknownForTest() { signInUnknownTotal.Store(0) }
