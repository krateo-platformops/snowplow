// sign_in_signal.go — #1934: the "a sign-in was ended" signal for open
// /refreshes streams.
//
// A request is checked when it arrives (credsecret.Credential.SignIn). A stream
// arrives once and then stays, so it must be told. authn ends a sign-in by
// writing endpoints.ValidAfterAnnotation on the person's Secrets; when a
// published Secrets snapshot carries a value the previous one did not, every
// open stream checks its own token again (handlers/refreshes.go).
//
// The signal says "check", never whose sign-in it was. An ordinary sign-in
// keeps the annotation as it is, so it wakes nobody.
//
// It is the channel of identity_class_signal.go: closed at the next note and
// replaced, so a waiter that re-acquires it BEFORE it checks misses nothing.

package cache

import (
	"sync"

	"github.com/krateo-platformops/plumbing/endpoints"
)

var (
	signInSignalMu sync.Mutex
	signInSignalCh = make(chan struct{})
)

// SignInEndsMoved returns a channel closed when a later Secrets snapshot
// carries an end of a sign-in this process had not seen. Re-acquire it before
// each check.
func SignInEndsMoved() <-chan struct{} {
	signInSignalMu.Lock()
	defer signInSignalMu.Unlock()
	return signInSignalCh
}

// noteSignInEndsMoved wakes every waiter on the current channel.
func noteSignInEndsMoved() {
	signInSignalMu.Lock()
	close(signInSignalCh)
	signInSignalCh = make(chan struct{})
	signInSignalMu.Unlock()
}

// signInEndsMoved reports whether a Secret in next carries a valid-after that
// the Secret of the same name in prev did not. A Secret that is gone, or lost
// the annotation, ends nothing.
func signInEndsMoved(prev, next *SecretsSnapshot) bool {
	if next == nil {
		return false
	}
	for name, sec := range next.ByName {
		if sec == nil {
			continue
		}
		v, ok := sec.GetAnnotations()[endpoints.ValidAfterAnnotation]
		if !ok {
			continue
		}
		if prev == nil || prev.ByName[name] == nil {
			return true
		}
		if had, ok := prev.ByName[name].GetAnnotations()[endpoints.ValidAfterAnnotation]; !ok || had != v {
			return true
		}
	}
	return false
}
