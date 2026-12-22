// Package limitctx gives tests a context whose time limit passes at a chosen
// moment instead of after a wall-clock delay, so a test can end a resolve's time
// between two of its steps every time. Test support only.
package limitctx

import (
	"context"
	"sync"
)

type limited struct {
	context.Context
	passed chan struct{}
}

func (l *limited) Done() <-chan struct{} { return l.passed }

func (l *limited) Err() error {
	select {
	case <-l.passed:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// New returns a context with parent's values and a function that makes its time
// limit pass: from then on Done is closed and Err is context.DeadlineExceeded, as
// for a context.WithTimeout whose timeout elapsed. parent's own end is ignored.
//
// A context derived with context.WithCancel (an errgroup's) learns of it a moment
// later: code that holds one waits on its Done after calling pass.
func New(parent context.Context) (ctx context.Context, pass func()) {
	l := &limited{Context: parent, passed: make(chan struct{})}
	return l, sync.OnceFunc(func() { close(l.passed) })
}
