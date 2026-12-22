package cache

import (
	"context"
	"testing"
)

// #1902 — Retryable is the Put gate's own "declined for now": only a failed
// resolve that a new run could make storable is kept out of the shared results.
func TestIssue1902_CaptureRetryable(t *testing.T) {
	for _, c := range []struct {
		name string
		rec  func(*PutGateCapture)
		want bool
	}{
		{"nothing recorded", func(*PutGateCapture) {}, false},
		{"a stage error", func(c *PutGateCapture) { c.stage.Bump("s", "cut") }, true},
		{"only a per-identity denial", func(c *PutGateCapture) { c.stage.Bump("s", "denied"); c.forbidden.BumpStage() }, false},
		{"a denial and a stage error", func(c *PutGateCapture) {
			c.stage.Bump("s", "denied")
			c.forbidden.BumpStage()
			c.stage.Bump("t", "cut")
		}, true},
		{"an external touch", func(c *PutGateCapture) { c.external.Bump() }, false},
		{"an external touch and a stage error", func(c *PutGateCapture) { c.external.Bump(); c.stage.Bump("s", "cut") }, false},
		{"a declared write and a stage error", func(c *PutGateCapture) { c.external.MarkDeclaredWrite(); c.stage.Bump("s", "refused") }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, capture := WithPutGateEffectsCapture(context.Background())
			c.rec(capture)
			if got := capture.Retryable(); got != c.want {
				t.Fatalf("Retryable() = %v, want %v", got, c.want)
			}
		})
	}
	if (*PutGateCapture)(nil).Retryable() {
		t.Fatal("a nil capture recorded nothing")
	}
}
