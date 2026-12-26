package pagebudget

import (
	"context"
	"errors"
	"testing"
	"time"
)

// #2024 — Outlive drops only the cancellation; CallerLeft tells a caller that left
// from a deadline.
func TestIssue2024_OutliveAndCallerLeft(t *testing.T) {
	type k struct{}
	ctx, cancel := context.WithCancel(WithCustomer(context.WithValue(context.Background(), k{}, "v"), time.Now()))
	if CallerLeft(ctx) != nil || CallerLeft(nil) != nil { //nolint:staticcheck // the nil guard is the point
		t.Fatal("nobody left")
	}
	out := Outlive(ctx)
	cancel()
	if !errors.Is(CallerLeft(ctx), context.Canceled) {
		t.Fatalf("the caller left: %v", CallerLeft(ctx))
	}
	b, _ := From(ctx)
	if got, ok := From(out); !ok || got != b || out.Value(k{}) != "v" || out.Err() != nil || CallerLeft(out) != nil {
		t.Fatal("Outlive must keep every value, the budget included, and drop the cancellation")
	}
	late, cancelLate := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelLate()
	if late.Err() == nil || CallerLeft(late) != nil {
		t.Fatal("a deadline that passed is not a caller that left")
	}
}
