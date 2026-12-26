package schema

// client_left_2024_test.go — #2024: the shared CRD-schema fill is detached, so
// the context of a caller that left would not stop it. It is not started for one;
// a schema that is in memory is used.

import (
	"context"
	"errors"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue2024_NoSchemaIsReadForACallerThatLeft(t *testing.T) {
	s := newFill1318Server(t, false, "")
	setup1318(t, s) // the plural is known, the schema is not
	left, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ValidateObjectStatus(left, s.rc, fill1318Obj()); !errors.Is(err, context.Canceled) {
		t.Fatalf("RED: want the cancellation, got %v", err)
	}
	if n := s.crdGETs.Load(); n != 0 || crdSchemaFills.Load() != 0 {
		t.Fatalf("RED: %d CRD read(s), %d fill(s) for a caller that had left", n, crdSchemaFills.Load())
	}
	// CONTROL: a caller that stays reads it, and then it is in memory for anybody.
	if err := ValidateObjectStatus(context.Background(), s.rc, fill1318Obj()); err != nil || s.crdGETs.Load() != 1 {
		t.Fatalf("CONTROL: %v, %d CRD read(s)", err, s.crdGETs.Load())
	}
	if err := ValidateObjectStatus(left, s.rc, fill1318Obj()); err != nil || s.crdGETs.Load() != 1 {
		t.Fatalf("RED: a schema in memory needs no read: %v, %d CRD read(s)", err, s.crdGETs.Load())
	}
	// The plural of the type is asked for in the same way.
	cache.ResetPluralsStoreForTest()
	if err := ValidateObjectStatus(left, s.rc, fill1318Obj()); !errors.Is(err, context.Canceled) {
		t.Fatalf("RED: the type's plural was asked for a caller that had left (%v)", err)
	}
}
