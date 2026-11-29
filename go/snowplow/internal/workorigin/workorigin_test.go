package workorigin

import (
	"context"
	"testing"
)

// The origin does not depend on the order the markers are stamped in.
func TestPrecedenceIsOrderIndependent(t *testing.T) {
	for i, hi := range All {
		for _, lo := range All[:i] {
			if rank(hi) == rank(lo) {
				continue
			}
			a := Stamp(Stamp(context.Background(), lo), hi)
			b := Stamp(Stamp(context.Background(), hi), lo)
			if From(a) != hi || From(b) != hi {
				t.Errorf("%s over %s: got %s / %s", hi, lo, From(a), From(b))
			}
		}
	}
}

func TestUnstampedAndNilAreUnknown(t *testing.T) {
	if From(context.Background()) != Unknown || From(nil) != Unknown { //nolint:staticcheck
		t.Fatal("an unstamped ctx must read unknown")
	}
}
