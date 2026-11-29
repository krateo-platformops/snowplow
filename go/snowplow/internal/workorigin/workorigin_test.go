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

// Every member of the closed set is ranked and appears once, so an origin
// added to All without a rank (it would read unknown) or twice fails here.
func TestEveryOriginIsRankedOnce(t *testing.T) {
	seen := map[string]bool{}
	for _, o := range All {
		if seen[o] {
			t.Errorf("%s appears twice in All", o)
		}
		seen[o] = true
		if o != Unknown && rank(o) == 0 {
			t.Errorf("%s is in All but has no rank", o)
		}
	}
	if Count != len(seen) {
		t.Errorf("Count %d, distinct origins %d", Count, len(seen))
	}
}

// The decorator's per-origin cache is sized by Count: Index never exceeds it.
func TestIndexIsInsideCount(t *testing.T) {
	for _, o := range All {
		ctx := Stamp(context.Background(), o)
		if i := Index(ctx); i < 0 || i >= Count {
			t.Errorf("%s: index %d outside [0,%d)", o, i, Count)
		}
	}
}
