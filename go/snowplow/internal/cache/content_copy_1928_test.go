package cache

// content_copy_1928_test.go — #1928: when a reader may take a plain content copy.
// Mutations: each part of AcceptContentCopy's condition dropped → its line RED.

import (
	"context"
	"testing"
)

func TestAcceptContentCopy1928(t *testing.T) {
	ResetDepsForTest()
	t.Cleanup(ResetDepsForTest)
	d := Deps()
	copyOf := func(name string) *ResolvedEntry { // as a write under a fill records it
		e := &ResolvedEntry{}
		e.resolveStart, e.hasResolveStart = DepGenStartSeqFromContext(WithContentDepGenSink(context.Background(), c854GVR, "c854", name))
		return e
	}
	for _, name := range []string{"a", ""} { // one object, the list of its namespace
		for _, c := range []struct {
			what   string
			change func(e *ResolvedEntry)
			want   bool
		}{
			{"nothing changed", func(*ResolvedEntry) {}, true},
			{"something else changed", func(*ResolvedEntry) { d.bumpCoordinateGen(c854GVR, "elsewhere", "b") }, true},
			{"the object changed", func(*ResolvedEntry) { d.bumpCoordinateGen(c854GVR, "c854", "a") }, false},
			{"the type went away or came back", func(*ResolvedEntry) { d.bumpResourceTypeGen(c854GVR, true) }, false},
			{"nobody knows when it was read", func(e *ResolvedEntry) { e.hasResolveStart = false }, false},
		} {
			ctx := WithL1KeyContext(context.Background(), "L1_reader_1928")
			d.Record(context.Background(), "L1_holder_1928", c854GVR, "c854", "a") // both coordinates have a bucket
			d.RecordList(context.Background(), "L1_holder_1928", c854GVR, "c854")
			e := copyOf(name)
			c.change(e)
			if got := AcceptContentCopy(ctx, e, c854GVR, "c854", name); got != c.want {
				t.Errorf("object %q, %s: accepted %v, want %v", name, c.what, got, c.want)
			}
			dk := DepKey{GVR: c854GVR, Namespace: "c854", Name: name}
			if name == "" {
				dk.Name = listWildcard
			}
			if asOf, noted := depGenSinkFromContext(ctx).asOf[dk]; noted != c.want || (noted && asOf != e.resolveStart) {
				t.Errorf("object %q, %s: the reader's floor is %d (noted %v), want the copy's beginning %d only if it was accepted", name, c.what, asOf, noted, e.resolveStart)
			}
		}
	}
}
