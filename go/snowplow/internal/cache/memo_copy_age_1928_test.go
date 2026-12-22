package cache

// memo_copy_age_1928_test.go — #1928: a resolve memo knows how old the copies were that an
// answer was built from, also when they are older than the answer's own beginning.
//
//	M1  a change between the copy's read and the answer's beginning makes the entry
//	    unusable, although the answer's stamp has the change's own number;
//	M2  whoever takes the entry over is checked against the copy's age, not the stamp's;
//	M3  the entry keeps only ages of the answer's own dependencies, and only older ones.
//
// Mutations: judge the entry by its stamp alone → M1 RED; do not replay the ages → M2 RED.

import (
	"context"
	"testing"
)

func TestMemoKeepsCopyAge1928(t *testing.T) {
	ResetDepsForTest()
	t.Cleanup(ResetDepsForTest)
	d := Deps()
	dep := DepKey{GVR: c854GVR, Namespace: "c854", Name: "a"}
	other := DepKey{GVR: c854GVR, Namespace: "c854", Name: "b"}
	for _, dk := range []DepKey{dep, other} { // both have a bucket
		d.Record(context.Background(), "L1_holder_1928", dk.GVR, dk.Namespace, dk.Name)
	}
	store := func(m *SeedResolveMemo, asOf uint64) (stamp uint64) {
		ctx := WithL1KeyContext(context.Background(), "L1_producer_1928") // the answer begins
		stamp, _ = DepGenStartSeqFromContext(ctx)
		NoteContentAsOf(ctx, dep.GVR, dep.Namespace, dep.Name, asOf)
		NoteContentAsOf(ctx, other.GVR, other.Namespace, other.Name, asOf)
		ages := CopyAgesFromContext(ctx, []DepKey{dep}, stamp)
		if ages == nil || len(ages.deps) != 1 || ages.deps[0] != dep || ages.asOf[0] != asOf {
			t.Fatalf("M3 RED: the ages are %+v, want %d for %v only", ages, asOf, dep)
		}
		if CopyAgesFromContext(ctx, []DepKey{dep}, asOf) != nil {
			t.Fatal("M3 RED: an age that is not older than the stamp was kept")
		}
		m.StoreLayeredWithStates("k", "", []byte(`{"v":1}`), []DepKey{dep}, nil, stamp, nil, PutGateEffects{Ages: ages})
		return stamp
	}

	read := DepGenEpochNow()
	d.bumpCoordinateGen(c854GVR, "elsewhere", "x") // time passes, the object does not change
	m := NewSeedResolveMemo()
	stamp := store(m, read)
	if stamp <= read {
		t.Fatalf("PRECONDITION: the answer began at %d, not after the copy was read at %d", stamp, read)
	}
	_, _, _, _, _, effects, ok := m.LoadLayeredWithStates("k", "")
	if !ok {
		t.Fatal("CONTROL: nothing changed and the entry is not used")
	}
	hitter := WithL1KeyContext(context.Background(), "L1_hitter_1928")
	effects.Replay(hitter)
	if got, noted := depGenSinkFromContext(hitter).asOf[dep]; !noted || got != read {
		t.Errorf("M2 RED: the hitter is checked from %d (noted %v), want from %d, when the copy was read", got, noted, read)
	}

	read = DepGenEpochNow()
	d.bumpCoordinateGen(dep.GVR, dep.Namespace, dep.Name) // the change; an answer that begins now has its number
	m = NewSeedResolveMemo()
	store(m, read)
	if _, _, _, _, _, _, ok := m.LoadLayeredWithStates("k", ""); ok {
		t.Error("M1 RED: an answer built from the copy before the change is handed on")
	}
}
