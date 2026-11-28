package cache

import (
	"context"
	"log/slog"
	"strings"
	"testing"
)

// D9: the terminal write feeds the entry's schema into first_diff_path: a
// widget body names its declared keys, a restactions body only the structure.
func TestAuditDetail603_D9_WouldChangeLineBodyPathUsesTheEntrySchema(t *testing.T) {
	gvr := gvrOf("g.example", "v1", "cards")
	crd := flexCRD(gvr)
	registerCRDPathSchemas(crd)
	t.Cleanup(func() { forgetCRDPathSchemas(crd) })
	sink := &lockedLog765{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(sink, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	t.Setenv("CACHE_ENABLED", "true")
	resetRefresherForTest()
	t.Cleanup(resetRefresherForTest)
	for _, c := range []struct{ class, want string }{
		{"widgets", `"first_diff_path":"$.spec.phase"`},
		{"restactions", `"first_diff_path":"$[*][*]"`},
	} {
		prior := &ResolvedEntry{RawJSON: []byte(`{"spec":{"phase":"p1"}}`),
			Inputs: &ResolvedKeyInputs{CacheEntryClass: c.class, Group: gvr.Group, Version: gvr.Version, Resource: gvr.Resource, Namespace: "ns", Name: "n"}}
		key := "L1_d9_" + c.class
		ctx := WithNarrowAuditAvoidOnlyForTest(context.Background(), key)
		NoteNarrowAuditWrite(ctx, key, prior, true, []byte(`{"spec":{"phase":"p2"}}`), true)
		if !strings.Contains(sink.String(), c.want) {
			t.Fatalf("D9 RED (%s): want %s in:\n%s", c.class, c.want, sink.String())
		}
	}
}
