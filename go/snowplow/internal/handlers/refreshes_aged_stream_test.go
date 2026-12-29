// refreshes_aged_stream_test.go — a stream that opens on keys whose stored answers are too
// old by then. The REAL chain: RefreshAuth → Refreshes → validateSubscription → subscribe →
// ArmGated → Behind → CatchUp → the bytes on the wire. Reading such an answer removes it,
// which is told; the catch-up then finds it absent. One arm writes at most one frame per
// key (#1325), and every key gets its frame.

package handlers

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestRefreshesAged_OneArmWritesOneFramePerKey(t *testing.T) {
	for _, tc := range []struct {
		name, class string
		n           int
		held        bool // the page says what it holds (#1324)
	}{
		{"one widget", "widgets", 1, true},
		// ArmGated reads these before the catch-up does.
		{"one widget content", cache.CacheEntryClassWidgetContent, 1, true},
		{"one widget content, nothing held", cache.CacheEntryClassWidgetContent, 1, false},
		{"thirty widget contents", cache.CacheEntryClassWidgetContent, 30, true},
		// More than go out at once (10), and more than the stream's buffer holds (64).
		{"thirty widgets", "widgets", 30, true},
		{"eighty widgets", "widgets", 80, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			names := make([]string, tc.n)
			for i := range names {
				names[i] = fmt.Sprintf("aged-%02d", i)
			}
			setup819(t, names...)
			var keys []string
			store := evictionWiring(t, &keys)
			body := []byte(`{"v":1}`)
			coords := make([]map[string]any, 0, tc.n)
			for _, n := range names {
				key := ""
				if tc.class == "widgets" {
					key = widgetsKey819(t, n)
				} else {
					key = expectedKey(t, n)
				}
				keys = append(keys, key)
				store.PutResolved(fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: body, Inputs: &cache.ResolvedKeyInputs{
					CacheEntryClass: tc.class, Group: panelGVR.Group, Version: panelGVR.Version, Resource: panelGVR.Resource,
					Namespace: evictTestNS, Name: n,
				}})
				if !store.Has(key) {
					t.Fatal("PRECONDITION: the answer is stored")
				}
				c := map[string]any{
					"class": tc.class, "group": panelGVR.Group, "version": panelGVR.Version,
					"resource": panelGVR.Resource, "namespace": evictTestNS, "name": n, "perPage": 5, "page": 1,
				}
				if tc.held {
					c["held"] = cache.ContentDigest(body)
				}
				coords = append(coords, c)
			}
			raw, err := json.Marshal(coords)
			if err != nil {
				t.Fatal(err)
			}
			// Nothing records what these answers depend on, so they have an age limit.
			t.Cleanup(store.SetClockForTest(func() time.Time { return time.Now().Add(2 * time.Hour) }))
			before := store.Stats().EvictTTLTotal

			frames, cancel := openArmedStreamSub(t, refreshServer(t), base64.StdEncoding.EncodeToString(raw), keys)
			defer cancel()
			got := map[string]int{}
			// At the pace of evictions thirty would take 4 seconds.
			for _, k := range drain1324(frames, 2500*time.Millisecond) {
				got[k]++
			}
			if d := store.Stats().EvictTTLTotal - before; d != uint64(tc.n) {
				t.Fatalf("PRECONDITION: opening the stream removed %d answers for their age, want %d", d, tc.n)
			}
			twice, missing := 0, 0
			for _, k := range keys {
				switch {
				case got[k] == 0:
					missing++
				case got[k] > 1:
					twice++
				}
			}
			if twice != 0 || missing != 0 || len(got) != tc.n {
				t.Fatalf("RED: of %d keys %d got more than one frame and %d none within 2.5 seconds (%d keys heard)", tc.n, twice, missing, len(got))
			}
		})
	}
}
