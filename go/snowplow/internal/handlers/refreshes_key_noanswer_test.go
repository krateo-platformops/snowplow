package handlers

import (
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// TestRefreshesKey_ASharedPartThatComesAndGoes, but nobody has read the part before, so no
// answer is stored when it becomes served.
func TestRefreshesKey_ASharedPartThatComesWithoutAnAnswer(t *testing.T) {
	const w = "key-comes-no-answer"
	dyn := setupKeys(t, w)
	var keys []string
	store := evictionWiring(t, &keys)
	k := expectedKey(t, w)
	keys = append(keys, k)
	noAnswer := func(when string) {
		t.Helper()
		if _, stored := store.GetNoTouch(k); stored {
			t.Fatalf("HARNESS: %s an answer is stored", when)
		}
	}
	noAnswer("at the start")
	withoutBinding(t, dyn, "devs-bind")
	name := strings.Repeat("0a", 32)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{"class": "widgetContent", "key": name}}), nil)
	defer cancel()
	framesAre(t, frames, "the stream opens", name)
	create819(t, dyn, crb819GVR, crb819("devs-again", "devs"))
	awaitPublished(t, "the binding", hasCRB("devs-again"))
	heard(t, frames, "it is served", name)
	noAnswer("after the event")
	if len(armedNow(k)) != 1 {
		t.Errorf("RED: the stream is not armed on the part")
	}
	// The page has read the part, which stores the answer; from here on as with one.
	store.PutResolved(fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: shell1328(), Inputs: &cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassWidgetContent,
		Group:           panelGVR.Group, Version: panelGVR.Version, Resource: panelGVR.Resource,
		Namespace: evictTestNS, Name: w,
	}})
	cache.PublishRefresh(k)
	framesAre(t, frames, "its content changes", name)
	withoutBinding(t, dyn, "devs-again")
	heard(t, frames, "it is served no more", name)
	create819(t, dyn, crb819GVR, crb819("devs-third", "devs"))
	awaitPublished(t, "the binding", hasCRB("devs-third"))
	heard(t, frames, "it is served again", name)
}
