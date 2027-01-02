package handlers

// refreshes_key_test.go — a page can name the parts of its subscription. Over the real
// chain: RefreshAuth, the handler, the bytes on the wire.

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

// part is one coordinate: the widget's name, and fields of its own on top.
type part struct {
	name string
	more map[string]any
}

func subOfParts(parts ...part) string {
	body := make([]map[string]any, len(parts))
	for i, p := range parts {
		body[i] = map[string]any{
			"class": "widgets", "group": panelGVR.Group, "version": panelGVR.Version,
			"resource": panelGVR.Resource, "namespace": evictTestNS, "name": p.name, "perPage": 5, "page": 1,
		}
		maps.Copy(body[i], p.more)
	}
	raw, _ := json.Marshal(body)
	return base64.StdEncoding.EncodeToString(raw)
}

// setupKeys is setup819 with a second binding, of a group the person is not in, and with the
// index built, so that nothing but changeKeys changes a key. The keys are at rest when it returns.
func setupKeys(t *testing.T, names ...string) *dynamicfake.FakeDynamicClient {
	t.Helper()
	dyn := setup819(t, names...)
	create819(t, dyn, crb819GVR, crb819("others", "others"))
	awaitPublished(t, "the other binding", hasCRB("others"))
	cache.SeedBindingsIndexFromSnapshotForTest(nil)
	settledKeys(t, "", names...)
	return dyn
}

// changeKeys gives every widget of the tab another key, and returns them when they stay.
func changeKeys(t *testing.T, dyn *dynamicfake.FakeDynamicClient, names ...string) map[string]string {
	t.Helper()
	before := widgetsKey819(t, names[0])
	create819(t, dyn, crb819GVR, crb819("devs-more", "devs"))
	awaitPublished(t, "the binding", hasCRB("devs-more"))
	return settledKeys(t, before, names...)
}

// settledKeys waits until the first widget's key is another one than before and has been
// the same for a quarter of a second: one change can move it twice.
func settledKeys(t *testing.T, before string, names ...string) map[string]string {
	t.Helper()
	last, since := before, time.Now()
	for deadline := time.Now().Add(15 * time.Second); last == before || time.Since(since) < 250*time.Millisecond; time.Sleep(10 * time.Millisecond) {
		if now := widgetsKey819(t, names[0]); now != last {
			last, since = now, time.Now()
		}
		if time.Now().After(deadline) {
			t.Fatal("HARNESS: the key did not change, or does not stay")
		}
	}
	out := map[string]string{}
	for _, n := range names {
		out[n] = widgetsKey819(t, n)
	}
	return out
}

// eventsOf waits until as many events have come as are wanted, and then for a moment more,
// for one too many. So a test waits long only when it is going to be red.
func eventsOf(frames <-chan wireFrame, want int, more time.Duration) (got []wireFrame) {
	for late := time.After(3 * time.Second); len(got) < want; {
		select {
		case f := <-frames:
			got = append(got, f)
		case <-late:
			return got
		}
	}
	for over := time.After(more); ; {
		select {
		case f := <-frames:
			got = append(got, f)
		case <-over:
			return got
		}
	}
}

// inOrder is what each event says, sorted.
func inOrder(events []wireFrame, says func(wireFrame) string) (out []string) {
	for _, f := range events {
		out = append(out, says(f))
	}
	slices.Sort(out)
	return out
}

func nameOf(f wireFrame) string { return f.key }

func framesAre(t *testing.T, frames <-chan wireFrame, what string, want ...string) {
	t.Helper()
	slices.Sort(want)
	if got := inOrder(eventsOf(frames, len(want), 150*time.Millisecond), nameOf); !slices.Equal(got, want) {
		t.Errorf("RED: %s: refresh events on %v, want %v", what, got, want)
	}
}

// framesSay is framesAre with the key that each event says the stream is on: "name key".
func framesSay(t *testing.T, frames <-chan wireFrame, what string, want ...string) {
	t.Helper()
	slices.Sort(want)
	got := inOrder(eventsOf(frames, len(want), 150*time.Millisecond), func(f wireFrame) string { return f.key + " " + f.on })
	if !slices.Equal(got, want) {
		t.Errorf("RED: %s: the events say %q, want %q", what, got, want)
	}
}

// armedNow reports which of the keys any open stream is armed on.
func armedNow(keys ...string) (out []string) {
	for _, k := range keys {
		if cache.HasRefreshSubscriber(k) {
			out = append(out, k)
		}
	}
	return out
}

const heldThen, servedNow = `{"v":1}`, `{"v":2}`

// `held` alone decides whether the tab missed something, also when the key is another one
// now. Only without it a changed key is an event: nobody knows what the tab holds. Every
// event comes on the key that was sent; the stream is armed on the derived one alone.
func TestRefreshesKey_EventsCarryTheKeyThatWasSent(t *testing.T) {
	for name, tc := range map[string]struct {
		held   any    // nil: the field is not sent
		cell   string // what the derived key serves; "": nothing is stored
		events int    // when the stream opens
	}{
		"held is served still":   {cache.ContentDigest([]byte(servedNow)), servedNow, 0},
		"held is served no more": {cache.ContentDigest([]byte(heldThen)), servedNow, 1},
		"no answer is stored":    {cache.ContentDigest([]byte(servedNow)), "", 1},
		"without held":           {nil, servedNow, 1},
	} {
		t.Run(name, func(t *testing.T) {
			const w = "key-one"
			dyn := setupKeys(t, w)
			sent := widgetsKey819(t, w)
			derived := changeKeys(t, dyn, w)[w]
			if tc.cell != "" {
				put1324(t, derived, w, tc.cell)
			} else {
				cache.ResolvedCache().DeleteForTest(derived) // of the case before
			}
			more := map[string]any{"key": sent}
			if tc.held != nil {
				more["held"] = tc.held
			}
			base := refreshServer(t)
			frames, cancel := openArmedStreamSub(t, base, subOfParts(part{w, more}), []string{derived})
			framesAre(t, frames, "the stream opens", slices.Repeat([]string{sent}, tc.events)...)
			if k := armedNow(sent); len(k) != 0 {
				t.Errorf("RED: the stream is armed on the key that was sent")
			}
			cache.PublishRefresh(derived)
			framesAre(t, frames, "a later change", sent)
			cache.PublishRefresh(sent)
			framesAre(t, frames, "somebody publishes on the key that was sent")
			cancel()
			awaitUnarmed1324(t, derived)

			// The tab has read the part again, and knows it by the new key now.
			put1324(t, derived, w, servedNow)
			again, cancelAgain := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{
				"key": derived, "held": cache.ContentDigest([]byte(servedNow)),
			}}), []string{derived})
			defer cancelAgain()
			framesAre(t, again, "the stream is opened again with the new key")
			cache.PublishRefresh(derived)
			framesAre(t, again, "a change after that", derived)
		})
	}
}

// An event under an old name: the next stream decides by `held`.
func TestRefreshesKey_AnEventDroppedForItsOldName(t *testing.T) {
	const w = "key-dropped"
	dyn := setupKeys(t, w)
	sent := widgetsKey819(t, w)
	derived := changeKeys(t, dyn, w)[w]
	put1324(t, derived, w, servedNow)
	base := refreshServer(t)
	for _, step := range []struct {
		what, key, held string
		want            []string
	}{
		{"under the old name, dropped", sent, heldThen, []string{sent}},
		{"under the new name, with the answer from before", derived, heldThen, []string{derived}},
		{"under the new name, with the answer of now", derived, servedNow, nil},
	} {
		frames, cancel := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{
			"key": step.key, "held": cache.ContentDigest([]byte(step.held)),
		}}), []string{derived})
		framesAre(t, frames, step.what, step.want...)
		cancel()
		awaitUnarmed1324(t, derived)
	}
}

// The key that was sent is the derived one: `held` alone decides, as without the field.
func TestRefreshesKey_TheSameKeyChangesNothing(t *testing.T) {
	names := []string{"key-same-none", "key-same-current", "key-same-behind"}
	setupKeys(t, names...)
	keys := make([]string, len(names))
	for i, n := range names {
		keys[i] = widgetsKey819(t, n)
		put1324(t, keys[i], n, servedNow)
	}
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(
		part{names[0], map[string]any{"key": keys[0]}},
		part{names[1], map[string]any{"key": keys[1], "held": cache.ContentDigest([]byte(servedNow))}},
		part{names[2], map[string]any{"key": keys[2], "held": cache.ContentDigest([]byte(heldThen))}},
	), keys)
	defer cancel()
	framesAre(t, frames, "no key has changed", keys[2])
}

// One widget four times on a page, under two names and once without: one change, each name
// once. And two widgets under one name, which no page has: one event each, never more than
// there are parts.
func TestRefreshesKey_EachNameOnceForAChange(t *testing.T) {
	names := []string{"key-a", "key-b"}
	dyn := setupKeys(t, names...)
	old := widgetsKey819(t, "key-a")
	now := changeKeys(t, dyn, names...)
	a, b, other := now["key-a"], now["key-b"], strings.Repeat("0a", 32)
	put1324(t, a, "key-a", servedNow)
	put1324(t, b, "key-b", servedNow)
	held := cache.ContentDigest([]byte(servedNow))
	named := func(name, key string) part { return part{name, map[string]any{"key": key, "held": held}} }
	base := refreshServer(t)
	frames, cancel := openArmedStreamSub(t, base, subOfParts(
		named("key-a", old), named("key-a", old), named("key-a", other), part{"key-a", nil}, named("key-b", old),
	), []string{a, b})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	cache.PublishRefresh(a)
	framesAre(t, frames, "one change of the widget with three names", old, other, a)
	cache.PublishRefresh(b)
	framesAre(t, frames, "one change of the other", old)
}

// The field is the client's text and goes into the stream. What has not the form of a key is
// as if it had not been sent: no error, and the events carry the derived key.
func TestRefreshesKey_OnlyTheFormOfAKeyIsSentBack(t *testing.T) {
	const w = "key-form"
	setupKeys(t, w)
	k := widgetsKey819(t, w)
	put1324(t, k, w, servedNow)
	base := refreshServer(t)
	good := strings.Repeat("0a", 32)
	for name, value := range map[string]any{
		"empty":             "",
		"too short":         good[1:],
		"too long":          good + "0",
		"capitals":          strings.ToUpper(good),
		"another letter":    good[1:] + "g",
		"a line of its own": good[:40] + "\n\ndata: more text\n\n",
		"a line at the end": good[1:] + "\n",
		"a number":          5,
		"null":              nil,
		"a list":            []string{good},
		"an object":         map[string]any{"key": good},
	} {
		t.Run(name, func(t *testing.T) {
			for held, want := range map[string][]string{"": nil, cache.ContentDigest([]byte(heldThen)): {k}} {
				sub := subOfParts(part{w, map[string]any{"key": value, "held": held}})
				if status, _, text := limitSend(t, base, http.MethodPost, decoded(t, sub)); status != http.StatusOK {
					t.Fatalf("RED: %d %q, want the field ignored", status, text)
				}
				frames, cancel := openArmedStreamSub(t, base, sub, []string{k})
				framesAre(t, frames, fmt.Sprintf("held %q", held), want...)
				cancel()
			}
		})
	}
	if !cache.IsResolvedKey(k) || !cache.IsResolvedKey(good) {
		t.Errorf("RED: %q has the form of a key", k)
	}
}

func decoded(t *testing.T, sub string) string {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(sub)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// The key of another widget, which another stream is armed on: it is a name for the one who
// sent it and nothing else.
func TestRefreshesKey_TheNameIsForItsSenderOnly(t *testing.T) {
	names := []string{"key-mine", "key-other"}
	setupKeys(t, names...)
	mine, other := widgetsKey819(t, names[0]), widgetsKey819(t, names[1])
	put1324(t, mine, names[0], servedNow)
	put1324(t, other, names[1], servedNow)
	base := refreshServer(t)
	theirs, cancelTheirs := openArmedStreamSub(t, base, subOfParts(part{names[1], nil}), []string{other})
	defer cancelTheirs()
	ours, cancelOurs := openArmedStreamSub(t, base, subOfParts(part{names[0], map[string]any{
		"key": other, "held": cache.ContentDigest([]byte(servedNow)),
	}}), []string{mine})
	defer cancelOurs()
	cache.PublishRefresh(other)
	framesAre(t, theirs, "a change of the other widget", other)
	framesAre(t, ours, "a change of the other widget, for the stream that only took its key for a name")
	cache.PublishRefresh(mine)
	framesAre(t, ours, "a change of our widget", other)
	framesAre(t, theirs, "a change of our widget, for the other stream")
}

// A full set: every part its event, once. When the first arrives, the stream is armed on all
// the derived keys already, so that no change in between is lost.
func TestRefreshesKey_AFullSet(t *testing.T) {
	names := make([]string, refreshSubMaxEntries)
	for i := range names {
		names[i] = fmt.Sprintf("key-full-%03d", i)
	}
	dyn := setupKeys(t, names...)
	sent, parts := make([]string, len(names)), make([]part, len(names))
	for i, n := range names {
		sent[i] = widgetsKey819(t, n)
		parts[i] = part{n, map[string]any{"key": sent[i]}}
	}
	now := changeKeys(t, dyn, names...)
	resp, cancel := openStream(t, refreshServer(t), "?sub="+subOfParts(parts...), func(req *http.Request) {
		req.Header.Set("Authorization", "Bearer "+mintToken(t, "userA"))
	})
	defer cancel()
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HARNESS: %d", resp.StatusCode)
	}
	end := time.AfterFunc(30*time.Second, cancel)
	defer end.Stop()
	var got []string
	for sc := bufio.NewScanner(resp.Body); len(got) < len(sent) && sc.Scan(); {
		k, isKey := strings.CutPrefix(sc.Text(), "data: ")
		if !isKey {
			continue
		}
		k, on, _ := strings.Cut(k, " ")
		if i := slices.Index(sent, k); i < 0 || on != now[names[i]] {
			t.Errorf("RED: an event says %q for the part %d, want its key of now", on, i)
		}
		if len(got) == 0 {
			if n := len(armedNow(slices.Collect(maps.Values(now))...)); n != len(now) {
				t.Errorf("RED: at the first event the stream is armed on %d of %d keys", n, len(now))
			}
		}
		got = append(got, k)
	}
	slices.Sort(got)
	slices.Sort(sent)
	if !slices.Equal(got, sent) {
		t.Errorf("RED: %d events, want one on each of the %d keys that were sent", len(got), len(sent))
	}
}

// The key changes while the stream is open: that event carries the name too.
func TestRefreshesKey_AChangeOfTheKeyOnAnOpenStream(t *testing.T) {
	const w = "key-open"
	dyn := setupKeys(t, w)
	k := widgetsKey819(t, w)
	put1324(t, k, w, servedNow)
	name := strings.Repeat("0a", 32)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(servedNow)),
	}}), []string{k})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	changeKeys(t, dyn, w)
	heard(t, frames, "the key has changed", name)
}

// Every change of the key: with a name each is an event, without one the first is, as before.
func TestRefreshesKey_EveryChangeOfTheKeyOnAnOpenStream(t *testing.T) {
	const w = "key-back"
	name := strings.Repeat("0a", 32)
	for what, more := range map[string]map[string]any{"with a name": {"key": name}, "without": nil} {
		t.Run(what, func(t *testing.T) {
			dyn := setupKeys(t, w)
			k := widgetsKey819(t, w)
			put1324(t, k, w, servedNow)
			held := map[string]any{"held": cache.ContentDigest([]byte(servedNow))}
			maps.Copy(held, more)
			frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, held}), []string{k})
			defer cancel()
			framesAre(t, frames, "the stream opens")
			withoutBinding(t, dyn, "devs-bind")
			if more == nil {
				framesAre(t, frames, "the first change", k)
			} else {
				heard(t, frames, "the first change", name)
			}
			create819(t, dyn, crb819GVR, crb819("devs-again", "devs"))
			awaitPublished(t, "the binding", hasCRB("devs-again"))
			if more == nil {
				framesAre(t, frames, "the second change")
			} else {
				heard(t, frames, "the second change", name)
			}
		})
	}
}

func deleteObject(t *testing.T, dyn *dynamicfake.FakeDynamicClient, name string) {
	t.Helper()
	if err := dyn.Resource(panelGVR).Namespace(evictTestNS).Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if _, p := cache.Global().LiveObject(panelGVR, evictTestNS, name); p == cache.ObjectAbsent {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("HARNESS: the object is still there")
		}
	}
}

func withoutBinding(t *testing.T, dyn *dynamicfake.FakeDynamicClient, name string) {
	t.Helper()
	if err := dyn.Resource(crb819GVR).Delete(context.Background(), name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	awaitPublished(t, "the binding removed", func(s *cache.RBACSnapshot) bool { return !hasCRB(name)(s) })
	time.Sleep(250 * time.Millisecond) // one change can move the class twice
}

// A part that is not served: no key stands for it, and one event comes for each stream, also
// if it is the only part. Without the field as before: skipped, and 400 for the only one.
func TestRefreshesKey_APartThatIsNotServed(t *testing.T) {
	for name, change := range map[string]func(*testing.T, *dynamicfake.FakeDynamicClient, string){
		"it does not exist": deleteObject,
		"it is not served": func(t *testing.T, dyn *dynamicfake.FakeDynamicClient, _ string) {
			withoutBinding(t, dyn, "devs-bind")
		},
	} {
		t.Run(name, func(t *testing.T) {
			const w = "key-gone"
			dyn := setupKeys(t, w)
			cache.MarkPhase1Done() // or the 400 would be the idle stream of a start
			t.Cleanup(cache.ResetPhase1DoneForTest)
			k := widgetsKey819(t, w)
			change(t, dyn, w)
			base := refreshServer(t)
			named := part{w, map[string]any{"key": k, "held": cache.ContentDigest([]byte(servedNow))}}
			for _, opening := range []string{"the first stream", "the second stream"} {
				if status, _, text := limitSend(t, base, http.MethodPost, decoded(t, subOfParts(named, named))); status != http.StatusOK {
					t.Fatalf("RED: %d %q, want 200", status, text)
				}
				frames, cancel := openArmedStreamSub(t, base, subOfParts(named, named), nil)
				framesAre(t, frames, opening, k)
				framesAre(t, frames, opening+", later")
				if n := armedNow(k); len(n) != 0 {
					t.Errorf("RED: the stream is armed on the key that was sent")
				}
				cancel()
			}
			if status, _, _ := limitSend(t, base, http.MethodPost, decoded(t, subOfParts(part{w, nil}))); status != http.StatusBadRequest {
				t.Errorf("RED: %d without the field, want 400", status)
			}
		})
	}
}

// A page without an answer for a part sends `held`: "none", and hears of the part at every
// opening. With the digest of the last answer it hears nothing where the content is the same
// again. Without `key` the event comes under the key of now.
func TestRefreshesKey_HeldNone(t *testing.T) {
	const w = "key-none"
	for _, class := range []string{"widgets", cache.CacheEntryClassWidgetContent} {
		for _, named := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, with a key %v", class, named), func(t *testing.T) {
				dyn := setupKeys(t, w)
				var keys []string
				store := evictionWiring(t, &keys)
				answer := func() (string, string) { // stores one, and returns its key and digest
					if class == "widgets" {
						k := widgetsKey819(t, w)
						put1324(t, k, w, servedNow)
						return k, cache.ContentDigest([]byte(servedNow))
					}
					k := expectedKey(t, w)
					keys = append(keys, k)
					store.PutResolved(fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: shell1328(), Inputs: &cache.ResolvedKeyInputs{
						CacheEntryClass: class, Group: panelGVR.Group, Version: panelGVR.Version, Resource: panelGVR.Resource,
						Namespace: evictTestNS, Name: w,
					}})
					return k, sharedDigest(t, k)
				}
				last, digest := answer()
				base := refreshServer(t)
				opening := func(what, held string, armed []string, want ...string) {
					t.Helper()
					more := map[string]any{"class": class, "held": held}
					if named {
						more["key"] = last
					}
					frames, cancel := openArmedStreamSub(t, base, subOfParts(part{w, more}), armed)
					framesAre(t, frames, what, want...)
					cancel()
					awaitUnarmed1324(t, last)
				}
				opening("the answer is current", digest, []string{last})
				withoutBinding(t, dyn, "devs-bind")
				if named {
					opening("not served", "none", nil, last)
				}
				create819(t, dyn, crb819GVR, crb819("devs-again", "devs"))
				awaitPublished(t, "the binding", hasCRB("devs-again"))
				settledKeys(t, "", w)
				now, again := answer()
				if again != digest || (now == last) != (class != "widgets") {
					t.Fatalf("HARNESS: the same content %v, the same key %v", again == digest, now == last)
				}
				name := now
				if named {
					name = last
				}
				opening("served again, held none", "none", []string{now}, name)
				awaitUnarmed1324(t, now)
				opening("served again, held from the last answer", digest, []string{now})
				awaitUnarmed1324(t, now)
			})
		}
	}
}

// A page that never had an answer for a part makes up a key, and guesses the class. It hears
// of the part at the opening and when a binding comes; a part that does not exist sounds the
// same. The answer then brings the key and the class, and with these there is no event.
func TestRefreshesKey_AKeyOfItsOwnMaking(t *testing.T) {
	const w = "key-own"
	name := strings.Repeat("0a", 32)
	for _, tc := range []struct{ class, widget string }{{"widgets", w}, {"widgets", "no-such-widget"}, {"restactions", w}} {
		t.Run(tc.class+", "+tc.widget, func(t *testing.T) {
			dyn := setupKeys(t, w)
			withoutBinding(t, dyn, "devs-bind")
			base := refreshServer(t)
			frames, cancel := openArmedStreamSub(t, base, subOfParts(part{tc.widget, map[string]any{
				"class": tc.class, "key": name, "held": "none",
			}}), nil)
			framesAre(t, frames, "the stream opens", name)
			framesAre(t, frames, "nothing has changed since")
			create819(t, dyn, crb819GVR, crb819("devs-again", "devs"))
			awaitPublished(t, "the binding", hasCRB("devs-again"))
			heard(t, frames, "the binding", name)
			framesAre(t, frames, "nothing has changed since the binding")
			cancel()

			// The page has read the part. It is one of the shared class.
			var keys []string
			store := evictionWiring(t, &keys)
			k := expectedKey(t, w)
			keys = append(keys, k)
			store.PutResolved(fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: shell1328(), Inputs: &cache.ResolvedKeyInputs{
				CacheEntryClass: cache.CacheEntryClassWidgetContent,
				Group:           panelGVR.Group, Version: panelGVR.Version, Resource: panelGVR.Resource,
				Namespace: evictTestNS, Name: w,
			}})
			again, cancelAgain := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{
				"class": cache.CacheEntryClassWidgetContent, "key": k, "held": sharedDigest(t, k),
			}}), []string{k})
			defer cancelAgain()
			framesAre(t, again, "with the key and the class of the answer")
		})
	}
}

// Beside a part that is served, too: each hears what concerns it.
func TestRefreshesKey_ANotServedPartBesideAServedOne(t *testing.T) {
	names := []string{"key-stays", "key-goes"}
	dyn := setupKeys(t, names...)
	stays, goes := widgetsKey819(t, names[0]), widgetsKey819(t, names[1])
	put1324(t, stays, names[0], servedNow)
	deleteObject(t, dyn, names[1])
	held := cache.ContentDigest([]byte(servedNow))
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(
		part{names[0], map[string]any{"key": stays, "held": held}},
		part{names[1], map[string]any{"key": goes, "held": held}},
		part{names[1], nil},
	), []string{stays})
	defer cancel()
	framesAre(t, frames, "the stream opens", goes)
	cache.PublishRefresh(stays)
	framesAre(t, frames, "a change of the one that stays", stays)
}

// While snowplow is still starting, a stream with a key opens and nothing is said. Then the
// stream becomes what it would have been.
func TestRefreshesKey_AStreamThatOpensTooEarly(t *testing.T) {
	names := []string{"key-early", "key-early-gone"}
	dyn := setupKeys(t, names...)
	k, gone := widgetsKey819(t, names[0]), widgetsKey819(t, names[1])
	deleteObject(t, dyn, names[1])
	put1324(t, k, names[0], servedNow)
	name := strings.Repeat("0a", 32)
	for class, k := range map[string]string{"widgets": k, cache.CacheEntryClassWidgetContent: storeShared(t, names[0])} {
		for what, partial := range map[string]*cache.RBACSnapshot{"no snapshot": nil, "one that is not complete": {}} {
			t.Run(class+", "+what, func(t *testing.T) {
				cache.PublishRBACSnapshotForTest(partial)
				frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(
					part{names[0], map[string]any{"class": class, "key": name, "held": cache.ContentDigest([]byte(heldThen))}},
					part{names[1], map[string]any{"class": class, "key": gone, "held": cache.ContentDigest([]byte(heldThen))}},
				), nil)
				framesAre(t, frames, "too early")
				cache.RebuildRBACSnapshotForTest(cache.Global())
				framesAre(t, frames, "snowplow has started", name, gone)
				if len(armedNow(k)) != 1 {
					t.Errorf("RED: the stream is not armed")
				}
				cache.PublishRefresh(k)
				framesAre(t, frames, "a later change", name)
				cancel()
				awaitUnarmed1324(t, k)
			})
		}
	}
}

// A shared part (widgetContent), served, not served and served again while the stream is open:
// one event for each. None for a change that does not concern the person.
func TestRefreshesKey_ASharedPartServedAndNotServed(t *testing.T) {
	const w = "key-shared"
	dyn := setupKeys(t, w)
	k := storeShared(t, w)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"class": cache.CacheEntryClassWidgetContent, "key": k, "held": sharedDigest(t, k),
	}}), []string{k})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	withoutBinding(t, dyn, "devs-bind")
	heard(t, frames, "not served", k)
	create819(t, dyn, crb819GVR, crb819("ops-only", "ops"))
	awaitPublished(t, "another binding", hasCRB("ops-only"))
	framesAre(t, frames, "a change that does not concern it")
	create819(t, dyn, crb819GVR, crb819("devs-again", "devs"))
	awaitPublished(t, "the binding", hasCRB("devs-again"))
	heard(t, frames, "served again", k)
}

// storeShared stores the shared answer of a widget and returns its key.
func storeShared(t *testing.T, name string) string {
	t.Helper()
	k := expectedKey(t, name)
	evictionWiring(t, &[]string{k}).PutResolved(fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: shell1328(), Inputs: &cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassWidgetContent,
		Group:           panelGVR.Group, Version: panelGVR.Version, Resource: panelGVR.Resource,
		Namespace: evictTestNS, Name: name,
	}})
	return k
}

// sharedDigest is the digest of what the person is served from the stored answer under k.
// The check of a stream that opens leaves it with the answer.
func sharedDigest(t *testing.T, k string) string {
	t.Helper()
	e, ok := cache.ResolvedCache().GetNoTouch(k)
	if !ok {
		t.Fatal("HARNESS: no answer is stored")
	}
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: "userA", Groups: []string{"devs"}}))
	dispatchers.BehindKeys(ctx, map[string]dispatchers.HeldDigests{k: {Class: cache.CacheEntryClassWidgetContent, Digests: []string{"none"}}})
	return e.ServedViewDigest(cache.ServedViewIdentityOf("userA", []string{"devs"}), func() (string, bool) {
		t.Fatal("HARNESS: the check has left no digest")
		return "", false
	})
}

// A client learns from every answer whether it may send the field.
func TestRefreshesKey_EveryAnswerSaysWhatItAccepts(t *testing.T) {
	const w = "key-accepts"
	setupKeys(t, w)
	cache.MarkPhase1Done()
	t.Cleanup(cache.ResetPhase1DoneForTest)
	base := refreshServer(t)
	for payload, want := range map[string]int{
		decoded(t, subOfParts(part{w, nil})): http.StatusOK,
		"[":                                  http.StatusBadRequest,
		"[" + strings.Repeat("{},", refreshSubMaxEntries) + "{}]": http.StatusRequestEntityTooLarge,
	} {
		status, head, _ := limitSend(t, base, http.MethodPost, payload)
		if got := head.Get("X-Snowplow-Refreshes-Accepts"); status != want || got != "key" {
			t.Errorf("RED: %d with %q, want %d with %q", status, got, want, "key")
		}
	}
}

// heard is framesAre for a change that can move the class twice: one event or two, on key.
// It returns the key that the last one says the stream is on.
func heard(t *testing.T, frames <-chan wireFrame, what, key string) (on string) {
	t.Helper()
	events := eventsOf(frames, 1, twice)
	got := inOrder(events, nameOf)
	if len(got) == 0 || len(got) > 2 || slices.ContainsFunc(got, func(k string) bool { return k != key }) {
		t.Errorf("RED: %s: refresh events on %v, want one or two on %s", what, got, key)
	}
	if len(events) == 0 {
		return ""
	}
	return events[len(events)-1].on
}

// twice is how long a test waits for the second event of a change that can bring two.
const twice = 400 * time.Millisecond

// saysNow checks what the last event says: the key that the stream is on, or "none". It is
// what the page compares its answer with.
func saysNow(t *testing.T, what, on, want string) {
	t.Helper()
	if want != "none" && len(armedNow(want)) != 1 {
		t.Errorf("RED: %s: the stream is not on the key of now", what)
	}
	if on != want {
		t.Errorf("RED: %s: the last event says %q, want %q", what, on, want)
	}
}

// The page is open while snowplow can't list the part's kind, and gets answers without a key
// meanwhile. When the kind can be listed again, the open stream doesn't say so. The page opens it
// again, with the key it had and without `held`: then the part is followed, and every change
// arrives. An event names the key of now if it is another one than the page's.
func TestRefreshesKey_AKindThatComesBack(t *testing.T) {
	for what, same := range map[string]bool{"the page has the key of now": true, "the page has another key": false} {
		t.Run(what, func(t *testing.T) {
			things := schema.GroupVersionResource{Group: panelGVR.Group, Version: panelGVR.Version, Resource: "things"}
			dyn := setupKeys(t, "key-kind-back")
			var back atomic.Bool
			dyn.PrependReactor("list", "things", func(k8stesting.Action) (bool, runtime.Object, error) {
				if back.Load() {
					return false, nil, nil // as any other kind
				}
				return true, nil, errors.New("not yet")
			})
			cache.MarkPhase1Done()
			t.Cleanup(cache.ResetPhase1DoneForTest)
			if _, err := dyn.Resource(things).Namespace(evictTestNS).Create(context.Background(), &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": things.Group + "/" + things.Version, "kind": "Thing",
				"metadata": map[string]any{"name": "one", "namespace": evictTestNS}, "spec": map[string]any{},
			}}, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			create819(t, dyn, cr819GVR, cr1328("things-reader", things.Group, "things", "get"))
			create819(t, dyn, crb819GVR, crb1328("things-bind", "userA", "things-reader"))
			awaitPublished(t, "the binding", hasCRB("things-bind"))
			base, name := refreshServer(t), strings.Repeat("0a", 32)
			sub := func() string { return subOfParts(part{"one", map[string]any{"resource": "things", "key": name}}) }

			frames, cancel := openArmedStreamSub(t, base, sub(), nil)
			defer cancel()
			framesSay(t, frames, what+": the kind can't be listed, the stream opens", name+" none")
			back.Store(true)
			for end := time.Now().Add(time.Minute); !cache.Global().IsServable(things); time.Sleep(10 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("HARNESS: the kind did not come back")
				}
			}
			framesAre(t, frames, what+": the kind is back, on the open stream")
			cancel()

			ctx := cache.WithInformerOnlyReads(xcontext.BuildContext(context.Background(),
				xcontext.WithUserInfo(jwtutil.UserInfo{Username: "userA", Groups: []string{"devs"}})))
			now, ok := dispatchers.DeriveSubscriptionKey(ctx, dispatchers.SubscriptionCoordinates{
				Class: "widgets", Group: things.Group, Version: things.Version, Resource: things.Resource,
				Namespace: evictTestNS, Name: "one", PerPage: 5, Page: 1,
			})
			if !ok || now == "" {
				t.Fatal("HARNESS: the kind is back, and the part has no key")
			}
			if same {
				name = now
			}
			again, cancelAgain := openArmedStreamSub(t, base, sub(), []string{now})
			defer cancelAgain()
			if same {
				framesAre(t, again, what+": the stream is opened again")
			} else {
				framesSay(t, again, what+": the stream is opened again", name+" "+now)
			}
			for range 2 {
				cache.PublishRefresh(now)
				framesSay(t, again, what+": a change after that", name+" "+now)
			}
		})
	}
}

// A part of a kind that snowplow can't list yet: one event when the stream opens. And the
// part is not forgotten.
func TestRefreshesKey_APartOfAKindThatIsNotThereYet(t *testing.T) {
	dyn := setupKeys(t, "key-of-another-kind")
	dyn.PrependReactor("list", "things", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("not yet")
	})
	cache.MarkPhase1Done()
	t.Cleanup(cache.ResetPhase1DoneForTest)
	create819(t, dyn, cr819GVR, cr1328("things-reader", panelGVR.Group, "things", "get"))
	create819(t, dyn, crb819GVR, crb1328("things-bind", "userA", "things-reader"))
	awaitPublished(t, "the binding", hasCRB("things-bind"))
	// Another binding is removed before the stream opens.
	create819(t, dyn, crb819GVR, crb1328("inside", "userA", "panel-reader"))
	awaitPublished(t, "the binding inside", hasCRB("inside"))
	withoutBinding(t, dyn, "inside")
	base, name := refreshServer(t), strings.Repeat("0a", 32)
	thing := map[string]any{"resource": "things"}
	if status, _, _ := limitSend(t, base, http.MethodPost, decoded(t, subOfParts(part{"one", thing}))); status != http.StatusBadRequest {
		t.Errorf("RED: %d without the field, want 400", status)
	}
	named := subOfParts(part{"one", map[string]any{"resource": "things", "key": name}})
	if status, _, text := limitSend(t, base, http.MethodPost, decoded(t, named)); status != http.StatusOK {
		t.Fatalf("RED: %d %q, want 200", status, text)
	}
	frames, cancel := openArmedStreamSub(t, base, named, nil)
	defer cancel()
	framesAre(t, frames, "the stream opens", name)
	framesAre(t, frames, "nothing has changed since")
	create819(t, dyn, crb819GVR, crb819("ops-only", "ops"))
	awaitPublished(t, "another binding", hasCRB("ops-only"))
	framesAre(t, frames, "a change that does not concern the person")
	withoutBinding(t, dyn, "things-bind")
	heard(t, frames, "a change that does", name)
}

// A shared part that is not served when the stream opens, then is, under the same key, so the
// page has no reason to open the stream again; its content changes; and it goes again.
func TestRefreshesKey_ASharedPartThatComesAndGoes(t *testing.T) {
	const w = "key-comes"
	dyn := setupKeys(t, w)
	var keys []string
	store := evictionWiring(t, &keys)
	k := expectedKey(t, w)
	keys = append(keys, k)
	store.PutResolved(fixtureStoreVerdict, k, &cache.ResolvedEntry{RawJSON: shell1328(), Inputs: &cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassWidgetContent,
		Group:           panelGVR.Group, Version: panelGVR.Version, Resource: panelGVR.Resource,
		Namespace: evictTestNS, Name: w,
	}})
	withoutBinding(t, dyn, "devs-bind")
	name := strings.Repeat("0a", 32)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{"class": "widgetContent", "key": name}}), nil)
	defer cancel()
	framesAre(t, frames, "the stream opens", name)
	create819(t, dyn, crb819GVR, crb819("devs-again", "devs"))
	awaitPublished(t, "the binding", hasCRB("devs-again"))
	heard(t, frames, "it is served", name)
	if len(armedNow(k)) != 1 {
		t.Errorf("RED: the stream is not armed on the part")
	}
	cache.PublishRefresh(k)
	framesAre(t, frames, "its content changes", name)
	withoutBinding(t, dyn, "devs-again")
	heard(t, frames, "it is served no more", name)
	create819(t, dyn, crb819GVR, crb819("devs-third", "devs"))
	awaitPublished(t, "the binding", hasCRB("devs-third"))
	heard(t, frames, "it is served again", name)
}

// moveClass moves the person's class with another binding, and returns the widget's key once
// it is at rest.
func moveClass(t *testing.T, dyn *dynamicfake.FakeDynamicClient, before, widget, binding string) string {
	t.Helper()
	create819(t, dyn, crb819GVR, crb819(binding, "devs"))
	awaitPublished(t, "the binding "+binding, hasCRB(binding))
	return settledKeys(t, before, widget)[widget]
}

// armedOn checks that the keys are all that any stream is armed on.
func armedOn(t *testing.T, what string, keys ...string) {
	t.Helper()
	if n, all := len(armedNow(keys...)), cache.RefreshBroadcasterStatsSnapshot().ArmedKeys; n != len(keys) || all != len(keys) {
		t.Errorf("RED: %s: armed on %d of the %d keys of now, and on %d in all", what, n, len(keys), all)
	}
}

// One stream, many changes of the key: the page hears each, and every change of the content
// after it, under the name it sent. Only the key of now stays armed.
//
// okf-feature: live-refresh
func TestRefreshesKey_TheStreamFollowsThePart(t *testing.T) {
	const w = "key-follow"
	dyn := setupKeys(t, w)
	key, name := widgetsKey819(t, w), strings.Repeat("0a", 32)
	put1324(t, key, w, servedNow)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(servedNow)),
	}}), []string{key})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	for i := range 3 {
		before := key
		key = moveClass(t, dyn, before, w, fmt.Sprintf("devs-%d", i))
		saysNow(t, fmt.Sprintf("change %d of the key", i), heard(t, frames, fmt.Sprintf("change %d of the key", i), name), key)
		armedOn(t, fmt.Sprintf("after change %d", i), key)
		cache.PublishRefresh(before)
		framesAre(t, frames, "somebody publishes on the key of before")
		cache.PublishRefresh(key)
		framesAre(t, frames, fmt.Sprintf("the content after change %d", i), name)
	}
	cancel()
	awaitUnarmed1324(t, key)
	armedOn(t, "the stream is closed")
}

// Not served, served again, then a change of the content.
//
// okf-feature: live-refresh
func TestRefreshesKey_TheContentOfAPartThatIsBack(t *testing.T) {
	const w = "key-is-back"
	dyn := setupKeys(t, w)
	k, name := widgetsKey819(t, w), strings.Repeat("0a", 32)
	put1324(t, k, w, servedNow)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(servedNow)),
	}}), []string{k})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	withoutBinding(t, dyn, "devs-bind")
	saysNow(t, "not served", heard(t, frames, "not served", name), "none")
	armedOn(t, "not served")
	create819(t, dyn, crb819GVR, crb819("devs-again", "devs"))
	awaitPublished(t, "the binding", hasCRB("devs-again"))
	now := settledKeys(t, "", w)[w]
	saysNow(t, "served again", heard(t, frames, "served again", name), now)
	armedOn(t, "served again", now)
	cache.PublishRefresh(now)
	framesAre(t, frames, "its content changes", name)
}

// frameWriter calls onFrame for each refresh frame, before it is written, with its first word.
type frameWriter struct {
	http.ResponseWriter
	onFrame func(name string)
}

func (w frameWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w frameWriter) Write(b []byte) (int, error) {
	if data, ok := strings.CutPrefix(string(b), "event: refresh\ndata: "); ok {
		name, _, _ := strings.Cut(strings.TrimSpace(data), " ")
		w.onFrame(name)
	}
	return w.ResponseWriter.Write(b)
}

func serverWith(t *testing.T, onFrame func(name string)) string {
	t.Helper()
	h := middleware.RefreshAuth(refreshTestKeys)(Refreshes())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { h.ServeHTTP(frameWriter{w, onFrame}, r) }))
	t.Cleanup(srv.Close)
	return srv.URL
}

// When the event for another key goes out, the stream is armed on that key already: what
// changes after the read that the event causes is not missed.
func TestRefreshesKey_ArmedBeforeTheEventIsWritten(t *testing.T) {
	const w = "key-order"
	dyn := setupKeys(t, w)
	k, name := widgetsKey819(t, w), strings.Repeat("0a", 32)
	put1324(t, k, w, servedNow)
	var written, armed atomic.Int64 // the events, and the last one before which the stream was armed on the key of then
	base := serverWith(t, func(string) {
		n := written.Add(1)
		if now := widgetsKey819(t, w); now != k && cache.HasRefreshSubscriber(now) {
			armed.Store(n)
		}
	})
	frames, cancel := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(servedNow)),
	}}), []string{k})
	defer cancel()
	moveClass(t, dyn, k, w, "devs-more")
	heard(t, frames, "another key", name)
	if written.Load() == 0 || armed.Load() != written.Load() {
		t.Errorf("RED: %d events, the last one with the stream armed on the key of then is number %d", written.Load(), armed.Load())
	}
}

// An event is on its way under the key of before when the key changes: the page hears of the
// part under its name, and never under a key it does not know. What the event says of the
// stream is from the moment when it is written.
func TestRefreshesKey_AnEventOnItsWayWhenTheKeyChanges(t *testing.T) {
	names := []string{"key-way-a", "key-way-b"}
	dyn := setupKeys(t, names...)
	a, b := widgetsKey819(t, names[0]), widgetsKey819(t, names[1])
	nameA, nameB := strings.Repeat("0a", 32), strings.Repeat("0b", 32)
	put1324(t, a, names[0], servedNow)
	put1324(t, b, names[1], servedNow)
	writing, goOn := make(chan struct{}), make(chan struct{})
	var once sync.Once
	base := serverWith(t, func(string) {
		once.Do(func() { close(writing); <-goOn })
	})
	held := cache.ContentDigest([]byte(servedNow))
	frames, cancel := openArmedStreamSub(t, base, subOfParts(
		part{names[0], map[string]any{"key": nameA, "held": held}},
		part{names[1], map[string]any{"key": nameB, "held": held}},
	), []string{a, b})
	defer cancel()
	cache.PublishRefresh(b)
	<-writing // the stream is busy with that event
	cache.PublishRefresh(a)
	now := moveClass(t, dyn, a, names[0], "devs-more")
	close(goOn)
	events := eventsOf(frames, 3, twice) // the one that was being written, and one for each part
	got := inOrder(events, nameOf)
	if !slices.Contains(got, nameA) || slices.ContainsFunc(got, func(k string) bool { return k != nameA && k != nameB }) {
		t.Errorf("RED: events on %v, want them on %s and %s only, and one on the first at least", got, nameA, nameB)
	}
	for _, f := range events {
		if f.key == nameA && f.on != now {
			t.Errorf("RED: the key has changed before the event is written, and it says %q, want %q", f.on, now)
		}
	}
}

// One widget three times on a page, under two names: the parts have one key, and go on
// together.
func TestRefreshesKey_TwoNamesFollowOneKey(t *testing.T) {
	const w = "key-two-names"
	dyn := setupKeys(t, w)
	key, a, b := widgetsKey819(t, w), strings.Repeat("0a", 32), strings.Repeat("0b", 32)
	put1324(t, key, w, servedNow)
	named := func(name string) part {
		return part{w, map[string]any{"key": name, "held": cache.ContentDigest([]byte(servedNow))}}
	}
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(named(a), named(b), named(a)), []string{key})
	defer cancel()
	for i := range 2 {
		key = moveClass(t, dyn, key, w, fmt.Sprintf("devs-%d", i))
		got := inOrder(eventsOf(frames, 2, twice), nameOf)
		if n := len(got) / 2; n < 1 || n > 2 || !slices.Equal(got, append(slices.Repeat([]string{a}, n), slices.Repeat([]string{b}, n)...)) {
			t.Errorf("RED: change %d of the key: events on %v, want one or two on each name", i, got)
		}
		armedOn(t, "both names", key)
		cache.PublishRefresh(key)
		framesAre(t, frames, "the content after it", a, b)
	}
}

// One widget with a name and once more without: the one without stays on its key and hears
// one event there, as a page that sends no key does. The other goes on.
func TestRefreshesKey_ANameBesideAPartWithout(t *testing.T) {
	const w = "key-beside"
	dyn := setupKeys(t, w)
	first, name := widgetsKey819(t, w), strings.Repeat("0a", 32)
	put1324(t, first, w, servedNow)
	held := cache.ContentDigest([]byte(servedNow))
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(
		part{w, map[string]any{"key": name, "held": held}}, part{w, map[string]any{"held": held}},
	), []string{first})
	defer cancel()
	key := first
	for i, without := range []int{1, 0} {
		key = moveClass(t, dyn, key, w, fmt.Sprintf("devs-%d", i))
		got := inOrder(eventsOf(frames, 1+without, twice), nameOf)
		named := slices.DeleteFunc(slices.Clone(got), func(k string) bool { return k != name })
		if len(got)-len(named) != without || len(named) < 1 || len(named) > 2 || without > 0 && !slices.Contains(got, first) {
			t.Errorf("RED: change %d of the key: events on %v, want one or two on the name and %d on %s", i, got, without, first)
		}
		armedOn(t, "the part without a name keeps its key", first, key)
		cache.PublishRefresh(key)
		framesAre(t, frames, "the content after it", name)
	}
	cache.PublishRefresh(first)
	framesSay(t, frames, "the key of the part without a name", first+" "+first)
}

// Two snowplows with other keys and other content: the page reads at one and has its stream
// at the other. No key it reads is ever one of the stream's, it opens the stream once, and
// every change at the snowplow of the stream arrives.
func TestRefreshesKey_ReadsAtAnotherSnowplow(t *testing.T) {
	const w = "key-elsewhere"
	dyn := setupKeys(t, w)
	key := widgetsKey819(t, w)
	put1324(t, key, w, servedNow)
	theirs := func(i int) string { return fmt.Sprintf("%064x", i+1) } // the key of the answer the page reads there
	before := cache.RefreshBroadcasterStatsSnapshot().StreamsClosedTotal
	name := theirs(0)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(heldThen)),
	}}), []string{key})
	defer cancel()
	framesAre(t, frames, "the stream opens", name)
	for i := range 3 {
		for range 2 { // the page reads another key there each time, and keeps its stream
			put1324(t, key, w, fmt.Sprintf(`{"here":%d}`, i))
			cache.PublishRefresh(key)
			framesAre(t, frames, "a change of the content here, the page holds "+theirs(i)[60:], name)
		}
		key = moveClass(t, dyn, key, w, fmt.Sprintf("devs-%d", i))
		heard(t, frames, "a change of the key here", name)
	}
	if now := cache.RefreshBroadcasterStatsSnapshot(); now.Subscribers != 1 || now.StreamsClosedTotal != before {
		t.Errorf("RED: %d streams are open and %d have ended, want the one", now.Subscribers, now.StreamsClosedTotal-before)
	}
}

// The key changes with the widget itself: the next event for the part takes the stream to the
// new key.
func TestRefreshesKey_TheKeyChangesWithTheWidget(t *testing.T) {
	const w = "key-widget"
	dyn := setupKeys(t, w)
	k, name := widgetsKey819(t, w), strings.Repeat("0a", 32)
	put1324(t, k, w, servedNow)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(servedNow)),
	}}), []string{k})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	now := otherExtras(t, dyn, k, w)
	cache.PublishRefresh(k) // what a refresh of the stored answer does, if the change was no event by itself
	events := eventsOf(frames, 1, twice)
	if len(events) == 0 {
		t.Fatal("RED: the widget has changed, and no event has come")
	}
	saysNow(t, "after an event", events[len(events)-1].on, now)
	armedOn(t, "after an event", now)
	cache.PublishRefresh(now)
	framesSay(t, frames, "a change of the content", name+" "+now)
	cache.PublishRefresh(k) // the page has nothing to do with the key of before any more
	framesAre(t, frames, "somebody publishes on the key of before")
}

// otherExtras gives the widget extras that are part of its key, and returns the new key.
func otherExtras(t *testing.T, dyn *dynamicfake.FakeDynamicClient, before, name string) string {
	t.Helper()
	panels := dyn.Resource(panelGVR).Namespace(evictTestNS)
	obj, err := panels.Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	obj = obj.DeepCopy()
	obj.Object["spec"] = map[string]any{"apiRef": map[string]any{"name": "any", "namespace": evictTestNS, "extras": map[string]any{"region": "eu"}}}
	if _, err := panels.Update(context.Background(), obj, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	return settledKeys(t, before, name)[name]
}

// openedAgain is the page whose answer came under the key now, while its stream is on another
// one. It opens the stream again with that key, as the guide says, and hears of every change.
func openedAgain(t *testing.T, base string, here *answers, frames <-chan wireFrame, cancel context.CancelFunc, before, now string) {
	t.Helper()
	framesAre(t, frames, "the page reads, and its answer has another key")
	here.change()
	framesAre(t, frames, "a change, and the stream is on the key of before")
	armedOn(t, "before the stream is opened again", before)
	cancel()
	awaitUnarmed1324(t, before)
	again, cancelAgain := openArmedStreamSub(t, base, subOfParts(part{here.name, map[string]any{
		"key": now, "held": cache.ContentDigest(here.stored[now]),
	}}), []string{now})
	defer cancelAgain()
	framesAre(t, again, "the stream is opened again")
	for range 2 {
		here.change()
		framesAre(t, again, "a change after that", now)
	}
}

// The widget is deleted, and created again before the page has read. The same widget has the
// same key, and the stream has stayed on it. With other extras it has another key, and the
// page learns it from its answer.
func TestRefreshesKey_AnObjectThatComesBack(t *testing.T) {
	for what, other := range map[string]bool{"as it was": false, "with other extras": true} {
		t.Run(what, func(t *testing.T) {
			const w = "key-object"
			dyn := setupKeys(t, w)
			here, k, name := answersFor(t, w), widgetsKey819(t, w), strings.Repeat("0a", 32)
			here.store(k, false)
			base := refreshServer(t)
			frames, cancel := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{
				"key": name, "held": cache.ContentDigest([]byte(`{"n":1}`)),
			}}), []string{k})
			defer cancel()
			framesAre(t, frames, "the stream opens")
			deleteObject(t, dyn, w)
			cache.Deps().OnDelete(panelGVR, evictTestNS, w) // nothing, if snowplow has dealt with it already
			if _, there := cache.ResolvedCache().GetNoTouch(k); there || len(here.marked) != 0 {
				t.Fatalf("HARNESS: the widget is deleted; its answer is still stored: %t, answers marked: %d", there, len(here.marked))
			}
			saysNow(t, "the widget is deleted", heard(t, frames, "the widget is deleted", name), k)
			armedOn(t, "the widget is deleted", k)

			putBack(t, dyn, w)
			now := widgetsKey819(t, w)
			if now != k {
				t.Fatalf("HARNESS: the same widget is back, and its key is %s, want %s", now, k)
			}
			if other {
				now = otherExtras(t, dyn, k, w)
			}
			drain1324(frames, 300*time.Millisecond)
			here.store(now, false) // the page reads
			if other {
				openedAgain(t, base, here, frames, cancel, k, now)
				return
			}
			framesAre(t, frames, "the page reads, and its answer is stored", name)
			for range 2 {
				here.change()
				framesAre(t, frames, "a change after that", name)
			}
		})
	}
}

// The key changes, and before the page reads, the widget gets other extras, so that it changes
// again. Nothing is stored under the key that the stream is on then: the page learns the next
// one from its answer.
func TestRefreshesKey_AnEditBeforeThePageReads(t *testing.T) {
	const w = "key-edited"
	dyn := setupKeys(t, w)
	here, k, name := answersFor(t, w), widgetsKey819(t, w), strings.Repeat("0a", 32)
	here.store(k, false)
	base := refreshServer(t)
	frames, cancel := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(`{"n":1}`)),
	}}), []string{k})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	k = moveClass(t, dyn, k, w, "devs-0")
	saysNow(t, "the key has changed", heard(t, frames, "the key has changed", name), k)
	now := otherExtras(t, dyn, k, w)
	framesAre(t, frames, "the widget is edited")
	here.store(now, false) // the page reads
	openedAgain(t, base, here, frames, cancel, k, now)
}

// A page opens before one of its widgets is created. The stream has no key for the part: the
// page opens it again once the widget is served, as the guide says. From then on every change
// arrives.
func TestRefreshesKey_AWidgetThatIsCreatedLater(t *testing.T) {
	const w = "key-later"
	dyn := setupKeys(t, "key-there")
	base, name := refreshServer(t), strings.Repeat("0a", 32)
	frames, cancel := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{"key": name, "held": "none"}}), nil)
	framesAre(t, frames, "the stream opens", name)
	putBack(t, dyn, w)
	framesAre(t, frames, "the widget is created")
	here, k := answersFor(t, w), widgetsKey819(t, w)
	here.store(k, false) // the page reads
	framesAre(t, frames, "its answer is stored")
	here.change()
	framesAre(t, frames, "a change on the stream of before")
	cancel()

	again, cancelAgain := openArmedStreamSub(t, base, subOfParts(part{w, map[string]any{
		"key": k, "held": cache.ContentDigest([]byte(`{"n":2}`)),
	}}), nil)
	defer cancelAgain()
	framesAre(t, again, "the stream is opened again")
	armedOn(t, "the stream is opened again", k)
	for range 2 {
		here.change()
		framesAre(t, again, "a change after that", k)
	}
}

// answers are the stored answers for one widget, with what tells a stream of a change of
// their content: a change marks the answers that depend on the widget, and for each one the
// new content is stored and announced. What isn't stored isn't marked.
type answers struct {
	t      *testing.T
	name   string
	marked chan string
	n      int
	stored map[string][]byte // the newest content under each key
}

func answersFor(t *testing.T, name string) *answers {
	t.Helper()
	a := &answers{t: t, name: name, marked: make(chan string, 64), stored: map[string][]byte{}}
	cache.Deps().SetStore(cache.ResolvedCache()) // as snowplow has it: a deletion removes the widget's answer, and is no change of it
	cache.Deps().SetRefreshHook(func(key string, _ schema.GroupVersionResource) { a.marked <- key })
	return a
}

// store stores new content, as the end of a /call does, or that of the warm-up before
// snowplow is ready.
func (a *answers) store(key string, warmUp bool) {
	a.t.Helper()
	a.n++
	ctx, store := cache.WithDepGenSink(context.Background()), cache.ResolvedCache()
	entry := &cache.ResolvedEntry{RawJSON: fmt.Appendf(nil, `{"n":%d}`, a.n), Inputs: &cache.ResolvedKeyInputs{
		CacheEntryClass: "widgets", Group: panelGVR.Group, Version: panelGVR.Version, Resource: panelGVR.Resource,
		Namespace: evictTestNS, Name: a.name,
	}}
	var put cache.PutOutcome
	if warmUp {
		put = store.PutResolvedThenRemark(ctx, fixtureStoreVerdict, key, entry)
	} else {
		put = store.PutResolvedIfGenOutcome(ctx, fixtureStoreVerdict, key, entry, store.CaptureGen(key))
	}
	if !put.Stored() {
		a.t.Fatal("HARNESS: the answer was not stored")
	}
	a.stored[key] = entry.RawJSON
	cache.Deps().Record(ctx, key, panelGVR, evictTestNS, a.name)
	cache.PublishPutIfSubscribed(key, put)
}

// change changes what the answers depend on.
func (a *answers) change() {
	a.t.Helper()
	cache.Deps().OnUpdate(panelGVR, evictTestNS, a.name)
	for {
		select {
		case key := <-a.marked:
			a.store(key, false)
		case <-time.After(100 * time.Millisecond):
			return
		}
	}
}

// The page reads at another snowplow, and this one, which has its stream, has no stored
// answer for the part. It has nothing to follow then: one event when the stream opens, and
// the next when an answer is stored here, by a read or by the warm-up. From then on every
// change arrives. All on one stream.
func TestRefreshesKey_ASnowplowWithoutAnAnswer(t *testing.T) {
	for what, warmUp := range map[string]bool{"a read lands here": false, "the warm-up": true} {
		t.Run(what, func(t *testing.T) {
			const w = "key-no-answer"
			setupKeys(t, w)
			here, k, name := answersFor(t, w), widgetsKey819(t, w), strings.Repeat("0a", 32)
			frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
				"key": name, "held": cache.ContentDigest([]byte(servedNow)),
			}}), []string{k})
			defer cancel()
			framesAre(t, frames, "the stream opens", name)
			ended := cache.RefreshBroadcasterStatsSnapshot().StreamsClosedTotal
			for range 3 {
				here.change()
				framesAre(t, frames, "a change, and no answer is stored here")
			}
			here.store(k, warmUp)
			framesAre(t, frames, "an answer is stored here", name)
			for range 3 {
				here.change()
				framesAre(t, frames, "a change, and an answer is stored here", name)
			}
			if now := cache.RefreshBroadcasterStatsSnapshot(); now.Subscribers != 1 || now.StreamsClosedTotal != ended {
				t.Errorf("RED: %d streams are open and %d have ended, want the one", now.Subscribers, now.StreamsClosedTotal-ended)
			}
		})
	}
}

// One snowplow. After a change of the key nothing is stored under the new one: the event
// makes the page read, the answer is stored, and later changes arrive. If the part is not
// served, or its answer isn't stored, the next event comes with the next change of its key, or
// when an answer is stored, whoever asked for it.
//
// The key of the answer is derived anew when the page reads, as for a subscription. That a
// /call has the same one is shown elsewhere (refresh_subscription_key_parity_test.go). If the
// widget has changed in between, it is another one than the stream's: AnEditBeforeThePageReads.
func TestRefreshesKey_TheReadAfterAChangeOfTheKey(t *testing.T) {
	const w = "key-read-again"
	dyn := setupKeys(t, w)
	here, k, name := answersFor(t, w), widgetsKey819(t, w), strings.Repeat("0a", 32)
	here.store(k, false)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(`{"n":1}`)),
	}}), []string{k})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	here.change()
	framesAre(t, frames, "a change under the first key", name)

	k = moveClass(t, dyn, k, w, "devs-0")
	saysNow(t, "nothing is stored under the new key", heard(t, frames, "the key has changed", name), k)
	here.store(widgetsKey819(t, w), false) // the page reads
	framesAre(t, frames, "its answer is stored", name)
	armedOn(t, "its answer is stored", k)
	for range 2 {
		here.change()
		framesAre(t, frames, "a change under the new key", name)
	}

	k = moveClass(t, dyn, k, w, "devs-1")
	heard(t, frames, "the key has changed again", name)
	here.change() // the page has read, and nothing is stored under the new key
	framesAre(t, frames, "a change, and the answer was not stored")
	k = moveClass(t, dyn, k, w, "devs-2")
	heard(t, frames, "and once more", name)
	here.store(widgetsKey819(t, w), false)
	framesAre(t, frames, "an answer is stored", name)
	here.change()
	framesAre(t, frames, "a change after that", name)
}

// While the RBAC snapshot is not complete no key is derived, so the stream stays as it is.
func TestRefreshesKey_ASnapshotThatIsNotComplete(t *testing.T) {
	const w = "key-not-complete"
	setupKeys(t, w)
	k, name := widgetsKey819(t, w), strings.Repeat("0a", 32)
	put1324(t, k, w, servedNow)
	frames, cancel := openArmedStreamSub(t, refreshServer(t), subOfParts(part{w, map[string]any{
		"key": name, "held": cache.ContentDigest([]byte(servedNow)),
	}}), []string{k})
	defer cancel()
	framesAre(t, frames, "the stream opens")
	cache.PublishRBACSnapshotForTest(&cache.RBACSnapshot{})
	cache.PublishRefresh(k)
	framesAre(t, frames, "a change of the content", name)
	armedOn(t, "the snapshot is not complete", k)
	cache.RebuildRBACSnapshotForTest(cache.Global())
	drain1324(frames, twice)
	cache.PublishRefresh(k)
	framesAre(t, frames, "the snapshot is complete, and the same", name)
}

// Move changes an open stream: it is armed on the new keys and no more on the old ones,
// frames that waited for those are withdrawn, and nothing is offered: the caller writes.
func TestRefreshesKey_MoveOnAnOpenStream(t *testing.T) {
	setupKeys(t, "key-move")
	keys, armed := make([]string, 200), map[string]struct{}{}
	for i := range keys {
		keys[i] = fmt.Sprintf("%064x", i)
		armed[keys[i]] = struct{}{}
	}
	stream := cache.SubscribeRefreshStreamAs("", armed)
	defer stream.Unsub()
	stream.CatchUp(nil) // the opening is over
	for _, k := range keys {
		cache.PublishRefresh(k) // nobody reads: more than the channel holds waits
	}
	last, a, b, late := keys[199], strings.Repeat("0a", 32), strings.Repeat("0b", 32), strings.Repeat("0c", 32)
	before := cache.RefreshBroadcasterStatsSnapshot()
	stream.Move([]string{a, b}, keys[:199])
	armedOn(t, "after the move", a, b, last)
	var got []string
	for wait := time.After(150 * time.Millisecond); wait != nil; {
		select {
		case k := <-stream.Keys:
			got = append(got, k)
		case <-wait:
			wait = nil
		}
	}
	if len(got) == 0 || len(got) > 100 || got[len(got)-1] != last || slices.Contains(got, a) || slices.Contains(got, b) {
		t.Errorf("RED: %d events, want those that were in the channel already, and the one on the key that stays", len(got))
	}
	after := cache.RefreshBroadcasterStatsSnapshot()
	if n := after.RotationAnnounced - before.RotationAnnounced; n != 2 {
		t.Errorf("RED: %d are counted, want 2", n)
	}
	stream.Unsub()
	stream.Move([]string{late}, nil)
	armedOn(t, "after the end of the stream")
}
