package handlers

// refreshes_limit_test.go — how much one /refreshes subscription may hold: the two
// limits stand on every answer, both are inclusive, and what is over one is refused
// with 413 instead of being cut.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// What the two headers say and what a page relies on: numbers, not the constants of the
// code, for a change of either is a change of what a page may send.
const limitBytes, limitEntries = 524288, 512

// limitSend subscribes with payload on method and returns the answer's status, its
// headers and, unless it is a stream, its text. A stream stays open until the test ends.
func limitSend(t *testing.T, base, method, payload string) (int, http.Header, string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	url, body := base+"/refreshes", io.Reader(nil)
	if method == http.MethodPost {
		body = strings.NewReader(payload)
	} else {
		url += "?sub=" + base64.RawURLEncoding.EncodeToString([]byte(payload))
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+mintToken(t, "userA"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("no answer: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	if resp.StatusCode == http.StatusOK {
		return resp.StatusCode, resp.Header, ""
	}
	text, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("the answer does not end: %v", err)
	}
	return resp.StatusCode, resp.Header, string(text)
}

// limitTexts is the entry of each of the widgets that setup819 made of names.
func limitTexts(names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		b, _ := json.Marshal(map[string]any{
			"class": "widgets", "group": panelGVR.Group, "version": panelGVR.Version,
			"resource": panelGVR.Resource, "namespace": evictTestNS, "name": n, "perPage": 5, "page": 1,
		})
		out[i] = string(b)
	}
	return out
}

func limitNames(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("limit-%03d", i)
	}
	return out
}

func TestRefreshesLimit_AtTheLimitAcceptedAboveItRefused(t *testing.T) {
	names := limitNames(limitEntries + 1)
	setup819(t, names...)
	entries, keys := limitTexts(names), make([]string, len(names))
	for i, n := range names {
		keys[i] = widgetsKey819(t, n)
	}
	// armed waits until want of the widgets are armed, and returns how many are.
	armed := func(want int) (n int) {
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			n = 0
			for _, k := range keys {
				if cache.HasRefreshSubscriber(k) {
					n++
				}
			}
			if n == want || time.Now().After(deadline) {
				return n
			}
		}
	}
	base := refreshServer(t)
	array := func(n int) string { return "[" + strings.Join(entries[:n], ",") + "]" }
	padded := func(size int) string { // spaces inside the array: valid JSON of exactly size bytes
		s := array(limitEntries)
		return s[:len(s)-1] + strings.Repeat(" ", size-len(s)) + "]"
	}
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		for _, tc := range []struct {
			name, payload string
			want          int
			text          string
		}{
			{"all entries", array(limitEntries), http.StatusOK, ""},
			{"one entry more", array(limitEntries + 1), http.StatusRequestEntityTooLarge, "subscription too large: more than 512 entries\n"},
			{"all bytes", padded(limitBytes), http.StatusOK, ""},
			{"one byte more", padded(limitBytes + 1), http.StatusRequestEntityTooLarge, "subscription too large: more than 524288 bytes\n"},
		} {
			t.Run(method+" "+tc.name, func(t *testing.T) {
				if n := armed(0); n != 0 {
					t.Fatalf("HARNESS: %d widgets are still armed by the case before", n)
				}
				cache.ResetLiveRefreshArmingStatsForTest()
				t.Cleanup(cache.ResetLiveRefreshArmingStatsForTest)
				status, head, text := limitSend(t, base, method, tc.payload)
				if status != tc.want || text != tc.text {
					t.Fatalf("RED: %d %q, want %d %q", status, text, tc.want, tc.text)
				}
				taken, refused := limitEntries, uint64(0)
				if tc.want != http.StatusOK {
					taken, refused = 0, 1
				}
				if n := armed(taken); n != taken {
					t.Errorf("RED: %d widgets armed, want %d: all of an accepted set, none of a refused one", n, taken)
				}
				if n := cache.LiveRefreshArmingStatsSnapshot().SubscribeRejected; n != refused {
					t.Errorf("RED: %d refusals counted for a %d, want %d", n, tc.want, refused)
				}
				limitHeaders(t, head)
			})
		}
	}
}

func limitHeaders(t *testing.T, h http.Header) {
	t.Helper()
	for name, want := range map[string]int{
		"X-Snowplow-Refreshes-Max-Bytes":   limitBytes,
		"X-Snowplow-Refreshes-Max-Entries": limitEntries,
	} {
		if got := h.Get(name); got != strconv.Itoa(want) {
			t.Errorf("RED: %s: %q, want %d", name, got, want)
		}
	}
}

// Every answer to an accepted token says the limits, the refusals and the idle stream too.
func TestRefreshesLimit_EveryAnswerSaysTheLimits(t *testing.T) {
	setup819(t, limitNames(1)...)
	cache.MarkPhase1Done() // no idle stream because of the start
	t.Cleanup(cache.ResetPhase1DoneForTest)
	base := refreshServer(t)
	for name, tc := range map[string]struct {
		payload string
		want    int
	}{
		"malformed":       {"[", http.StatusBadRequest},
		"nothing armable": {`[{"class":"no-such-class"}]`, http.StatusBadRequest},
	} {
		status, head, _ := limitSend(t, base, http.MethodPost, tc.payload)
		if status != tc.want {
			t.Errorf("%s: %d, want %d", name, status, tc.want)
		}
		limitHeaders(t, head)
	}
	t.Setenv("REFRESH_SSE_ENABLED", "false")
	status, head, _ := limitSend(t, base, http.MethodPost, "[]")
	if status != http.StatusOK {
		t.Errorf("idle: %d, want 200", status)
	}
	limitHeaders(t, head)
}

// The room for a full set holds the longest names Kubernetes allows, with 128 bytes of
// extras for each. The name of a CRD is <resource>.<group>, so those two share 253.
func TestRefreshesLimit_TheLongestNamesFit(t *testing.T) {
	set := make([]subRequest, limitEntries)
	for i := range set {
		set[i] = subRequest{
			Class: "widgetContent", Group: strings.Repeat("g", 253-1-63), Version: strings.Repeat("v", 63),
			Resource: strings.Repeat("r", 63), Namespace: strings.Repeat("n", 63), Name: strings.Repeat("x", 253),
			PerPage: 1_000_000, Page: 1_000_000, Held: cache.ContentDigest(nil), Key: echoedKey(strings.Repeat("a", 64)),
			Extras: map[string]any{"e": strings.Repeat("e", 128-len(`"e":""`))},
		}
	}
	payload, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d entries with the longest names: %d bytes of %d", limitEntries, len(payload), limitBytes)
	if _, err := readSubscriptionPayload(httptest.NewRequest(http.MethodPost, "/refreshes", bytes.NewReader(payload))); err != nil {
		t.Errorf("RED: %d entries with the longest names, %d bytes, are refused: %v", limitEntries, len(payload), err)
	}
}

// Very many empty entries are refused before all of them are in memory, where they would
// take more than twenty megabytes. Reading the body takes about three.
func TestRefreshesLimit_ManyEmptyEntriesTakeNoMemory(t *testing.T) {
	payload := "[" + strings.TrimSuffix(strings.Repeat("{},", (limitBytes-2)/3), ",") + "]"
	req := httptest.NewRequest(http.MethodPost, "/refreshes", strings.NewReader(payload))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := validateSubscription(req)
	runtime.ReadMemStats(&after)
	if want := "subscription too large: more than 512 entries"; err == nil || err.Error() != want {
		t.Fatalf("RED: %v, want %s", err, want)
	}
	used := after.TotalAlloc - before.TotalAlloc
	t.Logf("refusing %d bytes took %d bytes", len(payload), used)
	if used > 12<<20 {
		t.Errorf("RED: refusing %d bytes took %d bytes", len(payload), used)
	}
}
