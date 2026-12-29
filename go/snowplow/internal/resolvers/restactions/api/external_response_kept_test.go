//go:build unit

package api

// external_response_kept_test.go: which response of an endpoint is kept, for which
// request, and what it takes (external_response_kept.go). Every fetch goes over the
// wire to a server that the test plays. The /call is in
// dispatchers/older_response_test.go. A failure of the rule starts with "RED:".

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

var keptSecret = secretVersion{namespace: "ns", name: "ep", uid: "uid-1", resourceVersion: "1"}

// keptServe plays the service and returns the options of a GET to it.
func keptServe(t *testing.T, h http.HandlerFunc) func(path string, headers ...string) httpcall.RequestOptions {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		h(w, r)
	}))
	t.Cleanup(srv.Close)
	return func(path string, headers ...string) httpcall.RequestOptions {
		return httpcall.RequestOptions{
			RequestInfo: httpcall.RequestInfo{Path: path, Verb: ptr.To(http.MethodGet), Headers: headers},
			Endpoint:    &endpoints.Endpoint{ServerURL: srv.URL},
		}
	}
}

// keptFetch fetches as a stage does, without the stage: what the service answered is in
// the outsideRead.
func keptFetch(t *testing.T, c *externalFetchCache, sec secretVersion, opts httpcall.RequestOptions) *outsideRead {
	t.Helper()
	read := outsideReadOf(context.Background(), sec, opts)
	if read == nil {
		t.Fatal("SETUP: a GET with the endpoint's own login must be one that may be kept")
	}
	_, _, _, _ = c.do(context.WithValue(context.Background(), outsideReadKey{}, read), opts)
	return read
}

func keptHas(c *externalFetchCache, read *outsideRead) bool {
	_, _, ok := c.lastGood(read, keptMaxAge)
	return ok
}

func TestKeptResponse_OnlyForExactlyTheSameRequest(t *testing.T) {
	c := testExternalFetchCache(t, 1<<20)
	opts := keptServe(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, `{"v":1}`) })
	base := opts("/q?a=1", "X-A: 1", "X-B: 2")
	c.keep(keptFetch(t, c, keptSecret, base))
	if !keptHas(c, outsideReadOf(context.Background(), keptSecret, opts("/q?a=1", "X-A: 1", "X-B: 2"))) {
		t.Fatal("RED: the same request must find the response")
	}
	payload := func(text string) httpcall.RequestOptions {
		o := opts("/q?a=1", "X-A: 1", "X-B: 2")
		o.Payload = ptr.To(text)
		return o
	}
	c.keep(keptFetch(t, c, keptSecret, payload("one")))
	for name, o := range map[string]httpcall.RequestOptions{
		"another path":         opts("/r?a=1", "X-A: 1", "X-B: 2"),
		"another query":        opts("/q?a=2", "X-A: 1", "X-B: 2"),
		"another header value": opts("/q?a=1", "X-A: 1", "X-B: 3"),
		"one header less":      opts("/q?a=1", "X-A: 1"),
		"no header":            opts("/q?a=1"),
		"another order":        opts("/q?a=1", "X-B: 2", "X-A: 1"),
		"two headers in one":   opts("/q?a=1", `X-A: 1" "X-B: 2`),
		"an empty body":        payload(""),
		"another body":         payload("two"),
	} {
		t.Run(name, func(t *testing.T) {
			if keptHas(c, outsideReadOf(context.Background(), keptSecret, o)) {
				t.Error("RED: it finds the response to another request")
			}
		})
	}
	for name, sec := range map[string]secretVersion{
		"another namespace": {"ns2", "ep", "uid-1", "1"},
		"another Secret":    {"ns", "ep2", "uid-1", "1"},
		"made anew":         {"ns", "ep", "uid-2", "1"},
		"another version":   {"ns", "ep", "uid-1", "2"},
		"shifted names":     {"n", "sep", "uid-1", "1"},
	} {
		t.Run(name, func(t *testing.T) {
			if keptHas(c, outsideReadOf(context.Background(), sec, base)) {
				t.Error("RED: another Secret, or another version of it, finds the response got with this one")
			}
		})
	}
	post := opts("/q?a=1", "X-A: 1", "X-B: 2")
	post.Verb = ptr.To(http.MethodPost)
	if outsideReadOf(context.Background(), keptSecret, post) != nil {
		t.Error("RED: a POST may be kept")
	}
	if outsideReadOf(cache.WithInert(context.Background()), keptSecret, base) != nil {
		t.Error("RED: a dry run reads or keeps a response")
	}
	for _, sec := range []secretVersion{{}, {"ns", "ep", "", "1"}, {"ns", "ep", "uid-1", ""}} {
		if outsideReadOf(context.Background(), sec, base) != nil {
			t.Errorf("RED: a Secret whose version isn't known is one to keep for: %+v", sec)
		}
	}
	t.Setenv("CACHE_ENABLED", "false")
	if outsideReadOf(context.Background(), keptSecret, base) != nil {
		t.Error("RED: something is kept with the cache off")
	}
}

// The key is one row of bytes. Requests that differ only in where one part ends and the
// next begins, or that hold what a length looks like, must not give the same row.
func TestKeptResponse_NoTwoRequestsHaveOneKey(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	body := func(s string) *string { return &s }
	one := "\x00\x00\x00\x00\x00\x00\x00\x01" // the length 1, as the key writes it
	sec := secretVersion{"ns", "ep", "u", "1"}
	seen := map[externalFlightKey]int{}
	for i, c := range []struct {
		sec     secretVersion
		path    string
		headers []string
		payload *string
	}{
		{sec, "/a", nil, nil},
		{sec, "/a", nil, body("")},
		{sec, "/a", []string{""}, nil},
		{sec, "/a", []string{"", ""}, nil},
		{sec, "/a", []string{""}, body("")},
		{sec, "/a", []string{"b"}, nil},
		{sec, "/a", nil, body("b")},
		{sec, "/ab", nil, nil},
		{sec, "/a", []string{"b", "c"}, nil},
		{sec, "/a", []string{"c", "b"}, nil},
		{sec, "/a", []string{"bc"}, nil},
		{sec, "/a", []string{"b"}, body("c")},
		{sec, "/a", nil, body("bc")},
		{sec, "/ab", []string{"c"}, nil},
		{sec, "/a", []string{"b" + one + "c"}, nil},
		{sec, "/a", []string{"b"}, body(one + "c")},
		{sec, "/a", nil, body("b" + one + "c")},
		{sec, "/a" + one + "b", nil, nil},
		{secretVersion{"n", "sep", "u", "1"}, "/a", nil, nil},
		{secretVersion{"nse", "p", "u", "1"}, "/a", nil, nil},
		{secretVersion{"ns", "ep", "u", "1/"}, "a", nil, nil},
	} {
		read := outsideReadOf(context.Background(), c.sec, httpcall.RequestOptions{
			RequestInfo: httpcall.RequestInfo{Path: c.path, Verb: ptr.To(http.MethodGet), Headers: c.headers, Payload: c.payload}})
		if read == nil {
			t.Fatalf("SETUP: request %d must be one that may be kept", i)
		}
		if other, ok := seen[read.key]; ok {
			t.Errorf("RED: requests %d and %d have one key", other, i)
		}
		seen[read.key] = i
	}
}

func TestKeptResponse_ARefusalCountsForAllOfItsSecret(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			c := testExternalFetchCache(t, 1<<20)
			opts := keptServe(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/refused" {
					w.WriteHeader(code)
				}
				_, _ = fmt.Fprintf(w, `{"path":%q}`, r.URL.Path)
			})
			other := secretVersion{"ns", "other", "uid-9", "1"}
			a, b, o := keptFetch(t, c, keptSecret, opts("/a")), keptFetch(t, c, keptSecret, opts("/b")), keptFetch(t, c, other, opts("/a"))
			running := keptFetch(t, c, keptSecret, opts("/running")) // asked before the refusal, used after it
			for _, r := range []*outsideRead{a, b, o} {
				c.keep(r)
			}
			if !keptHas(c, a) || !keptHas(c, b) || !keptHas(c, o) {
				t.Fatal("SETUP: all three must be kept")
			}
			keptFetch(t, c, keptSecret, opts("/refused"))
			c.keep(running)
			if keptHas(c, a) || keptHas(c, b) {
				t.Error("RED: the service refused the login, and a response got with it is still used")
			}
			if keptHas(c, running) {
				t.Error("RED: a response that was asked for before the refusal is kept after it")
			}
			if !keptHas(c, o) {
				t.Error("RED: a refusal of one login took the response of another one")
			}
			again := keptFetch(t, c, keptSecret, opts("/a"))
			c.keep(again)
			if !keptHas(c, again) {
				t.Error("RED: a good response after the refusal must be kept")
			}
		})
	}
}

func TestKeptResponse_TakesNoMoreThanTheBudget(t *testing.T) {
	big := strings.Repeat("x", 100<<10)
	serve := func(t *testing.T) func(string, ...string) httpcall.RequestOptions {
		return keptServe(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("same") != "" {
				_, _ = fmt.Fprintf(w, `{"v":%q}`, big)
				return
			}
			_, _ = fmt.Fprintf(w, `{"path":%q,"v":%q}`, r.URL.Path, big)
		})
	}
	// add keeps the response to path and checks the one count.
	add := func(t *testing.T, c *externalFetchCache, o httpcall.RequestOptions) *outsideRead {
		t.Helper()
		read := keptFetch(t, c, keptSecret, o)
		c.keep(read)
		sum := int64(0)
		for _, e := range c.conversions {
			body := len(e.out)
			if e.keptOnly {
				body = cap(e.out)
			}
			sum += int64(body+len(e.key)) + int64(len(e.links))*keptLinkSize
		}
		if _, held := c.held(); held != sum {
			t.Fatalf("RED: %d bytes are counted, %d are held", held, sum)
		}
		return read
	}
	t.Run("the oldest unused go first", func(t *testing.T) {
		c, opts := testExternalFetchCache(t, 1<<20), serve(t)
		var reads []*outsideRead
		for i := range 30 {
			reads = append(reads, add(t, c, opts(fmt.Sprintf("/%d", i))))
			if !keptHas(c, reads[0]) {
				t.Fatalf("RED: the response that is used each time left after %d", i)
			}
			if entries, held := c.held(); held > 1<<20 || len(c.kept) != entries || c.keptByAge.Len() != entries {
				t.Fatalf("RED: %d bytes in %d bodies for %d responses (%d by age), within 1 MiB", held, entries, len(c.kept), c.keptByAge.Len())
			}
		}
		if keptHas(c, reads[1]) || !keptHas(c, reads[29]) || c.keptCount[keptLeftMemory].Load() == 0 {
			t.Error("RED: the least recently used must have left, and be counted")
		}
	})
	t.Run("equal bodies are held once", func(t *testing.T) {
		c, opts := testExternalFetchCache(t, 1<<20), serve(t)
		for i := range 100 {
			add(t, c, opts(fmt.Sprintf("/%d?same=1", i)))
		}
		if entries, _ := c.held(); entries != 1 || len(c.kept) != 100 {
			t.Errorf("RED: %d bodies for %d responses, want one for 100", entries, len(c.kept))
		}
		keptFetch(t, c, keptSecret, keptServe(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })("/no"))
		for i := range 100 {
			if keptHas(c, outsideReadOf(context.Background(), keptSecret, opts(fmt.Sprintf("/%d?same=1", i)))) {
				t.Fatal("SETUP: the refusal must end them")
			}
		}
		if entries, held := c.held(); entries != 0 || held != 0 || len(c.kept) != 0 || c.keptByAge.Len() != 0 {
			t.Errorf("RED: nothing is kept, and %d bodies with %d bytes are held (%d, %d)", entries, held, len(c.kept), c.keptByAge.Len())
		}
	})
	t.Run("one that does not fit is not kept", func(t *testing.T) {
		c, opts := testExternalFetchCache(t, 50<<10), serve(t)
		if read := add(t, c, opts("/a")); keptHas(c, read) {
			t.Error("RED: a response larger than the budget is kept")
		}
	})
	t.Run("a newer one that does not fit leaves the older one", func(t *testing.T) {
		c := testExternalFetchCache(t, 50<<10)
		var body atomic.Pointer[string]
		opts := keptServe(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = fmt.Fprintf(w, `{"v":%q}`, *body.Load()) })
		small := "small"
		body.Store(&small)
		add(t, c, opts("/a"))
		body.Store(&big)
		read := add(t, c, opts("/a"))
		if out, _, ok := c.lastGood(read, keptMaxAge); !ok || string(out) != `{"v":"small"}` {
			t.Errorf("RED: the older response is gone, and the newer one is not kept (found=%v)", ok)
		}
	})
	t.Run("many requests with one small body", func(t *testing.T) {
		c := testExternalFetchCache(t, 1<<20)
		for i := range 10_000 {
			c.keep(&outsideRead{key: sha256.Sum256(fmt.Append(nil, i)), secret: "ns/ep", sent: time.Now(), status: http.StatusOK,
				header: http.Header{}, content: externalContentKey{1}, body: []byte(`{}`)})
			if _, held := c.held(); held > 1<<20 || int64(len(c.kept))*keptLinkSize > held {
				t.Fatalf("RED: %d responses count for %d bytes, within 1 MiB", len(c.kept), held)
			}
		}
	})
	t.Run("a converted body is counted once", func(t *testing.T) {
		c, o := testExternalFetchCache(t, 1<<20), newExtOrigin(t)
		read := add(t, c, o.opts(endpoints.Endpoint{}))
		if entries, _ := c.held(); entries != 1 || !keptHas(c, read) {
			t.Errorf("RED: %d bodies for one YAML response, want the converted one", entries)
		}
	})
}

// A kept response is decoded like a live one, so it must be within the same bound at
// the time of its use.
func TestKeptResponse_ItsSizeIsJudgedLikeALiveOne(t *testing.T) {
	prev := externalFetches
	externalFetches = testExternalFetchCache(t, 1<<20)
	t.Cleanup(func() { externalFetches = prev })
	const text = `{"v":[1,2,3],"w":{"a":"b"}}`
	opts := keptServe(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, text) })
	read := keptFetch(t, externalFetches, keptSecret, opts("/a"))
	externalFetches.keep(read)
	ctx := WithOlderResponses(context.Background(), http.Header{"Cache-Control": {"max-stale, stale-if-error=3600"}})
	var size textSize
	size.add([]byte(text))
	for _, c := range []struct {
		name  string
		bound int64
		fits  bool
	}{{"it fits", size.asJSON(), true}, {"one byte too little", size.asJSON() - 1, false}} {
		t.Run(c.name, func(t *testing.T) {
			asBound(t, c.bound)
			if live := keptFetch(t, externalFetches, keptSecret, opts("/a")); (live.body != nil) != c.fits {
				t.Fatalf("SETUP: a live answer is used: %v, want %v", live.body != nil, c.fits)
			}
			for _, failed := range []bool{false, true} {
				fed := false
				used := feedLastGood(ctx, read, failed, func([]byte) error { fed = true; return nil })
				if used != c.fits || fed != c.fits {
					t.Errorf("RED: the kept response is used: %v, decoded: %v, want %v (after a failure: %v)", used, fed, c.fits, failed)
				}
			}
		})
	}
}

func TestKeptResponse_ItsTimeIsWhenItWasAskedFor(t *testing.T) {
	c := testExternalFetchCache(t, 1<<20)
	mk := func(key byte, age time.Duration, body string) *outsideRead {
		return &outsideRead{key: externalFlightKey{key}, secret: "ns/ep", sent: time.Now().Add(-age), status: http.StatusOK,
			header: http.Header{}, content: sha256.Sum256([]byte(body)), body: []byte(body)}
	}
	nearly, over := mk(1, 59*time.Minute, `1`), mk(2, 61*time.Minute, `2`)
	c.keep(nearly)
	c.keep(over)
	if _, _, ok := c.lastGood(nearly, keptMaxAge); !ok {
		t.Error("RED: a response of 59 minutes must be there")
	}
	if _, _, ok := c.lastGood(over, 100*time.Hour); ok {
		t.Error("RED: a response older than one hour is used")
	}
	newer, older := mk(3, time.Minute, `"new"`), mk(3, 2*time.Minute, `"old"`)
	c.keep(newer)
	c.keep(older)
	if body, _, _ := c.lastGood(newer, keptMaxAge); string(body) != `"new"` {
		t.Errorf("RED: %s took the place of a newer response", body)
	}

	// A reader that joins a request on the wire gets what was asked for before it came.
	var asked atomic.Int64
	free := make(chan struct{})
	release := sync.OnceFunc(func() { close(free) })
	opts := keptServe(t, func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		<-free
		_, _ = io.WriteString(w, `{"v":1}`)
	})
	t.Cleanup(release)
	reads := make([]*outsideRead, 2)
	var both sync.WaitGroup
	fetch := func(i int) {
		reads[i] = outsideReadOf(context.Background(), keptSecret, opts("/slow"))
		_, _, _, _ = c.do(context.WithValue(context.Background(), outsideReadKey{}, reads[i]), opts("/slow"))
	}
	until := func(what string, cond func() bool) {
		t.Helper()
		for end := time.Now().Add(15 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
			if time.Now().After(end) {
				release()
				t.Fatalf("SETUP: timed out waiting for %s", what)
			}
		}
	}
	both.Go(func() { fetch(0) })
	until("the first request", func() bool { return asked.Load() == 1 })
	came := time.Now()
	both.Go(func() { fetch(1) })
	until("the second reader to join", func() bool { return c.flightJoined.Load() == 1 })
	release()
	both.Wait()
	if !reads[1].sent.Before(came) {
		t.Errorf("RED: the reader that joined takes the response for %s younger than it is", reads[1].sent.Sub(reads[0].sent))
	}
}

func TestKeptResponse_TheServiceMayForbidIt(t *testing.T) {
	for _, h := range []struct {
		name, value string
		kept        bool
	}{
		{"Cache-Control", "max-age=60", true},
		{"Cache-Control", "no-store", false},
		{"Cache-Control", "max-age=60, No-Store", false},
		{"Cache-Control", "private", false},
		{"Cache-Control", `private="x-a"`, false},
		{"Set-Cookie", "a=b", false},
		{"Vary", "Accept, Origin", true},
		{"Vary", "*", false},
		{"Vary", "Accept, X-Krateo-TraceId", false},
		{"Vary", "Traceparent", false},
	} {
		t.Run(h.name+": "+h.value, func(t *testing.T) {
			c := testExternalFetchCache(t, 1<<20)
			opts := keptServe(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(h.name, h.value)
				_, _ = io.WriteString(w, `{"v":1}`)
			})
			read := keptFetch(t, c, keptSecret, opts("/a"))
			c.keep(read)
			if got := keptHas(c, read); got != h.kept {
				t.Errorf("RED: kept=%v, want %v", got, h.kept)
			}
		})
	}
	for _, code := range []int{http.StatusAccepted, http.StatusPartialContent, http.StatusNotFound, http.StatusBadGateway} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			c := testExternalFetchCache(t, 1<<20)
			opts := keptServe(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(code)
				_, _ = io.WriteString(w, `{"v":1}`)
			})
			read := keptFetch(t, c, keptSecret, opts("/a"))
			c.keep(read)
			if keptHas(c, read) {
				t.Errorf("RED: a %d is kept", code)
			}
		})
	}
}

func TestKeptResponse_TheServiceIsNotToldWhoAsks(t *testing.T) {
	c := testExternalFetchCache(t, 1<<20)
	var mu sync.Mutex
	var seen []http.Header
	free := make(chan struct{})
	release := sync.OnceFunc(func() { close(free) })
	opts := keptServe(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Header.Clone())
		mu.Unlock()
		if r.URL.Path == "/slow" {
			<-free
		}
		_, _ = io.WriteString(w, `{"v":1}`)
	})
	t.Cleanup(release)
	who := []string{"baggage: session.id=anna", "tracestate: krateo=anna", "traceparent: 00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}
	keptFetch(t, c, keptSecret, opts("/a", who...))
	mustFetch(t, c, context.Background(), opts("/a", who...))
	mu.Lock()
	got := slices.Clone(seen)
	mu.Unlock()
	if len(got) != 2 || got[1].Get("baggage") == "" || got[1].Get("tracestate") == "" {
		t.Fatalf("SETUP: any other call sends both, as before: %v", got)
	}
	if got[0].Get("baggage") != "" || got[0].Get("tracestate") != "" {
		t.Errorf("RED: the service is told who asks for a response that others get too: %v", got[0])
	}
	if got[0].Get("traceparent") == "" || got[0].Get("X-Krateo-TraceId") == "" {
		t.Errorf("RED: the two headers of the request itself must stay: %v", got[0])
	}

	// So it doesn't join a request on the wire that does say who asks.
	var both sync.WaitGroup
	t.Cleanup(both.Wait)
	t.Cleanup(release)
	sent := func(n int) bool {
		for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
			mu.Lock()
			got := len(seen)
			mu.Unlock()
			if got == n {
				return true
			}
		}
		return false
	}
	both.Go(func() { _, _, _, _ = c.do(context.Background(), opts("/slow", who...)) })
	if !sent(3) {
		t.Fatal("SETUP: the first request must be on the wire")
	}
	both.Go(func() {
		o := opts("/slow", who...)
		_, _, _, _ = c.do(context.WithValue(context.Background(), outsideReadKey{}, outsideReadOf(context.Background(), keptSecret, o)), o)
	})
	if !sent(4) {
		t.Error("RED: a response that is kept for others came from a request that says who asks")
	}
}

// A finished answer that somebody else's read made is taken under the same limits as a
// kept response: the reader's own, and one hour.
func TestKeptResponse_AFinishedAnswerIsTakenWithinTheReadersOwnLimit(t *testing.T) {
	for _, c := range []struct {
		words string
		age   time.Duration
		takes bool
	}{
		{"max-stale", 59 * time.Minute, true},
		{"max-stale", 61 * time.Minute, false},
		{"max-stale=100000", 61 * time.Minute, false},
		{"max-stale=60", 30 * time.Second, true},
		{"max-stale=60", 90 * time.Second, false},
		{"stale-if-error=3600", time.Second, false},
		{"max-stale, no-cache", time.Second, false},
		{"", time.Second, false},
	} {
		t.Run(fmt.Sprintf("%s after %s", c.words, c.age), func(t *testing.T) {
			ctx := WithOlderResponses(context.Background(), http.Header{"Cache-Control": {c.words}})
			sent := time.Now().Add(-c.age)
			if got := TakeOlder(ctx, sent, nil); got != c.takes {
				t.Fatalf("RED: taken=%v, want %v", got, c.takes)
			}
			h := http.Header{}
			StampAge(ctx, h, 0)
			if said := h.Get("Age") != ""; said != c.takes {
				t.Errorf("RED: Age %q, taken=%v", h.Get("Age"), c.takes)
			}
			if c.takes && !OldestUsed(ctx).Equal(sent) {
				t.Errorf("RED: the answer is as old as %s, want %s", OldestUsed(ctx), sent)
			}
		})
	}
}
