package api

// answer_size_test.go — the largest answer of a named endpoint that a stage uses
// (answer_size.go). Every server here is a local test server.

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf16"

	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	yamlv2 "go.yaml.in/yaml/v2"
)

const (
	asMiB = int64(1) << 20
	asGiB = int64(1) << 30
)

// asBound sets the bound of every answer for the test.
func asBound(t *testing.T, bound int64) {
	t.Helper()
	prev := answerBound
	answerBound = func() int64 { return bound }
	t.Cleanup(func() { answerBound = prev })
}

// asPod sets the memory of the pod: its container limit, of which the soft
// limit is 7/8 as internal/memlimit sets it, and its live heap.
func asPod(t *testing.T, container, live int64) {
	t.Helper()
	prevLimit, prevLive := runtimeLimitFn, collectedHeapFn
	runtimeLimitFn = func() int64 { return container / 8 * 7 }
	collectedHeapFn = func() int64 { return live }
	t.Cleanup(func() { runtimeLimitFn, collectedHeapFn = prevLimit, prevLive })
}

func asCache(t *testing.T) *externalFetchCache {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	c := newExternalFetchCache()
	c.budget = func(int64) int64 { return 64 * asMiB }
	return c
}

func asCall(url, verb string) httpcall.RequestOptions {
	return httpcall.RequestOptions{
		RequestInfo: httpcall.RequestInfo{Path: "/x", Verb: ptr.To(verb)},
		Endpoint:    &endpoints.Endpoint{ServerURL: url},
	}
}

// asServer answers every request with body.
func asServer(t *testing.T, code int, contentType string, body []byte) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(code)
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// asErrorOf is the first failure recorded under an errorKey.
func asErrorOf(dict map[string]any, key string) map[string]any {
	list, _ := dict[key].([]any)
	if len(list) == 0 {
		return nil
	}
	m, _ := list[0].(map[string]any)
	return m
}

const asHuge = 512 * asMiB

// writeHuge writes a JSON text of size bytes to w; false: the other end stopped it.
func writeHuge(w io.Writer, size int64) bool {
	piece := []byte(strings.Repeat("x", 64<<10))
	_, err := io.WriteString(w, `{"secretfield":"`)
	for sent := int64(0); err == nil && sent < size; sent += int64(len(piece)) {
		_, err = w.Write(piece)
	}
	if err == nil {
		_, err = io.WriteString(w, `"}`)
	}
	return err == nil
}

// A too large answer ends the stage with 413, however it is sent, and is not read
// on: the server cannot send all of it. How far it is read is counted at the body
// itself, in ReadingStopsAtTheBound and ASharedRequestIsReadAsItIsUsed. Neither the
// message, the log nor the failure holds the credential, the path or anything of
// the answer.
func TestAnswerSize_TooLargeIsRefusedAndNotReadOn(t *testing.T) {
	raw := func(head string) func(http.ResponseWriter) bool {
		return func(w http.ResponseWriter) bool {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				panic(err)
			}
			defer conn.Close()
			_, _ = io.WriteString(conn, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n"+head+"\r\n")
			return writeHuge(conn, asHuge)
		}
	}
	for name, send := range map[string]func(http.ResponseWriter) bool{
		"chunked":                    func(w http.ResponseWriter) bool { return writeHuge(w, asHuge) },
		"content length far too big": raw("Content-Length: 1099511627776\r\n"),
		"no content length":          raw(""),
		"gzip": func(w http.ResponseWriter) bool {
			w.Header().Set("Content-Encoding", "gzip")
			z := gzip.NewWriter(w)
			writeHuge(z, 4*asMiB)
			_ = z.Close()
			return false // about 1000 to 1: all of it is in the socket buffers
		},
	} {
		for _, cacheOn := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/cache %v", name, cacheOn), func(t *testing.T) {
				sentAll := make(chan bool, 1)
				ep := newX1106Srv(t, false, func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Type", "application/json")
					sentAll <- send(w)
				})
				x1106Env(t, "", map[string]map[string]string{x1106Ref: x1106Secret(ep.srv.URL)})
				asBound(t, asMiB)
				if cacheOn {
					o := x1106Resolve(t, nil, x1106Stage("big", http.MethodGet, "/huge/PATH-canary"))
					if o.failure == nil || o.failure.Code != http.StatusRequestEntityTooLarge ||
						o.failure.Reason != "RequestEntityTooLarge" || o.failure.Message != errAnswerTooLarge.text {
						t.Fatalf("failure = %+v; want 413 RequestEntityTooLarge with the refusal's text", o.failure)
					}
					rec := asErrorOf(o.dict, "bigErr")
					if statusCodeOf(rec["code"]) != http.StatusRequestEntityTooLarge || rec["message"] != errAnswerTooLarge.text {
						t.Errorf("under errorKey: %v; want code 413 and the refusal's text", o.dict["bigErr"])
					}
					if _, ok := o.dict["big"]; ok {
						t.Error("the refused answer has a value")
					}
					x1106NoSecretIn(t, name, o, x1106Token, "secretfield", "xxxxxxxx")
				} else {
					// The fetch alone: the endpoint Secret is read from the cache.
					t.Setenv("CACHE_ENABLED", "false")
					st, _, _, err := newExternalFetchCache().do(context.Background(), asCall(ep.srv.URL, http.MethodGet))
					if !errors.Is(err, errAnswerTooLarge) || st.Code != http.StatusRequestEntityTooLarge {
						t.Fatalf("err=%v status=%+v; want the refusal, 413", err, st)
					}
				}
				if <-sentAll {
					t.Errorf("the server could send all %d MiB; want it stopped", asHuge/asMiB)
				}
			})
		}
	}
}

// With continueOnError the resolve goes on, and the errorKey has the refusal.
func TestAnswerSize_ContinueOnErrorGoesOn(t *testing.T) {
	ep := newX1106Srv(t, false, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/ok" {
			x1106OK(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		writeHuge(w, asHuge)
	})
	x1106Env(t, "", map[string]map[string]string{x1106Ref: x1106Secret(ep.srv.URL)})
	asBound(t, asMiB)
	big, after := x1106Stage("big", http.MethodGet, "/huge"), x1106Stage("after", http.MethodGet, "/ok")
	big.ContinueOnError = ptr.To(true)
	after.DependsOn = &templates.Dependency{Name: "big"}
	o := x1106Resolve(t, nil, big, after)
	if rec := asErrorOf(o.dict, "bigErr"); o.failure != nil || statusCodeOf(rec["code"]) != http.StatusRequestEntityTooLarge || o.dict["after"] == nil {
		t.Fatalf("failure=%+v bigErr=%v after=%v; want no failure, 413, and the next stage's value", o.failure, o.dict["bigErr"], o.dict["after"])
	}
}

// asEnd is far behind every bound here.
const asEnd = 256 * asMiB

// asEndless is a body of asEnd bytes that counts what is taken from it.
type asEndless struct {
	piece string
	taken int64
}

func (e *asEndless) Read(p []byte) (int, error) {
	if e.taken >= asEnd {
		return 0, io.EOF
	}
	for i := range p {
		p[i] = e.piece[e.taken%int64(len(e.piece))]
		e.taken++
	}
	return len(p), nil
}

// The reading stops at the byte count that needs the bound, to within one read. A
// text of many small values needs far more for each byte.
func TestAnswerSize_ReadingStopsAtTheBound(t *testing.T) {
	const bound = asMiB
	for _, tc := range []struct {
		piece   string
		perByte float64
	}{
		{"x", textPrice},
		{"- a\n", textPrice + (unprintablePrice+entryPrice/2)/4.},
		{"a: b\n", textPrice + (unprintablePrice+mapPrice/2)/5.},
	} {
		body := &asEndless{piece: tc.piece}
		if _, err := io.ReadAll(boundedAnswer(body, bound)); !errors.Is(err, errAnswerTooLarge) {
			t.Fatalf("%q: err = %v; want the refusal", tc.piece, err)
		}
		if want := int64(float64(bound) / tc.perByte); body.taken > want+33<<10 || body.taken < want-33<<10 {
			t.Errorf("%q: %d bytes taken; want %d, to within one read", tc.piece, body.taken, want)
		}
	}
}

// A shared request is not cut at the bound of the reader that started it: another
// one with a higher bound gets the whole answer.
func TestAnswerSize_ASharedRequestGoesOnForTheOthers(t *testing.T) {
	c := asCache(t)
	const size = 64 << 10
	joined := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-joined
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"a":"`+strings.Repeat("s", size)+`"}`)
	}))
	t.Cleanup(srv.Close)
	type outcome struct {
		body []byte
		err  error
	}
	read := func() chan outcome {
		out := make(chan outcome, 1)
		go func() {
			_, body, _, err := c.do(context.Background(), asCall(srv.URL, http.MethodGet))
			out <- outcome{body, err}
		}()
		return out
	}
	until := func(n *atomic.Uint64) {
		for n.Load() == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	asBound(t, asMiB/4)
	low := read()
	until(&c.flightLed)
	asBound(t, 64*asMiB) // the first reader has fixed its own before it led
	high := read()
	until(&c.flightJoined)
	close(joined)
	if o := <-low; !errors.Is(o.err, errAnswerTooLarge) {
		t.Errorf("the reader with the low bound: %v; want the refusal", o.err)
	}
	if o := <-high; o.err != nil || len(o.body) < size {
		t.Errorf("the reader with the high bound: %d bytes, %v; want the answer", len(o.body), o.err)
	}
}

// asEndlessBody is such a body that ends with its request, as the transport's
// do, and says when it is closed.
type asEndlessBody struct {
	asEndless
	ctx    context.Context
	closed chan struct{}
	once   sync.Once
}

func (b *asEndlessBody) Read(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	return b.asEndless.Read(p)
}

func (b *asEndlessBody) Close() error { b.once.Do(func() { close(b.closed) }); return nil }

type asTransport func(*http.Request) (*http.Response, error)

func (f asTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// asPiece is what a shared request reads at once.
const asPiece = 32 << 10

// asSharedTrip is one reader's request for the same answer as every other's, over next.
func asSharedTrip(t *testing.T, c *externalFetchCache, next http.RoundTripper) *http.Response {
	req, err := http.NewRequest(http.MethodGet, "http://upstream.invalid/x", nil)
	if err != nil {
		t.Error(err)
		return nil
	}
	resp, err := c.share(req.Context(), asCall("http://upstream.invalid", http.MethodGet))(next, req).RoundTrip(req)
	if err != nil {
		t.Error(err)
	}
	return resp
}

// A shared request reads on only when one of its readers has used up what is there. A
// slow reader holds up no other, and gets the whole answer.
func TestAnswerSize_ASharedRequestIsReadAsItIsUsed(t *testing.T) {
	c := asCache(t)
	synctest.Test(t, func(t *testing.T) { // Wait: every goroutine stands still
		body := &asEndlessBody{asEndless: asEndless{piece: "abc"}, closed: make(chan struct{})}
		release := make(chan struct{})
		next := asTransport(func(req *http.Request) (*http.Response, error) {
			<-release
			body.ctx = req.Context()
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: body, Request: req}, nil
		})
		var fast, slow *http.Response
		go func() { fast = asSharedTrip(t, c, next) }()
		synctest.Wait()
		go func() { slow = asSharedTrip(t, c, next) }()
		synctest.Wait()
		close(release)
		synctest.Wait()
		if fast == nil || slow == nil || c.flightJoined.Load() != 1 {
			t.Fatalf("%d readers joined; want both on one request", c.flightJoined.Load())
		}
		taken := func(when string, pieces int64) {
			t.Helper()
			synctest.Wait()
			if body.taken != pieces*asPiece {
				t.Errorf("%s: %d bytes taken from the wire; want %d", when, body.taken, pieces*asPiece)
			}
		}
		read := func(r *http.Response, n int64) {
			t.Helper()
			got, err := io.ReadAll(io.LimitReader(r.Body, n))
			if err != nil || int64(len(got)) != n {
				t.Fatalf("%d bytes, %v; want %d", len(got), err, n)
			}
			for i, b := range got {
				if b != "abc"[i%3] {
					t.Fatalf("byte %d is %q", i, b)
				}
			}
		}
		taken("nobody has read", 1)
		read(fast, asPiece-1)
		taken("one byte is left", 1)
		read(slow, 3)
		taken("a slower reader has read", 1)
		if _, err := io.ReadFull(fast.Body, make([]byte, 1)); err != nil {
			t.Fatal(err)
		}
		taken("the first piece is used up", 2)
		if _, err := io.CopyN(io.Discard, fast.Body, 3*asPiece); err != nil {
			t.Fatal(err)
		}
		taken("four pieces are used up", 5)
		_ = fast.Body.Close()
		taken("the faster reader has left", 5)
		read(slow, 5*asPiece/3*3)
		taken("the slower one has overtaken it", 6)
		_ = slow.Body.Close()
		synctest.Wait()
		select {
		case <-body.closed:
		default:
			t.Error("the request is still open after its last reader left")
		}
		if body.taken != 6*asPiece {
			t.Errorf("%d bytes taken in all; want %d", body.taken, 6*asPiece)
		}
	})
}

// When the last reader has refused the answer, the request on the wire ends, at most
// one piece behind what that reader took.
func TestAnswerSize_TheLastReaderEndsTheSharedRequest(t *testing.T) {
	c := asCache(t)
	synctest.Test(t, func(t *testing.T) {
		body := &asEndlessBody{asEndless: asEndless{piece: "x"}, closed: make(chan struct{})}
		resp := asSharedTrip(t, c, asTransport(func(req *http.Request) (*http.Response, error) {
			body.ctx = req.Context()
			return &http.Response{StatusCode: 200, Header: http.Header{}, Body: body, Request: req}, nil
		}))
		if resp == nil {
			return
		}
		used, err := io.Copy(io.Discard, boundedAnswer(resp.Body, asMiB))
		if !errors.Is(err, errAnswerTooLarge) {
			t.Errorf("the reader got %v; want the refusal", err)
		}
		synctest.Wait()
		if body.taken > used+asPiece {
			t.Errorf("%d bytes taken from the wire, %d used; want at most one piece more", body.taken, used)
		}
		_ = resp.Body.Close()
		synctest.Wait()
		select {
		case <-body.closed:
		default:
			t.Error("the request is still open after its only reader left")
		}
	})
}

// asIndex is a chart index of at least size bytes, as a repository serves it.
func asIndex(repo string, size int) []byte {
	var b bytes.Buffer
	b.WriteString("apiVersion: v1\nentries:\n")
	for chart := 0; b.Len() < size; chart++ {
		fmt.Fprintf(&b, "  %s-chart-%d:\n", repo, chart)
		for v := range 20 {
			fmt.Fprintf(&b, `  - annotations:
      category: Infrastructure
      licenses: Apache-2.0
    apiVersion: v2
    appVersion: 1.%[2]d.0
    created: "2026-10-02T08:%[2]d:11.123456789Z"
    dependencies:
    - name: common
      repository: oci://registry.example.org/charts
      version: 2.x.x
    description: A chart that installs %[1]s, with its *own* database, on every cluster & cloud.
    digest: 0f343b0931126a20f133d67c2b018a3b1f3e5c9b1c4b6a2f8e7d6c5b4a39281%[2]d
    home: https://charts.example.org/%[1]s
    keywords:
    - database
    - sql
    maintainers:
    - email: maintainer@example.org
      name: Example
    name: %[1]s-chart-%[3]d
    sources:
    - https://git.example.org/charts/%[1]s
    urls:
    - https://charts.example.org/%[1]s/%[1]s-chart-%[3]d-0.%[2]d.0.tgz
    version: 0.%[2]d.0
`, repo, v, chart)
		}
	}
	return b.Bytes()
}

// A chart index of 5.6 MB is used on a pod of 1, 2 and 8 GiB, with a full heap too
// but for 1 GiB; so is the same document as JSON. The bound and the need both grow in
// proportion, so index, pod and heap are 1/182 of that here.
func TestAnswerSize_AChartIndexByPod(t *testing.T) {
	const part = 182 // two charts
	index := asIndex("repo", 5_600_000/part)
	asJSON, err := toJSONBytes("text/plain", index)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d bytes of YAML need %d KiB, %d bytes of JSON %d KiB", len(index), asSize(index).asYAML()>>10, len(asJSON), asSize(asJSON).asJSON()>>10)
	urls := map[string]string{"YAML": asServer(t, 200, "text/plain", index), "JSON": asServer(t, 200, "application/json", asJSON)}
	for _, pod := range []int64{asGiB, 2 * asGiB, 8 * asGiB} {
		soft := pod / 8 * 7
		for heap, live := range map[string]int64{"low": 100 * asMiB, "half full": soft / 2, "full": soft, "above the limit": soft + soft/20} {
			for form, url := range urls {
				t.Run(fmt.Sprintf("%d GiB, heap %s, %s", pod/asGiB, heap, form), func(t *testing.T) {
					c := asCache(t)
					asPod(t, pod/part, live/part)
					st, body, _, err := c.do(context.Background(), asCall(url, http.MethodGet))
					if pod == asGiB && live >= soft {
						if !errors.Is(err, errAnswerTooLarge) {
							t.Errorf("err=%v; want the refusal (bound %d KiB)", err, answerBound()>>10)
						}
					} else if err != nil || st.Status == response.StatusFailure || !bytes.Equal(body, asJSON) {
						t.Errorf("err=%v status=%+v, %d bytes; want the index used (bound %d KiB)", err, st, len(body), answerBound()>>10)
					}
				})
			}
		}
	}
}

// The bound is what the process has to give, and never less than 1/8 of the limit.
func TestAnswerSize_TheBoundFollowsTheMemory(t *testing.T) {
	for _, tc := range []struct{ container, live, want int64 }{
		{asGiB, 100 * asMiB, 684 * asMiB},
		{asGiB, 890 * asMiB, 112 * asMiB},
		{asGiB, 2 * asGiB, 112 * asMiB},
		{2 * asGiB, 1700 * asMiB, 224 * asMiB},
		{8 * asGiB, asGiB, 5248 * asMiB},
		{8 * asGiB, 7 * asGiB, 896 * asMiB},
	} {
		asPod(t, tc.container, tc.live)
		if got := answerBound(); got != tc.want {
			t.Errorf("%d MiB pod, %d MiB live: %d MiB; want %d", tc.container/asMiB, tc.live/asMiB, got/asMiB, tc.want/asMiB)
		}
	}
	runtimeLimitFn = func() int64 { return math.MaxInt64 } // asPod puts it back
	if got := answerBound(); got <= 0 || got != cache.ExternalFetchCacheBudget(0) {
		t.Errorf("without a limit: %d; want the conversion memo's share", got)
	}
}

var asGarbage []byte

// Garbage does not lower the bound.
func TestAnswerSize_GarbageDoesNotCount(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	runtime.GC()
	collected, moment := collectedHeapFn(), prodLiveHeapBytes()
	for range 64 {
		asGarbage = make([]byte, asMiB)
	}
	asGarbage = nil
	if collected <= 0 || collectedHeapFn() != collected {
		t.Errorf("%d bytes before, %d after 64 MiB of garbage; want no change", collected, collectedHeapFn())
	}
	if prodLiveHeapBytes() < moment+60*asMiB {
		t.Error("the heap did not grow, so this shows nothing")
	}
}

// A small answer is used at any heap, also on a very small pod. One with an alias is
// refused for the alias at any heap.
func TestAnswerSize_ASmallAnswerIsUsedAtAnyHeap(t *testing.T) {
	c := asCache(t)
	for body, want := range map[string]error{
		`{"a":[1,2,{"b":"c"}]}`:                       nil,
		"a: &x 1\nb: '*x'\nc: R&D\n":                  nil,
		`{"a":"` + strings.Repeat("s", 10_000) + `"}`: nil,
		"a: &x 1\nb: *x\n":                            errAnswerHasAlias,
	} {
		url := asServer(t, 200, "text/plain", []byte(body))
		for _, pod := range []int64{128 * asMiB, asGiB, 8 * asGiB} {
			for _, live := range []int64{0, pod / 2, pod, 3 * pod} {
				asPod(t, pod, live)
				if st, _, _, err := c.do(context.Background(), asCall(url, http.MethodGet)); err != want || (st.Status == response.StatusFailure) != (want != nil) {
					t.Errorf("%.20q: pod %d MiB, live %d MiB: err=%v status=%+v; want %v", body, pod/asMiB, live/asMiB, err, st, want)
				}
			}
		}
	}
}

// Many at once: nothing waits and nothing is refused for the others. The slow answers end
// only when all the others are there, so a wait on them would never end.
func TestAnswerSize_AnswersAtOnceAreJudgedAlone(t *testing.T) {
	const size, slowOnes = 14_000, 10
	c := asCache(t)
	asBound(t, 200<<10) // one needs 123 KiB
	hang, begun := make(chan struct{}), make(chan struct{}, slowOnes)
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"a":"`+strings.Repeat("s", size))
		_ = http.NewResponseController(w).Flush()
		begun <- struct{}{}
		<-hang
		_, _ = io.WriteString(w, `"}`)
	}))
	t.Cleanup(slow.Close)
	fast := asServer(t, 200, "application/json", []byte(`{"a":"`+strings.Repeat("f", size)+`"}`))
	get := func(url, path string) {
		o := asCall(url, http.MethodGet)
		o.Path = path
		if st, _, _, err := c.do(context.Background(), o); err != nil || st.Status == response.StatusFailure {
			t.Errorf("%s: err=%v status=%+v", path, err, st)
		}
	}
	var waiting, wg sync.WaitGroup
	for i := range slowOnes {
		waiting.Go(func() { get(slow.URL, fmt.Sprintf("/slow/%d", i)) })
	}
	for range slowOnes {
		<-begun
	}
	for i := range 40 {
		wg.Go(func() { get(fast, fmt.Sprintf("/fast/%d", i%20)) })
	}
	wg.Wait()
	close(hang)
	waiting.Wait()
}

// An answer that uses an alias or has a %TAG directive is not used, and says so. It is
// not converted to find out.
func TestAnswerSize_AnAliasOrADirectiveIsNotRead(t *testing.T) {
	var chain strings.Builder
	chain.WriteString("a0: &a0 [x, x]\n")
	for i := 1; i < 70; i++ {
		fmt.Fprintf(&chain, "a%d: &a%d [*a%d, *a%d]\n", i, i, i-1, i-1)
	}
	for name, doc := range map[string]string{
		"an alias":            "a: &a {name: x}\nl: [*a, *a]\n",
		"merged":              "a: &a {name: x}\nm: {<<: *a, k: 1}\n",
		"a key":               "&a a: b\n*a : c\n",
		"itself":              "a: &a [*a]\n",
		"of a long text":      "a: &a " + strings.Repeat("y", 1<<10) + "\nl: [" + strings.Repeat("*a, ", 200) + "*a]\n",
		"of long bytes":       "a: &a !!binary " + strings.Repeat("QUFB", 1<<8) + "\nl: [" + strings.Repeat("*a, ", 200) + "*a]\n",
		"of other aliases":    chain.String(),
		"a directive":         "%TAG !b! tag:x\n---\n- !b!y a\n",
		"a directive, unused": "%TAG !b! tag:x\n---\na: b\n",
	} {
		for form, dat := range [][]byte{[]byte(doc), []byte("\ufeff" + doc), asUTF16([]byte(doc), false), asUTF16([]byte(doc), true)} {
			c := asCache(t)
			c.toJSON = func(string, []byte) ([]byte, error) {
				t.Errorf("%s, form %d: it was converted", name, form)
				return nil, errors.New("converted")
			}
			for _, ct := range []string{"text/plain", "text/yaml"} {
				if _, err := c.convert(64*asMiB, ct, dat); err != errAnswerHasAlias {
					t.Errorf("%s, form %d, %s: err = %v; want %v", name, form, ct, err, errAnswerHasAlias)
				}
			}
			if n, _ := c.held(); n != 0 {
				t.Errorf("%s, form %d: %d conversions are kept", name, form, n)
			}
		}
	}
}

// Callers that get the same answer at once have it looked at once for an alias, and
// all get what comes out. The one look is the test's own here: nobody may answer
// before it is over.
func TestAnswerSize_CallersAtOnceShareTheLookForAnAlias(t *testing.T) {
	const callers = 8
	c := asCache(t)
	doc := []byte("a: &a b\nc: *a\n")
	found, begun, end := errors.New("what the one look found"), make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_, _, _ = c.converting.Do(boundedKeyOf(doc), func() (any, error) {
			close(begun)
			<-end
			return nil, found
		})
	})
	<-begun
	answers := make(chan error, callers)
	for range callers {
		wg.Go(func() {
			_, err := c.convert(64*asMiB, "text/yaml", doc)
			answers <- err
		})
	}
	for waitingInDo() < callers && len(answers) == 0 {
		time.Sleep(time.Millisecond)
	}
	if n, early := waitingInDo(), len(answers); n != callers || early != 0 {
		t.Errorf("RED: %d callers wait for the one look and %d looked themselves; want %d and 0", n, early, callers)
	}
	close(end)
	wg.Wait()
	for range callers {
		if err := <-answers; err != found {
			t.Errorf("RED: err = %v; want what the one look found", err)
		}
	}
	// It was not stored: the next caller looks again.
	if _, err := c.convert(64*asMiB, "text/yaml", doc); err != errAnswerHasAlias {
		t.Errorf("RED: err = %v; want %v", err, errAnswerHasAlias)
	}
	// Each caller has its own bound.
	if _, err := c.convert(1, "text/yaml", doc); err != errAnswerTooLarge {
		t.Errorf("RED: err = %v; want %v", err, errAnswerTooLarge)
	}
}

// waitingInDo is how many callers wait for another's look: they stand in
// singleflight's Do, in a WaitGroup.
func waitingInDo() (n int) {
	buf := make([]byte, 1<<20)
	for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		if strings.Contains(g, "singleflight.(*Group).Do(") && strings.Contains(g, "sync.(*WaitGroup).Wait(") {
			n++
		}
	}
	return n
}

// A caller without a bound does not get the refusal of one that has a bound, also when
// both have the same answer at once, and one with a bound not what the other has read.
func TestAnswerSize_WithoutABoundAnAliasIsRead(t *testing.T) {
	c := asCache(t)
	doc := []byte("a: &a b\nc: *a\n")
	begun, end := make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		_, _, _ = c.converting.Do(boundedKeyOf(doc), func() (any, error) {
			close(begun)
			<-end
			return nil, errAnswerHasAlias
		})
	})
	<-begun
	var out []byte
	var err error
	converted := make(chan struct{})
	go func() {
		defer close(converted)
		out, err = c.convert(math.MaxInt64, "text/yaml", doc)
	}()
	for ended := false; !ended && waitingInDo() == 0; { // with a fault it waits there
		select {
		case <-converted:
			ended = true
		case <-time.After(time.Millisecond):
		}
	}
	close(end)
	<-converted
	if err != nil || string(out) != `{"a":"b","c":"b"}` {
		t.Errorf("RED: %s, %v; want it converted", out, err)
	}
	wg.Wait()
	// What was made for that caller is not for the others.
	if out, err := c.convert(64*asMiB, "text/yaml", doc); err != errAnswerHasAlias {
		t.Errorf("RED: with a bound: %s, %v; want %v", out, err, errAnswerHasAlias)
	}
}

// boundedKeyOf is what callers with a bound share the conversion of a YAML answer by.
func boundedKeyOf(doc []byte) string {
	key := sha256.Sum256(append([]byte{1}, doc...))
	return string(key[:])
}

// Bytes in base64 become longer in JSON than any text of that length.
func TestAnswerSize_BytesCostMore(t *testing.T) {
	const n = 500
	for _, tag := range []string{"!!binary", "!<tag:yaml.org,2002:binary>", "!!b%69nary"} {
		for _, four := range []string{"////", "AAAA", "PDw8", "QUFB"} {
			doc := []byte("a: " + tag + " " + strings.Repeat(four, n) + "\n")
			for form, dat := range [][]byte{doc, asUTF16(doc, false), asUTF16(doc, true)} {
				out, err := toJSONBytes("text/yaml", dat)
				if err != nil || len(out) < 3*n {
					t.Fatalf("%s %s, form %d: %d bytes, %v", tag, four, form, len(out), err)
				}
				if need, least := yamlNeed(dat), int64(len(dat))*13/4+3*n+3*int64(len(out)); need < least {
					t.Errorf("%s %s, form %d: %d counted; it needs %d", tag, four, form, need, least)
				}
			}
		}
	}
	for _, doc := range []string{"a: Hello! R&D !x\n", "a: b != c\nd: '!'\n"} {
		if got, want := yamlNeed([]byte(doc)), asSize([]byte(doc)).asYAML(); got != want {
			t.Errorf("%q: %d; want %d", doc, got, want)
		}
	}
	doc := []byte("a: !!binary " + strings.Repeat("////", 1200) + "\n")
	if _, err := asCache(t).convert(64<<10, "text/yaml", doc); !errors.Is(err, errAnswerTooLarge) {
		t.Errorf("err = %v; want the refusal for its size", err)
	}
}

// Behind a second byte order mark the first character of a line may be passed over.
// The text then costs at least what it does without that character.
func TestAnswerSize_BehindASecondMark(t *testing.T) {
	for _, line := range []string{"&a:b,", "&a b:c,", "&a b,", "?&a,", "- &a b", "a: &b c", "&a : b"} {
		plain := []byte("[\n" + strings.Repeat(line+"\n", 100) + "]")
		hidden := "\ufeff[\n" + strings.Repeat("y"+line+"\n", 100) + "]"
		for form, dat := range [][]byte{[]byte("\ufeff" + hidden), []byte("[]" + hidden), asUTF16([]byte(hidden), false), asUTF16([]byte(hidden), true)} {
			if got, want := yamlNeed(dat), yamlNeed(plain); got < want {
				t.Errorf("%q, form %d: %d; want at least %d", line, form, got, want)
			}
		}
	}
	// One mark at the beginning changes nothing.
	text := []byte("a: R&D **x**\n")
	for form, dat := range [][]byte{text, append([]byte("\ufeff"), text...), asUTF16(text, false), asUTF16(text, true)} {
		if got, want := yamlNeed(dat), asSize(dat).asYAML(); got != want {
			t.Errorf("form %d: %d; want %d", form, got, want)
		}
	}
}

// Documents with a star in every place it can have, and other texts, come out as
// without a bound: the same value or the same error.
func TestAnswerSize_WhatFitsIsConvertedAsWithoutABound(t *testing.T) {
	c := asCache(t)
	nested := strings.Repeat("[", 5000) + "1" + strings.Repeat("]", 5000)
	for _, doc := range []string{
		"a: &a {name: x, note: \"<&>\"}\nm: {<<: {b: 1}, k: 1}\n", "a: use &x and *x here\nb: '&x *x'\nc: \"&x\\n*x\"\n# &x *x\nd: |\n  &x\n  *x\n",
		"{description: Hello!, default: \"null\", \"~\": ['null', \"~\", ~]}\n", "- !x a\n- 'null'\n- {'null': \"~\"}\n", "'null'\n", "a: &x 1\n",
		"a: '*'\nb: \"*x\"\nc: x * y\nd: '**bold**'\n", "a: |\n  * one\n  * two\n", "# * a comment\na: 1\n",
		"a: b*\n", "- 5 * 3\n", "a: *nothing\n", "* a\n", "a: *\n", "*.example.org: 1\n", "a: *.example.org\n",
		"? *a\n", "a: !!binary aGVsbG8=\n", "a: !x b\n", "!!map {a: b}\n", "a: !!int '3'\n", "a: !!set {b, c}\n",
		"a: 1\na: '*'\n", "\ta: '*'\n", "a:\t'*'\n", "a: 'x\n  *'\n", "%YAML 1.1\n---\na: '*'\n", "%YAML 1.2\n---\na: '*'\n",
		"{\"a\": \"*\"}\n{\"a\": 2}\n", "{\"a\":1}\n{\"a\":2}\n", "a: 1\n---\nb: '*'\n", "---\na: '*'\n...\n", "\xef\xbb\xbfa: '*'\n",
		"<!DOCTYPE html><p class=\"a\">* text, more: text</p>", "a: '*\n", "", "null\n", "*", "- *\n", nested, "a: " + nested + "\n",
		"a: 012\nb: 0o17\nc: 1_000\nd: 190:20:30\ne: yes\nf: ~\ng: .inf*\n", "a: \"\\u2028*\\x07\"\n", "a: *a b\n", "a: &a b\nb: *a c\n",
		"a: &é x\nb: *é\n", "a: &a b\nc: *b\n", "a: &a b\n---\nc: *a\n",
	} {
		for _, ct := range []string{"text/plain", "text/yaml"} {
			want, werr := toJSONBytes(ct, []byte(doc))
			got, err := c.convert(16*asMiB, ct, []byte(doc))
			if !bytes.Equal(got, want) || fmt.Sprint(err) != fmt.Sprint(werr) {
				t.Errorf("%s %.40q:\n got %.200s, %v\nwant %.200s, %v", ct, doc, got, err, want, werr)
			}
		}
	}
}

func asSize(dat []byte) *textSize {
	var s textSize
	s.add(dat)
	return &s
}

// A body that needs too much only as YAML is read, and used if it is JSON.
func TestAnswerSize_YAMLIsJudgedInFull(t *testing.T) {
	const n = 2_000
	c := asCache(t)
	c.toJSON = func(string, []byte) ([]byte, error) {
		t.Error("it was converted")
		return nil, errors.New("converted")
	}
	list, entries := []byte("["+strings.Repeat("1,", n)+"1]"), []byte(strings.Repeat("- 1\n", n))
	bound := max(asSize(list).asJSON(), asSize(entries).asJSON())
	if bound >= min(asSize(list).asYAML(), asSize(entries).asYAML()) {
		t.Fatal("the bodies show nothing")
	}
	asBound(t, bound)
	get := func(contentType string, body []byte) error {
		_, _, _, err := c.do(context.Background(), asCall(asServer(t, 200, contentType, body), http.MethodGet))
		return err
	}
	if err := get("application/json", list); err != nil {
		t.Errorf("JSON: %v; want it used", err)
	}
	for _, contentType := range []string{"text/plain", "text/yaml"} {
		if err := get(contentType, entries); !errors.Is(err, errAnswerTooLarge) {
			t.Errorf("YAML as %s: %v; want the refusal", contentType, err)
		}
	}
	if err := get("text/yaml", list); !errors.Is(err, errAnswerTooLarge) {
		t.Errorf("JSON sent as YAML, which is converted: %v; want the refusal", err)
	}
}

// asUTF16 is dat in UTF-16, with its byte order mark.
func asUTF16(dat []byte, bigEndian bool) []byte {
	var out []byte
	for _, u := range append([]uint16{0xFEFF}, utf16.Encode([]rune(string(dat)))...) {
		if bigEndian {
			out = append(out, byte(u>>8), byte(u))
		} else {
			out = append(out, byte(u), byte(u>>8))
		}
	}
	return out
}

// asDoc is a document as yaml/v2 parses it, with every entry of a map, also the
// ones with the same key.
type asDoc struct{ v any }

func (d *asDoc) UnmarshalYAML(unmarshal func(any) error) error {
	var list []asDoc
	if unmarshal(&list) == nil {
		d.v = list
		return nil
	}
	var entries yamlv2.MapSlice
	if unmarshal(&entries) == nil {
		d.v = entries
		return nil
	}
	return unmarshal(&d.v)
}

// asCost is how many nodes v has and what its maps, lists and values take.
func asCost(v any) (nodes, values int64) {
	add := func(e any) {
		n, b := asCost(e)
		nodes, values = nodes+n, values+b
	}
	nodes = 1
	switch v := v.(type) {
	case []asDoc:
		values = 24 + 16*int64(len(v))
		for _, e := range v {
			add(e.v)
		}
	case []any:
		values = 24 + 16*int64(len(v))
		for _, e := range v {
			add(e)
		}
	case yamlv2.MapSlice:
		keys := map[string]bool{}
		for _, e := range v {
			keys[fmt.Sprint(e.Key)] = true
			add(e.Key)
			add(e.Value)
		}
		slots := int64(8)
		for slots < 1024 && slots*7/8 < int64(len(keys)) && (slots > 8 || len(keys) > 8) {
			slots *= 2
		}
		if values += 48; len(keys) > 0 {
			values += 24 + 33*slots
		}
	default:
		values = 16
	}
	return nodes, values
}

// asAtLeast is what a body of dat needs at the worst moment of its conversion, 0
// if it is no document: beside the text, received and kept by the request and by
// its reader, the parsed document with its values, the values twice, or the
// values with the JSON being written.
func asAtLeast(dat []byte) int64 {
	var doc asDoc
	if yamlv2.Unmarshal(dat, &doc) != nil {
		return 0
	}
	nodes, values := asCost(doc.v)
	text := int64(len(dat)) * 13 / 4
	out, err := toJSONBytes("text/yaml", dat)
	if err != nil {
		return text + nodes*122
	}
	return text + max(nodes*122+values, 2*values, values+3*int64(len(out)))
}

// The need of a text is never below what the decoder makes of it, in UTF-8 and in
// UTF-16. The texts are put together at random from everything that means
// something in YAML or JSON, and repeated, so a price that is too low adds up.
func TestAnswerSize_NeverCountsTooLittle(t *testing.T) {
	yamlParts := []string{"a", "b", " ", " ", "a: ", "b: ", "- ", "- ", "? ", ": ", ":", ",", ", ", "[", "]", "{", "}", "\n", "\n ", "\n  ", "\n  ", "[]", "{}", "{a: b}",
		"\"x, [\"", "'y] '", "\"k\":", "'k'", "'", "\"", " #c, [\n", "&x ", "&x", "!!str ", "|\n", ">\n", "1", "\r\n", "\r", "-\n", "-", "?\n", "?", "\u0085", "\u2028", "\t", "<", "\\", "é", "(", "~"}
	jsonParts := []string{"{", "}", "[", "]", ",", ",", ":", `"a"`, `"a":`, `"b":`, `"c, [d]"`, `"\""`, "1", "-", " ", "\n", "true", "null", "[]", "{}", `{"a":`, `},{"a":`, "],["}
	frames := []func(string) string{
		func(e string) string { return "[" + strings.Repeat(e+",", 40) + "]" },
		func(e string) string { return "{" + strings.Repeat(e+",", 40) + "}" },
		func(e string) string { return strings.Repeat("- "+e+"\n", 40) },
		func(e string) string { return strings.Repeat(e+"\n", 40) },
	}
	// Every mark once by itself, whatever the random texts have, and then these.
	single := []string{"a", "- a", "?", "? a", "?a", "a: b", "{a: b}", `"k":b`, `"k":"v"`, "&x a", "&x a: b", "[]", "{}", "<", "'y'"}
	const docs = 500
	rnd := rand.New(rand.NewPCG(2026, 12))
	var found [3]int
	var seenJSON int
	for i := range docs + len(single)*len(frames) {
		parts, frame := yamlParts, frames[rnd.IntN(len(frames))]
		if i%3 == 0 {
			parts, frame = jsonParts, func(e string) string { return "[" + strings.Repeat(e+",", 39) + e + "]" }
		}
		var b strings.Builder
		if i >= docs {
			frame = frames[(i-docs)%len(frames)]
			b.WriteString(single[(i-docs)/len(frames)])
		} else {
			for range 1 + rnd.IntN(6) {
				b.WriteString(parts[rnd.IntN(len(parts))])
			}
		}
		text := []byte(frame(b.String()))
		if json.Valid(text) {
			seenJSON++
		}
		for form, dat := range [][]byte{text, asUTF16(text, false), asUTF16(text, true)} {
			least := asAtLeast(dat)
			if least == 0 {
				continue
			}
			found[form]++
			// The document itself, its first map and its last byte are not counted.
			if need := asSize(dat).asYAML(); need+1000 < least {
				t.Fatalf("%q repeated, form %d: %d counted; it needs %d", b.String(), form, need, least)
			}
		}
	}
	t.Logf("of %d texts %v are documents (UTF-8, UTF-16 in both orders), %d of them JSON", docs+len(single)*len(frames), found, seenJSON)
	if min(found[0], found[1], found[2]) < docs/50 || seenJSON < docs/500 {
		t.Error("too few documents to show anything")
	}
}

// Characters that become longer: the text twice, the decoded text, and the JSON
// three times, or for a JSON body the decoded text while it grows.
func TestAnswerSize_CoversTheText(t *testing.T) {
	const n = 1_000
	for name, char := range map[string]string{"escaped": "<", "quotes": `"`, "tabs": "\tx", "line breaks": "\n\n\n\n\n\n\n\n\n\n", "line separators": "\u2028", "paragraph separators": "\u2029", "two bytes": "é", "three bytes": "中", "four bytes": "😀", "escapes": `\x01`} {
		doc := `a: '` + strings.Repeat(char, n) + "x'\n"
		switch char[0] {
		case '\n':
			doc = "a: |\n " + strings.Repeat(char, n) + " x\n"
		case '\\':
			doc = `a: "` + strings.Repeat(char, n) + "\"\n"
		}
		for form, dat := range [][]byte{[]byte(doc), asUTF16([]byte(doc), false), asUTF16([]byte(doc), true)} {
			out, err := toJSONBytes("text/yaml", dat)
			if err != nil {
				t.Errorf("%s, form %d: %v", name, form, err)
				continue
			}
			var v map[string]string
			if err := json.Unmarshal(out, &v); err != nil {
				t.Fatal(err)
			}
			if need, least := asSize(dat).asYAML(), int64(len(dat))*9/4+int64(len(v["a"]))+3*int64(len(out)); need < least {
				t.Errorf("%s, form %d: %d counted; %d bytes of text and %d of JSON need %d", name, form, need, len(dat), len(out), least)
			}
		}
	}
	dat := []byte(`{"a":"` + strings.Repeat("\xff", n) + `"}`)
	var v map[string]string
	if err := json.Unmarshal(dat, &v); err != nil || len(v["a"]) != 3*n {
		t.Fatalf("%d bytes, %v; want each invalid byte to become three", len(v["a"]), err)
	}
	if need, least := asSize(dat).asJSON(), int64(len(dat)+len(v["a"]))*9/4; need < least {
		t.Errorf("invalid UTF-8 in JSON: %d counted; it needs %d", need, least)
	}
}

// asKept keeps a parsed YAML document beside its value: unmarshal has it.
type asKept struct {
	unmarshal func(any) error
	v         any
}

func (k *asKept) UnmarshalYAML(unmarshal func(any) error) error {
	k.unmarshal = unmarshal
	return unmarshal(&k.v)
}

// asHeapOf is how much heap the value build returns keeps.
func asHeapOf(t *testing.T, build func() (any, error)) (int64, error) {
	t.Helper()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	v, err := build()
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(v)
	return int64(after.HeapAlloc) - int64(before.HeapAlloc), err
}

// The prices cover what the decoders build, measured. The shapes here cost most
// for their length; if a new Go or YAML version costs more, this fails. The large maps
// have the number of keys at which a map takes most for each, whatever its seed is: one
// more than a table of the largest size holds. The lists of nodes have just grown there
// too. Each is built several times, so that the few objects of others do not count.
func TestAnswerSize_CoversTheDecodedForm(t *testing.T) {
	const keys, builds = 1024*7/8 + 1, 8
	list := func(item string) []byte { return []byte("[" + strings.Repeat(item+",", 249) + item + "]") }
	lines := func(item string) []byte { return []byte(strings.Repeat(item, 250)) }
	each := func(open, item, end string) []byte {
		var b bytes.Buffer
		b.WriteString(open)
		for i := range keys {
			b.WriteString(strings.ReplaceAll(item, "#", fmt.Sprint(100_000+i)))
		}
		b.WriteString(end)
		return b.Bytes()
	}
	check := func(name string, dat []byte, need int64, build func() (any, error)) {
		t.Helper()
		got, err := asHeapOf(t, func() (any, error) {
			var all [builds]any
			for i := range all {
				var err error
				if all[i], err = build(); err != nil {
					return nil, err
				}
			}
			return &all, nil
		})
		if err != nil {
			t.Errorf("%s: it was not decoded, so nothing was measured: %v", name, err)
			return
		}
		got += builds * int64(len(dat)) * 9 / 4 // the text received
		need *= builds
		t.Logf("%-34s text %8d, kept %9d, need %9d, room %.1f %%", name, builds*len(dat), got, need, 100*float64(need-got)/float64(got))
		if got > need {
			t.Errorf("%s: %d bytes with the text; only %d were counted", name, got, need)
		}
	}
	nine := `{"a":1,"b":1,"c":1,"d":1,"e":1,"f":1,"g":1,"h":1,"i":1}`
	for name, dat := range map[string][]byte{
		"empty maps": list(`{}`), "empty lists": list(`[]`), "maps of one": list(`{"":0}`), "maps of nine": list(nine),
		"numbers": list(`1`), "texts": list(`"ab"`), "lists in lists": list(`[[[1]]]`), "one large map": each(`{"":0`, `,"k#":1`, `}`),
	} {
		if !json.Valid(dat) {
			t.Errorf("%s: no JSON", name)
		}
		check("json, "+name, dat, asSize(dat).asJSON(), func() (any, error) { var v any; return &v, json.Unmarshal(dat, &v) })
	}
	short, letters := bytes.NewBufferString("{"), "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	for i := range keys {
		short.Write([]byte{letters[i/52], letters[i%52], ','})
	}
	short.WriteByte('}')
	for name, dat := range map[string][]byte{
		"empty maps": list(`{}`), "maps of one": list(`{a: b}`), "maps of nine": list(nine), "pairs": list(`a: b`), "quoted pairs": list(`"":b`), "questions": list(`?a`),
		"scalars": list(`a`), "keys and values that are null": each("{", "? ,", "}"), "short keys": short.Bytes(), "keys without a value": each("{", "k#,", "}"), "one large map": each("", "k#: v#\n", ""),
		"list entries": lines("- a\n"), "lists of maps": lines("- a: b\n"), "lists in lists": lines("- - - a\n"),
		"maps in a map": each("", "k#:\n a: b\n", ""), "maps in maps in a map": each("", "k#:\n a:\n  b: c\n", ""),
		"anchors": each("", "- &a# x\n", ""), "anchors on keys": each("{", "&a# k#,", "}"), "anchors as keys": each("[", "&a#:b,", "]"),
		"tags": list(`!!x a`),
	} {
		// In UTF-16 the same is built, and more is counted: NeverCountsTooLittle.
		check("yaml, "+name, dat, asSize(dat).asYAML(), func() (any, error) { k := &asKept{}; return k, yamlv2.Unmarshal(dat, k) })
	}
}

// A write whose answer is too large was accepted. The message and the audit
// record say so; it is no timeout, and nobody is told it was not applied.
func TestAnswerSize_AnAcceptedWriteIsReportedAsAccepted(t *testing.T) {
	c := asCache(t)
	asBound(t, asMiB/4)
	for name, body := range map[string]string{
		"read":    `{"a":"` + strings.Repeat("s", 64<<10) + `"}`,
		"convert": strings.Repeat("- 1\n", 1000), // as JSON it would fit
		"alias":   "a: &a b\nc: *a\n",
	} {
		url := asServer(t, http.StatusCreated, "text/plain", []byte(body))
		for _, verb := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodGet} {
			ctx, answer := credhttp.WithAnswer(context.Background())
			st, _, _, err := c.do(ctx, asCall(url, verb))
			want := errAcceptedAnswerTooLarge
			if verb == http.MethodGet {
				want = errAnswerTooLarge
			}
			if name == "alias" {
				want = errAcceptedAnswerHasAlias
				if verb == http.MethodGet {
					want = errAnswerHasAlias
				}
			}
			if !errors.Is(err, want) || st.Code != want.code || st.Message != want.text {
				t.Errorf("%s, %s: err=%v status=%+v; want %d, %q", name, verb, err, st, want.code, want.text)
			}
			if outcome, code, msg, _ := answer.OutcomeWithReason(); outcome != audit.OutcomeSuccess || code != http.StatusCreated || msg != audit.NoteBodyUnread {
				t.Errorf("%s, %s: recorded %s %d %q; want success 201 %q", name, verb, outcome, code, msg, audit.NoteBodyUnread)
			}
		}
	}
	if !strings.Contains(errAcceptedAnswerTooLarge.text, "accepted the write") || !strings.Contains(errAcceptedAnswerHasAlias.text, "accepted the write") {
		t.Error("the text does not say that the write was accepted")
	}
	// The stage says the same to the person.
	ep := newX1106Srv(t, false, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		writeHuge(w, asHuge)
	})
	x1106Env(t, "", map[string]map[string]string{x1106Ref: x1106Secret(ep.srv.URL)})
	o := x1106Resolve(t, x1106Extras, x1106Write("w", http.MethodPost, "/w"))
	if o.failure == nil || o.failure.Code != http.StatusRequestEntityTooLarge || o.failure.Message != errAcceptedAnswerTooLarge.text {
		t.Errorf("failure = %+v; want 413 and that the write was accepted", o.failure)
	}
	if n := len(ep.all()); n != 1 {
		t.Errorf("the write was sent %d times; want once", n)
	}
}

// An answer that is no 2xx is reported as before, however long it is.
func TestAnswerSize_ARefusalOfTheEndpointIsReportedAsBefore(t *testing.T) {
	c := asCache(t)
	asBound(t, asMiB)
	url := asServer(t, http.StatusConflict, "text/plain", []byte("no "+strings.Repeat("n", 256<<10)))
	// The shared request cuts such an answer itself; without the cache only the
	// fetch does.
	for _, cacheOn := range []string{"true", "false"} {
		t.Setenv("CACHE_ENABLED", cacheOn)
		st, _, _, err := c.do(context.Background(), asCall(url, http.MethodGet))
		if err != nil || st.Code != http.StatusConflict || !strings.HasPrefix(st.Message, "no nnn") {
			t.Errorf("cache %s: err=%v code=%d message=%.20q; want the endpoint's own 409", cacheOn, err, st.Code, st.Message)
		}
	}
}

// The API server's answers, read with a credential snowplow holds, have no bound.
func TestAnswerSize_TheClustersOwnAnswersAreLeftAlone(t *testing.T) {
	c := asCache(t)
	asBound(t, asMiB/4)
	url := asServer(t, 200, "application/json", []byte(`{"items":"`+strings.Repeat("i", 64<<10)+`"}`))
	if st, _, _, err := c.do(credhttp.WithHeldCredential(context.Background()), asCall(url, http.MethodGet)); err != nil || st.Status == response.StatusFailure {
		t.Errorf("held credential: err=%v status=%+v; want the answer", err, st)
	}
	if _, _, _, err := c.do(context.Background(), asCall(url, http.MethodGet)); !errors.Is(err, errAnswerTooLarge) {
		t.Errorf("the same answer from a named endpoint: %v; want the refusal", err)
	}
}
