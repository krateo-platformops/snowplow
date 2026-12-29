// external_fetch_cache.go — the external api-step fetch: identical concurrent
// reads share one request on the wire, and the CONVERSION is memoised by
// content.
//
// WHY. External results never reach L1 (the external-touched sink declines the
// Put: they have no dependency edge to invalidate them), so every visit
// re-fetched the same document AND re-ran YAMLToJSON on it. Bench run 12 spent
// 15–19% of steady-state CPU in httpFetchAllowingNonJSON → toJSONBytes →
// yaml.YAMLToJSON, and one external-backed widget ran 870 times in the storm,
// once per user. On 057 (#1320) every page load opened its own identical call,
// up to 48 at once.
//
// WHAT IS SHARED: one identical READ on the wire, among readers waiting at the
// same time, and nothing else (#1320; external_fetch_flight.go has the rules).
// Snowplow has no event source for an external endpoint. A read (GET, HEAD,
// OPTIONS, TRACE) whose attempt reaches the wire while an identical request is
// already there waits on that one; identical is the whole outbound request —
// endpoint with every credential field, method, resolved URL, every header (an
// exported JWT included), payload and dial provenance — so identities never
// share. Everything above the wire is each reader's own: its retries, backoff,
// page budget, audit record and conversion run exactly as without sharing.
//
// THE FRESHNESS CONTRACT. A reader may get an answer from a request that was
// sent before it arrived — by at most the page budget of the customer that
// sent it, and never before a write that had ended when it arrived (a write
// through this snowplow with the same Secret). It never gets bytes received
// before it arrived: a wire request stops admitting readers at its first
// response byte. A read arriving after a
// request completed sends a full, unconditional request of its own, so a change
// upstream is in the next one: no TTL, no Cache-Control/Expires window, no
// conditional request (a 304 on If-Modified-Since is second-granular and answers
// "not modified" for a file rolled back to an older mtime, #845 review). The one
// exception since the owner's ruling of 2026-12-27, which changes "nothing is reused
// after completion" of 2026-11-10: a read that itself says an older response will do
// may get the last good one to exactly its request, up to one hour old
// (external_response_kept.go). A write is never shared.
//
// NOTHING OUTLIVES ITS READERS (owner ruling 2026-11-15). A wire request is
// cancelled when the last reader waiting on it leaves (its page budget ran
// out, its client disconnected), and its key is freed. A client disconnect
// therefore ends the upstream request when nobody else waits on it, as it did
// before sharing (inline443 h_ClientCancel).
//
// WHAT IS MEMOISED: the conversion of the bytes just received. key =
// sha256(conversion mode ‖ raw bytes) → toJSONBytes' output for them. The
// conversion is a pure function of (mode, bytes), so a hit is byte-identical to
// converting afresh; different bytes convert fresh. Because the key IS the
// content, a hit across users hands each user exactly what their own response
// converts to — sharing carries no identity. A valid-JSON body under a non-YAML
// content type keeps toJSONBytes' pass-through (nothing converted, nothing
// memoised). Errors are never stored. Concurrent conversions of identical bytes
// single-flight.
//
// The bodies of the kept responses (external_response_kept.go) are entries here too:
// one body that a stage can use, by the content it came from.
//
// BOUND. Byte-accounted LRU. The budget is cache.ExternalFetchCacheBudget: a
// share of the process's memory headroom (GOMEMLIMIT − live heap). It is
// re-read on EVERY access — hit, miss or store — and the memo evicts down to
// it, so it shrinks as the heap fills even when every read is a hit. Evictions
// are counted.
//
// With the cache off the memo and the sharing both step aside (cache-off
// byte-identical: every read is its caller's own fetch).

package api

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/json"
	"expvar"
	"math"
	"net/http"
	"sync"
	"sync/atomic"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"golang.org/x/sync/singleflight"
)

// externalContentKey addresses a conversion: sha256(mode ‖ raw bytes).
type externalContentKey [sha256.Size]byte

// externalConversion is one memoised conversion. key and out never change once
// stored.
type externalConversion struct {
	key  externalContentKey
	out  []byte
	size int64
	elem *list.Element
	// The kept responses that have this body; keptOnly: it is held for them alone,
	// and leaves with the last one.
	links    map[*keptResponse]struct{}
	keptOnly bool
}

// externalFetchCache is the conversion memo. One per process (externalFetches).
type externalFetchCache struct {
	mu          sync.Mutex
	conversions map[externalContentKey]*externalConversion
	lru         *list.List // front = most recently used
	bytes       int64
	converting  singleflight.Group

	// external_response_kept.go, under mu: the last good response per request, the
	// oldest first, and until when those of a Secret have ended.
	kept      map[externalFlightKey]*keptResponse
	keptByAge *list.List
	ended     map[string]keptEnd
	keptCount [keptEvents]atomic.Uint64

	// flights (#1320) is each outbound read's joinable request on the wire,
	// keyed by the whole request (externalReadKeyOf): held from the request's
	// start until it stops admitting readers (its first response byte, its
	// completion, its last waiter leaving, or a newer request replacing one
	// that is past its join bound or from before a write), never after it completes.
	flightsMu sync.Mutex
	flights   map[externalFlightKey]*externalFlight

	// fetch, toJSON and budget are seams for the tests.
	fetch  func(context.Context, httpcall.RequestOptions, func(string, []byte) ([]byte, error), func(http.RoundTripper, *http.Request) http.RoundTripper) (*response.Status, []byte, string, error)
	toJSON func(string, []byte) ([]byte, error)
	budget func(held int64) int64

	convertHits, convertMisses, evictions atomic.Uint64
	// #1320 — by ATTEMPT (one try of one fetch that reached the sharing):
	// attempts that started a wire request others may join, attempts answered
	// by a wire request already there (nothing sent), and attempts sent by
	// their own reader outside the sharing (a write, a key that cannot fold
	// exactly, a redirect hop, a retry past the attempt its fetch gave up on).
	// Requests sent = led + not_shared.
	flightLed, flightJoined, flightNotShared atomic.Uint64
	// A shared request that panicked after its last waiter left (nobody to
	// raise it in). Logged where counted.
	flightPanicsUnwaited atomic.Uint64
}

func newExternalFetchCache() *externalFetchCache {
	return &externalFetchCache{
		conversions: map[externalContentKey]*externalConversion{},
		lru:         list.New(),
		flights:     map[externalFlightKey]*externalFlight{},
		kept:        map[externalFlightKey]*keptResponse{},
		keptByAge:   list.New(),
		ended:       map[string]keptEnd{},
		fetch:       httpFetchConverting,
		toJSON:      toJSONBytes,
		budget:      cache.ExternalFetchCacheBudget,
	}
}

var externalFetches = newExternalFetchCache()

// sharedExternalFetch is the external dispatch's fetch (resolve.go). Same
// return contract as httpFetchAllowingNonJSON; a read's attempt may share an
// identical request already on the wire (external_fetch_flight.go), never a
// completed one. An outsideRead on ctx is told what the service answered.
func sharedExternalFetch(ctx context.Context, opts httpcall.RequestOptions) (*response.Status, []byte, string, error) {
	return externalFetches.do(ctx, opts)
}

func (c *externalFetchCache) do(ctx context.Context, opts httpcall.RequestOptions) (*response.Status, []byte, string, error) {
	ctx = withAnswerBound(ctx)
	bound := answerBoundFrom(ctx)
	if cache.Disabled() {
		return c.fetch(ctx, opts, func(ct string, dat []byte) ([]byte, error) {
			if err := checkConversion(bound, ct, dat); err != nil {
				return nil, err
			}
			return toJSONBytes(ct, dat)
		}, nil)
	}
	// Which request on the wire answered this fetch, when another reader's
	// did: the fetch's span is linked to it (external_fetch_flight.go).
	ctx, by := withExternalAnsweredBy(ctx)
	read := outsideReadFrom(ctx)
	st, body, ct, err := c.fetch(ctx, opts, func(ct string, dat []byte) ([]byte, error) {
		out, err := c.convert(bound, ct, dat)
		if read != nil {
			read.content, read.body = externalContentKeyOf(isYAMLContentType(ct), bound != math.MaxInt64, dat), out
		}
		return out, err
	}, c.share(ctx, opts))
	c.noteRefused(read)
	linkAnsweringRequest(ctx, by)
	return st, body, ct, err
}

// convert is toJSONBytes memoised by content: the body's bytes are looked up by
// sha256(mode ‖ bytes), converted on a miss (single-flight per key), and stored
// when they converted cleanly. A valid-JSON body under a non-YAML content type
// is toJSONBytes' own pass-through — returned as-is, not memoised. A body whose
// conversion needs more than bound is refused before it, by each caller for
// itself (answer_size.go); one that is converted already needs none. Whether it has
// an alias is the same for all callers with a bound, so it is looked for once, in
// the shared conversion. The refusal is not stored.
func (c *externalFetchCache) convert(bound int64, ct string, dat []byte) ([]byte, error) {
	yamlMode := isYAMLContentType(ct)
	if !yamlMode && json.Valid(dat) {
		return dat, nil
	}
	key := externalContentKeyOf(yamlMode, bound != math.MaxInt64, dat)
	if out := c.lookup(key); out != nil {
		c.convertHits.Add(1)
		return out, nil
	}
	if err := checkSize(bound, dat); err != nil {
		return nil, err
	}
	v, err, _ := c.converting.Do(string(key[:]), func() (any, error) {
		if out := c.lookup(key); out != nil {
			c.convertHits.Add(1)
			return out, nil
		}
		if err := checkAliases(bound, dat); err != nil {
			return nil, err
		}
		c.convertMisses.Add(1)
		out, err := c.toJSON(ct, dat)
		if err != nil {
			return nil, err // never stored
		}
		c.store(key, out)
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]byte), nil
}

func (c *externalFetchCache) lookup(key externalContentKey) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.trimLocked(0)
	conv := c.conversions[key]
	if conv == nil {
		return nil
	}
	c.lru.MoveToFront(conv.elem)
	return conv.out
}

func (c *externalFetchCache) store(key externalContentKey, out []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if conv := c.conversions[key]; conv != nil {
		c.lru.MoveToFront(conv.elem)
		return
	}
	e := &externalConversion{key: key, out: out, size: int64(len(out)) + int64(len(key)), links: map[*keptResponse]struct{}{}}
	if !c.trimLocked(e.size) {
		return
	}
	e.elem = c.lru.PushFront(e)
	c.conversions[key] = e
	c.bytes += e.size
}

// trimLocked re-reads the budget and evicts from the LRU back until what is
// held, plus room more bytes, fits it. false when room alone exceeds the
// budget (it is then not stored; what is held is still trimmed).
func (c *externalFetchCache) trimLocked(room int64) bool {
	budget := c.budget(c.bytes)
	fits := room <= budget
	if !fits {
		room = 0
	}
	for c.bytes+room > budget {
		back := c.lru.Back()
		if back == nil {
			break
		}
		c.removeLocked(back.Value.(*externalConversion))
		c.evictions.Add(1)
	}
	return fits
}

func (c *externalFetchCache) removeLocked(e *externalConversion) {
	if c.conversions[e.key] != e {
		return
	}
	for k := range e.links {
		c.unlinkLocked(k, keptLeftMemory)
	}
	delete(c.conversions, e.key)
	c.lru.Remove(e.elem)
	c.bytes -= e.size
}

func (c *externalFetchCache) held() (entries int, bytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.conversions), c.bytes
}

// externalContentKeyOf is sha256(mode ‖ bytes). The mode is in the key because
// toJSONBytes' contract is per (content type class, bytes); for today's
// conversion the two modes agree on every body the memo stores, and the key
// keeps that from being an assumption the memo depends on. So is whether the caller
// has a bound: only one without may use an alias (checkAliases), and neither it nor
// the others get what is made for the other.
func externalContentKeyOf(yamlMode, bounded bool, dat []byte) externalContentKey {
	var mode byte
	if yamlMode {
		mode |= 1
	}
	if !bounded {
		mode |= 2
	}
	h := sha256.New()
	h.Write([]byte{mode})
	h.Write(dat)
	var k externalContentKey
	h.Sum(k[:0])
	return k
}

// ExternalFetchCacheCount is one {outcome} cell of the memo's counter.
type ExternalFetchCacheCount struct {
	Outcome string
	Count   uint64
}

// ExternalFetchCacheSnapshot returns snowplow_external_fetch_conversion_total by
// outcome (closed set, zeros included):
//   - convert_hit: a fetched body's exact bytes were already converted; reused;
//   - convert_miss: the body was converted (YAMLToJSON).
func ExternalFetchCacheSnapshot() []ExternalFetchCacheCount {
	c := externalFetches
	return []ExternalFetchCacheCount{
		{Outcome: "convert_hit", Count: c.convertHits.Load()},
		{Outcome: "convert_miss", Count: c.convertMisses.Load()},
	}
}

// ExternalFetchFlightSnapshot returns snowplow_external_fetch_flight_total by
// outcome (closed set, zeros included; #1320):
//   - led: an attempt that started a request on the wire identical reads may
//     join;
//   - joined: an attempt answered by an identical request already on the wire
//     (nothing sent);
//   - not_shared: an attempt its own reader sent outside the sharing (a write,
//     an endpoint the key cannot fold exactly, a redirect hop, a retry past the
//     attempt its fetch gave up on).
//
// Counted per attempt, not per fetch (a fetch that retries counts each try).
// Requests sent = led + not_shared; joined is the requests not sent, so the
// collapse is joined / (led + joined).
func ExternalFetchFlightSnapshot() []ExternalFetchCacheCount {
	c := externalFetches
	return []ExternalFetchCacheCount{
		{Outcome: "led", Count: c.flightLed.Load()},
		{Outcome: "joined", Count: c.flightJoined.Load()},
		{Outcome: "not_shared", Count: c.flightNotShared.Load()},
	}
}

// ExternalFetchFlightUnwaitedPanics returns how many shared requests panicked
// after their last waiter left (each also logged at ERROR).
func ExternalFetchFlightUnwaitedPanics() uint64 { return externalFetches.flightPanicsUnwaited.Load() }

// ExternalFetchCacheHeld returns the memo's current entries and bytes.
func ExternalFetchCacheHeld() (entries int, bytes int64) { return externalFetches.held() }

// ExternalFetchCacheEvictions returns how many entries the byte bound evicted.
func ExternalFetchCacheEvictions() uint64 { return externalFetches.evictions.Load() }

// RecordExternalFetchCacheForTest bumps every outcome cell (conversion, flight and
// kept response) and the eviction counter once — the OTLP falsifier's way to move a real series. Production
// MUST NOT use it.
func RecordExternalFetchCacheForTest() {
	c := externalFetches
	for _, ctr := range []*atomic.Uint64{&c.convertHits, &c.convertMisses, &c.evictions, &c.flightLed, &c.flightJoined, &c.flightNotShared, &c.flightPanicsUnwaited} {
		ctr.Add(1)
	}
	for i := range c.keptCount {
		c.keptCount[i].Add(1)
	}
}

var externalFetchCacheExpvarOnce sync.Once

// CFG-1: published only with the cache on, like every cache-side publisher.
func init() {
	if cache.Disabled() {
		return
	}
	externalFetchCacheExpvarOnce.Do(func() {
		expvar.Publish("snowplow_external_fetch_conversion_total", expvar.Func(func() any {
			m := map[string]uint64{}
			for _, c := range ExternalFetchCacheSnapshot() {
				m[c.Outcome] = c.Count
			}
			return m
		}))
		expvar.Publish("snowplow_external_fetch_conversion_held", expvar.Func(func() any {
			n, b := ExternalFetchCacheHeld()
			return map[string]int64{"conversions": int64(n), "bytes": b}
		}))
		expvar.Publish("snowplow_external_fetch_conversion_evictions_total", expvar.Func(func() any {
			return ExternalFetchCacheEvictions()
		}))
		expvar.Publish("snowplow_external_fetch_flight_unwaited_panics_total", expvar.Func(func() any {
			return ExternalFetchFlightUnwaitedPanics()
		}))
		expvar.Publish("snowplow_external_response_kept_total", expvar.Func(func() any {
			m := map[string]uint64{}
			for _, c := range ExternalResponseKeptSnapshot() {
				m[c.Outcome] = c.Count
			}
			return m
		}))
		expvar.Publish("snowplow_external_fetch_flight_total", expvar.Func(func() any {
			m := map[string]uint64{}
			for _, c := range ExternalFetchFlightSnapshot() {
				m[c.Outcome] = c.Count
			}
			return m
		}))
	})
}
