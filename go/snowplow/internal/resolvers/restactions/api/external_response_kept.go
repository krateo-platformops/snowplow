// external_response_kept.go keeps the last good response of a service outside
// Kubernetes, for a read that says an older one will do (owner, 2026-12-27).
//
// THE WORDS are standard HTTP, in the Cache-Control of a /call:
//   - max-stale[=seconds]: a kept response is used at once, and nothing is sent.
//     Where there is none, the service is asked.
//   - stale-if-error=seconds: the service is asked. When it fails, the kept
//     response is used.
//
// An answer made with a kept response says so in Age (StampAge). A read without
// these words is live, and so is every resolve that no person waits for: the words
// are on the context of one /call only.
//
// WHAT IS KEPT is the service's response, never a finished answer. So everything
// around it is done again at each read: who may read what, the data of the cluster,
// the stage's filter. (Calls that wait for the same build can share its answer, as they
// would the stored one: dispatchers/build_flight.go. Who takes it then checks what a read
// of the kept responses in it checks: TakeOlder.) It is kept under the exact request:
// the endpoint's Secret with its UID and resourceVersion, the path with its query, every
// header the RESTAction sets, and a body. Everybody who gets it would have sent that same
// request with the endpoint's own login. The two headers that differ per request
// (X-Krateo-TraceId and traceparent) are sent and are not in the key; a response that
// depends on them (Vary) is not kept. baggage and tracestate tell the service who asks,
// so such a call doesn't send them.
//
// WHAT IS NOT: anything but a GET, a call that carries the person or that is made
// with a credential snowplow holds, a dry run, an endpoint whose Secret has no
// version here, a response that is no complete 200 which the stage could use, and one
// that says no-store, private, Set-Cookie or Vary on what is not in the key.
//
// A 401 OR A 403 counts for all responses of that Secret: what was asked for before
// it is neither used nor kept.
//
// A WRITE through snowplow with the same Secret counts in the same way, when it has ended,
// whatever it was answered, and also when no answer came: it may have arrived. A POST that
// only reads counts too, because nothing says which one does. Another copy of snowplow
// doesn't hear of it. A read that begins afterwards joins no request that was on the wire
// before (external_fetch_flight.go).
//
// MEMORY. A kept response points to its body among the conversions
// (external_fetch_cache.go): one budget, one count, least recently used first, and
// equal bodies are held once. When the body leaves, so does the response.
package api

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

// keptMaxAge: nothing older is ever used, whatever a read says (owner, 2026-12-27).
const keptMaxAge = time.Hour

// keptLinkSize is what a kept response takes beside its body, rounded up: the struct,
// its places in two maps and in one list. Counted, because many requests can share
// one small body.
const keptLinkSize = 384

// keptResponse is one kept response, under externalFetchCache.mu.
type keptResponse struct {
	key    externalFlightKey
	secret string    // namespace/name
	sent   time.Time // when its request was sent
	body   *externalConversion
	place  *list.Element // in externalFetchCache.keptByAge
}

// The reasons a kept response was used or left, as counted.
const (
	keptUsedAtOnce = iota
	keptUsedOnError
	keptStored
	keptLeftMemory
	keptLeftHour
	keptLeftRefused
	keptLeftWrite
	keptLeftReplaced
	keptEvents
)

var keptEventNames = [keptEvents]string{"used_at_once", "used_on_error", "stored", "left_memory", "left_hour", "left_refused", "left_write", "left_replaced"}

// keptEnd: what was asked for until at, with one Secret, is neither used nor kept.
type keptEnd struct {
	at      time.Time
	why     int       // keptLeftRefused or keptLeftWrite
	written time.Time // when the last write ended, also if a refusal came later; zero: none
}

// secretVersion is one version of an endpoint's Secret.
type secretVersion struct{ namespace, name, uid, resourceVersion string }

// outsideRead is one fetch whose response may be kept: its key, and what its last
// attempt was answered. Its attempts run one after the other. nil: not such a fetch.
type outsideRead struct {
	key     externalFlightKey
	secret  string
	version secretVersion

	sent    time.Time
	status  int
	header  http.Header
	content externalContentKey
	body    []byte
}

// outsideReadOf is the outsideRead of a call to a third party (a named endpoint, on
// its own login, that carries nothing of the person), nil when its response may be
// neither used later nor kept.
func outsideReadOf(ctx context.Context, sec secretVersion, call httpcall.RequestOptions) *outsideRead {
	if cache.Disabled() || cache.Inert(ctx) || sec.uid == "" || sec.resourceVersion == "" ||
		ptr.Deref(call.Verb, http.MethodGet) != http.MethodGet {
		return nil
	}
	// Each list is written with the number of its parts and each part with its length, so no
	// two requests are written alike. A call without a body is a list without a part.
	h := sha256.New()
	size := func(n int) { h.Write(binary.BigEndian.AppendUint64(nil, uint64(n))) }
	put := func(parts ...string) {
		size(len(parts))
		for _, p := range parts {
			size(len(p))
			h.Write([]byte(p))
		}
	}
	put("kept/v2") // the layout's version
	put(sec.namespace, sec.name, sec.uid, sec.resourceVersion, call.Path)
	put(call.Headers...)
	if call.Payload == nil {
		put()
	} else {
		put(*call.Payload)
	}
	read := &outsideRead{secret: sec.namespace + "/" + sec.name, version: sec}
	h.Sum(read.key[:0])
	return read
}

type outsideReadKey struct{}

func outsideReadFrom(ctx context.Context) *outsideRead {
	read, _ := ctx.Value(outsideReadKey{}).(*outsideRead)
	return read
}

// asked starts an attempt whose request was sent at sent. nil-safe.
func (read *outsideRead) asked(sent time.Time) {
	if read != nil {
		read.sent, read.status, read.header, read.body = sent, 0, nil, nil
	}
}

// answered notes the attempt's status line and headers. nil-safe.
func (read *outsideRead) answered(resp *http.Response) {
	if read != nil && resp != nil {
		read.status, read.header = resp.StatusCode, resp.Header
	}
}

// mayBeKept: the response is a complete 200 and doesn't forbid it. nil-safe (false).
func (read *outsideRead) mayBeKept() bool {
	if read == nil || read.status != http.StatusOK || read.body == nil || len(read.header.Values("Set-Cookie")) > 0 {
		return false
	}
	return !slices.ContainsFunc(headerWords(read.header, "Cache-Control"), func(w string) bool {
		return strings.HasPrefix(w, "no-store") || strings.HasPrefix(w, "private")
	}) && !slices.ContainsFunc(headerWords(read.header, "Vary"), func(w string) bool {
		return w == "*" || w == "x-krateo-traceid" || w == "traceparent"
	})
}

// failed: the service failed, as opposed to an answer that says no (a 404). A 200
// that could not be used counts: the caller asks only about a stage that failed.
func (read *outsideRead) failed() bool {
	return read != nil && (read.status < 300 || read.status >= 500 || read.status == http.StatusTooManyRequests)
}

// headerWords are the comma-separated values of a header, in lower case.
func headerWords(h http.Header, name string) []string {
	return strings.FieldsFunc(strings.ToLower(strings.Join(h.Values(name), ",")), func(r rune) bool { return r == ',' || r == ' ' })
}

// keep keeps the response of read, which the stage has used. nil-safe.
func (c *externalFetchCache) keep(read *outsideRead) {
	if !read.mayBeKept() {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !read.sent.After(c.ended[read.secret].at) {
		return
	}
	if old := c.kept[read.key]; old != nil && !read.sent.After(old.sent) {
		return
	}
	for e := c.keptByAge.Front(); e != nil && time.Since(e.Value.(*keptResponse).sent) >= keptMaxAge; e = c.keptByAge.Front() {
		c.dropLocked(e.Value.(*keptResponse), keptLeftHour)
	}
	body, room := c.conversions[read.content], int64(keptLinkSize)
	if body != nil {
		c.lru.MoveToFront(body.elem)
	} else {
		body = &externalConversion{key: read.content, out: read.body, size: int64(cap(read.body)) + int64(len(read.content)),
			links: map[*keptResponse]struct{}{}, keptOnly: true}
		room += body.size
	}
	if !c.trimLocked(room) {
		return
	}
	if body.elem == nil {
		body.elem = c.lru.PushFront(body)
		c.conversions[body.key] = body
		c.bytes += body.size
	} else if c.conversions[body.key] != body {
		return // it left to make room
	}
	k := &keptResponse{key: read.key, secret: read.secret, sent: read.sent, body: body}
	k.place = c.keptByAge.PushBack(k)
	body.links[k] = struct{}{}
	body.size += keptLinkSize
	c.bytes += keptLinkSize
	if old := c.kept[k.key]; old != nil {
		c.dropLocked(old, keptLeftReplaced)
	}
	c.kept[k.key] = k
	c.keptCount[keptStored].Add(1)
}

// lastGood is the kept response to exactly read's request, when it is younger than
// within. nil-safe.
func (c *externalFetchCache) lastGood(read *outsideRead, within time.Duration) (body []byte, sent time.Time, ok bool) {
	if read == nil || within <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.trimLocked(0)
	if k := c.kept[read.key]; k == nil {
		return
	} else if end := c.ended[k.secret]; !k.sent.After(end.at) {
		c.dropLocked(k, end.why)
	} else if age := time.Since(k.sent); age >= keptMaxAge {
		c.dropLocked(k, keptLeftHour)
	} else if age < within {
		c.lru.MoveToFront(k.body.elem)
		return k.body.out, k.sent, true
	}
	return
}

// noteRefused notes a 401 or 403 to read: it counts for all that was asked for with
// the same Secret until then.
func (c *externalFetchCache) noteRefused(read *outsideRead) {
	if read == nil || (read.status != http.StatusUnauthorized && read.status != http.StatusForbidden) {
		return
	}
	c.noteEnd(read.secret, keptEnd{at: read.sent, why: keptLeftRefused})
}

// noteWritten notes that a write to the service of ref has just ended, however it did: it
// counts for all that was asked for with the same Secret until now. nil: no named endpoint.
func (c *externalFetchCache) noteWritten(ref *templates.Reference) {
	if ref == nil || cache.Disabled() {
		return
	}
	now := time.Now()
	c.noteEnd(secretNameOf(ref), keptEnd{at: now, why: keptLeftWrite, written: now})
}

// secretNameOf is the namespace/name of the Secret that ref names; empty: none.
func secretNameOf(ref *templates.Reference) string {
	if ref == nil {
		return ""
	}
	return ref.Namespace + "/" + ref.Name
}

// lastWritten is when the last write with secret ended; zero: none is known.
func (c *externalFetchCache) lastWritten(secret string) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ended[secret].written
}

// noteEnd keeps the later one of two notes, and the later one of two writes. One older than
// what is ever used says nothing more.
func (c *externalFetchCache) noteEnd(secret string, end keptEnd) {
	c.mu.Lock()
	defer c.mu.Unlock()
	maps.DeleteFunc(c.ended, func(_ string, e keptEnd) bool { return time.Since(e.at) >= keptMaxAge })
	was, written := c.ended[secret], end.written
	if was.written.After(written) {
		written = was.written
	}
	if !end.at.After(was.at) {
		end = was
	}
	end.written = written
	c.ended[secret] = end
}

// dropLocked removes k, and its body when nothing else needs it.
func (c *externalFetchCache) dropLocked(k *keptResponse, why int) {
	c.unlinkLocked(k, why)
	delete(k.body.links, k)
	k.body.size -= keptLinkSize
	c.bytes -= keptLinkSize
	if k.body.keptOnly && len(k.body.links) == 0 {
		c.removeLocked(k.body)
	}
}

func (c *externalFetchCache) unlinkLocked(k *keptResponse, why int) {
	delete(c.kept, k.key)
	c.keptByAge.Remove(k.place)
	c.keptCount[why].Add(1)
}

// KeptFrom says from which Secrets the kept responses in an answer came, and when the
// oldest of each was asked for.
type KeptFrom map[secretVersion]time.Time

// stillGood reports whether each response in from could still be used now: its Secret has
// the same version, and neither a refusal nor a write has ended it since.
func (c *externalFetchCache) stillGood(from KeptFrom) bool {
	for sec, sent := range from {
		if _, now, _, _ := fromInformerSecret(sec.namespace, sec.name); now != sec {
			return false
		}
		c.mu.Lock()
		end := c.ended[sec.namespace+"/"+sec.name]
		c.mu.Unlock()
		if !sent.After(end.at) {
			return false
		}
	}
	return true
}

// olderReads is what one /call says about older responses, and which it used.
type olderReads struct {
	maxStale, staleIfError time.Duration // 0: not said
	mu                     sync.Mutex
	oldest                 time.Time
	from                   KeptFrom
}

type olderReadsKey struct{}

// WithOlderResponses puts the words of a /call on its context. Without them, or with
// one that asks for a live answer beside them, ctx is returned unchanged.
func WithOlderResponses(ctx context.Context, h http.Header) context.Context {
	o := &olderReads{}
	for _, w := range headerWords(h, "Cache-Control") {
		name, val, said := strings.Cut(w, "=")
		limit := keptMaxAge
		if n, err := strconv.ParseUint(strings.Trim(val, `"`), 10, 31); err == nil {
			limit = min(limit, time.Duration(n)*time.Second)
		} else if said || name == "stale-if-error" {
			limit = 0
		}
		switch name {
		case "max-stale":
			o.maxStale = limit
		case "stale-if-error":
			o.staleIfError = limit
		case "no-cache", "no-store":
			return ctx
		}
	}
	if o.maxStale == 0 && o.staleIfError == 0 {
		return ctx
	}
	return context.WithValue(ctx, olderReadsKey{}, o)
}

func olderReadsFrom(ctx context.Context) *olderReads {
	o, _ := ctx.Value(olderReadsKey{}).(*olderReads)
	return o
}

// OlderWillDo reports a read that says max-stale: it must not wait for a service.
func OlderWillDo(ctx context.Context) bool {
	o := olderReadsFrom(ctx)
	return o != nil && o.maxStale > 0
}

// StampAge says in h how old the oldest kept response in the answer is, and returns
// for how long the finished answer may be stored when its owner lets answers with such
// data be stored for freshFor. For a max-stale read a younger response is as good as a
// live one: no Age, and stored for the rest of that time. An answer with Age is not
// stored. Call it when the resolves under ctx have returned.
func StampAge(ctx context.Context, h http.Header, freshFor time.Duration) time.Duration {
	o := olderReadsFrom(ctx)
	if o == nil {
		return freshFor
	}
	h.Del("Age")
	if o.oldest.IsZero() {
		return freshFor
	}
	age := time.Since(o.oldest)
	if o.maxStale > 0 && age < freshFor {
		return freshFor - age
	}
	h.Set("Age", strconv.Itoa(int(age/time.Second)))
	return 0
}

// OldestUsed is when the oldest kept response used under ctx was asked for; zero: none.
func OldestUsed(ctx context.Context) (sent time.Time) {
	if o := olderReadsFrom(ctx); o != nil {
		sent = o.oldest
	}
	return sent
}

// KeptUsed is where the kept responses used under ctx came from; nil: none was used.
func KeptUsed(ctx context.Context) (from KeptFrom) {
	if o := olderReadsFrom(ctx); o != nil {
		from = o.from
	}
	return from
}

// TakeOlder reports whether a read under ctx takes at once, as max-stale says, an answer
// whose kept responses came from from, the oldest one asked for at sent. It doesn't when
// one of them has ended since: a read of its own wouldn't get it either. If it does,
// StampAge says that age.
func TakeOlder(ctx context.Context, sent time.Time, from KeptFrom) bool {
	o := olderReadsFrom(ctx)
	if o == nil || time.Since(sent) >= o.maxStale || !externalFetches.stillGood(from) {
		return false
	}
	o.oldest = sent
	return true
}

// feedLastGood feeds the stage the kept response to read, when the /call allows one
// here: at once (max-stale), or because the service has failed (stale-if-error).
func feedLastGood(ctx context.Context, read *outsideRead, failed bool, feed func([]byte) error) bool {
	o := olderReadsFrom(ctx)
	if o == nil {
		return false
	}
	within, event := o.maxStale, keptUsedAtOnce
	if failed {
		within, event = o.staleIfError, keptUsedOnError
	}
	body, sent, ok := externalFetches.lastGood(read, within)
	if !ok || !fitsAnswerBound(body) || feed(body) != nil {
		return false
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.oldest.IsZero() || sent.Before(o.oldest) {
		o.oldest = sent
	}
	if o.from == nil {
		o.from = KeptFrom{}
	}
	if was, has := o.from[read.version]; !has || sent.Before(was) {
		o.from[read.version] = sent
	}
	externalFetches.keptCount[event].Add(1)
	return true
}

type outsideNoticeKey struct{}

// WithOutsideNotice has fn called when a resolve under ctx sends a request to a third
// party: from then on its end depends on somebody else. signedIn: the request carries the
// token of who asks, so its answer is for nobody else. A notice that ctx has already is
// called too.
func WithOutsideNotice(ctx context.Context, fn func(signedIn bool)) context.Context {
	if outer, ok := ctx.Value(outsideNoticeKey{}).(func(bool)); ok {
		inner := fn
		fn = func(signedIn bool) { outer(signedIn); inner(signedIn) }
	}
	return context.WithValue(ctx, outsideNoticeKey{}, fn)
}

func noticeOutside(ctx context.Context, signedIn bool) {
	if fn, ok := ctx.Value(outsideNoticeKey{}).(func(bool)); ok {
		fn(signedIn)
	}
}

// withoutWhoAsks sends a request without the two headers that the tracing layer above
// it adds and that tell who asks.
type withoutWhoAsks struct{ next http.RoundTripper }

func (t withoutWhoAsks) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Del("baggage")
	req.Header.Del("tracestate")
	return t.next.RoundTrip(req)
}

// WrappedRoundTripper lets client-go/utilnet walk the chain.
func (t withoutWhoAsks) WrappedRoundTripper() http.RoundTripper { return t.next }

// ExternalResponseKeptSnapshot returns snowplow_external_response_kept_total by event
// (closed set, zeros included): used_at_once (max-stale), used_on_error
// (stale-if-error), stored, and why one left: left_memory, left_hour, left_refused (a
// 401 or 403 to the same Secret), left_write (a write with the same Secret), left_replaced
// (by a newer one).
func ExternalResponseKeptSnapshot() []ExternalFetchCacheCount {
	var out []ExternalFetchCacheCount
	for i, name := range keptEventNames {
		out = append(out, ExternalFetchCacheCount{Outcome: name, Count: externalFetches.keptCount[i].Load()})
	}
	return out
}

// AgeKeptResponsesForTest makes every kept response, and every note of a refusal or a write,
// older by d: as if d had gone by. Production MUST NOT use it.
func AgeKeptResponsesForTest(d time.Duration) {
	c := externalFetches
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range c.kept {
		k.sent = k.sent.Add(-d)
	}
	for secret, end := range c.ended {
		end.at = end.at.Add(-d)
		if !end.written.IsZero() {
			end.written = end.written.Add(-d)
		}
		c.ended[secret] = end
	}
}
