// answer_size.go — the largest answer of a named endpoint that a stage uses.
//
// THE BOUND. An answer may need as much memory as the process has to give when
// its fetch starts: the soft memory limit less the live heap and the reserve,
// and never less than the reserve itself, 1/8 of the limit. Without a memory
// limit it is the share the conversion memo takes then
// (cache.ExternalFetchCacheBudget). Each answer is judged alone: nothing is
// shared between answers and nothing waits. One that needs more ends its stage
// like any other failed read, with 413.
//
// WHAT AN ANSWER NEEDS is added up from its text, after decompression and while
// it arrives, so it is not read on once it is too large; a Content-Length plays
// no part. A byte costs by itself and its two neighbours (markPrice), whether it
// is in a text, a comment or a quote. That is too much for most answers and too
// little for none: TestAnswerSize_CoversTheDecodedForm measures what the
// decoders build. JSON needs less than half of what the marks of YAML do, so a
// body that is converted from YAML is judged once more, in full, before it is
// (checkConversion).
//
// AN ANSWER IN YAML THAT USES AN ALIAS or has a %TAG directive is not used: what it
// needs cannot be told from its text. Its stage ends in the same way, with 422.
//
// A stage that dials the cluster's API server with a credential snowplow holds
// (credhttp.HeldCredential) has no bound: its lists have the installation's size.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"runtime/metrics"
	"strings"
	"unicode/utf8"

	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
)

// The prices, in bytes of memory, each for the worst layout.
//
// A node of yaml/v2 is 112, and its place in the parent 12: that list grows by a
// quarter, and its size is rounded up. A map with its first eight entries is 336.
//
// A large map is made of tables with 1024 places of 33 bytes, which take 40 KiB each.
// A table that is full at 896 entries becomes two with the next one. Two tables then
// have 897 entries, which is 92 for each; which tables have split depends on the map's
// random seed, so any large map can be like that. A smaller table takes less.
//
// So a key without a value takes 372: two nodes (248), the string's header (16), its
// text (16, a short one can keep a whole block of the allocator) and the entry (92).
// Its own text pays 20 of it at least: "ab," counts 27, and 7 are for the text received.
const (
	// The text twice with room to grow, the decoded strings, and the JSON three
	// times: its buffer doubles, and is copied at the end. In UTF-16 two bytes
	// can become three.
	textPrice = 9
	// A tab or line break is two bytes in JSON, and an invalid byte becomes the
	// three of U+FFFD. Every byte that is not printable ASCII pays for it.
	unprintablePrice = 1
	escapePrice      = 24 // < becomes \u003c
	// In a text that may have !!binary: four characters are three bytes, and in JSON
	// each of them can become the six of \u0000. That is 4.5 for a byte instead of 1,
	// three times.
	binaryPrice = 10

	mapPrice    = 640 // a map as the value of a key, or a list
	entryPrice  = 360 // a list entry, or a key without a value
	besidePrice = 480 // with entryPrice, a map of one entry in a list: ["a":1,"b":2]
)

// answerNotUsed is an answer that was not used, for its size or for what its YAML
// has. The text names no endpoint and nothing of the answer.
type answerNotUsed struct {
	code int
	text string
}

func (e *answerNotUsed) Error() string { return e.text }

var (
	errAnswerTooLarge = &answerNotUsed{http.StatusRequestEntityTooLarge, "the endpoint's answer is too large for the memory snowplow has; it was not used"}
	// A write that was answered with a 2xx: sending it again would repeat it.
	errAcceptedAnswerTooLarge = &answerNotUsed{http.StatusRequestEntityTooLarge, "the endpoint accepted the write, but its answer is too large for the memory snowplow has; the answer was not used"}

	errAnswerHasAlias         = &answerNotUsed{http.StatusUnprocessableEntity, "the YAML answer uses an alias or a %TAG directive; snowplow does not read these"}
	errAcceptedAnswerHasAlias = &answerNotUsed{http.StatusUnprocessableEntity, "the endpoint accepted the write, but its YAML answer uses an alias or a %TAG directive; snowplow does not read these"}
)

// answerRefusalStatus is the envelope of an answer that was not used; ok is
// false for any other error.
func answerRefusalStatus(err error) (*response.Status, bool) {
	var e *answerNotUsed
	if !errors.As(err, &e) {
		return nil, false
	}
	return credhttp.FailureStatus(e.code, e), true
}

// refusedAnswer is answerRefusalStatus for the 2xx answer to a method, with the
// error to return beside it.
func refusedAnswer(err error, method string) (*response.Status, bool, error) {
	if _, ok := answerRefusalStatus(err); !ok {
		return nil, false, nil
	}
	if !credhttp.SafeMethod(method) {
		if errors.Is(err, errAnswerHasAlias) {
			err = errAcceptedAnswerHasAlias
		} else {
			err = errAcceptedAnswerTooLarge
		}
	}
	st, _ := answerRefusalStatus(err)
	return st, true, err
}

// answerBound is the bound of one answer (file comment). A test sets it.
var answerBound = func() int64 {
	limit := runtimeLimitFn()
	if limit <= 0 || limit == math.MaxInt64 {
		return cache.ExternalFetchCacheBudget(0)
	}
	reserve := limit / reserveFractionDen * reserveFractionNum
	return max(limit-collectedHeapFn()-reserve, reserve)
}

// collectedHeapFn is the heap the last collection found in use. The heap's size
// of the moment (liveHeapFn) also has what the next collection frees: an answer
// would be refused for garbage. A test sets it.
var collectedHeapFn = func() int64 {
	s := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	metrics.Read(s)
	if s[0].Value.Kind() != metrics.KindUint64 {
		return 0
	}
	return int64(min(s[0].Value.Uint64(), math.MaxInt64))
}

type answerBoundKey struct{}

// withAnswerBound fixes the bound for the fetch made under ctx.
func withAnswerBound(ctx context.Context) context.Context {
	if credhttp.HeldCredential(ctx) {
		return ctx
	}
	return context.WithValue(ctx, answerBoundKey{}, answerBound())
}

// answerBoundFrom is the bound on ctx, or no bound.
func answerBoundFrom(ctx context.Context) int64 {
	if b, ok := ctx.Value(answerBoundKey{}).(int64); ok {
		return b
	}
	return math.MaxInt64
}

// fitsAnswerBound: an answer with the text dat, in JSON, would be used if it arrived now.
func fitsAnswerBound(dat []byte) bool {
	var size textSize
	size.add(dat)
	return size.asJSON() <= answerBound()
}

// boundedAnswer is r until the text read needs more than bound.
func boundedAnswer(r io.Reader, bound int64) io.Reader {
	return &answerReader{r: r, bound: bound}
}

type answerReader struct {
	r     io.Reader
	bound int64
	size  textSize
}

func (a *answerReader) Read(p []byte) (int, error) {
	if a.bound == math.MaxInt64 {
		return a.r.Read(p)
	}
	n, err := a.r.Read(p[:min(len(p), 32<<10)])
	if a.size.add(p[:n]); a.size.asJSON() > a.bound {
		return n, errAnswerTooLarge
	}
	return n, err
}

// textSize adds up what a text needs. A byte is counted when the one behind it
// is known; the last one is not.
type textSize struct {
	text, marks int64
	prev, cur   byte
}

// asJSON is what the text needs while it arrives, and to be decoded as JSON.
func (s *textSize) asJSON() int64 { return s.text + s.marks/2 }

// asYAML is what it needs to be converted from YAML.
func (s *textSize) asYAML() int64 { return s.text + s.marks }

func (s *textSize) add(p []byte) {
	for _, next := range p {
		s.text += textPrice
		if s.cur < ' ' || s.cur >= utf8.RuneSelf {
			s.text += unprintablePrice
		}
		s.marks += markPrice(s.prev, s.cur, next)
		s.prev, s.cur = s.cur, next
	}
}

// markPrice is what c needs beside its place in the text, between prev and next.
// In UTF-16 a neighbour of an ASCII character is a zero byte, which counts as a
// blank.
func markPrice(prev, c, next byte) int64 {
	switch c {
	case '{', '[', '?': // "?" also begins a key in [?a,?b]
		return mapPrice
	case ',':
		return entryPrice
	case '-':
		if isBlank(next) {
			return entryPrice
		}
	case ':':
		if isBlank(next) {
			return mapPrice
		}
		if canPrecede(prev) {
			return besidePrice
		}
	case '&': // an anchor, which is a key in [&a:b]
		if canPrecede(prev) {
			return besidePrice
		}
		return escapePrice
	case '<', '>', '"', '\\', '(', ')', '*': // * begins an alias, which is only parsed; ( and ) are in U+2028 and U+2029 in UTF-16
		return escapePrice
	}
	return 0
}

// isBlank: b is a blank or a line break, or may be part of one.
func isBlank(b byte) bool { return b <= ' ' || b >= utf8.RuneSelf }

// canPrecede: a ":" or an anchor right behind b is not part of a text.
func canPrecede(b byte) bool { return isBlank(b) || strings.IndexByte(`"',[]{}`, b) >= 0 }

// yamlNeed is what dat needs to be converted from YAML. With a byte order mark behind
// the first the library can pass over the first character of a line, whichever it is:
// an anchor may then begin anywhere, and each "&" costs what one does.
func yamlNeed(dat []byte) int64 {
	var size textSize
	size.add(dat)
	need := size.asYAML()
	if markInside(dat) {
		need += (besidePrice - escapePrice) * int64(bytes.Count(dat, []byte("&")))
	}
	if yamlbody.HasBinaryTag(dat) {
		need += binaryPrice * int64(len(dat))
	}
	return need
}

// markInside: dat has a byte order mark that is not its beginning. In UTF-16 every "&"
// has a zero byte beside it and costs the same without one.
func markInside(dat []byte) bool {
	mark := []byte("\ufeff")
	return bytes.Contains(bytes.TrimPrefix(dat, mark), mark)
}

// checkConversion refuses what a caller with bound does not have converted from YAML:
// a body for its size, and one with an alias or a %TAG directive.
func checkConversion(bound int64, contentType string, dat []byte) error {
	if !isYAMLContentType(contentType) && json.Valid(dat) {
		return nil
	}
	if err := checkSize(bound, dat); err != nil {
		return err
	}
	return checkAliases(bound, dat)
}

// checkSize refuses a body whose conversion needs more than bound.
func checkSize(bound int64, dat []byte) error {
	if bound != math.MaxInt64 && yamlNeed(dat) > bound {
		return errAnswerTooLarge
	}
	return nil
}

// checkAliases refuses a body with an alias or a %TAG directive, if there is a bound.
// It decodes no value of it, but may parse it twice.
func checkAliases(bound int64, dat []byte) error {
	if bound != math.MaxInt64 && (yamlbody.HasDirective(dat) || yamlbody.UsesAlias(dat)) {
		return errAnswerHasAlias
	}
	return nil
}
