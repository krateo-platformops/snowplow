// value_length.go — how long a text value and a record may be.
//
// A record's values are what a request named (its URI, a namespace, an object's
// name) or what a token says. The record says what was asked for; it is not a copy
// of the request.
//
//   - A text value has at most MaxValueBytes bytes: every attribute, a v0.3 key and
//     the key that replaces it alike, each entry of a list, and the body. It keeps its
//     beginning, cut at the start of a character. A value of a format that its
//     beginning is not of (krateo.audit.identity.claim, a JSON array) is left out.
//   - krateo.request.source_ips has at most its last maxSourceIPs entries
//     (request.go, where the header is read).
//   - A record has at most MaxRecordBytes bytes. Above that its largest values are
//     shortened step by step until it fits (fit); a record is never dropped.
//
// This is done to the finished record, between the shared writer and the
// LoggerProvider, so an emit site has nothing to do for it.
//
// Nothing is added to a value that was shortened. The record says so at the end of
// its body, after the at most MaxValueBytes of the body itself:
//
//	upstream answered 404 Not Found (value_length: krateo.request.uri 9014, user.roles 6000)
//
// names each key and what it had: a text its bytes, a list its entries. Schema v1 has
// no key for it, and its keys are a closed set. A later version of the shared writer
// has a limit and a mark of its own for text values; then boundValue can go.
package audit

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/snowplow/internal/support/otlpsize"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
)

const (
	// MaxValueBytes is the most bytes a text value of a record has.
	MaxValueBytes = 4096

	// MaxRecordBytes is the most bytes a record has, encoded as it is sent: one
	// export request (internal/logging) holds 65 of the largest.
	MaxRecordBytes = 120_000

	// minValueBytes is where shortening a text for the record's size ends. All that
	// fit may not shorten, at its largest, and the rest at this length stay well
	// below MaxRecordBytes together, so fit always ends with a record that fits.
	minValueBytes = 256
)

// neverShortened are the keys fit leaves alone, and the v0.3 keys they replace: who
// did it, what was done, to which target, and the outcome.
var neverShortened = map[string]bool{
	krateoaudit.KeyEventName:         true,
	krateoaudit.KeySchemaVersion:     true,
	krateoaudit.KeySessionID:         true,
	krateoaudit.KeyUserName:          true,
	krateoaudit.KeyActorClass:        true,
	krateoaudit.KeyOnBehalfOf:        true,
	krateoaudit.KeyAction:            true,
	krateoaudit.KeyVerb:              true,
	krateoaudit.KeyHTTPMethod:        true,
	krateoaudit.KeyOutcome:           true,
	krateoaudit.KeyDenialReason:      true,
	krateoaudit.KeyIncomplete:        true,
	krateoaudit.KeyNamespace:         true,
	krateoaudit.KeyObjectAPIGroup:    true,
	krateoaudit.KeyObjectAPIVersion:  true,
	krateoaudit.KeyObjectResource:    true,
	krateoaudit.KeyObjectSubresource: true,
	krateoaudit.KeyObjectName:        true,
	krateoaudit.KeyServerAddress:     true,
	krateoaudit.KeyURLPath:           true,
}

// currentKey is the key that replaces k, or k itself.
func currentKey(k attribute.Key) string {
	if spec, ok := krateoaudit.LookupKey(string(k)); ok && spec.ReplacedBy != "" {
		return spec.ReplacedBy
	}
	return string(k)
}

// boundedValues hands each record on within the limits above.
type boundedValues struct {
	log.Logger
}

func (l boundedValues) Emit(ctx context.Context, r log.Record) {
	sent, _ := ctx.Value(sourceIPsSentKey{}).(int)
	if sent == 0 && withinLimits(r) {
		l.Logger.Emit(ctx, r)
		return
	}
	b := bounded{severityText: r.SeverityText(), eventName: r.EventName()}
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		b.attrs, b.had, b.sizes = append(b.attrs, kv), append(b.had, 0), append(b.sizes, 0)
		v, had := boundValue(kv.Value)
		if string(kv.Key) == krateoaudit.KeySourceIPs && sent > 0 {
			had = sent
		}
		b.set(len(b.attrs)-1, v, had)
		return true
	})
	body, had := boundValue(r.Body())
	b.message, b.messageHad = body.AsString(), had
	b.fit()
	// A log.Record's attributes can be added to, not replaced: the same record,
	// written again.
	var out log.Record
	out.SetTimestamp(r.Timestamp())
	out.SetObservedTimestamp(r.ObservedTimestamp())
	out.SetEventName(r.EventName())
	out.SetSeverity(r.Severity())
	out.SetSeverityText(r.SeverityText())
	out.SetErr(r.Err())
	out.SetBody(b.body())
	for i, kv := range b.attrs {
		if b.sizes[i] > 0 {
			out.AddAttributes(kv)
		}
	}
	l.Logger.Emit(ctx, out)
}

// withinLimits says whether r goes on as it is.
func withinLimits(r log.Record) bool {
	if tooLong(r.Body().AsString()) {
		return false
	}
	size, within := 0, true
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		switch kv.Value.Type() {
		case attribute.STRING:
			within = !tooLong(kv.Value.AsString())
		case attribute.STRINGSLICE:
			within = !slices.ContainsFunc(kv.Value.AsStringSlice(), tooLong)
		}
		size += otlpsize.Attribute(kv)
		return within
	})
	return within && otlpsize.Record(r.SeverityText(), r.EventName(), r.Body(), size) <= MaxRecordBytes
}

func tooLong(s string) bool { return len(s) > MaxValueBytes }

// bounded is a record while it is brought within the limits.
type bounded struct {
	severityText, eventName string

	attrs []attribute.KeyValue
	had   []int // what the attribute had before it was shortened (boundValue), else 0
	sizes []int // the attribute's encoded size, 0 when it is left out

	message    string
	messageHad int
}

// set gives attribute i the value v, which had is not 0 for when it is shorter than
// what the attribute has. A text that was of its key's format and no longer is, is
// left out: half a value of a format is none.
func (b *bounded) set(i int, v attribute.Value, had int) {
	if b.had[i] == 0 {
		b.had[i] = had
	}
	key, was := string(b.attrs[i].Key), b.attrs[i].Value
	b.attrs[i].Value = v
	b.sizes[i] = otlpsize.Attribute(b.attrs[i])
	if had > 0 && v.Type() == attribute.STRING &&
		krateoaudit.ValidValue(key, v.AsString()) != nil && krateoaudit.ValidValue(key, was.AsString()) == nil {
		b.sizes[i] = 0
	}
}

// mark names what was shortened, or is "".
func (b *bounded) mark() string {
	var keys []string
	for i, had := range b.had {
		if had > 0 {
			keys = append(keys, fmt.Sprintf("%s %d", b.attrs[i].Key, had))
		}
	}
	if b.messageHad > 0 {
		keys = append(keys, fmt.Sprintf("message %d", b.messageHad))
	}
	if len(keys) == 0 {
		return ""
	}
	return "(value_length: " + strings.Join(keys, ", ") + ")"
}

// body is the record's body, its mark included.
func (b *bounded) body() attribute.Value {
	mark := b.mark()
	if b.message != "" && mark != "" {
		mark = " " + mark
	}
	return attribute.StringValue(b.message + mark)
}

// size is the record's encoded size, its mark included.
func (b *bounded) size() int {
	attrs := 0
	for _, n := range b.sizes {
		attrs += n
	}
	return otlpsize.Record(b.severityText, b.eventName, b.body(), attrs)
}

// fit shortens the record's largest value by a quarter until the record has at most
// MaxRecordBytes. A v0.3 key is shortened together with the key that replaces it, so
// the two stay equal.
func (b *bounded) fit() {
	for b.size() > MaxRecordBytes {
		largest := -1
		for i, kv := range b.attrs {
			if b.sizes[i] > 0 && (largest < 0 || b.sizes[i] > b.sizes[largest]) && canShorten(kv) {
				largest = i
			}
		}
		if largest < 0 {
			return
		}
		key := currentKey(b.attrs[largest].Key)
		for i, kv := range b.attrs {
			if b.sizes[i] > 0 && currentKey(kv.Key) == key {
				v, had := shorten(kv)
				b.set(i, v, had)
			}
		}
	}
}

// canShorten says whether fit may shorten kv: a list down to one entry, a text down
// to minValueBytes.
func canShorten(kv attribute.KeyValue) bool {
	switch kv.Value.Type() {
	case attribute.STRING:
		return len(kv.Value.AsString()) > minValueBytes && !neverShortened[currentKey(kv.Key)]
	case attribute.STRINGSLICE:
		return len(kv.Value.AsStringSlice()) > 1
	}
	return false
}

// shorten is kv's value without a quarter of it, and what it had. A list loses its
// end; the source IPs lose their beginning, because their last entry is the one
// snowplow establishes.
func shorten(kv attribute.KeyValue) (attribute.Value, int) {
	if kv.Value.Type() == attribute.STRING {
		s := kv.Value.AsString()
		return attribute.StringValue(boundText(s, len(s)-len(s)/4)), len(s)
	}
	vs := kv.Value.AsStringSlice()
	drop := max(1, len(vs)/4)
	if string(kv.Key) == krateoaudit.KeySourceIPs {
		return attribute.StringSliceValue(vs[drop:]), len(vs)
	}
	return attribute.StringSliceValue(vs[:len(vs)-drop]), len(vs)
}

// boundValue is v with each string it holds cut to MaxValueBytes, and, when one was
// cut, what v had: the bytes of a text, the entries of a list. Else 0. Strings and
// lists of strings are the schema's only kinds that hold text.
func boundValue(v attribute.Value) (attribute.Value, int) {
	switch v.Type() {
	case attribute.STRING:
		if s := v.AsString(); tooLong(s) {
			return attribute.StringValue(boundText(s, MaxValueBytes)), len(s)
		}
	case attribute.STRINGSLICE:
		vs, cut := v.AsStringSlice(), false // a copy
		for i, s := range vs {
			if tooLong(s) {
				vs[i], cut = boundText(s, MaxValueBytes), true
			}
		}
		if cut {
			return attribute.StringSliceValue(vs), len(vs)
		}
	}
	return v, 0
}

// boundText is the first n bytes of s, less those of a character that does not fit
// whole. s is valid UTF-8 (the shared writer has made it so) and longer than n.
func boundText(s string, n int) string {
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
