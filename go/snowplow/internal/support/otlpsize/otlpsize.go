// Package otlpsize counts how many bytes a log record takes in an OTLP request,
// from its attributes, without building the message. The count is never below the
// size sent: a number is counted at its largest, the rest exactly
// (TestExportSize_TheCountIsNeverBelowWhatIsSent, internal/logging).
package otlpsize

import (
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/encoding/protowire"
)

// recordFixed covers the fields of a LogRecord whose size does not depend on what
// it holds, each at its largest: two times (9 each), the severity number (2), the
// dropped attributes' count (6), the flags (5), the trace id (18) and the span id
// (10).
const recordFixed = 9 + 9 + 2 + 6 + 5 + 18 + 10

// Record is the size of a LogRecord. attrs is the sum of its attributes' sizes
// (Attribute).
func Record(severityText, eventName string, body attribute.Value, attrs int) int {
	return recordFixed + Field(len(severityText)) + Field(len(eventName)) + Field(value(body)) + attrs
}

// Attribute is the size of kv as one entry of a list of attributes: a record's, a
// scope's or a resource's.
func Attribute(kv attribute.KeyValue) int { return Field(keyValue(kv)) }

// Field is the size of a length-delimited field that holds n bytes. The number of
// every field used here is below 16, so its tag is one byte.
func Field(n int) int { return 1 + protowire.SizeBytes(n) }

func keyValue(kv attribute.KeyValue) int {
	return Field(len(kv.Key)) + Field(value(kv.Value))
}

// value is the size of v as an AnyValue, a number at its largest.
func value(v attribute.Value) int {
	const boolBytes, intBytes, floatBytes = 2, 11, 9
	n := 0
	switch v.Type() {
	case attribute.EMPTY:
		return 0
	case attribute.BOOL:
		return boolBytes
	case attribute.INT64:
		return intBytes
	case attribute.FLOAT64:
		return floatBytes
	case attribute.STRING:
		return Field(len(v.AsString()))
	case attribute.BYTESLICE:
		return Field(len(v.AsByteSlice()))
	case attribute.BOOLSLICE:
		n = len(v.AsBoolSlice()) * Field(boolBytes)
	case attribute.INT64SLICE:
		n = len(v.AsInt64Slice()) * Field(intBytes)
	case attribute.FLOAT64SLICE:
		n = len(v.AsFloat64Slice()) * Field(floatBytes)
	case attribute.STRINGSLICE:
		for _, s := range v.AsStringSlice() {
			n += Field(Field(len(s)))
		}
	case attribute.SLICE:
		for _, e := range v.AsSlice() {
			n += Field(value(e))
		}
	case attribute.MAP:
		for _, kv := range v.AsMap() {
			n += Field(keyValue(kv))
		}
	default:
		return Field(len("INVALID")) // what the exporter sends for a kind it does not know
	}
	return Field(n)
}
