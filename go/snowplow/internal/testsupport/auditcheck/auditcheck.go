// Package auditcheck judges an audit record as today's shared schema does. Test
// support only.
package auditcheck

import (
	krateoaudit "github.com/krateo-platformops/audit"
	"go.opentelemetry.io/otel/attribute"
)

// Violations are what is wrong with a record of snowplow's: every violation of
// the strict check but a key that is missing AND marked, which the caller
// compares itself. A key that is missing with no marker is one.
func Violations(attrs []attribute.KeyValue) []string {
	var out []string
	for _, v := range krateoaudit.CheckStrict(krateoaudit.WriterRequest, attrs) {
		if v.Reason != krateoaudit.ReasonIncomplete {
			out = append(out, v.String())
		}
	}
	return out
}
