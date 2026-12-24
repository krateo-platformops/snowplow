// request_size.go — an export request stays below the collector's limit.
//
// A collector takes an OTLP request up to a size (max_request_body_size, 8 MiB in
// Krateo's collectors, applied after decompression) and refuses a larger one as a
// whole. How large a batch is depends on what its records hold, so counting records
// does not bound it.
package logging

import (
	"context"
	"errors"
	"time"

	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/support/otlpsize"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// maxRequestBytes is the most bytes of records one export request holds, counted
// before any compression, as the collector counts them: 7.5 MiB, half a MiB below
// its limit. requestBytes is never below the size sent, so the half MiB is not for
// an error of the count; it is for a field that a later exporter adds to each
// record (1 KiB each in a full batch of 512). A usual full batch, 512 records of a
// few KiB, is far below it and is sent as one request.
const maxRequestBytes = 7<<20 + 512<<10

// sizedExporter hands a batch to Exporter in parts of at most max bytes, in order,
// each record once. A record that is larger by itself is a part of its own, so
// whatever becomes of it concerns no other record. Shutdown and ForceFlush are the
// Exporter's: nothing is held back here.
type sizedExporter struct {
	sdklog.Exporter
	max int
}

// Export sends every part, whatever becomes of another one, and returns the errors of
// all. Each part has the time ctx gives the batch, so one that is not answered takes
// none from the next. A ctx that is canceled ends them all.
func (e sizedExporter) Export(ctx context.Context, records []sdklog.Record) error {
	send := func(part []sdklog.Record) error { return e.Exporter.Export(ctx, part) }
	if deadline, ok := ctx.Deadline(); ok {
		each := time.Until(deadline)
		send = func(part []sdklog.Record) error {
			own, cancel := context.WithTimeout(pagebudget.Detach(ctx), each)
			defer cancel()
			defer context.AfterFunc(ctx, func() {
				if errors.Is(ctx.Err(), context.Canceled) {
					cancel()
				}
			})()
			return e.Exporter.Export(own, part)
		}
	}
	var errs []error
	start, size := 0, 0
	for i := range records {
		n := requestBytes(&records[i])
		if i > start && size+n > e.max {
			errs = append(errs, send(records[start:i]))
			start, size = i, 0
		}
		size += n
	}
	if start < len(records) {
		errs = append(errs, send(records[start:]))
	}
	return errors.Join(errs...)
}

// requestBytes is the size of the OTLP request that holds r alone, its resource and
// scope included, or a few bytes more: it is never less. The sizes of a batch's
// records add up to at least the size of the batch, which names a resource and a
// scope once. The nesting is ExportLogsServiceRequest's.
func requestBytes(r *sdklog.Record) int {
	attrs := 0
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		attrs += otlpsize.Attribute(kv)
		return true
	})
	record := otlpsize.Record(r.SeverityText(), r.EventName(), r.Body(), attrs)

	s := r.InstrumentationScope()
	scope := otlpsize.Field(len(s.Name)) + otlpsize.Field(len(s.Version)) + iterBytes(s.Attributes.Iter())
	scopeLogs := otlpsize.Field(scope) + otlpsize.Field(record) + otlpsize.Field(len(s.SchemaURL))

	res := r.Resource()
	resourceLogs := otlpsize.Field(iterBytes(res.Iter())) + otlpsize.Field(scopeLogs) + otlpsize.Field(len(res.SchemaURL()))
	return otlpsize.Field(resourceLogs)
}

func iterBytes(it attribute.Iterator) int {
	n := 0
	for it.Next() {
		n += otlpsize.Attribute(it.Attribute())
	}
	return n
}
