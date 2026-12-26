// queue.go — the queue between the audit records and the collector.
//
// The queue is the shared one (audit.Queue): it takes a record without waiting,
// sends in requests a collector takes, repeats what the collector did not get to see,
// and counts what could not be sent, by reason (audit.MetricQueueNotSent).
package logging

import (
	"context"
	"log/slog"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/snowplow/internal/redact"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// messageNotSent is the message of the line about records that were not sent. It does
// not change without notice: a program that watches the log can match it.
const messageNotSent = "audit records were not sent"

// queueOptionsForTest are added to the options of every queue Setup makes.
var queueOptionsForTest []krateoaudit.QueueOption

// SetQueueOptionsForTest lets a test make the queue small or its times short, for every
// later Setup. The returned function puts back what was there.
func SetQueueOptionsForTest(opts ...krateoaudit.QueueOption) (restore func()) {
	before := queueOptionsForTest
	queueOptionsForTest = opts
	return func() { queueOptionsForTest = before }
}

// newProvider makes the provider that sends to exp through a queue, and the reporter
// that puts what the queue could not send into the same queue as a record.
//
// WithQueueWait(0): a person's request never waits for room in the queue. A record that
// does not fit is counted at once.
func newProvider(exp sdklog.Exporter, opts ...sdklog.LoggerProviderOption) *sdklog.LoggerProvider {
	watched := &watchedExporter{Exporter: exp}
	gaps := &gapReporter{said: map[string]int64{}, exporter: watched}
	gaps.queue = krateoaudit.NewQueue(watched, append([]krateoaudit.QueueOption{
		krateoaudit.WithQueueWriter(audit.Writer),
		krateoaudit.WithQueueWait(0),
		krateoaudit.WithQueueGapReporter(gaps.report),
	}, queueOptionsForTest...)...)
	lp := sdklog.NewLoggerProvider(append(opts, sdklog.WithProcessor(gaps.queue))...)
	gaps.records = audit.New(lp.Logger(audit.Scope))
	return lp
}

// gapReporter says what the queue could not send: in a record of its own, and in the log.
// The queue calls report from its one goroutine, and not before a record was not sent, so
// after newProvider returned.
type gapReporter struct {
	queue    *krateoaudit.Queue
	exporter *watchedExporter
	records  *audit.Emitter
	said     map[string]int64 // by reason: how many the log has named
}

// report writes the record of gap. ctx is the queue's: with it the record has a place also
// when the queue is full, and its numbers come back when it is not sent itself. A later
// report then has the same numbers again, so the line counts only what is new since the
// last one of that reason. For records the collector refused it has the cause of the last
// refusal, which can be about other records than these: a report comes up to a minute after
// the loss, and the queue does not say which refusal it is about.
func (g *gapReporter) report(ctx context.Context, gap krateoaudit.Gap) {
	all := g.queue.NotSentBy(gap.Reason)
	if more := all - g.said[gap.Reason]; more > 0 {
		g.said[gap.Reason] = all
		attrs := []slog.Attr{slog.Int64("count", more), slog.String("reason", gap.Reason),
			slog.String("metric", krateoaudit.MetricQueueNotSent)}
		if cause := g.exporter.refusal; cause != nil && (gap.Reason == krateoaudit.GapRefused || gap.Reason == krateoaudit.GapTooLarge) {
			attrs = append(attrs, redact.ExportErr(cause))
		}
		slog.LogAttrs(ctx, slog.LevelWarn, messageNotSent, attrs...)
	}
	g.records.Emit(ctx, krateoaudit.GapEvent(gap))
}
