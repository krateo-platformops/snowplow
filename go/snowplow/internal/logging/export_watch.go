// export_watch.go — the log lines about a collector that does not take the audit records.
//
// The queue sends a request again until the collector takes it and says nothing about it.
// This says it. It goes when the shared queue writes the same lines itself (audit v0.35.0).
package logging

import (
	"context"
	"log/slog"
	"strings"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/snowplow/internal/redact"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// The two messages do not change without notice: an alert matches them, with the
// attribute signal.
const (
	messageExportFailed = "OTLP export failed"
	messageExportWorks  = "OTLP export works again"
	signalAudit         = "audit"
)

// failedAgainAfter is how old the last line about a failure is when the next failed try
// writes another one. The alert on these lines looks back 2 hours, so a line an hour keeps
// it on for as long as the export fails. The queue tries every 5 seconds: a line for each
// try would be 720 an hour.
const failedAgainAfter = time.Hour

// watchedExporter is the exporter of the queue. Nothing about the sending changes: every
// answer goes back to the queue as it came. Only the queue's one goroutine calls Export,
// and the gap reporter, which reads refusal, runs in the same one.
type watchedExporter struct {
	sdklog.Exporter
	failedSince time.Time // zero while the export works
	saidAt      time.Time // the last line about this failure
	refusal     error     // why the collector last refused records
}

// Export writes a line when the export begins to fail, at a later failed try when the last
// line is an hour old, and when it works again. WARN for the last one too: the level the
// chart ships must show the end of what it showed the beginning of.
//
// A refusal (400, 401, 404) is neither. The queue does not repeat it, it counts the
// records, and one bad record among good ones is refused several times while the others
// arrive. Its cause is on the line about records that were not sent.
func (e *watchedExporter) Export(ctx context.Context, records []sdklog.Record) error {
	err := e.Exporter.Export(ctx, records)
	inPart := err != nil && strings.HasPrefix(err.Error(), "OTLP partial success: ")
	if inPart || krateoaudit.IsFinalRefusal(err) {
		e.refusal = err
	}
	now := time.Now()
	switch {
	case krateoaudit.IsFinalRefusal(err):
	case err == nil, inPart, takenUnread(err):
		if !e.failedSince.IsZero() {
			slog.WarnContext(ctx, messageExportWorks, slog.String("signal", signalAudit),
				slog.Float64("failed_for_seconds", now.Sub(e.failedSince).Seconds()))
			e.failedSince = time.Time{}
		}
	case e.failedSince.IsZero(), now.Sub(e.saidAt) >= failedAgainAfter:
		if e.failedSince.IsZero() {
			e.failedSince = now
		}
		e.saidAt = now
		slog.WarnContext(ctx, messageExportFailed, slog.String("signal", signalAudit),
			slog.Float64("failed_for_seconds", now.Sub(e.failedSince).Seconds()), redact.ExportErr(err))
	}
	return err
}

// takenUnread reports whether the collector took the request and the exporter could not
// read its answer. The queue counts that as sent; the library does not export how it
// decides.
func takenUnread(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "cannot parse invalid wire-format data") || strings.Contains(msg, "response body too large")
}
