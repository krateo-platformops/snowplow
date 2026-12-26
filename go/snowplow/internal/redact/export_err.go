package redact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// refusedExport matches the exporters' own words for an answer that is not
// retried, from the START of the text: "failed to send to <url>: 404 Not Found
// (body: ...)", behind the wrappers the SDK puts before it. What follows the
// code is the collector's text and is not read.
var refusedExport = regexp.MustCompile(
	`^(?:(?:traces export|failed to upload metrics|max retry time elapsed|max retry time would elapse|context deadline exceeded|context canceled): )*` +
		`failed to send(?: metrics| logs)? to (\S+): ([1-5][0-9][0-9])\b`)

// partialExport matches the exporters' own words for an export the collector took
// in part: "OTLP partial success: <the collector's text> (3 logs rejected)". The
// number is read at the END, behind that text, so the text cannot supply it.
var partialExport = regexp.MustCompile(
	`(?s)^(?:(?:traces export|failed to upload metrics): )*OTLP partial success: .*\((\d+) (spans|metric data points|logs) rejected\)$`)

// retriedExport is the exporters' text for a 429, 502, 503 or 504. It gives no code.
const retriedExport = "retry-able request failure: "

// ExportErr is the log attribute of an error the OpenTelemetry SDK hands to its
// error handler. The exporters copy the collector's answer into the text of
// their error ("body: ..."), and that answer can quote what was sent, an audit
// record included. So the text is not logged. What is known to be safe is said:
// a failed dial, an ended context, the address and the code of a refusal, or how
// many records were rejected (rejected logs are lost audit records). Anything
// else is a fixed sentence and a digest of the text.
func ExportErr(err error) slog.Attr {
	if err == nil {
		return UpstreamErr(err)
	}
	if a, ok := statusOrDial(err); ok {
		return a
	}
	text := err.Error()
	if m := partialExport.FindStringSubmatch(text); m != nil {
		return OwnSample("the collector rejected " + m[1] + " " + m[2] + ", its " + Withheld(text)).LogAttr()
	}
	switch m := refusedExport.FindStringSubmatch(text); {
	case m != nil:
		code, _ := strconv.Atoi(m[2])
		return OwnSample("the collector at " + URL(m[1]) + " answered " + m[2] + " " + http.StatusText(code)).LogAttr()
	case strings.HasPrefix(text, retriedExport):
		// No words of the exporter's own retry before it: whoever called it tries again
		// (the audit queue).
		return OwnSample("the collector answered 429, 502, 503 or 504").LogAttr()
	case strings.Contains(text, retriedExport):
		return OwnSample("the collector answered 429, 502, 503 or 504, and the time to try again ran out").LogAttr()
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return OwnSample("the export ended: " + contextText(err)).LogAttr()
	}
	return OwnSample("telemetry error, " + Withheld(text)).LogAttr()
}

// LibraryErr is the log attribute of an error that a Kubernetes client library
// logs, or hands to a handler. The library builds some of them from an API
// server's text with %v, which UpstreamErr would print as snowplow's own. So only
// what is known to be safe is said: a Status as its group, a failed dial, an
// ended context, a connection that ended. Anything else is the error's type and a
// digest of its text.
func LibraryErr(err error) slog.Attr {
	if err == nil {
		return UpstreamErr(err)
	}
	if a, ok := statusOrDial(err); ok {
		return a
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return OwnSample(contextText(err)).LogAttr()
	case errors.Is(err, io.ErrUnexpectedEOF):
		return OwnSample(io.ErrUnexpectedEOF.Error()).LogAttr()
	case errors.Is(err, io.EOF):
		return OwnSample(io.EOF.Error()).LogAttr()
	}
	text, _ := errorString(err)
	return OwnSample(fmt.Sprintf("%T, %s", err, Withheld(text))).LogAttr()
}

// Withheld stands on a line for a text that may not be there: the first 12 hex of
// its plain SHA-256, so an operator who has the text can find the line.
func Withheld(text string) string { return "text withheld (digest " + digestOf(text) + ")" }

// statusOrDial is the attribute of an error that wraps a Status or a failed dial.
func statusOrDial(err error) (slog.Attr, bool) {
	var st interface{ Status() metav1.Status }
	if errors.As(err, &st) {
		return UpstreamErr(err), true
	}
	var dial *url.Error
	if errors.As(err, &dial) {
		return UpstreamErr(ErrorURL(dial)), true // it alone: it can stand beside an answer
	}
	return slog.Attr{}, false
}

func contextText(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded.Error()
	}
	return context.Canceled.Error()
}
