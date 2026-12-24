package redact

import (
	"context"
	"errors"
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

// retriedExport is the exporters' text for a 429, 502, 503 or 504. It gives no code.
const retriedExport = "retry-able request failure: "

// ExportErr is the log attribute of an error the OpenTelemetry SDK hands to its
// error handler. The exporters copy the collector's answer into the text of
// their error ("body: ..."), and that answer can quote what was sent, an audit
// record included. So the text is not logged. What is known to be safe is said:
// a failed dial, an ended context, or the address and the code of a refusal.
// Anything else is a fixed sentence and a digest of the text.
func ExportErr(err error) slog.Attr {
	if err == nil {
		return UpstreamErr(err)
	}
	var st interface{ Status() metav1.Status }
	if errors.As(err, &st) {
		return UpstreamErr(err)
	}
	var dial *url.Error
	if errors.As(err, &dial) {
		return UpstreamErr(ErrorURL(dial)) // it alone: it can stand beside an answer
	}
	text := err.Error()
	switch m := refusedExport.FindStringSubmatch(text); {
	case m != nil:
		code, _ := strconv.Atoi(m[2])
		return OwnSample("the collector at " + URL(m[1]) + " answered " + m[2] + " " + http.StatusText(code)).LogAttr()
	case strings.Contains(text, retriedExport):
		return OwnSample("the collector answered 429, 502, 503 or 504, and the time to try again ran out").LogAttr()
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return OwnSample("the export ended: " + contextText(err)).LogAttr()
	}
	return OwnSample("telemetry error, text withheld (digest " + digestOf(text) + ")").LogAttr()
}

func contextText(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded.Error()
	}
	return context.Canceled.Error()
}
