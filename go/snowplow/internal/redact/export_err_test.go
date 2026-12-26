package redact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// An exporter's error quotes the collector's answer. None of it is logged; the
// operator still reads what failed.
func TestExportErr_NeverLogsTheCollectorsAnswer(t *testing.T) {
	const quoted = "person-a@corp.example"
	body := fmt.Errorf("body: cannot store %s to http://%s: 200 OK", quoted, quoted)
	refused := func(code string) error {
		return fmt.Errorf("failed to send to %s: %s (%w)", "http://collector:4318/v1/traces", code, body)
	}
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"refused", refused("404 Not Found"), "the collector at http://collector:4318/v1/traces answered 404 Not Found"},
		{"refused, own reason phrase", refused("400 " + quoted), "answered 400 Bad Request"},
		{"refused, wrapped", fmt.Errorf("traces export: %w", refused("413 Too Large")), "answered 413 "},
		{"refused metrics", fmt.Errorf("failed to upload metrics: %w",
			fmt.Errorf("failed to send metrics to http://collector:4318/v1/metrics: 401 Unauthorized (%w)", body)), "answered 401 Unauthorized"},
		{"retried", fmt.Errorf("max retry time elapsed: %w", fmt.Errorf("retry-able request failure: %w", body)), "429, 502, 503 or 504"},
		{"retried until the deadline", fmt.Errorf("%w: %w", context.DeadlineExceeded, fmt.Errorf("retry-able request failure: %w", body)), "429, 502, 503 or 504"},
		{"partial success", fmt.Errorf("OTLP partial success: %s failed to send to http://%s: 404 (3 spans rejected)", quoted, quoted), "the collector rejected 3 spans, its text withheld (digest "},
		{"partial success, records lost", fmt.Errorf("OTLP partial success: %s\n(9 spans rejected) (12 logs rejected)", quoted), "rejected 12 logs, "},
		{"partial success, metrics", fmt.Errorf("failed to upload metrics: %w", fmt.Errorf("OTLP partial success: %s (4 metric data points rejected)", quoted)), "rejected 4 metric data points, "},
		{"the words of a partial success inside an answer", fmt.Errorf("body: %s (3 logs rejected)", quoted), "telemetry error, text withheld (digest "},
		{"unknown", body, "text withheld (digest "},
		{"dial beside an answer", errors.Join(body, &url.Error{Op: "Post", URL: "http://u:pw@collector:4318/v1/traces", Err: errors.New("connection refused")}), "connection refused"},
		{"deadline", fmt.Errorf("traces export: %w", context.DeadlineExceeded), "context deadline exceeded"},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := ExportErr(c.err)
			got := a.Value.String()
			if a.Key != ErrKey || !strings.Contains(got, c.want) {
				t.Errorf("RED: %s=%q, want it to contain %q", a.Key, got, c.want)
			}
			for _, s := range []string{quoted, "corp.example", "cannot store", "u:pw"} {
				if strings.Contains(got, s) {
					t.Errorf("RED: the line carries %q: %q", s, got)
				}
			}
		})
	}
}

// The exporter that repeats a request itself says when it gives up. The one of the audit
// queue does not repeat it: the queue does, so nothing ran out.
func TestExportErr_SaysThatTheTimeRanOutOnlyWhenItDid(t *testing.T) {
	busy := errors.New("retry-able request failure: body: busy")
	for err, want := range map[error]string{
		busy: "the collector answered 429, 502, 503 or 504",
		fmt.Errorf("traces export: max retry time elapsed: %w", busy): "the collector answered 429, 502, 503 or 504, and the time to try again ran out",
	} {
		if got := ExportErr(err).Value.String(); got != want {
			t.Errorf("RED: %q, want %q", got, want)
		}
	}
}

// A client library copies an API server's text into its own error with %v. What
// is left on the line: a Status as its group, a failed dial, an ended context or
// connection, and of anything else the type and a digest.
func TestLibraryErr_NeverLogsATextItCannotPlace(t *testing.T) {
	const quoted = "person-a@corp.example"
	status := apierrors.NewBadRequest("cannot store " + quoted)
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"a Status, wrapped", fmt.Errorf("failed to list *v1.Pod: %w", status), "status=400"},
		{"a Status, its text copied", fmt.Errorf("couldn't get resource list for x/v1: %v", status), ", text withheld (digest "},
		{"unknown", errors.New("cannot store " + quoted), ", text withheld (digest "},
		{"dial", fmt.Errorf("list: %w", &url.Error{Op: "Get", URL: "https://10.0.0.1/api", Err: errors.New("connection refused")}), "connection refused"},
		{"deadline", fmt.Errorf("%s: %w", quoted, context.DeadlineExceeded), "context deadline exceeded"},
		{"connection ended", fmt.Errorf("%s: %w", quoted, io.ErrUnexpectedEOF), "unexpected EOF"},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := LibraryErr(c.err)
			got := a.Value.String()
			if a.Key != ErrKey || !strings.Contains(got, c.want) {
				t.Errorf("RED: %s=%q, want it to contain %q", a.Key, got, c.want)
			}
			if strings.Contains(got, "corp.example") || strings.Contains(got, "cannot store") {
				t.Errorf("RED: the line carries the quoted text: %q", got)
			}
		})
	}
}
