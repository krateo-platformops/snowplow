package redact

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"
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
		{"partial success", fmt.Errorf("OTLP partial success: %s failed to send to http://%s: 404 (3 spans rejected)", quoted, quoted), "text withheld (digest "},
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
