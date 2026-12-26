package logging

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	sdklog "go.opentelemetry.io/otel/sdk/log"
	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/proto"
)

// The messages are written out here: an alert matches them.
const (
	lineFailed = "OTLP export failed"
	lineWorks  = "OTLP export works again"
)

// watchLine is a line about the export.
type watchLine struct {
	Level, Msg, Signal string
	FailedFor          float64 `json:"failed_for_seconds"`
	raw                string
}

// of is the lines with the message msg, as they were written.
func (l *lines) of(t *testing.T, msg string) (out []watchLine) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for line := range strings.Lines(l.b.String()) {
		got := watchLine{raw: line}
		if err := json.Unmarshal([]byte(line), &got); err != nil {
			t.Fatalf("SETUP: %v: %s", err, line)
		}
		if got.Msg != msg {
			continue
		}
		if (msg == lineFailed || msg == lineWorks) && (got.Level != "WARN" || got.Signal != "audit") {
			t.Errorf("RED: the line has not the level WARN and the signal audit: %s", line)
		}
		out = append(out, got)
	}
	return out
}

func listenOn(t *testing.T, addr string) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	return ln
}

func collectorAt(t *testing.T, addr string) *collector {
	t.Helper()
	c := unstartedCollector(t)
	_ = c.Listener.Close()
	c.Listener = listenOn(t, addr)
	c.Start()
	return c
}

func (c *collector) got() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return bodies(c.records)
}

// A collector that is away, from the start or later, and comes back: one line when the
// export begins to fail, none for the tries after it, one when it works again. Every record
// arrives, once.
func TestExportWatch_ACollectorThatIsAway(t *testing.T) {
	for name, later := range map[string]bool{"from the start": false, "later": true} {
		t.Run(name, func(t *testing.T) {
			out, counts := logOf(t), metricsOf(t)
			ln := listenOn(t, "127.0.0.1:0")
			addr := ln.Addr().String()
			_ = ln.Close()
			var first *collector
			if later {
				first = collectorAt(t, addr)
			}
			lp, shutdown := pipeline(t, &collector{Server: &httptest.Server{URL: "http://" + addr}})
			if later {
				emitText(lp, "before")
				eventually(t, "the first record arrived", func() bool { return len(first.got()) == 1 })
				first.Close()
				if n := len(out.of(t, lineFailed)) + len(out.of(t, lineWorks)); n != 0 {
					t.Errorf("RED: %d lines about an export that works", n)
				}
			}
			emitText(lp, "one")
			eventually(t, "a line says that the export fails", func() bool { return len(out.of(t, lineFailed)) > 0 })
			emitText(lp, "two")
			time.Sleep(2 * time.Second) // the queue tries again after 0.2, 0.4 and 0.8 seconds
			failed := out.of(t, lineFailed)
			if len(failed) != 1 || len(out.of(t, lineWorks)) != 0 {
				t.Errorf("RED: %d lines about the failure and %d about its end, want one and none", len(failed), len(out.of(t, lineWorks)))
			}
			if !later && !strings.Contains(failed[0].raw, "connection refused") {
				t.Errorf("RED: the line does not say why: %s", failed[0].raw)
			}
			back := collectorAt(t, addr)
			eventually(t, "a line says that the export works again", func() bool { return len(out.of(t, lineWorks)) > 0 })
			if err := shutdown(context.Background()); err != nil {
				t.Errorf("RED: the end: %v", err)
			}
			if got := slices.Sorted(slices.Values(back.got())); !slices.Equal(got, []string{"one", "two"}) {
				t.Errorf("RED: %q arrived, want both records once", got)
			}
			works := out.of(t, lineWorks)
			if len(works) != 1 || len(out.of(t, lineFailed)) != 1 {
				t.Errorf("RED: %d lines about the end of the failure and %d about it, want one each", len(works), len(out.of(t, lineFailed)))
			}
			if works[0].FailedFor < 2 {
				t.Errorf("RED: the line says it failed for %v seconds, and it was more than 2", works[0].FailedFor)
			}
			if n := len(out.of(t, lineNotSent)) + len(out.of(t, lineAtShutdown)); n != 0 || len(counts()) != 0 {
				t.Errorf("RED: %d lines and the metric %v about lost records, and none is lost", n, counts())
			}
		})
	}
}

// answers is an exporter that returns err.
type answers struct{ err error }

func (a *answers) Export(context.Context, []sdklog.Record) error { return a.err }
func (a *answers) Shutdown(context.Context) error                { return nil }
func (a *answers) ForceFlush(context.Context) error              { return nil }

// While it goes on failing there is a line an hour, whatever the number of tries.
func TestExportWatch_TheLineComesAgainAfterAnHour(t *testing.T) {
	out := logOf(t)
	synctest.Test(t, func(t *testing.T) {
		a := &answers{err: &url.Error{Op: "Post", URL: "http://collector:4318/v1/logs", Err: errors.New("connection refused")}}
		w := &watchedExporter{Exporter: a}
		export := func() {
			if err := w.Export(context.Background(), nil); err != a.err {
				t.Errorf("RED: the queue gets %v, and the exporter said %v", err, a.err)
			}
		}
		for range 1801 { // 2.5 hours, a try every 5 seconds
			export()
			time.Sleep(5 * time.Second)
		}
		var after []float64
		for _, l := range out.of(t, lineFailed) {
			after = append(after, l.FailedFor)
		}
		if !slices.Equal(after, []float64{0, 3600, 7200}) {
			t.Errorf("RED: lines after %v seconds, want one at the start and one an hour", after)
		}
		a.err = nil
		export()
		export()
		if works := out.of(t, lineWorks); len(works) != 1 || works[0].FailedFor != 9005 {
			t.Errorf("RED: the lines about its end are %+v, want one, after 9005 seconds", works)
		}
		a.err = errors.New("no route to host")
		export()
		if got := out.of(t, lineFailed); len(got) != 4 || got[3].FailedFor != 0 {
			t.Errorf("RED: %d lines about failures, want a new one at once for a new failure", len(got))
		}
	})
}

// An answer that is not repeated is no failure of the export. When records were refused,
// the line about them has the cause.
func TestExportWatch_AnAnswerIsNoFailure(t *testing.T) {
	for name, c := range map[string]struct {
		answer func(w http.ResponseWriter)
		cause  string // in the line about records that were not sent; "": no such line
	}{
		"a wrong path": {func(w http.ResponseWriter) { http.Error(w, "private text", http.StatusNotFound) }, "answered 404"},
		"refused in part": {func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", "application/x-protobuf")
			raw, _ := proto.Marshal(&collogs.ExportLogsServiceResponse{PartialSuccess: &collogs.ExportLogsPartialSuccess{RejectedLogRecords: 1, ErrorMessage: "private text"}})
			_, _ = w.Write(raw)
		}, "rejected 1 logs"},
		"taken, and the answer cannot be read": {func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write([]byte{0xff})
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			out, counts, col := logOf(t), metricsOf(t), newCollector(t)
			var requests atomic.Int32
			col.answer = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
				requests.Add(1)
				c.answer(w)
				return true
			}
			lp, shutdown := pipeline(t, col)
			emitText(lp, "one")
			if c.cause != "" {
				eventually(t, "a line says that a record was not sent", func() bool { return len(out.of(t, lineNotSent)) > 0 })
			}
			if err := shutdown(context.Background()); err != nil {
				t.Errorf("RED: the end: %v", err)
			}
			if n := len(out.of(t, lineFailed)) + len(out.of(t, lineWorks)); n != 0 {
				t.Errorf("RED: %d lines about the export, and the collector answered", n)
			}
			notSent := out.of(t, lineNotSent)
			if c.cause == "" {
				if len(notSent) != 0 || len(counts()) != 0 || requests.Load() != 1 {
					t.Errorf("RED: %d lines, the metric %v and %d requests for a record that was taken", len(notSent), counts(), requests.Load())
				}
				return
			}
			if !strings.Contains(notSent[0].raw, c.cause) || strings.Contains(notSent[0].raw, "private") {
				t.Errorf("RED: want %q in the line and nothing of the collector's text: %s", c.cause, notSent[0].raw)
			}
		})
	}
}
