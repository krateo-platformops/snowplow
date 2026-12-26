package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

// The names are written out here: they are what others read, alert on and store.
const (
	metricNotSent   = "krateo.audit.queue.not_sent"
	lineNotSent     = "audit records were not sent"
	lineAtShutdown  = "audit queue: records could not be sent before shutdown"
	actionGap       = "audit.gap"
	keyGapCount     = "krateo.audit.gap.count"
	keyGapReason    = "krateo.audit.gap.reason"
	keyGapFirstNano = "krateo.audit.gap.first_unix_nano"
	keyGapLastNano  = "krateo.audit.gap.last_unix_nano"
)

// metricsOf installs a MeterProvider, as main does before Setup. The returned function is
// what the metric of the queue says, by reason. It must have the attribute reason and no
// other.
func metricsOf(t *testing.T) func() map[string]int64 {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	before := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(before) })
	return func() map[string]int64 {
		t.Helper()
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatal(err)
		}
		got := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name != metricNotSent {
					continue
				}
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					reason, ok := dp.Attributes.Value("reason")
					if !ok || dp.Attributes.Len() != 1 {
						t.Errorf("RED: %s has the attributes %v, want reason alone", metricNotSent, dp.Attributes.ToSlice())
					}
					got[reason.AsString()] += dp.Value
				}
			}
		}
		return got
	}
}

// lines is the program's log as JSON, one object a line.
type lines struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lines) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func logOf(t *testing.T) *lines {
	t.Helper()
	l, before := &lines{}, slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(l, &slog.HandlerOptions{Level: slog.LevelWarn})))
	t.Cleanup(func() { slog.SetDefault(before) })
	return l
}

// said is, by reason, what the lines with the message msg say together, and how many
// lines there are.
func (l *lines) said(t *testing.T, msg string) (counts map[string]int64, n int) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	counts = map[string]int64{}
	for line := range strings.Lines(l.b.String()) {
		var got struct {
			Level, Msg, Reason, Metric string
			Count                      int64
		}
		if err := json.Unmarshal([]byte(line), &got); err != nil {
			t.Fatalf("SETUP: %v: %s", err, line)
		}
		if got.Msg != msg {
			continue
		}
		if got.Level != "WARN" || got.Reason == "" || got.Metric != metricNotSent || got.Count < 1 {
			t.Errorf("RED: the line has not its level, count, reason and metric: %s", line)
		}
		counts[got.Reason] += got.Count
		n++
	}
	return counts, n
}

func bodies(records []*logspb.LogRecord) []string {
	var out []string
	for _, r := range records {
		out = append(out, r.GetBody().GetStringValue())
	}
	return out
}

func recordsIn(t *testing.T, raw []byte) []*logspb.LogRecord {
	t.Helper()
	var req collogs.ExportLogsServiceRequest
	if err := proto.Unmarshal(raw, &req); err != nil {
		t.Errorf("SETUP: %v", err)
	}
	var out []*logspb.LogRecord
	for _, rl := range req.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			out = append(out, sl.GetLogRecords()...)
		}
	}
	return out
}

// split is the records that are no gap, and the gaps, which must be whole.
func split(t *testing.T, records []*logspb.LogRecord) (others, gaps []*logspb.LogRecord) {
	t.Helper()
	for _, r := range records {
		if attr(r, "krateo.action") != actionGap {
			others = append(others, r)
			continue
		}
		gaps = append(gaps, r)
		first, last := number(r, keyGapFirstNano), number(r, keyGapLastNano)
		if number(r, keyGapCount) < 1 || attr(r, keyGapReason) == "" || first < 1 || last < first {
			t.Errorf("RED: the record of a gap does not say how many, why and when: %v", r)
		}
		if m := attr(r, krateoaudit.KeyIncomplete); m != "" {
			t.Errorf("RED: the record of a gap is marked %q", m)
		}
	}
	return others, gaps
}

func gapCounts(gaps []*logspb.LogRecord) map[string]int64 {
	out := map[string]int64{}
	for _, r := range gaps {
		out[attr(r, keyGapReason)] += number(r, keyGapCount)
	}
	return out
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("RED: within 30 seconds: %s", what)
		}
	}
}

func emitText(lp *sdklog.LoggerProvider, body string) {
	var r log.Record
	r.SetBody(attribute.StringValue(body))
	r.SetTimestamp(time.Now())
	lp.Logger("test").Emit(context.Background(), r)
}

// What the collector refuses is counted, exactly: when it refuses a request, by a code or
// for one of its records, and when it takes a request and says that it refused some
// records of it. The metric, the log and the record of the gap have the same number.
func TestQueue_TheCountIsWhatWasRefused(t *testing.T) {
	for name, c := range map[string]struct {
		answer func(w http.ResponseWriter, records []string) bool
		want   int64
		arrive int // records that are no gap
	}{
		"records it refuses the request for": {func(w http.ResponseWriter, records []string) bool {
			if !slices.ContainsFunc(records, func(s string) bool { return strings.HasPrefix(s, "bad") }) {
				return false
			}
			http.Error(w, "not taken", http.StatusBadRequest)
			return true
		}, 7, 34},
		"a request it takes in part": {func(w http.ResponseWriter, records []string) bool {
			if !slices.Contains(records, "good-02") {
				return false
			}
			w.Header().Set("Content-Type", "application/x-protobuf")
			out, _ := proto.Marshal(&collogs.ExportLogsServiceResponse{PartialSuccess: &collogs.ExportLogsPartialSuccess{RejectedLogRecords: 3, ErrorMessage: "three"}})
			_, _ = w.Write(out)
			return true
		}, 3, 1},
	} {
		t.Run(name, func(t *testing.T) {
			out, counts, col := logOf(t), metricsOf(t), newCollector(t)
			var mu sync.Mutex
			refused := map[string]int{} // the records refused for good, alone in their request
			col.answer = func(w http.ResponseWriter, _ *http.Request, raw []byte) bool {
				in := bodies(recordsIn(t, raw))
				if !c.answer(w, in) {
					return false
				}
				if len(in) == 1 {
					mu.Lock()
					refused[in[0]]++
					mu.Unlock()
				}
				return true
			}
			lp, shutdown := pipeline(t, col)
			release := holdFirst(t, col, lp)
			for i := range 40 {
				kind := "good"
				if i%6 == 1 {
					kind = "bad"
				}
				emitText(lp, kind+"-"+string(rune('0'+i/10))+string(rune('0'+i%10)))
			}
			release()
			var others, gaps []*logspb.LogRecord
			eventually(t, "the collector has the record of the gap", func() bool {
				col.mu.Lock()
				defer col.mu.Unlock()
				others, gaps = split(t, col.records)
				return len(gaps) > 0
			})
			if err := shutdown(context.Background()); err != nil {
				t.Errorf("RED: the end: %v", err)
			}
			want := map[string]int64{"refused": c.want}
			if got := bodies(others); len(got) != c.arrive || len(slices.Compact(slices.Sorted(slices.Values(got)))) != c.arrive {
				t.Errorf("RED: %d records arrived, %q; want %d, each once", len(got), got, c.arrive)
			}
			if name == "records it refuses the request for" && int64(len(refused)) != c.want {
				t.Errorf("RED: %d records were refused alone: %v, want %d", len(refused), refused, c.want)
			}
			if got := counts(); !maps.Equal(got, want) {
				t.Errorf("RED: the metric says %v, want %v", got, want)
			}
			if got := gapCounts(gaps); !maps.Equal(got, want) {
				t.Errorf("RED: the records of the gap say %v, want %v", got, want)
			}
			if got, _ := out.said(t, lineNotSent); !maps.Equal(got, want) {
				t.Errorf("RED: the log says %v, want %v", got, want)
			}
			if got, n := out.said(t, lineAtShutdown); n != 0 {
				t.Errorf("RED: %d lines at the end about %v, which a record has reported", n, got)
			}
		})
	}
}

// A collector that refuses the record of the gap too gets it again, with the same numbers
// and what came since. The log names each record that was not sent once, however often
// that is, and the record of the gap is not counted.
func TestQueue_ARefusedReportIsNotCountedAgain(t *testing.T) {
	out, counts, col := logOf(t), metricsOf(t), newCollector(t)
	var mu sync.Mutex
	var reports []int64 // the number in each record of a gap
	col.answer = func(w http.ResponseWriter, _ *http.Request, raw []byte) bool {
		_, gaps := split(t, recordsIn(t, raw))
		mu.Lock()
		defer mu.Unlock()
		for _, g := range gaps {
			reports = append(reports, number(g, keyGapCount))
		}
		http.Error(w, "nothing is taken", http.StatusForbidden)
		return true
	}
	t.Cleanup(SetQueueOptionsForTest(krateoaudit.WithQueueGapInterval(10 * time.Millisecond)))
	lp, shutdown := pipeline(t, col)
	reported := func(n int64, times int) func() bool {
		return func() bool {
			mu.Lock()
			defer mu.Unlock()
			seen := 0
			for _, r := range reports {
				if r == n {
					seen++
				}
			}
			return seen >= times
		}
	}
	for range 5 {
		emitText(lp, "one of five")
	}
	eventually(t, "the 5 records are reported 3 times", reported(5, 3))
	if got, _ := out.said(t, lineNotSent); !maps.Equal(got, map[string]int64{"refused": 5}) {
		t.Errorf("RED: the log says %v after several reports of the same 5", got)
	}
	for range 2 {
		emitText(lp, "one of two")
	}
	eventually(t, "all 7 are reported", reported(7, 1))
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: the end: %v", err)
	}
	want := map[string]int64{"refused": 7}
	if got, _ := out.said(t, lineNotSent); !maps.Equal(got, want) {
		t.Errorf("RED: the log says %v, want %v", got, want)
	}
	if got := counts(); !maps.Equal(got, want) {
		t.Errorf("RED: the metric says %v, want %v: the records, not the reports", got, want)
	}
	if got, n := out.said(t, lineAtShutdown); n != 1 || !maps.Equal(got, want) {
		t.Errorf("RED: %d lines at the end, about %v; want one about %v, which no record could report", n, got, want)
	}
}

// Whoever emits a record never waits: with a full queue the record is counted, at once.
func TestQueue_AFullQueueHoldsNobody(t *testing.T) {
	out, counts, col := logOf(t), metricsOf(t), newCollector(t)
	t.Cleanup(SetQueueOptionsForTest(krateoaudit.WithQueueLimits(krateoaudit.QueueDefaultBytes, 4)))
	lp, shutdown := pipeline(t, col)
	release := holdFirst(t, col, lp) // it counts as waiting until it is answered
	var longest time.Duration
	for range 10 {
		start := time.Now()
		emitText(lp, "next")
		longest = max(longest, time.Since(start))
	}
	if longest > time.Second {
		t.Errorf("RED: one waited %v for room in the queue", longest)
	}
	release()
	var others, gaps []*logspb.LogRecord
	eventually(t, "the collector has the record of the gap", func() bool {
		col.mu.Lock()
		defer col.mu.Unlock()
		others, gaps = split(t, col.records)
		return len(gaps) > 0
	})
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: the end: %v", err)
	}
	want := map[string]int64{"queue_full": 7}
	if got := bodies(others); !slices.Equal(got, []string{"first", "next", "next", "next"}) {
		t.Errorf("RED: %q arrived, want the four there was room for", got)
	}
	said, _ := out.said(t, lineNotSent)
	if metric, gap := counts(), gapCounts(gaps); !maps.Equal(metric, want) || !maps.Equal(gap, want) || !maps.Equal(said, want) {
		t.Errorf("RED: the metric says %v, the record of the gap %v, the log %v; want %v", metric, gap, said, want)
	}
}

// Only the queue repeats a request. The exporter's own repeats start after 5 seconds, and
// two loops, one in the other, would keep everything that waits from a collector that is
// back.
func TestQueue_OnlyTheQueueRepeats(t *testing.T) {
	counts, col := metricsOf(t), newCollector(t)
	var mu sync.Mutex
	busy := 2
	col.answer = func(w http.ResponseWriter, _ *http.Request, _ []byte) bool {
		mu.Lock()
		defer mu.Unlock()
		if busy == 0 {
			return false
		}
		busy--
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
	lp, shutdown := pipeline(t, col)
	start := time.Now()
	emitText(lp, "one")
	eventually(t, "the record arrived", func() bool {
		col.mu.Lock()
		defer col.mu.Unlock()
		return len(col.records) > 0
	})
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("RED: the record arrived after %v, want the queue's pauses of 0.2 and 0.4 seconds", took)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: the end: %v", err)
	}
	if got := bodies(col.records); !slices.Equal(got, []string{"one"}) || len(counts()) != 0 {
		t.Errorf("RED: %q arrived and %v were counted, want the record once and nothing counted", got, counts())
	}
}
