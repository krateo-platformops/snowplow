package logging

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	krateoaudit "github.com/krateo-platformops/audit"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"
	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

const collectorLimit = 8 << 20

// collector is an OTLP/HTTP endpoint that refuses a request above collectorLimit
// as a whole, as Krateo's collectors do: 400, counted after decompression.
type collector struct {
	*httptest.Server
	mu      sync.Mutex
	records []*logspb.LogRecord
	counts  []int // the records of each request it took
	bytes   []int // the size of each request it was sent
	refused int
	// answer, when set, may answer a request itself; false leaves it to the collector.
	answer func(w http.ResponseWriter, r *http.Request, raw []byte) bool
}

func newCollector(t *testing.T) *collector {
	t.Helper()
	c := &collector{}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			in = gz
		}
		raw, err := io.ReadAll(in)
		if c.answer != nil && c.answer(w, r, raw) {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.bytes = append(c.bytes, len(raw))
		if len(raw) > collectorLimit {
			c.refused++
			http.Error(w, "http: request body too large", http.StatusBadRequest)
			return
		}
		var req collogs.ExportLogsServiceRequest
		if err == nil {
			err = proto.Unmarshal(raw, &req)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		n := len(c.records)
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				c.records = append(c.records, sl.GetLogRecords()...)
			}
		}
		c.counts = append(c.counts, len(c.records)-n)
		w.Header().Set("Content-Type", "application/x-protobuf")
		out, _ := proto.Marshal(&collogs.ExportLogsServiceResponse{})
		_, _ = w.Write(out)
	}))
	t.Cleanup(c.Close)
	return c
}

// pipeline is what main builds: Setup's provider, sending to c. Nothing is sent
// before a batch is full or the pipeline is shut down, so what is in a batch does
// not depend on the time.
func pipeline(t *testing.T, c *collector) (*sdklog.LoggerProvider, ShutdownFunc) {
	t.Helper()
	t.Setenv(EnvLogsEnabled, "true")
	t.Setenv(EnvOTLPEndpoint, c.URL)
	t.Setenv("OTEL_BLRP_SCHEDULE_DELAY", "3600000")
	lp, shutdown, err := Setup(context.Background(), "")
	if err != nil || lp == nil {
		t.Fatalf("Setup: provider %v, error %v", lp, err)
	}
	return lp, shutdown
}

// auditedServer is an HTTP server as main's, with Go's limit for the request line
// and headers, that makes one audit record of each request.
func auditedServer(t *testing.T, lp *sdklog.LoggerProvider) *httptest.Server {
	t.Helper()
	e := audit.New(lp.Logger(audit.Scope))
	srv := httptest.NewServer(audit.Middleware()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx := xcontext.BuildContext(r.Context(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: "alice", Groups: []string{"devs"}, Principal: jwtutil.PrincipalHuman}))
		e.Emit(ctx, audit.Event{Action: "call", HTTPMethod: http.MethodPost, Verb: "create", Version: "v1", Resource: "configmaps",
			ObjectName: r.URL.Query().Get("name"), Outcome: audit.OutcomeSuccess, StatusCode: http.StatusCreated, Message: "done"})
	})))
	t.Cleanup(srv.Close)
	return srv
}

func post(t *testing.T, srv *httptest.Server, uri string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+uri, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("the server answered %d to a request of %d bytes, so it made no record", resp.StatusCode, len(uri))
	}
}

func attr(r *logspb.LogRecord, key string) string {
	for _, kv := range r.GetAttributes() {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

func names(records []*logspb.LogRecord) []string {
	var out []string
	for _, r := range records {
		out = append(out, attr(r, "krateo.audit.object_ref.name"))
	}
	return out
}

// uriOf is a write's URI of n bytes that names the object name.
func uriOf(name string, n int) string {
	u := "/call?name=" + name + "&note="
	return u + strings.Repeat("x", max(0, n-len(u)))
}

// 60 ordinary writes and ten with a long URL: nine as long as a client inside the
// cluster can send, one as long as the gateway lets through; and a name of
// characters of four bytes. All arrive once, in order; the long values are cut and
// the record says so.
func TestExportSize_WritesWithLongURLs(t *testing.T) {
	const inCluster, throughGateway = 1_000_000, 65_500
	c := newCollector(t)
	lp, shutdown := pipeline(t, c)
	srv := auditedServer(t, lp)

	uris := map[string]string{} // object name: what was sent
	var sent []string
	send := func(name, uri string) {
		uris[name] = uri
		sent = append(sent, name)
		post(t, srv, uri)
	}
	for i := range 60 {
		if i%6 == 0 {
			n := inCluster
			if i == 0 {
				n = throughGateway
			}
			name := fmt.Sprintf("long-%02d", i)
			send(name, uriOf(name, n))
		}
		name := fmt.Sprintf("small-%02d", i)
		send(name, uriOf(name, 0))
	}
	emoji := "a" + strings.Repeat("😀", 1500) // 6001 bytes, 18 kB in the URL
	post(t, srv, "/call?name=a"+strings.Repeat("%F0%9F%98%80", 1500))
	sent = append(sent, emoji[:4093])
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: an export failed: %v", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if got := names(c.records); !slices.Equal(got, sent) {
		t.Fatalf("RED: %d records arrived, want the %d sent, once and in order (requests of %v bytes, %d refused)", len(got), len(sent), c.bytes, c.refused)
	}
	if len(c.counts) != 1 {
		t.Errorf("RED: %d requests, want one: together the records are far below the limit", len(c.counts))
	}
	for i, r := range c.records {
		uri, body := attr(r, "krateo.request.uri"), r.GetBody().GetStringValue()
		for _, kv := range r.GetAttributes() {
			if s := kv.GetValue().GetStringValue(); len(s) > 4096 || !utf8.ValidString(s) {
				t.Errorf("RED: %s of record %d has %d bytes, valid UTF-8: %t", kv.GetKey(), i, len(s), utf8.ValidString(s))
			}
		}
		want, known := uris[sent[i]]
		switch {
		case !known: // the name of four-byte characters
			if !strings.Contains(body, "krateo.audit.object_ref.name 6001") {
				t.Errorf("RED: the record with the long name does not say so: %q", body)
			}
		case len(want) > 4096:
			if uri != want[:4096] || body != fmt.Sprintf("done (value_length: krateo.request.uri %d)", len(want)) {
				t.Errorf("RED: %s: the record has %d bytes of the URI and the body %q, want the first 4096 and the length %d", sent[i], len(uri), body[:min(len(body), 200)], len(want))
			}
		case uri != want || body != "done":
			t.Errorf("RED: %s: the record of an ordinary write changed: %q, %q", sent[i], uri, body)
		}
	}
}

// A write with every value too long at once, and one whose caller is in 100,000
// groups: each record arrives with at most 120,000 bytes as sent, and says what was
// shortened. Who, what, the target and the outcome are as in any record.
func TestExportSize_ARecordWithEveryValueTooLong(t *testing.T) {
	c := newCollector(t)
	lp, shutdown := pipeline(t, c)
	e := audit.New(lp.Logger(audit.Scope))
	long := "a" + strings.Repeat("😀", 2000)
	kept := long[:4093]

	ev := audit.Event{Outcome: audit.OutcomeSuccess}
	for f, v := 0, reflect.ValueOf(&ev).Elem(); f < v.NumField(); f++ {
		if p, ok := v.Field(f).Addr().Interface().(*string); ok && v.Type().Field(f).Name != "Outcome" {
			*p = long
		}
	}
	ev.ImpersonatedRoles = slices.Repeat([]string{long}, 50)
	caller := jwtutil.UserInfo{Username: long, Groups: slices.Repeat([]string{"a"}, 100_000), Principal: jwtutil.PrincipalHuman}
	all := caller
	for range jwtutil.MaxActorDepth {
		all.Act = &jwtutil.Actor{Sub: long, Principal: jwtutil.PrincipalAgent, Act: all.Act}
	}
	emit := func(ui jwtutil.UserInfo, ev audit.Event) {
		req := httptest.NewRequest(http.MethodPost, "/call", nil)
		req.URL.RawQuery = strings.Repeat("x", 1_000_000)
		req.Header.Set("User-Agent", strings.Repeat("u", 100_000))
		req.Header.Set("X-Forwarded-For", strings.Repeat("::1,", 102_500))
		audit.Middleware()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			e.Emit(xcontext.BuildContext(r.Context(), xcontext.WithUserInfo(ui)), ev)
		})).ServeHTTP(httptest.NewRecorder(), req)
	}
	emit(all, ev)
	caller.Username = "alice"
	emit(caller, audit.Event{Action: "call", HTTPMethod: http.MethodPost, Verb: "create", Version: "v1", Resource: "configmaps", ObjectName: "cm", Outcome: audit.OutcomeSuccess, Message: "done"})
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: an export failed: %v", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.records) != 2 {
		t.Fatalf("RED: %d records arrived, want 2", len(c.records))
	}
	for i, want := range []map[string]string{
		{"user.name": kept, "krateo.action": kept, "krateo.audit.verb": kept, "k8s.namespace.name": kept, "krateo.audit.object_ref.api_group": kept,
			"krateo.audit.object_ref.resource": kept, "krateo.audit.object_ref.name": kept, "server.address": kept, "url.path": kept, "krateo.audit.outcome": "success"},
		{"user.name": "alice", "krateo.action": "call", "krateo.audit.verb": "create", "krateo.audit.object_ref.resource": "configmaps",
			"krateo.audit.object_ref.name": "cm", "krateo.audit.outcome": "success", "krateo.request.uri": ("/call?" + strings.Repeat("x", 4096))[:4096]},
	} {
		r := c.records[i]
		n := proto.Size(r)
		// The last step takes at most a quarter of the largest value: a few kB when
		// every text is long, more of the list of groups.
		if least := []int{110_000, 85_000}[i]; n > 120_000 || n < least {
			t.Errorf("RED: record %d has %d bytes, want at most 120000 and at least %d", i, n, least)
		}
		for k, v := range want {
			if s := attr(r, k); s != v {
				t.Errorf("RED: record %d: %s has %d bytes, want the %d a record always keeps", i, k, len(s), len(v))
			}
		}
		body := r.GetBody().GetStringValue()
		for _, said := range []string{"user.roles 100000", "krateo.request.uri 1000006", "krateo.request.source_ips 102502"} {
			if !strings.Contains(body, said) {
				t.Errorf("RED: the body of record %d does not say %q: …%q", i, said, body[max(0, len(body)-300):])
			}
		}
		for _, kv := range r.GetAttributes() {
			s := kv.GetValue().GetStringValue()
			if !utf8.ValidString(s) {
				t.Errorf("RED: record %d: %s ends inside a character", i, kv.GetKey())
			}
			if spec, ok := krateoaudit.LookupKey(kv.GetKey()); ok && spec.ReplacedBy != "" && s != attr(r, spec.ReplacedBy) {
				t.Errorf("RED: record %d: %s and %s are no longer equal", i, spec.Name, spec.ReplacedBy)
			}
			if vs := kv.GetValue().GetArrayValue().GetValues(); kv.GetKey() == "krateo.request.source_ips" && len(vs) != 32 {
				t.Errorf("RED: record %d has %d source addresses, want 32", i, len(vs))
			}
		}
	}
}

// A batch above the limit as a whole, its records large by their number of values,
// is sent in as few parts as it takes. An audit record is never that large; the
// pipeline takes any record.
func TestExportSize_ABatchAboveTheLimitIsSentInParts(t *testing.T) {
	const entries = 250_000
	c := newCollector(t)
	lp, shutdown := pipeline(t, c)
	l := lp.Logger("test")
	list := slices.Repeat([]string{"::1"}, entries)
	var sent []string
	for i := range 46 {
		var r log.Record
		name := fmt.Sprintf("small-%02d", i)
		if i%8 == 3 {
			name = fmt.Sprintf("list-%02d", i)
			r.AddAttributes(attribute.StringSlice("list", list))
		}
		sent = append(sent, name)
		r.AddAttributes(attribute.String("krateo.audit.object_ref.name", name))
		l.Emit(context.Background(), r)
	}
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: an export failed: %v", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if got := names(c.records); !slices.Equal(got, sent) {
		t.Fatalf("RED: %d records arrived, want the %d sent, once and in order (requests of %v bytes, %d refused)", len(got), len(sent), c.bytes, c.refused)
	}
	total := 0
	for _, n := range c.bytes {
		total += n
		if n > maxRequestBytes {
			t.Errorf("RED: a request had %d bytes, want at most %d", n, maxRequestBytes)
		}
	}
	if total <= collectorLimit {
		t.Fatalf("the records were %d bytes together, so one request could have held them all", total)
	}
	if len(c.bytes) != 2 {
		t.Errorf("RED: %d requests (%v bytes), want 2", len(c.bytes), c.bytes)
	}
}

// How many records a batch holds is the SDK's default, or what its own variable says;
// a batch below the size limit is one request.
func TestExportSize_HowManyRecordsARequestHolds(t *testing.T) {
	for _, tc := range []struct {
		env  string
		want []int
	}{{"", []int{512, 88}}, {"250", []int{250, 250, 100}}} {
		if tc.env != "" {
			t.Setenv("OTEL_BLRP_MAX_EXPORT_BATCH_SIZE", tc.env)
		}
		c := newCollector(t)
		lp, shutdown := pipeline(t, c)
		for range 600 {
			var r log.Record
			r.SetBody(attribute.StringValue(strings.Repeat("x", 3000)))
			lp.Logger("test").Emit(context.Background(), r)
		}
		if err := shutdown(context.Background()); err != nil {
			t.Errorf("RED: an export failed: %v", err)
		}
		c.mu.Lock()
		if !slices.Equal(c.counts, tc.want) {
			t.Errorf("RED: batch size %q: requests of %v records, want %v", tc.env, c.counts, tc.want)
		}
		c.mu.Unlock()
	}
}

// A record that is above the limit by itself is refused alone, and the error is
// returned. The records before and after it arrive.
func TestExportSize_ARefusedRecordTakesNoOtherWithIt(t *testing.T) {
	c := newCollector(t)
	lp, shutdown := pipeline(t, c)
	l := lp.Logger("test")
	for _, body := range []string{"1", "2", strings.Repeat("x", collectorLimit), "4", "5"} {
		var r log.Record
		r.SetBody(attribute.StringValue(body))
		l.Emit(context.Background(), r)
	}
	err := shutdown(context.Background())
	if err == nil || !strings.Contains(err.Error(), "request body too large") {
		t.Errorf("RED: the refusal was not returned: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	var got []string
	for _, r := range c.records {
		got = append(got, r.GetBody().GetStringValue())
	}
	if !slices.Equal(got, []string{"1", "2", "4", "5"}) || c.refused != 1 {
		t.Errorf("RED: %d records arrived and %d requests were refused, want 1, 2, 4 and 5, and one refusal", len(got), c.refused)
	}
}

// A part the collector does not answer, or answers with "later" until the batch's time
// is over, takes no time from the parts after it: they arrive, and its error is
// returned.
func TestExportSize_EachPartHasItsOwnTime(t *testing.T) {
	for name, first := range map[string]func(w http.ResponseWriter, r *http.Request){
		"no answer": func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
		"later":     func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("OTEL_BLRP_EXPORT_TIMEOUT", "3000")
			c := newCollector(t)
			c.answer = func(w http.ResponseWriter, r *http.Request, raw []byte) bool {
				if !bytes.Contains(raw, []byte("part-0")) {
					return false
				}
				first(w, r)
				return true
			}
			lp, shutdown := pipeline(t, c)
			for i := range 4 {
				var r log.Record
				r.SetBody(attribute.StringValue(fmt.Sprintf("part-%d", i) + strings.Repeat("x", 5<<20)))
				lp.Logger("test").Emit(context.Background(), r)
			}
			if err := shutdown(context.Background()); err == nil {
				t.Error("RED: the error of the first part was not returned")
			}
			c.mu.Lock()
			defer c.mu.Unlock()
			var got []string
			for _, r := range c.records {
				got = append(got, r.GetBody().GetStringValue()[:6])
			}
			if !slices.Equal(got, []string{"part-1", "part-2", "part-3"}) {
				t.Errorf("RED: %q arrived, want the three parts after the first", got)
			}
		})
	}
}

// A part ends when the caller cancels, long before its own time is over.
func TestExportSize_ACanceledContextEndsTheParts(t *testing.T) {
	one := &recorder{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(one)))
	lp.Logger("test").Emit(context.Background(), log.Record{})
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	waits := &waiting{started: make(chan struct{})}
	go func() { <-waits.started; cancel() }()
	if err := (sizedExporter{Exporter: waits, max: 1}).Export(ctx, one.parts[0]); !errors.Is(err, context.Canceled) {
		t.Errorf("RED: the part ended with %v, want the caller's cancel", err)
	}
}

// waiting is an Exporter whose Export ends with its context, or after a minute.
type waiting struct {
	recorder
	started chan struct{}
}

func (w *waiting) Export(ctx context.Context, _ []sdklog.Record) error {
	close(w.started)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Minute):
		return errors.New("still waiting")
	}
}

// recorder is the Exporter under a sizedExporter: it keeps what it is given and
// answers with the next of errs.
type recorder struct {
	parts                [][]sdklog.Record
	errs                 []error
	flushed, stopped     []context.Context
	flushErr, stoppedErr error
}

func (r *recorder) Export(_ context.Context, records []sdklog.Record) error {
	r.parts = append(r.parts, slices.Clone(records))
	if len(r.errs) == 0 {
		return nil
	}
	err := r.errs[0]
	r.errs = r.errs[1:]
	return err
}

func (r *recorder) ForceFlush(ctx context.Context) error {
	r.flushed = append(r.flushed, ctx)
	return r.flushErr
}

func (r *recorder) Shutdown(ctx context.Context) error {
	r.stopped = append(r.stopped, ctx)
	return r.stoppedErr
}

func sizes(records []sdklog.Record) (each []int, sum int) {
	for i := range records {
		n := requestBytes(&records[i])
		each, sum = append(each, n), sum+n
	}
	return each, sum
}

// For any limit: the parts are the batch, in order; each is within the limit or one
// record; and none could have taken the record that follows it.
func TestExportSize_ThePartsAreTheBatch(t *testing.T) {
	all := &recorder{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(all)))
	var want []string
	for i, n := range []int{10, 5000, 1, 1, 90000, 700, 700, 700, 90000, 90000, 3, 20000, 1} {
		body := fmt.Sprintf("%02d%s", i, strings.Repeat("x", n))
		want = append(want, body)
		var r log.Record
		r.SetBody(attribute.StringValue(body))
		lp.Logger("test").Emit(context.Background(), r)
	}
	batch := slices.Concat(all.parts...)
	if len(batch) != len(want) {
		t.Fatalf("%d records to test with, want %d", len(batch), len(want))
	}
	_, sum := sizes(batch)
	for _, limit := range []int{1, 200, 5000, 6000, 90100, 100000, sum - 1, sum} {
		inner := &recorder{}
		if err := (sizedExporter{Exporter: inner, max: limit}).Export(context.Background(), batch); err != nil {
			t.Fatal(err)
		}
		var got []string
		for i, p := range inner.parts {
			for _, r := range p {
				got = append(got, r.Body().AsString())
			}
			_, n := sizes(p)
			if n > limit && len(p) > 1 {
				t.Errorf("RED: limit %d: part %d has %d records and %d bytes", limit, i, len(p), n)
			}
			if i+1 < len(inner.parts) {
				if next, _ := sizes(inner.parts[i+1]); n+next[0] <= limit {
					t.Errorf("RED: limit %d: part %d ended at %d bytes, with %d to follow", limit, i, n, next[0])
				}
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("RED: limit %d: the parts are not the batch in order: %d records of %d", limit, len(got), len(want))
		}
	}
	inner := &recorder{}
	if err := (sizedExporter{Exporter: inner, max: 1}).Export(context.Background(), nil); err != nil || len(inner.parts) != 0 {
		t.Errorf("RED: an empty batch: error %v, %d parts; want none of either", err, len(inner.parts))
	}
}

// Every part is sent although one before it failed, and no error is lost. Shutdown
// and ForceFlush reach the Exporter once, with their context, and return its answer.
func TestExportSize_ErrorsAndTheEnd(t *testing.T) {
	one := &recorder{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(one)))
	for range 4 {
		var r log.Record
		r.SetBody(attribute.StringValue("x"))
		lp.Logger("test").Emit(context.Background(), r)
	}
	e1, e3, flush, stop := errors.New("first"), errors.New("third"), errors.New("flush"), errors.New("stop")
	inner := &recorder{errs: []error{e1, nil, e3, nil}, flushErr: flush, stoppedErr: stop}
	e := sizedExporter{Exporter: inner, max: 1}
	err := e.Export(context.Background(), slices.Concat(one.parts...))
	if len(inner.parts) != 4 {
		t.Errorf("RED: %d parts were sent, want all 4", len(inner.parts))
	}
	if !errors.Is(err, e1) || !errors.Is(err, e3) {
		t.Errorf("RED: the errors are %v, want both", err)
	}
	type key struct{}
	ctx := context.WithValue(context.Background(), key{}, "the caller's")
	if err := e.ForceFlush(ctx); !errors.Is(err, flush) || len(inner.flushed) != 1 || inner.flushed[0] != ctx {
		t.Errorf("RED: ForceFlush: %v, %d calls", err, len(inner.flushed))
	}
	if err := e.Shutdown(ctx); !errors.Is(err, stop) || len(inner.stopped) != 1 || inner.stopped[0] != ctx {
		t.Errorf("RED: Shutdown: %v, %d calls", err, len(inner.stopped))
	}
}

// sized measures each batch before the real exporter sends it.
type sized struct {
	sdklog.Exporter
	counted []int
}

func (s *sized) Export(ctx context.Context, records []sdklog.Record) error {
	_, sum := sizes(records)
	s.counted = append(s.counted, sum)
	return s.Exporter.Export(ctx, records)
}

// The size counted is never below the size sent, for every kind of value and at the
// lengths where a length takes one more byte, and above it by a few bytes only.
func TestExportSize_TheCountIsNeverBelowWhatIsSent(t *testing.T) {
	text := func(n int) string { return strings.Repeat("x", n) }
	samples := map[attribute.Type][]attribute.Value{
		attribute.EMPTY:        {{}},
		attribute.BOOL:         {attribute.BoolValue(true), attribute.BoolValue(false)},
		attribute.INT64:        {attribute.Int64Value(0), attribute.Int64Value(-1)},
		attribute.FLOAT64:      {attribute.Float64Value(1.5)},
		attribute.STRING:       {attribute.StringValue(""), attribute.StringValue("😀é")},
		attribute.BYTESLICE:    {attribute.ByteSliceValue([]byte{0, 0xff})},
		attribute.BOOLSLICE:    {attribute.BoolSliceValue([]bool{true, false})},
		attribute.INT64SLICE:   {attribute.Int64SliceValue([]int64{-1, -2, -3})},
		attribute.FLOAT64SLICE: {attribute.Float64SliceValue([]float64{1, 2})},
		attribute.STRINGSLICE:  {attribute.StringSliceValue([]string{"", "a", text(200)}), attribute.StringSliceValue(slices.Repeat([]string{"::1"}, 5000))},
		attribute.SLICE:        {attribute.SliceValue(attribute.StringValue("a"), attribute.SliceValue(attribute.StringValue(text(130))), attribute.Int64Value(-1))},
		attribute.MAP:          {attribute.MapValue(attribute.String("k", text(130)), attribute.Map("m", attribute.String("n", "v")))},
	}
	for _, n := range []int{100, 126, 127, 128, 129, 16382, 16383, 16384, 16385, 2097151, 2097152} {
		samples[attribute.STRING] = append(samples[attribute.STRING], attribute.StringValue(text(n)))
	}
	for k := attribute.Type(0); k < 64; k++ {
		if !strings.HasPrefix(k.String(), "Type(") && samples[k] == nil {
			t.Errorf("no sample of the kind %v", k)
		}
	}

	c := newCollector(t)
	exp, err := otlploghttp.New(context.Background(), otlploghttp.WithEndpointURL(c.URL+"/v1/logs"))
	if err != nil {
		t.Fatal(err)
	}
	s := &sized{Exporter: exp}
	res := resource.NewWithAttributes("https://example.test/schema", attribute.String("service.name", text(150)), attribute.Int64("n", -1))
	opts := []log.LoggerOption{log.WithInstrumentationVersion("v1"), log.WithSchemaURL("https://example.test/scope"), log.WithInstrumentationAttributes(attribute.String("s", "t"))}
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled}))
	emit := func(lp *sdklog.LoggerProvider) (records int) {
		for _, vs := range samples {
			for _, v := range vs {
				var r log.Record
				r.SetEventName("audit")
				r.SetSeverity(log.SeverityError)
				r.SetSeverityText("ERROR")
				r.SetBody(v)
				r.AddAttributes(attribute.KeyValue{Key: "a", Value: v}, attribute.String("b", "c"))
				lp.Logger("scope", opts...).Emit(ctx, r)
				records++
			}
		}
		return records
	}
	each := emit(sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewSimpleProcessor(s))))
	kept := &recorder{}
	emit(sdklog.NewLoggerProvider(sdklog.WithResource(res), sdklog.WithProcessor(sdklog.NewSimpleProcessor(kept))))
	small := slices.DeleteFunc(slices.Concat(kept.parts...), func(r sdklog.Record) bool { return len(r.Body().AsString()) > 1<<20 })
	if err := s.Export(context.Background(), small); err != nil {
		t.Errorf("the batch: %v", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if len(s.counted) != each+1 || len(c.bytes) != each+1 {
		t.Fatalf("%d batches counted and %d sent, want %d", len(s.counted), len(c.bytes), each+1)
	}
	for i, n := range s.counted {
		if n < c.bytes[i] {
			t.Errorf("RED: batch %d: %d bytes counted, %d sent", i, n, c.bytes[i])
		}
		// One record: what a number and a time may take and do not.
		if i < each && n > c.bytes[i]+128 {
			t.Errorf("RED: batch %d: %d bytes counted, only %d sent", i, n, c.bytes[i])
		}
	}
}
