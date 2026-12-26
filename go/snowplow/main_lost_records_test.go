package main

// main_lost_records_test.go: an audit record that does not reach the collector is
// counted, and the count is the same in the metric, in the log at the level the chart
// ships and in the trail itself. And the end of the process takes no longer than
// Kubernetes gives it.
//
// The whole program runs: main() in a process of its own, with its real log handler,
// OTLP exporter, routes and login, against an API server and a collector of the
// test's. Two things are not as in a pod: where the API server is
// (credhttp.SetInClusterConfigForTest), and plumbing's test mode, without which a
// credential's server URL is replaced by the cluster's.

import (
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/proto"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/logging"
)

// lostAPIEnv makes TestLostRecordsProgram the program, with the API server at its
// value.
const lostAPIEnv = "SNOWPLOW_TEST_LOST_RECORDS_API"

// lostQueueEnv is how many records the program's queue takes, when it is set.
const lostQueueEnv = "SNOWPLOW_TEST_LOST_RECORDS_QUEUE"

// limitQueue gives the program's queue the limit of lostQueueEnv.
func limitQueue(t *testing.T) {
	t.Helper()
	if s := os.Getenv(lostQueueEnv); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatal(err)
		}
		logging.SetQueueOptionsForTest(krateoaudit.WithQueueLimits(krateoaudit.QueueDefaultBytes, n))
	}
}

// TestLostRecordsProgram is the program: main(), until it gets a SIGTERM.
func TestLostRecordsProgram(t *testing.T) {
	api := os.Getenv(lostAPIEnv)
	if api == "" {
		t.Skip("the process the tests TestLostRecords_* start")
	}
	limitQueue(t)
	env.SetTestMode(true)
	credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) {
		return &rest.Config{Host: api, BearerToken: "service-account"}, nil
	})
	main()
}

// lostSlow is the ConfigMap lostAPI never answers for.
const lostSlow = "cm-slow"

// lostAPI is an API server that has the caller's credential and takes every
// ConfigMap, but lostSlow. Every collection is empty, and a watch of one stays open.
func lostAPI(t *testing.T, jwks string) *httptest.Server {
	t.Helper()
	name := credsecret.SessionNames(e2eUser)[0]
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/jwks":
			_, _ = io.WriteString(w, jwks)
		case r.URL.Path == "/api/v1/namespaces/"+e2eNS+"/secrets/"+name:
			secret := e2eSecret(name, srv.URL, e2eUser)
			secret.APIVersion, secret.Kind = "v1", "Secret"
			_ = json.NewEncoder(w).Encode(secret)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/namespaces/default/configmaps":
			if body, _ := io.ReadAll(r.Body); strings.Contains(string(body), lostSlow) {
				<-r.Context().Done()
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, e2eCreated)
		case r.Method == http.MethodGet && lostCollection(r.URL.Path) != "":
			lostList(w, r)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","reason":"NotFound","code":404}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// lostCollection is the resource whose collection path is, or "".
func lostCollection(path string) string {
	seg := strings.Split(strings.Trim(path, "/"), "/")
	switch {
	case seg[0] == "api" && len(seg) > 2:
		seg = seg[2:]
	case seg[0] == "apis" && len(seg) > 3:
		seg = seg[3:]
	default:
		return ""
	}
	if len(seg) == 3 && seg[0] == "namespaces" {
		seg = seg[2:]
	}
	if len(seg) != 1 {
		return ""
	}
	return seg[0]
}

// lostKinds are the types the program must have listed before it is ready with its cache
// on, and those a typed client reads. Without its kind such a list is not read, and the
// start waits 30 seconds for it (lostLineNoList).
var lostKinds = map[string]string{"roles": "Role", "rolebindings": "RoleBinding", "clusterroles": "ClusterRole",
	"clusterrolebindings": "ClusterRoleBinding", "secrets": "Secret", "configmaps": "ConfigMap", "deployments": "Deployment",
	"endpoints": "Endpoints", "mutatingwebhookconfigurations": "MutatingWebhookConfiguration",
	"validatingwebhookconfigurations": "ValidatingWebhookConfiguration"}

// lostList answers a list or a watch of a collection with no object in it.
func lostList(w http.ResponseWriter, r *http.Request) {
	seg := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	version, kind := seg[1], lostKinds[lostCollection(r.URL.Path)]
	if seg[0] == "apis" {
		version += "/" + seg[2]
	}
	if kind == "" {
		kind = "Object"
	}
	if strings.Contains(r.Header.Get("Accept"), "as=PartialObjectMetadata") {
		version, kind = "meta.k8s.io/v1", "PartialObjectMetadata"
	}
	q := r.URL.Query()
	if q.Get("watch") != "true" && q.Get("watch") != "1" {
		_, _ = fmt.Fprintf(w, `{"apiVersion":%q,"kind":%q,"metadata":{"resourceVersion":"100"},"items":[]}`, version, kind+"List")
		return
	}
	w.WriteHeader(http.StatusOK)
	if q.Get("sendInitialEvents") == "true" {
		_, _ = fmt.Fprintf(w, `{"type":"BOOKMARK","object":{"apiVersion":%q,"kind":%q,"metadata":{"resourceVersion":"100","annotations":{"k8s.io/initial-events-end":"true"}}}}`+"\n", version, kind)
	}
	w.(http.Flusher).Flush()
	<-r.Context().Done()
}

// withAndWithoutCache runs a test with snowplow's cache off and on. With it on, the
// watcher's informers run too when the process ends.
func withAndWithoutCache(t *testing.T, run func(t *testing.T, cache string)) {
	t.Helper()
	for _, on := range []string{"false", "true"} {
		t.Run("cache "+on, func(t *testing.T) { run(t, "CACHE_ENABLED="+on) })
	}
}

// background is the header of a request the program does not end after 10 seconds.
const background = cache.BackgroundHeader

// The names are written out here: they are what others read, alert on and store.
const (
	lostMetric     = "krateo.audit.queue.not_sent"
	lostLineFailed = "OTLP export failed"
	lostLine       = "audit records were not sent"
	lostLineAtEnd  = "audit queue: records could not be sent before shutdown"
	lostLineNoList = "initial_sync_timeout" // the start gave up waiting for a list
	lostGapAction  = "audit.gap"
	lostGapCount   = "krateo.audit.gap.count"
	lostGapReason  = "krateo.audit.gap.reason"
	lostWrites     = 20
	lostGraceInYML = `(?m)^terminationGracePeriodSeconds: ([0-9]+)$`
)

// lostCollector takes logs and metrics. answer is called with every request, read
// whole, and returns the code of the answer, 0 for none.
type lostCollector struct {
	*httptest.Server
	mu      sync.Mutex
	records int              // the records of writes it took
	gaps    map[string]int64 // what the records of gaps it took say, by reason
	metric  map[string]int64 // what the metric said last, by reason
}

func newLostCollector(t *testing.T, answer func(r *http.Request) int) *lostCollector {
	t.Helper()
	c := &lostCollector{gaps: map[string]int64{}, metric: map[string]int64{}}
	c.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		in := io.Reader(r.Body)
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			in = gz
		}
		raw, err := io.ReadAll(in)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		code := answer(r)
		if r.Context().Err() != nil { // the exporter gave up, and sends it again
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if code == http.StatusOK && !c.take(t, r.URL.Path, raw) {
			code = http.StatusBadRequest
		}
		w.WriteHeader(code)
	}))
	t.Cleanup(c.Close)
	return c
}

func (c *lostCollector) take(t *testing.T, path string, raw []byte) bool {
	switch path {
	case "/v1/logs":
		var req collectorlogspb.ExportLogsServiceRequest
		if proto.Unmarshal(raw, &req) != nil {
			return false
		}
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				for _, r := range sl.GetLogRecords() {
					var action, reason string
					var count int64
					for _, kv := range r.GetAttributes() {
						switch kv.GetKey() {
						case "krateo.action":
							action = kv.GetValue().GetStringValue()
						case lostGapReason:
							reason = kv.GetValue().GetStringValue()
						case lostGapCount:
							count = kv.GetValue().GetIntValue()
						}
					}
					if action == lostGapAction {
						c.gaps[reason] += count
					} else {
						c.records++
					}
				}
			}
		}
	case "/v1/metrics":
		var req collectormetricspb.ExportMetricsServiceRequest
		if proto.Unmarshal(raw, &req) != nil {
			return false
		}
		for _, rm := range req.GetResourceMetrics() {
			for _, sm := range rm.GetScopeMetrics() {
				for _, m := range sm.GetMetrics() {
					if m.GetName() != lostMetric {
						continue
					}
					for _, dp := range m.GetSum().GetDataPoints() {
						if a := dp.GetAttributes(); len(a) != 1 || a[0].GetKey() != "reason" {
							t.Errorf("RED: %s has the attributes %v, want reason alone", lostMetric, a)
							continue
						}
						c.metric[dp.GetAttributes()[0].GetValue().GetStringValue()] = dp.GetAsInt()
					}
				}
			}
		}
	}
	return true
}

func (c *lostCollector) got() (records int, gaps, metric map[string]int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.records, maps.Clone(c.gaps), maps.Clone(c.metric)
}

// lostProgram is the program, running.
type lostProgram struct {
	url, token, path string
	cmd              *exec.Cmd
	done             chan struct{}
	exit             error // once done is closed
}

// startLost starts the program, sending to collector, and waits until it is ready.
func startLost(t *testing.T, collector string, settings ...string) *lostProgram {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	b64 := base64.RawURLEncoding.EncodeToString
	jwks := fmt.Sprintf(`{"keys":[{"kty":"RSA","use":"sig","alg":"RS256","kid":%q,"n":%q,"e":%q}]}`,
		e2eKID, b64(key.N.Bytes()), b64(big.NewInt(int64(key.E)).Bytes()))
	token, err := jwtutil.CreateToken(jwtutil.CreateTokenOptions{Username: e2eUser, Groups: []string{"devs"},
		Duration: time.Hour, KeyID: e2eKID, PrivateKey: key, Principal: jwtutil.PrincipalHuman})
	if err != nil {
		t.Fatal(err)
	}
	api := lostAPI(t, jwks)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	p := &lostProgram{url: fmt.Sprintf("http://127.0.0.1:%d", port), token: token,
		path: filepath.Join(t.TempDir(), "output"), done: make(chan struct{})}
	out, err := os.Create(p.path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = out.Close() })
	p.cmd = exec.Command(os.Args[0], "-test.run", "^TestLostRecordsProgram$", "-test.count=1", "-test.timeout=5m")
	p.cmd.Stdout, p.cmd.Stderr = out, out
	p.cmd.Env = append(append(os.Environ(), lostAPIEnv+"="+api.URL, fmt.Sprintf("PORT=%d", port), "CACHE_ENABLED=false",
		"AUTHN_NAMESPACE="+e2eNS, "JWT_JWKS_URL="+api.URL+"/jwks", "URL_AUTHN="+api.URL, "URL_SELF="+p.url,
		"OTEL_ENABLED=true", "OTEL_EXPORTER_OTLP_ENDPOINT="+collector, "LOG_LEVEL=warn", "PRETTY_LOG=false"), settings...)
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.exit = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() { _ = p.cmd.Process.Kill(); <-p.done })

	deadline := time.After(2 * time.Minute)
	for ready := false; !ready; {
		if resp, err := http.Get(p.url + "/readyz"); err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			ready = resp.StatusCode == http.StatusOK
			// What the program says of its start is not the same with the cache on and off.
			if on := slices.Contains(settings, "CACHE_ENABLED=true"); ready && on == strings.Contains(string(body), "none-configured") {
				t.Fatalf("SETUP: the cache is not as it should be (on: %v): %s", on, body)
			}
		}
		select {
		case <-p.done:
			t.Fatalf("SETUP: the program ended (%v):\n%s", p.exit, p.tail(t))
		case <-deadline:
			t.Fatalf("SETUP: not ready within 2 minutes:\n%s", p.tail(t))
		case <-time.After(50 * time.Millisecond):
		}
	}
	if strings.Contains(p.output(t), lostLineNoList) {
		t.Fatalf("SETUP: the start waited for a list the API server of this test does not give:\n%s", p.tail(t))
	}
	return p
}

func (p *lostProgram) output(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(p.path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func (p *lostProgram) tail(t *testing.T) string {
	t.Helper()
	s := p.output(t)
	return s[max(0, len(s)-6000):]
}

// request is the write of the ConfigMap name.
func (p *lostProgram) request(t *testing.T, name string) *http.Request {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, p.url+"/call?"+strings.ReplaceAll(e2eCMQuery, "cm-x", name),
		strings.NewReader(strings.ReplaceAll(e2eCM, "cm-x", name)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+p.token)
	req.Header.Set("Content-Type", "application/json")
	return req
}

// write makes the writes and returns how long they took together.
func (p *lostProgram) write(t *testing.T) time.Duration {
	t.Helper()
	start := time.Now()
	for range lostWrites {
		resp, err := http.DefaultClient.Do(p.request(t, "cm-x"))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("SETUP: a write answered %d:\n%s", resp.StatusCode, p.tail(t))
		}
	}
	return time.Since(start)
}

// end sends the program a SIGTERM, calls then, and returns how long the program took to
// end by itself, which it must within limit.
func (p *lostProgram) end(t *testing.T, limit time.Duration, then func()) time.Duration {
	t.Helper()
	start := time.Now()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if then != nil {
		then()
	}
	select {
	case <-p.done:
	case <-time.After(limit - time.Since(start)):
		t.Fatalf("RED: the program did not end within %v of its SIGTERM:\n%s", limit, p.tail(t))
	}
	if p.exit != nil {
		t.Fatalf("SETUP: the program ended with %v:\n%s", p.exit, p.tail(t))
	}
	return time.Since(start)
}

// said is, by reason, what the lines with the message msg say together, and how many
// lines there are.
func (p *lostProgram) said(t *testing.T, msg string) (counts map[string]int64, n int) {
	t.Helper()
	counts = map[string]int64{}
	for line := range strings.Lines(p.output(t)) {
		var got struct {
			Level, Msg, Reason, Metric string
			Count                      int64
		}
		if json.Unmarshal([]byte(line), &got) != nil || got.Msg != msg {
			continue // the test binary writes lines of its own
		}
		if got.Level != "WARN" || got.Reason == "" || got.Metric != lostMetric || got.Count < 1 {
			t.Errorf("RED: the line has not its level, count, reason and metric: %s", line)
		}
		counts[got.Reason] += got.Count
		n++
	}
	return counts, n
}

// lostGrace is the time Kubernetes gives the pod, from the chart.
func lostGrace(t *testing.T) time.Duration {
	t.Helper()
	b, err := os.ReadFile("../../helm/snowplow/templates/deployment.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "\n      terminationGracePeriodSeconds: {{ .Values.terminationGracePeriodSeconds | default 75 }}\n") {
		t.Fatal("RED: the chart does not give the pod the time its values say")
	}
	if b, err = os.ReadFile("../../helm/snowplow/values.yaml"); err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(lostGraceInYML).FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("RED: the chart does not say how long the end of the process may take")
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		t.Fatal(err)
	}
	if n != 75 {
		t.Errorf("RED: the chart's value is %d, and the default in deployment.yaml, for an upgrade without it, 75", n)
	}
	return time.Duration(n) * time.Second
}

// lostSteps is the time the steps of the end take at most, one after the other.
const lostSteps = serverShutdownTime + logsShutdownTime + metricsShutdownTime + tracesShutdownTime

// The steps of the end fit the time the chart gives, with a rest for what is between them
// and for a slow machine.
func TestShutdownTime_FitsTheGracePeriod(t *testing.T) {
	const rest = 15 * time.Second
	if grace := lostGrace(t); lostSteps+rest > grace {
		t.Errorf("RED: the steps take up to %v, want at least %v less than the %v of the chart", lostSteps, rest, grace)
	}
}

// The records, the metrics and the traces are sent before the watcher's Stop, which has no
// deadline. Deferred calls run from the last to the first.
func TestShutdownTime_TheRecordsGoBeforeTheWatcherStops(t *testing.T) {
	b, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	stop, send := strings.Index(src, "cacheWatcher.Stop()"), strings.Index(src, "\n	defer endTelemetry(logShutdown, metricShutdown, traceShutdown)\n")
	if stop < 0 || send < stop || strings.Count(src, "cacheWatcher.Stop()") != 1 {
		t.Error("RED: main does not defer endTelemetry after the watcher's Stop, so it would run after it")
	}
}

// The export's steps run in this order, each with the time it has.
func TestShutdownTime_TheMetricsEndAfterTheRecords(t *testing.T) {
	var got []string
	step := func(name string, limit time.Duration) func(context.Context) error {
		return func(ctx context.Context) error {
			end, ok := ctx.Deadline()
			if left := time.Until(end); !ok || left > limit || left < limit-time.Second {
				t.Errorf("RED: %s has %v (a deadline: %v), want %v", name, left, ok, limit)
			}
			got = append(got, name)
			return nil
		}
	}
	endTelemetry(step("records", logsShutdownTime), step("metrics", metricsShutdownTime), step("traces", tracesShutdownTime))
	if !slices.Equal(got, []string{"records", "metrics", "traces"}) {
		t.Errorf("RED: the order is %v", got)
	}
}

// A collector that does not answer for a while, and a queue that is full: nobody waits,
// and every record either arrives or is counted, once it answers again also in the trail.
func TestLostRecords_AFullQueue(t *testing.T) {
	withAndWithoutCache(t, func(t *testing.T, cache string) {
		held := make(chan struct{})
		release := sync.OnceFunc(func() { close(held) })
		c := newLostCollector(t, func(r *http.Request) int {
			if r.URL.Path == "/v1/logs" {
				select {
				case <-held:
				case <-r.Context().Done():
				}
			}
			return http.StatusOK
		})
		t.Cleanup(release)
		p := startLost(t, c.URL, cache, lostQueueEnv+"=4")
		// 16 of the writes find a full queue; the library's own wait is 2 seconds for each.
		if took := p.write(t); took > 16*time.Second {
			t.Errorf("RED: the writes took %v, so people waited for the queue", took)
		}
		release()
		for end := time.Now().Add(time.Minute); ; time.Sleep(20 * time.Millisecond) {
			if _, gaps, _ := c.got(); len(gaps) > 0 {
				break
			}
			if time.Now().After(end) {
				t.Fatalf("RED: no record of the gap within a minute:\n%s", p.tail(t))
			}
		}
		p.end(t, lostGrace(t), nil)
		records, gaps, metric := c.got()
		missing := map[string]int64{"queue_full": int64(lostWrites - records)}
		if missing["queue_full"] < 1 {
			t.Fatalf("SETUP: %d of %d records arrived, so the queue was not full", records, lostWrites)
		}
		said, _ := p.said(t, lostLine)
		if !maps.Equal(gaps, missing) || !maps.Equal(metric, missing) || !maps.Equal(said, missing) {
			t.Errorf("RED: %v did not arrive; the trail says %v, the metric %v, the log %v:\n%s", missing, gaps, metric, said, p.tail(t))
		}
		if atEnd, n := p.said(t, lostLineAtEnd); n != 0 {
			t.Errorf("RED: %d lines at the end about %v, which the trail has", n, atEnd)
		}
	})
}

// A collector that refuses every record: each is counted once, and as the trail cannot say
// so, the last line of the queue does.
func TestLostRecords_EveryRecordIsRefused(t *testing.T) {
	withAndWithoutCache(t, func(t *testing.T, cache string) {
		c := newLostCollector(t, func(r *http.Request) int {
			if r.URL.Path == "/v1/logs" {
				return http.StatusBadRequest
			}
			return http.StatusOK
		})
		p := startLost(t, c.URL, cache)
		p.write(t)
		p.end(t, lostGrace(t), nil)
		want := map[string]int64{"refused": lostWrites}
		_, _, metric := c.got()
		atEnd, n := p.said(t, lostLineAtEnd)
		if !maps.Equal(metric, want) || !maps.Equal(atEnd, want) || n != 1 {
			t.Errorf("RED: the metric says %v, the log at the end %v in %d lines, want %v and one line:\n%s", metric, atEnd, n, want, p.tail(t))
		}
		if said, _ := p.said(t, lostLine); said["refused"] > lostWrites || len(said) > 1 {
			t.Errorf("RED: the lines before the end say %v, more than the %d there were", said, lostWrites)
		}
	})
}

// The worst end: a request that never finishes, and a collector that never answers. The
// process still ends by itself before Kubernetes kills it, and the log says how many
// records are gone.
func TestLostRecords_ACollectorThatNeverAnswers(t *testing.T) {
	withAndWithoutCache(t, func(t *testing.T, cache string) {
		c := newLostCollector(t, func(r *http.Request) int { <-r.Context().Done(); return 0 })
		p := startLost(t, c.URL, cache)
		p.write(t)
		slow := p.request(t, lostSlow)
		slow.Header.Set(background, "1") // without it the request ends after 10 seconds
		answered := make(chan struct{})
		go func() {
			defer close(answered)
			if resp, err := http.DefaultClient.Do(slow); err == nil {
				_ = resp.Body.Close()
			}
		}()
		select {
		case <-answered:
			t.Fatalf("SETUP: the write that never finishes finished:\n%s", p.tail(t))
		case <-time.After(2 * time.Second):
		}
		grace := lostGrace(t)
		took := p.end(t, grace, nil)
		t.Logf("MEASURED the end took %v of %v", took, grace)
		if took < serverShutdownTime+logsShutdownTime {
			t.Fatalf("SETUP: the end took %v, so it was not the worst one:\n%s", took, p.tail(t))
		}
		if took > lostSteps+5*time.Second {
			t.Errorf("RED: the end took %v, and its steps have %v", took, lostSteps)
		}
		want := map[string]int64{"shutdown": lostWrites}
		if got, n := p.said(t, lostLineAtEnd); !maps.Equal(got, want) || n != 1 {
			t.Errorf("RED: the log says %v in %d lines, want %v in one:\n%s", got, n, want, p.tail(t))
		}
	})
}

// A collector that takes the metrics and never answers for the logs: the metric has the
// records that were still waiting at the end, so the metrics end after the logs.
func TestLostRecords_TheMetricHasTheLastOnes(t *testing.T) {
	withAndWithoutCache(t, func(t *testing.T, cache string) {
		c := newLostCollector(t, func(r *http.Request) int {
			if r.URL.Path == "/v1/logs" {
				<-r.Context().Done()
			}
			return http.StatusOK
		})
		p := startLost(t, c.URL, cache)
		p.write(t)
		took := p.end(t, lostGrace(t), nil)
		t.Logf("MEASURED the end took %v", took)
		want := map[string]int64{"shutdown": lostWrites}
		_, _, metric := c.got()
		if got, n := p.said(t, lostLineAtEnd); !maps.Equal(metric, want) || !maps.Equal(got, want) || n != 1 {
			t.Errorf("RED: the metric says %v, the log %v in %d lines, want %v and one line:\n%s", metric, got, n, want, p.tail(t))
		}
	})
}

// Records that wait when the process ends, and a collector that answers from then on: all
// arrive, and the log says nothing.
func TestLostRecords_NothingIsLostAtTheEnd(t *testing.T) {
	withAndWithoutCache(t, func(t *testing.T, cache string) {
		held := make(chan struct{})
		release := sync.OnceFunc(func() { close(held) })
		c := newLostCollector(t, func(r *http.Request) int {
			select {
			case <-held:
			case <-r.Context().Done():
			}
			return http.StatusOK
		})
		t.Cleanup(release)
		p := startLost(t, c.URL, cache)
		p.write(t)
		if records, _, _ := c.got(); records != 0 {
			t.Fatalf("SETUP: %d records arrived before the end", records)
		}
		took := p.end(t, lostGrace(t), func() { time.Sleep(time.Second); release() })
		t.Logf("MEASURED the end took %v", took)
		records, gaps, metric := c.got()
		_, during := p.said(t, lostLine)
		_, atEnd := p.said(t, lostLineAtEnd)
		if records != lostWrites || len(gaps)+len(metric)+during+atEnd != 0 {
			t.Errorf("RED: %d records arrived, want %d once each; the trail says %v, the metric %v, the log has %d lines:\n%s", records, lostWrites, gaps, metric, during+atEnd, p.tail(t))
		}
		if took > logsShutdownTime {
			t.Errorf("RED: the end took %v with a collector that answers", took)
		}
	})
}

// A collector nothing answers for, from the start: the log says once that the export fails,
// at the level the chart ships, before anything is lost. The process still ends in time.
func TestLostRecords_ACollectorThatIsAway(t *testing.T) {
	withAndWithoutCache(t, func(t *testing.T, cache string) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		away := "http://" + ln.Addr().String()
		_ = ln.Close()
		p := startLost(t, away, cache)
		p.write(t)
		failed := func() (n int) {
			for line := range strings.Lines(p.output(t)) {
				var got struct{ Level, Msg, Signal string }
				if json.Unmarshal([]byte(line), &got) == nil && got.Msg == lostLineFailed && got.Level == "WARN" && got.Signal == "audit" {
					n++
				}
			}
			return n
		}
		for end := time.Now().Add(30 * time.Second); failed() == 0; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("RED: no line about the export within 30 seconds:\n%s", p.tail(t))
			}
		}
		took := p.end(t, lostGrace(t), nil)
		t.Logf("MEASURED the end took %v", took)
		if n := failed(); n != 1 {
			t.Errorf("RED: %d lines about the export, want one:\n%s", n, p.tail(t))
		}
		want := map[string]int64{"shutdown": lostWrites}
		if got, n := p.said(t, lostLineAtEnd); !maps.Equal(got, want) || n != 1 {
			t.Errorf("RED: the log says %v in %d lines at the end, want %v in one:\n%s", got, n, want, p.tail(t))
		}
	})
}
