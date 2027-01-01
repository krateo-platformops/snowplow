package main

// main_rights_records_test.go: the names in a rights record (a role, its
// recipients, its permissions, the groups of an account) are in the audit record and nowhere else that
// leaves the process: not in stdout or stderr, whatever the log level and
// whatever becomes of the audit export, in no span or metric, and not in
// /debug/vars.
//
// The whole program runs: main() in a process of its own, with its real log
// handler, OTLP exporters, informers, routes and login, against an API server of
// the test's (main_rights_records_api_test.go) and a collector of the test's. Two
// things are not as in a pod: where the API server is
// (credhttp.SetInClusterConfigForTest), and plumbing's test mode, without which a
// credential's server URL is replaced by the cluster's.
//
// Every planted name holds rightsPlanted, and nothing else does. The written
// objects' own names do not: a write's path is in the log, so the object's own
// name is too, with every write of every type.

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
)

const (
	rightsPlanted   = "zebra"
	rightsUser      = "zebra-planted@example.invalid"
	rightsGroup     = "zebra-planted-group"
	rightsRole      = "zebra-planted-role"
	rightsRuleGroup = "zebra-planted.example.invalid"
	rightsRuleType  = "zebraplanted"

	// rightsPassword is in all an account says of its password: in no record either.
	rightsPassword = "zebra-password"

	rightsCaller = "okapi-caller"
	rightsNS     = "team-a"

	// rightsAPIEnv makes TestRightsRecordsProgram the program, with the API
	// server at its value.
	rightsAPIEnv = "SNOWPLOW_TEST_RIGHTS_API"
	// rightsRawEnv names a folder that gets the export requests with the audit
	// records of one run, as the collector received them.
	rightsRawEnv = "SNOWPLOW_TEST_OTLP_RAW"
)

// TestRightsRecordsProgram is the program: main(), until it gets a SIGTERM.
func TestRightsRecordsProgram(t *testing.T) {
	api := os.Getenv(rightsAPIEnv)
	if api == "" {
		t.Skip("the process TestRightsRecords_TheNamesAreInTheAuditRecordOnly starts")
	}
	limitQueue(t)
	env.SetTestMode(true)
	credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) {
		return &rest.Config{Host: api, BearerToken: "okapi-service-account"}, nil
	})
	main()
}

var rightsResources = []string{"rolebindings", "clusterrolebindings", "roles", "clusterroles", "users"}

// rightsGV is the group and version of a resource of rightsResources.
func rightsGV(resource string) string {
	if resource == "users" {
		return rightsAccounts
	}
	return rightsRBAC
}

// rightsObject is a binding, a role or a local account that holds the planted names.
func rightsObject(resource, name string, verbs ...string) map[string]any {
	meta := map[string]any{"name": name}
	if !strings.HasPrefix(resource, "cluster") {
		meta["namespace"] = rightsNS
	}
	o := map[string]any{"apiVersion": rightsGV(resource), "kind": rightsKind(resource), "metadata": meta}
	if resource == "users" {
		o["spec"] = map[string]any{"displayName": "Okapi", "avatarURL": "", "groups": []any{rightsGroup}, "password": rightsPassword,
			"passwordRef": map[string]any{"name": rightsPassword + "-name", "key": rightsPassword + "-key", "namespace": rightsNS}}
		return o
	}
	if strings.HasSuffix(resource, "bindings") {
		o["roleRef"] = map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": rightsRole}
		o["subjects"] = []any{
			map[string]any{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": rightsUser},
			map[string]any{"kind": "Group", "apiGroup": "rbac.authorization.k8s.io", "name": rightsGroup},
		}
		return o
	}
	o["rules"] = []any{map[string]any{"apiGroups": []string{rightsRuleGroup}, "resources": []string{rightsRuleType}, "verbs": verbs}}
	return o
}

// rightsWrite is one write, by /call and by a step alike.
type rightsWrite struct {
	id, method string
	object     string // without the route's prefix
	body       map[string]any
	code       int
}

// rightsWrites are the five writes of a type: "-new" is not there yet, the other
// three are.
func rightsWrites(resource, route string) []rightsWrite {
	name := func(s string) string { return "okapi-" + route + "-" + s }
	patch := rightsObject(resource, "", "get", "watch")
	for _, k := range []string{"apiVersion", "kind", "metadata", "roleRef"} {
		delete(patch, k)
	}
	return []rightsWrite{
		{"create", http.MethodPost, name("new"), rightsObject(resource, name("new"), "get"), http.StatusCreated},
		{"update", http.MethodPut, name("put"), rightsObject(resource, name("put"), "get", "list"), http.StatusOK},
		{"patch", http.MethodPatch, name("patch"), patch, http.StatusOK},
		{"delete", http.MethodDelete, name("gone"), nil, http.StatusOK},
		{"refused", http.MethodPost, rightsRefused + "-" + route, rightsObject(resource, rightsRefused+"-"+route, "get"), http.StatusForbidden},
	}
}

func rightsText(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// rightsRESTAction is a RESTAction whose five steps are the writes of a type.
func rightsRESTAction(t *testing.T, resource string) map[string]any {
	collection := "/apis/" + rightsGV(resource) + "/"
	if !strings.HasPrefix(resource, "cluster") {
		collection += "namespaces/" + rightsNS + "/"
	}
	collection += resource
	steps := []any{}
	for _, w := range rightsWrites(resource, "step") {
		step := map[string]any{"name": w.id, "verb": w.method, "path": collection, "continueOnError": true, "errorKey": w.id + "Err"}
		if w.method != http.MethodPost {
			step["path"] = collection + "/" + w.object
		}
		if w.body != nil {
			step["payload"] = rightsText(t, w.body)
		}
		if w.method == http.MethodPatch {
			step["headers"] = []string{"Content-Type: application/merge-patch+json"}
		}
		steps = append(steps, step)
	}
	return map[string]any{"metadata": map[string]any{"name": "okapi-" + resource, "namespace": rightsNS}, "spec": map[string]any{"api": steps}}
}

// rightsCollector is an OTLP collector that keeps what it is sent. It takes
// every span and metric; answer decides what becomes of an export of records.
type rightsCollector struct {
	answer func(w http.ResponseWriter, r *http.Request, body []byte)

	mu   sync.Mutex
	sent map[string][][]byte
}

func (c *rightsCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	in := io.Reader(r.Body)
	if r.Header.Get("Content-Encoding") == "gzip" {
		gz, err := gzip.NewReader(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		in = gz
	}
	body, err := io.ReadAll(in)
	if err != nil {
		return // the program went away
	}
	c.mu.Lock()
	c.sent[r.URL.Path] = append(c.sent[r.URL.Path], body)
	c.mu.Unlock()
	if r.URL.Path == "/v1/logs" {
		c.answer(w, r, body)
	}
}

func (c *rightsCollector) received(path string) [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]byte(nil), c.sent[path]...)
}

func rightsValue(v *commonpb.AnyValue) string {
	switch x := v.GetValue().(type) {
	case *commonpb.AnyValue_ArrayValue:
		var all []string
		for _, e := range x.ArrayValue.GetValues() {
			all = append(all, rightsValue(e))
		}
		return strings.Join(all, "\n")
	case *commonpb.AnyValue_StringValue:
		return x.StringValue
	default:
		return fmt.Sprint(v.GetIntValue())
	}
}

// records are the rights writes the export requests hold: "action resource verb
// code", each with the texts of its rights attributes. A request that was sent
// again is not counted again.
func (c *rightsCollector) records(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, raw := range c.received("/v1/logs") {
		var req collectorlogspb.ExportLogsServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatalf("SETUP: an export request is not one: %v", err)
		}
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				for _, lr := range sl.GetLogRecords() {
					a, access := map[string]string{}, ""
					for _, kv := range lr.GetAttributes() {
						a[kv.GetKey()] = rightsValue(kv.GetValue())
						if strings.HasPrefix(kv.GetKey(), "krateo.audit.access.") || strings.HasPrefix(kv.GetKey(), "krateo.audit.account.") {
							access += a[kv.GetKey()] + "\n"
						}
					}
					out[strings.Join([]string{a[krateoaudit.KeyAction], a[krateoaudit.KeyObjectResource], a[krateoaudit.KeyVerb],
						a[krateoaudit.KeyHTTPStatusCode]}, " ")] += access
				}
			}
		}
	}
	return out
}

// rightsWant are the records of all writes, each with the names it must hold.
func rightsWant() map[string][]string {
	want := map[string][]string{}
	for _, action := range []string{"call", "restaction"} {
		for _, resource := range rightsResources {
			names := []string{"User/" + rightsUser, "Group/" + rightsGroup, rightsRole}
			if !strings.HasSuffix(resource, "bindings") {
				names = []string{rightsRuleGroup + "/" + rightsRuleType}
			}
			if resource == "users" {
				names = []string{rightsGroup}
			}
			for _, w := range rightsWrites(resource, "") {
				verb := w.id
				if verb == "refused" {
					verb = "create"
				}
				want[fmt.Sprintf("%s %s %s %d", action, resource, verb, w.code)] = names
				if resource == "users" && verb == "delete" { // nobody has read the accounts, so there is no copy
					want[fmt.Sprintf("%s %s %s %d", action, resource, verb, w.code)] = nil
				}
			}
		}
	}
	return want
}

// rightsProgram is the running program.
type rightsProgram struct {
	url, out string // its address; the file that gets its stdout and stderr
	done     chan struct{}
	cmd      *exec.Cmd
	err      error // once done is closed
}

func startRightsProgram(t *testing.T, api, collector string, settings ...string) *rightsProgram {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	p := &rightsProgram{url: fmt.Sprintf("http://127.0.0.1:%d", port), out: filepath.Join(t.TempDir(), "output"), done: make(chan struct{})}
	out, err := os.Create(p.out)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = out.Close() }()
	p.cmd = exec.Command(os.Args[0], "-test.run", "^TestRightsRecordsProgram$", "-test.count=1", "-test.timeout=5m")
	p.cmd.Stdout, p.cmd.Stderr = out, out
	p.cmd.Env = append(os.Environ(), append([]string{
		rightsAPIEnv + "=" + api,
		fmt.Sprintf("PORT=%d", port),
		"CACHE_ENABLED=true",
		"AUTHN_NAMESPACE=" + e2eNS,
		"JWT_JWKS_URL=" + api + "/jwks",
		"URL_AUTHN=" + api,
		"URL_SELF=" + p.url,
		"OTEL_ENABLED=true",
		"OTEL_EXPORTER_OTLP_ENDPOINT=" + collector,
	}, settings...)...)
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.err = p.cmd.Wait(); close(p.done) }()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Kill()
			<-p.done
		}
	})
	return p
}

func (p *rightsProgram) output(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(p.out)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// until waits for ok, and fails with the end of the output when the program
// ends or does not get there.
func (p *rightsProgram) until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.After(2 * time.Minute)
	for !ok() {
		reason := ""
		select {
		case <-p.done:
			reason = fmt.Sprintf("the program ended (%v)", p.err)
		case <-deadline:
			reason = "2 minutes"
		case <-time.After(50 * time.Millisecond):
			continue
		}
		out := p.output(t)
		t.Fatalf("SETUP: no %s: %s; the output ends with\n%s", what, reason, out[max(0, len(out)-6000):])
	}
}

func (p *rightsProgram) do(t *testing.T, token, method string, q url.Values, contentType string, body map[string]any) int {
	t.Helper()
	var in io.Reader
	if body != nil {
		in = strings.NewReader(rightsText(t, body))
	}
	req, err := http.NewRequestWithContext(context.Background(), method, p.url+"/call?"+q.Encode(), in)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SETUP: %s /call: %v", method, err)
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

// vars is the program's /debug/vars.
func (p *rightsProgram) vars(t *testing.T, token string) string {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, p.url+"/debug/vars", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SETUP: /debug/vars: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("SETUP: /debug/vars answered %d, %v", resp.StatusCode, err)
	}
	return string(b)
}

// rightsFound are the lines of text that hold a planted name, in any case.
func rightsFound(text string) []string {
	var out []string
	for line := range strings.Lines(text) {
		if i := strings.Index(strings.ToLower(line), rightsPlanted); i >= 0 {
			out = append(out, fmt.Sprintf("%q", line[max(0, i-200):min(len(line), i+100)]))
		}
	}
	return out
}

func TestRightsRecords_TheNamesAreInTheAuditRecordOnly(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	b64 := base64.RawURLEncoding.EncodeToString
	jwks := fmt.Sprintf(`{"keys":[{"kty":"RSA","use":"sig","alg":"RS256","kid":%q,"n":%q,"e":%q}]}`,
		e2eKID, b64(key.N.Bytes()), b64(big.NewInt(int64(key.E)).Bytes()))
	token, err := jwtutil.CreateToken(jwtutil.CreateTokenOptions{Username: rightsCaller, Groups: []string{"okapi-team"},
		Duration: time.Hour, KeyID: e2eKID, PrivateKey: key, Principal: jwtutil.PrincipalHuman})
	if err != nil {
		t.Fatal(err)
	}

	accept := func(http.ResponseWriter, *http.Request, []byte) {}
	// A refusal repeats what it was sent, so the program holds the names in the
	// very error it reports.
	repeat := func(code int) func(http.ResponseWriter, *http.Request, []byte) {
		return func(w http.ResponseWriter, _ *http.Request, body []byte) {
			w.WriteHeader(code)
			_, _ = w.Write(body)
		}
	}
	debug, warn := []string{"LOG_LEVEL=debug"}, []string{"LOG_LEVEL=warn", "PRETTY_LOG=false"} // warn: as the chart ships it
	hang := func(_ http.ResponseWriter, r *http.Request, _ []byte) { <-r.Context().Done() }

	for _, c := range []struct {
		name     string
		settings []string
		answer   func(http.ResponseWriter, *http.Request, []byte)
		says     string // the line about it the program must write; "" for none
		back     bool   // the collector takes the records once that line is there
		part     bool   // some of the records reach the collector, and not all
		full     bool   // the export is held until every write is made, and the queue takes four
		keep     bool   // the run whose export requests are kept
	}{
		{name: "the collector takes them, debug", settings: debug, answer: accept, keep: true},
		{name: "the collector takes them, warn", settings: warn, answer: accept},
		{name: "the collector refuses, debug", settings: debug, answer: repeat(http.StatusBadRequest), says: lostLine},
		{name: "the collector refuses, warn", settings: warn, answer: repeat(http.StatusBadRequest), says: lostLine},
		{name: "the collector is never available", settings: debug, answer: repeat(http.StatusServiceUnavailable), says: lostLineFailed, part: true},
		{name: "the collector takes a part", settings: debug, says: lostLine, answer: func(w http.ResponseWriter, _ *http.Request, _ []byte) {
			out, _ := proto.Marshal(&collectorlogspb.ExportLogsServiceResponse{PartialSuccess: &collectorlogspb.ExportLogsPartialSuccess{
				RejectedLogRecords: 1, ErrorMessage: "refused: User/" + rightsUser + " Group/" + rightsGroup + " " + rightsRole}})
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(out)
		}},
		{name: "the collector hangs", settings: append([]string{"OTEL_EXPORTER_OTLP_TIMEOUT=2000"}, debug...), answer: hang, says: lostLineFailed, back: true},
		{name: "the collector drops the connection", settings: debug, says: lostLineFailed, back: true, answer: func(http.ResponseWriter, *http.Request, []byte) {
			panic(http.ErrAbortHandler)
		}},
		{name: "the queue is full", settings: append([]string{lostQueueEnv + "=4", "OTEL_EXPORTER_OTLP_TIMEOUT=300000"}, debug...), says: lostLine, part: true, full: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := newRightsAPI([]byte(jwks))
			api := httptest.NewServer(store)
			t.Cleanup(api.Close)
			store.seed(t, "v1", "secrets", e2eSecret(credsecret.SessionNames(rightsCaller)[0], api.URL, rightsCaller))
			store.seed(t, "v1", "namespaces", map[string]any{"metadata": map[string]any{"name": rightsNS}})
			store.seed(t, rightsRBAC, "clusterroles", map[string]any{"metadata": map[string]any{"name": "okapi-admin"},
				"rules": []any{map[string]any{"apiGroups": []string{"*"}, "resources": []string{"*"}, "verbs": []string{"*"}},
					map[string]any{"nonResourceURLs": []string{"/debug/*"}, "verbs": []string{"get"}}}})
			store.seed(t, rightsRBAC, "clusterrolebindings", map[string]any{"metadata": map[string]any{"name": "okapi-admin"},
				"roleRef":  map[string]any{"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": "okapi-admin"},
				"subjects": []any{map[string]any{"kind": "User", "apiGroup": "rbac.authorization.k8s.io", "name": rightsCaller}}})
			for _, resource := range rightsResources {
				store.seed(t, rightsTemplates, "restactions", rightsRESTAction(t, resource))
				for _, route := range []string{"call", "step"} {
					for _, w := range rightsWrites(resource, route) {
						if w.method != http.MethodPost {
							store.seed(t, rightsGV(resource), resource, rightsObject(resource, w.object, "get"))
						}
					}
				}
			}

			release := sync.OnceFunc(func() {})
			if c.back {
				held, fail := make(chan struct{}), c.answer
				release = sync.OnceFunc(func() { close(held) })
				c.answer = func(w http.ResponseWriter, r *http.Request, body []byte) {
					select {
					case <-held:
					default:
						fail(w, r, body)
					}
				}
			}
			if c.full {
				held := make(chan struct{})
				release = sync.OnceFunc(func() { close(held) })
				c.answer = func(_ http.ResponseWriter, r *http.Request, _ []byte) {
					select {
					case <-held:
					case <-r.Context().Done():
					}
				}
			}
			taken := &rightsCollector{answer: c.answer, sent: map[string][][]byte{}}
			collector := httptest.NewServer(taken)
			t.Cleanup(collector.Close)
			t.Cleanup(release)
			p := startRightsProgram(t, api.URL, collector.URL, c.settings...)
			p.until(t, "readiness of the RBAC copies", func() bool {
				resp, err := http.Get(p.url + "/readyz")
				if err != nil {
					return false
				}
				defer func() { _ = resp.Body.Close() }()
				var state struct {
					RBACSnapshotComplete bool `json:"rbacSnapshotComplete"`
				}
				return json.NewDecoder(resp.Body).Decode(&state) == nil && state.RBACSnapshotComplete
			})

			for _, resource := range rightsResources {
				for _, w := range rightsWrites(resource, "call") {
					q := url.Values{"apiVersion": {rightsGV(resource)}, "resource": {resource}, "name": {w.object}}
					if !strings.HasPrefix(resource, "cluster") {
						q.Set("namespace", rightsNS)
					}
					contentType := "application/json"
					if w.method == http.MethodPatch {
						contentType = "application/merge-patch+json"
					}
					want := http.StatusOK // snowplow answers every accepted write 200
					if w.code == http.StatusForbidden {
						want = w.code
					}
					if code := p.do(t, token, w.method, q, contentType, w.body); code != want {
						t.Fatalf("SETUP: %s of %s by /call answered %d, want %d", w.id, resource, code, want)
					}
				}
				q := url.Values{"apiVersion": {rightsTemplates}, "resource": {"restactions"}, "namespace": {rightsNS}, "name": {"okapi-" + resource}}
				if code := p.do(t, token, http.MethodGet, q, "", nil); code != http.StatusOK {
					t.Fatalf("SETUP: the RESTAction for %s answered %d", resource, code)
				}
			}
			want := rightsWant()
			if n := store.written(); n != len(want) {
				t.Fatalf("SETUP: %d writes reached the API server, want %d", n, len(want))
			}
			if !c.back {
				release()
			}
			// Read while the program runs, after every write.
			vars := p.vars(t, token)
			if c.says != "" {
				p.until(t, "line: "+c.says, func() bool { return strings.Contains(p.output(t), c.says) })
			}
			release()
			if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case <-p.done:
			case <-time.After(2 * time.Minute):
				t.Fatal("SETUP: the program did not end within 2 minutes of its SIGTERM")
			}
			output := p.output(t)
			if p.err != nil {
				t.Fatalf("SETUP: the program ended with %v:\n%s", p.err, output[max(0, len(output)-6000):])
			}

			if strings.Contains(output, lostLineNoList) {
				t.Errorf("SETUP: the start waited for a list the API server of this test does not give: the output says %q", lostLineNoList)
			}

			// The control: the records hold the names.
			got := taken.records(t)
			missing := 0
			for what, names := range want {
				access, recorded := got[what]
				if !recorded {
					missing++
					if !c.part {
						t.Errorf("RED: no record of: %s", what)
					}
					continue
				}
				for _, name := range names {
					if !strings.Contains(access, name) {
						t.Errorf("RED: the record of %s does not name %s:\n%s", what, name, access)
					}
				}
			}
			if bytes.Contains(bytes.ToLower(bytes.Join(taken.received("/v1/logs"), nil)), []byte(rightsPassword)) {
				t.Error("RED: a record says something of an account's password")
			}
			if c.part && (missing == 0 || missing == len(want)) {
				t.Errorf("SETUP: %d of %d records did not reach the collector, want some and not all", missing, len(want))
			}

			// Plain logs.
			for _, line := range []string{lostLineFailed, lostLine, lostLineAtEnd} {
				if c.says == "" && strings.Contains(output, line) {
					t.Errorf("RED: every record was taken, and the output says %q", line)
				}
			}
			if c.part && !c.full && !strings.Contains(output, lostLineAtEnd) {
				t.Errorf("SETUP: the output does not say %q", lostLineAtEnd)
			}
			if !strings.Contains(output, "PASS") || c.settings[len(c.settings)-1] == "LOG_LEVEL=debug" && !strings.Contains(output, "endpoint call done") {
				t.Error("SETUP: the output is not the whole program's")
			}
			if found := rightsFound(output); len(found) > 0 {
				t.Errorf("RED: %d lines of the program's output hold a planted name, the first ones:\n%s", len(found), strings.Join(found[:min(5, len(found))], "\n"))
			}

			// /debug/vars, which counted these records.
			if !strings.Contains(vars, `"snowplow_audit_incomplete_total"`) {
				t.Error("SETUP: /debug/vars has no count of the audit records")
			}
			if found := rightsFound(vars); len(found) > 0 {
				t.Errorf("RED: /debug/vars holds a planted name in %d places, the first ones:\n%s", len(found), strings.Join(found[:min(5, len(found))], "\n"))
			}

			// Spans and metrics: every text of the export requests, so names,
			// attributes, events, links and labels.
			for path, controls := range map[string][]string{"/v1/traces": {"POST /call", "restaction.stage"}, "/v1/metrics": {"snowplow"}} {
				all := bytes.Join(taken.received(path), []byte("\n"))
				for _, control := range controls {
					if !bytes.Contains(all, []byte(control)) {
						t.Errorf("SETUP: %s got no %q", path, control)
					}
				}
				if found := rightsFound(string(all)); len(found) > 0 {
					t.Errorf("RED: %s holds a planted name in %d places, the first ones:\n%s", path, len(found), strings.Join(found[:min(5, len(found))], "\n"))
				}
			}

			if dir := os.Getenv(rightsRawEnv); dir != "" && c.keep {
				rightsKeep(t, dir, taken.received("/v1/logs"), len(want))
			}
		})
	}
}

// rightsKeep writes the export requests to dir, one file each.
func rightsKeep(t *testing.T, dir string, requests [][]byte, writes int) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	records := 0
	for i, raw := range requests {
		var req collectorlogspb.ExportLogsServiceRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			t.Fatal(err)
		}
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				records += len(sl.GetLogRecords())
			}
		}
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("logs-%03d.pb", i+1)), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	format := fmt.Sprintf("Each .pb file is the body of one POST to /v1/logs as the collector received it: a binary protobuf ExportLogsServiceRequest, "+
		"Content-Type application/x-protobuf, not compressed; %d files, %d records in all, %d of them of rights writes; every name is invented.\n", len(requests), records, writes)
	if err := os.WriteFile(filepath.Join(dir, "FORMAT.txt"), []byte(format), 0o644); err != nil {
		t.Fatal(err)
	}
}
