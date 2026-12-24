package main

// main_lost_records_test.go: an audit record that does not reach the collector is
// said in the log, at the level the chart ships.
//
// The whole program runs: main() in a process of its own, with its real log handler,
// OTLP exporter, routes and login, against an API server and a collector of the
// test's. Two things are not as in a pod: where the API server is
// (credhttp.SetInClusterConfigForTest), and plumbing's test mode, without which a
// credential's server URL is replaced by the cluster's.

import (
	"compress/gzip"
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
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	collectorlogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/proto"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
)

// lostAPIEnv makes TestLostRecordsProgram the program, with the API server at its
// value.
const lostAPIEnv = "SNOWPLOW_TEST_LOST_RECORDS_API"

// TestLostRecordsProgram is the program: main(), until it gets a SIGTERM.
func TestLostRecordsProgram(t *testing.T) {
	api := os.Getenv(lostAPIEnv)
	if api == "" {
		t.Skip("the process TestLostRecords_TheLogSaysSo starts")
	}
	env.SetTestMode(true)
	credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) {
		return &rest.Config{Host: api, BearerToken: "service-account"}, nil
	})
	main()
}

// lostAPI is an API server that has the caller's credential and takes every
// ConfigMap.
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
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, e2eCreated)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","reason":"NotFound","code":404}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// lostDropped is the program's line about records a full queue dropped.
var lostDropped = regexp.MustCompile(`"level":"WARN","msg":"otel sdk warning"[^\n]*"what":"dropped log records","dropped":([0-9]+)`)

func TestLostRecords_TheLogSaysSo(t *testing.T) {
	const exportFailed = `"level":"WARN","msg":"otel export/sdk error"`
	const writes = 20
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

	for _, c := range []struct {
		name     string
		settings []string
		hold     bool // the collector answers when every write is made
		code     int  // what it answers
		failed   bool // the log says that an export failed
	}{
		{"the queue is full", []string{"OTEL_BLRP_SCHEDULE_DELAY=200", "OTEL_BLRP_MAX_QUEUE_SIZE=4",
			"OTEL_EXPORTER_OTLP_TIMEOUT=300000", "OTEL_BLRP_EXPORT_TIMEOUT=300000"}, true, http.StatusOK, false},
		{"the last export is refused", []string{"OTEL_BLRP_SCHEDULE_DELAY=3600000"}, false, http.StatusBadRequest, true},
		{"nothing is lost", []string{"OTEL_BLRP_SCHEDULE_DELAY=3600000"}, false, http.StatusOK, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			held := make(chan struct{})
			release := sync.OnceFunc(func() { close(held) })
			if !c.hold {
				release()
			}
			var mu sync.Mutex
			sent := 0 // records the collector was sent
			collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/logs" {
					return // spans and metrics
				}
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
				var req collectorlogspb.ExportLogsServiceRequest
				if err != nil || proto.Unmarshal(raw, &req) != nil {
					http.Error(w, "not an export request", http.StatusBadRequest)
					return
				}
				mu.Lock()
				for _, rl := range req.GetResourceLogs() {
					for _, sl := range rl.GetScopeLogs() {
						sent += len(sl.GetLogRecords())
					}
				}
				mu.Unlock()
				select {
				case <-held:
					w.WriteHeader(c.code)
				case <-r.Context().Done():
				}
			}))
			t.Cleanup(collector.Close)
			t.Cleanup(release)
			api := lostAPI(t, jwks)

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			port := ln.Addr().(*net.TCPAddr).Port
			_ = ln.Close()
			url, path := fmt.Sprintf("http://127.0.0.1:%d", port), filepath.Join(t.TempDir(), "output")
			out, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = out.Close() }()
			output := func() string {
				b, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				return string(b)
			}
			end := func() string { s := output(); return s[max(0, len(s)-6000):] }

			cmd := exec.Command(os.Args[0], "-test.run", "^TestLostRecordsProgram$", "-test.count=1", "-test.timeout=5m")
			cmd.Stdout, cmd.Stderr = out, out
			cmd.Env = append(append(os.Environ(), lostAPIEnv+"="+api.URL, fmt.Sprintf("PORT=%d", port), "CACHE_ENABLED=false",
				"AUTHN_NAMESPACE="+e2eNS, "JWT_JWKS_URL="+api.URL+"/jwks", "URL_AUTHN="+api.URL, "URL_SELF="+url,
				"OTEL_ENABLED=true", "OTEL_EXPORTER_OTLP_ENDPOINT="+collector.URL, "LOG_LEVEL=warn", "PRETTY_LOG=false"), c.settings...)
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			var exit error // once done is closed
			done := make(chan struct{})
			go func() { exit = cmd.Wait(); close(done) }()
			t.Cleanup(func() { _ = cmd.Process.Kill(); <-done })

			deadline := time.After(2 * time.Minute)
			for ready := false; !ready; {
				if resp, err := http.Get(url + "/readyz"); err == nil {
					_ = resp.Body.Close()
					ready = resp.StatusCode == http.StatusOK
				}
				select {
				case <-done:
					t.Fatalf("SETUP: the program ended (%v):\n%s", exit, end())
				case <-deadline:
					t.Fatalf("SETUP: not ready within 2 minutes:\n%s", end())
				case <-time.After(50 * time.Millisecond):
				}
			}
			for range writes {
				req, err := http.NewRequest(http.MethodPost, url+"/call?"+e2eCMQuery, strings.NewReader(e2eCM))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+token)
				req.Header.Set("Content-Type", "application/json")
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("SETUP: a write answered %d:\n%s", resp.StatusCode, end())
				}
			}
			mu.Lock()
			early := sent
			mu.Unlock()
			if !c.hold && early != 0 {
				t.Fatalf("SETUP: %d records were exported before the end", early)
			}
			release()
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case <-done:
			case <-time.After(2 * time.Minute):
				t.Fatalf("SETUP: the program did not end within 2 minutes of its SIGTERM:\n%s", end())
			}
			if exit != nil {
				t.Fatalf("SETUP: the program ended with %v:\n%s", exit, end())
			}

			log := output()
			mu.Lock()
			missing := writes - sent
			mu.Unlock()
			if c.hold != (missing > 0) || missing == writes {
				t.Fatalf("SETUP: %d of %d records were never sent, want some of them only with a full queue", missing, writes)
			}
			said := 0
			for _, m := range lostDropped.FindAllStringSubmatch(log, -1) {
				n, _ := strconv.Atoi(m[1])
				said += n
			}
			if said != missing {
				t.Errorf("RED: the log says that %d records were dropped, and %d were:\n%s", said, missing, end())
			}
			if got := strings.Contains(log, exportFailed); got != c.failed {
				t.Errorf("RED: the log says that an export failed: %t, want %t:\n%s", got, c.failed, end())
			}
		})
	}
}
