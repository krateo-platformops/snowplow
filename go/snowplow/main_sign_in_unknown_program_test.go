//go:build linux || darwin

package main

// main_sign_in_unknown_program_test.go — main_sign_in_unknown_test.go through
// main() itself, in a process of its own. Unix only: it asks the kernel which port
// the program got.

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	xenv "github.com/krateo-platformops/plumbing/env"
)

const siuProgramEnv = "SNOWPLOW_TEST_RUN_PROGRAM"

// TestSignInUnknown_ProgramHelper is main() in a process of its own.
func TestSignInUnknown_ProgramHelper(t *testing.T) {
	if os.Getenv(siuProgramEnv) != "1" {
		t.Skip("run by TestSignInUnknown_TheProgramWithoutAWatcher")
	}
	xenv.SetTestMode(false)
	go siuReportPort()
	os.Args = []string{"snowplow"}
	main()
}

// siuReportPort writes the port the program listens on to file 3, the pipe the
// parent handed over. The program is told to take any free port (PORT=0) and has
// no need to say which; this process asks the kernel for its one listening socket.
func siuReportPort() {
	for ; ; time.Sleep(5 * time.Millisecond) {
		for fd := 4; fd < 1024; fd++ {
			if on, err := syscall.GetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_ACCEPTCONN); err != nil || on == 0 {
				continue
			}
			port := 0
			switch a, _ := syscall.Getsockname(fd); a := a.(type) {
			case *syscall.SockaddrInet4:
				port = a.Port
			case *syscall.SockaddrInet6:
				port = a.Port
			}
			if port != 0 {
				pipe := os.NewFile(3, "port")
				fmt.Fprintln(pipe, port)
				pipe.Close()
				return
			}
		}
	}
}

// main() outside a cluster: cache on, no watcher, so nobody ever asks for the
// Secrets. The pod is ready and says it cannot tell; without a namespace to read
// it answers as before, except to the question whether the sign-in still stands.
func TestSignInUnknown_TheProgramWithoutAWatcher(t *testing.T) {
	pub := debugAuthTestPrivateKey.PublicKey
	jwks := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(rw, `{"keys":[{"kty":"RSA","use":"sig","alg":"RS256","kid":%q,"n":%q,"e":%q}]}`, debugAuthTestKeyID,
			base64.RawURLEncoding.EncodeToString(pub.N.Bytes()), base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes()))
	}))
	t.Cleanup(jwks.Close)
	tok := s1934MainToken(t, i1362Operator.user, i1362Operator.groups, time.Now().Add(-time.Minute))

	for _, c := range []struct {
		name, ns string
		want     map[string]int
	}{
		{"a namespace to read", siuNS, map[string]int{
			"GET /refreshes": 503, "POST /refreshes": 503, "GET /debug/vars": 503, "GET /health": 200, "GET /readyz": 200}},
		{"CONTROL: no namespace", "", map[string]int{
			"GET /refreshes": 503, "GET /refreshes?sub=": 400, "GET /health": 200, "GET /readyz": 200}},
	} {
		t.Run(c.name, func(t *testing.T) {
			base := siuProgram(t, jwks.URL, c.ns)
			for route, want := range c.want {
				method, path, _ := strings.Cut(route, " ")
				req, err := http.NewRequest(method, base+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+tok)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				body, _ := io.ReadAll(resp.Body)
				resp.Body.Close()
				if resp.StatusCode != want {
					t.Errorf("RED: %s = %d, want %d: %s", route, resp.StatusCode, want, body)
				}
				// /debug answers another 503 when the caller's grant cannot be evaluated.
				if want == http.StatusServiceUnavailable && resp.Header.Get("Retry-After") != "5" {
					t.Errorf("RED: %s: a 503 without Retry-After is another one: %s", route, body)
				}
			}
		})
	}
}

// siuProgram starts the program and waits until it is ready.
func siuProgram(t *testing.T, jwksURL, ns string) (base string) {
	t.Helper()
	said, tell, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer said.Close()
	defer tell.Close()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSignInUnknown_ProgramHelper$", "-test.timeout=5m")
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "KUBERNETES_SERVICE_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, siuProgramEnv+"=1", "PORT=0", "JWT_JWKS_URL="+jwksURL, "URL_AUTHN="+jwksURL,
		"AUTHN_NAMESPACE="+ns, "CACHE_ENABLED=true", "RESOLVED_CACHE_ENABLED=true", "REFRESH_SSE_ENABLED=", "OTEL_ENABLED=false")
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	cmd.ExtraFiles = []*os.File{tell} // its file 3
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() { _ = cmd.Wait(); close(ended) }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-ended
		if t.Failed() {
			t.Logf("the program's output:\n%s", out.String())
		}
	})
	tell.Close() // so that the end of the program ends the wait below
	port, err := bufio.NewReader(said).ReadString('\n')
	if err != nil {
		t.Fatalf("the program ended without listening: %v", err)
	}
	base = "http://127.0.0.1:" + strings.TrimSpace(port)
	siuWait(t, "the program to be ready", func() bool {
		select {
		case <-ended:
			t.Fatal("the program ended")
		default:
		}
		resp, err := http.Get(base + "/readyz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
	return base
}
