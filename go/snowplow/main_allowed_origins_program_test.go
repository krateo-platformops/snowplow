//go:build linux || darwin

package main

// main_allowed_origins_program_test.go: CORS_ALLOWED_ORIGINS through main() itself, in
// a process of its own (TestSignInUnknown_ProgramHelper).

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

// With a wrong entry the program ends with code 1 and names it. The control gets past
// that to the next refusal of the start, a missing JWKS URL.
func TestAllowedOrigins_ProgramRefusesAWrongEntry(t *testing.T) {
	for _, c := range []struct {
		setting string
		want    []string
	}{
		{aoPortal + ",https://wrong.example.com/", []string{"https://wrong.example.com/", "is not an origin", "CORS_ALLOWED_ORIGINS"}},
		{aoPortal + ",*", []string{"has to be the only one", "CORS_ALLOWED_ORIGINS"}},
		{aoPortal, []string{"no JWKS URL"}},
		{"", []string{"no JWKS URL"}},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSignInUnknown_ProgramHelper$")
		cmd.Env = append(os.Environ(), siuProgramEnv+"=1", "PORT=0", "JWT_JWKS_URL=", "URL_AUTHN=", "OTEL_ENABLED=false", "CORS_ALLOWED_ORIGINS="+c.setting)
		out, err := cmd.CombinedOutput()
		cancel()
		var ended *exec.ExitError
		if !errors.As(err, &ended) || ended.ExitCode() != 1 {
			t.Errorf("RED: with %q the program ended with %v, want exit code 1:\n%s", c.setting, err, out)
		}
		for _, want := range c.want {
			if !strings.Contains(string(out), want) {
				t.Errorf("RED: with %q the program does not say %q:\n%s", c.setting, want, out)
			}
		}
		if refused, next := strings.Contains(string(out), "invalid allowed origins"), strings.Contains(string(out), "no JWKS URL"); refused == next {
			t.Errorf("RED: with %q the program refuses the origins: %v, and goes on to the next check: %v", c.setting, refused, next)
		}
	}
}

// The running program gives its answers to pages of the listed origins only.
func TestAllowedOrigins_ProgramUsesTheList(t *testing.T) {
	pub := debugAuthTestPrivateKey.PublicKey
	jwks := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(rw, `{"keys":[{"kty":"RSA","use":"sig","alg":"RS256","kid":%q,"n":%q,"e":%q}]}`, debugAuthTestKeyID,
			base64.RawURLEncoding.EncodeToString(pub.N.Bytes()), base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes()))
	}))
	t.Cleanup(jwks.Close)
	t.Setenv("CORS_ALLOWED_ORIGINS", aoPortal+", "+aoOther)
	base := siuProgram(t, jwks.URL, "")
	for origin, want := range map[string][]string{aoPortal: {aoPortal}, aoOther: {aoOther}, "https://elsewhere.example.com": nil, "": nil} {
		req, err := http.NewRequest(http.MethodGet, base+"/health", nil)
		if err != nil {
			t.Fatal(err)
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if got := resp.Header.Values("Access-Control-Allow-Origin"); resp.StatusCode != http.StatusOK || !slices.Equal(got, want) || !aoVaryOrigin(resp.Header) {
			t.Errorf("RED: /health for a page of %q: %d, Allow-Origin %q, Vary %q, want 200, %q and Origin", origin, resp.StatusCode, got, resp.Header.Values("Vary"), want)
		}
	}
}
