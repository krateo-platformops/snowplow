package middleware_test

import (
	"crypto/rsa"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jwtutil"

	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

const (
	fetchFailed    = "auth.key_set_fetch_failed"
	keyUnavailable = "auth.signing_key_unavailable"
)

// keyLogs collects, at every level, what the process and the requests log.
func keyLogs(t *testing.T) *syncBuf1686 {
	t.Helper()
	middleware.ForgetSigningKeyWarnForTest()
	logs := &syncBuf1686{}
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(before) })
	return logs
}

// keyRequest is a request with tok whose own logger is the process's.
func keyRequest(tok string) *http.Request {
	req := knpRequest(tok)
	return req.WithContext(xcontext.BuildContext(req.Context(), xcontext.WithLogger(slog.Default())))
}

// keyLines are the lines of level and msg.
func keyLines(t *testing.T, logs *syncBuf1686, level, msg string) (found []string) {
	t.Helper()
	for _, l := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var line struct{ Level, Msg string }
		if err := json.Unmarshal([]byte(l), &line); err != nil {
			t.Fatalf("not a line of the log: %q (%v)", l, err)
		}
		if line.Level == level && line.Msg == msg {
			found = append(found, l)
		}
	}
	return found
}

// everyFetch makes a key source fetch on every request.
var everyFetch = []jwtutil.JWKSOption{jwtutil.WithJWKSCacheTTL(time.Nanosecond), jwtutil.WithJWKSMinRefreshInterval(time.Nanosecond)}

// While authn's signing key cannot be fetched, the 503 of every route says the
// same fixed text: nothing of what the key's server said, and not its address. A
// client that looks for "forbidden" would take the outage for a refusal. What the
// key's server said is on one WARN of the log, and no line of any level holds a
// part of the token, its key id or anybody's name.
func TestSigningKeyUnavailable_TheAnswerNamesNoDetailTheLogDoes(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")
	answers := func(status int, body string) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	other := &knpJWKS{}
	other.publish(map[string]*rsa.PublicKey{"key-2": &knpKey(t).PublicKey})
	otherURL := other.serve(t)
	issued := time.Now()
	tok := knpMint(t, knpKey(t), "key-1", &issued)

	// The body and the headers of plumbing's own 503 for the fixed text.
	want := httptest.NewRecorder()
	_ = response.ServiceUnavailable(want, errors.New("token signing key unavailable"))

	routes := append(knpMiddlewares[:len(knpMiddlewares):len(knpMiddlewares)], struct {
		name string
		mk   func(jwtutil.KeySource) func(http.Handler) http.Handler
	}{"DebugAuth", func(k jwtutil.KeySource) func(http.Handler) http.Handler { return middleware.DebugAuth(k) }})
	for _, c := range []struct{ name, url, msg, detail string }{
		{"the server refuses", answers(http.StatusForbidden, ""), fetchFailed, `"http_status":403`},
		{"the server sends no key set", answers(http.StatusOK, `{"keys":[]}`), fetchFailed, `"http_status":200`},
		{"the server is gone", gone.URL, fetchFailed, "connection refused"},
		{"the set does not hold the key yet", otherURL, keyUnavailable, "does not hold the token's key"},
	} {
		for _, mw := range routes {
			t.Run(c.name+"/"+mw.name, func(t *testing.T) {
				logs := keyLogs(t)
				rec, reached := p1076Serve(mw.mk(credhttp.JWKSKeySource(c.url, 5*time.Second)), keyRequest(tok))

				if reached || rec.Code != http.StatusServiceUnavailable {
					t.Fatalf("want 503; code=%d reached=%v body=%s", rec.Code, reached, rec.Body.String())
				}
				if rec.Body.String() != want.Body.String() {
					t.Errorf("RED: the 503 names a detail:\n got  %s\n want %s", rec.Body.String(), want.Body.String())
				}
				got, wanted := rec.Result().Header, want.Result().Header
				if len(got) != len(wanted) || got.Get("Content-Type") != wanted.Get("Content-Type") {
					t.Errorf("headers = %v, want %v", got, wanted)
				}

				warns := append(keyLines(t, logs, "WARN", fetchFailed), keyLines(t, logs, "WARN", keyUnavailable)...)
				if len(warns) != 1 || !strings.Contains(warns[0], `"`+c.msg+`"`) || !strings.Contains(warns[0], c.detail) {
					t.Errorf("RED: want one WARN %s with %q, got %q", c.msg, c.detail, warns)
				}
				for _, part := range append(strings.Split(tok, "."), "key-1", "userA", "devs") {
					if strings.Contains(logs.String(), part) {
						t.Errorf("RED: the log holds %q of the token: %s", part, logs)
					}
				}
			})
		}
	}
}

// A token can name any key id: the check of the signature comes
// after the search for the key. A thousand of them make one WARN, whether authn
// answers or not and even when every request fetches, and no line of any level
// holds a key id.
func TestSigningKeyUnavailable_MadeUpKeyIDsDoNotFillTheLog(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")
	const n = 1000
	stranger := knpKey(t)
	for _, c := range []struct {
		name string
		down bool
		msg  string
		opts []jwtutil.JWKSOption
	}{
		{"authn answers", false, keyUnavailable, nil},
		{"authn answers, every request fetches", false, keyUnavailable, everyFetch},
		{"authn is down", true, fetchFailed, nil},
		{"authn is down, every request fetches", true, fetchFailed, everyFetch},
	} {
		t.Run(c.name, func(t *testing.T) {
			authn := &knpJWKS{}
			authn.publish(map[string]*rsa.PublicKey{"key-2": &knpKey(t).PublicKey})
			if c.down {
				authn.fail()
			}
			h := middleware.RefreshAuth(credhttp.JWKSKeySource(authn.serve(t), 5*time.Second, c.opts...))
			logs := keyLogs(t)
			for i := range n {
				issued := time.Now()
				rec, _ := p1076Serve(h, keyRequest(knpMint(t, stranger, fmt.Sprintf("made-up-%d", i), &issued)))
				if rec.Code != http.StatusServiceUnavailable {
					t.Fatalf("request %d: code=%d, want 503", i, rec.Code)
				}
			}
			warns := append(keyLines(t, logs, "WARN", fetchFailed), keyLines(t, logs, "WARN", keyUnavailable)...)
			if len(warns) != 1 || !strings.Contains(warns[0], `"`+c.msg+`"`) {
				t.Errorf("RED: %d requests made %d WARN lines, want one %s", n, len(warns), c.msg)
			}
			if all := len(warns) + len(keyLines(t, logs, "DEBUG", keyUnavailable)); all < n {
				t.Errorf("%d lines at any level for %d requests: the log was not read whole", all, n)
			}
			if strings.Contains(logs.String(), "made-up") {
				t.Error("RED: the log holds a key id out of a token")
			}
		})
	}
}

// An outage of authn is one WARN however many fetches fail, and the next outage
// after a good fetch is one again, also while the key of the earlier set still
// serves.
func TestSigningKeyUnavailable_EachOutageIsOneWarn(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "false")
	key := knpKey(t)
	authn := &knpJWKS{}
	authn.fail()
	h := middleware.RefreshAuth(credhttp.JWKSKeySource(authn.serve(t), 5*time.Second, everyFetch...))
	logs := keyLogs(t)
	issued := time.Now()
	tok := knpMint(t, key, "key-1", &issued)
	send := func(want int) {
		t.Helper()
		for range 3 {
			if rec, _ := p1076Serve(h, keyRequest(tok)); rec.Code != want {
				t.Fatalf("code=%d, want %d: %s", rec.Code, want, rec.Body.String())
			}
		}
	}
	warns := func(when string, want int) {
		t.Helper()
		if got := len(keyLines(t, logs, "WARN", fetchFailed)); got != want {
			t.Errorf("RED: %d WARN lines after %s, want %d", got, when, want)
		}
	}

	send(http.StatusServiceUnavailable)
	warns("the first outage", 1)
	authn.publish(map[string]*rsa.PublicKey{"key-1": &key.PublicKey})
	send(http.StatusOK)
	warns("the recovery", 1)
	authn.fail()
	send(http.StatusOK) // with the key it still holds
	warns("the second outage", 2)
	if got := len(keyLines(t, logs, "DEBUG", fetchFailed)); got != 4 {
		t.Errorf("%d DEBUG lines for the other failed fetches, want 4", got)
	}
}
