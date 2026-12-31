package credhttp

// key_set.go: the key source JWKSKeySource hands out, and its line in the log
// when authn's key set cannot be fetched. A line is written per FETCH, not per
// request: jwtutil fetches at most once per its refresh interval, whatever key
// ids the callers' tokens name. The first failed fetch is a WARN, further ones
// are DEBUG, and after a good one the next failure is a WARN again. The line says
// what authn's side answered. jwtutil's own error is not logged: it can hold the
// key id, which is text out of a token nobody has verified.

import (
	"crypto/rsa"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/krateo-platformops/plumbing/jwtutil"

	"github.com/krateo-platformops/snowplow/internal/redact"
)

// keySet is a jwtutil.KeySource. It is also the transport of its source's
// client, so it sees what each fetch was answered. The source holds a lock of its
// own while it fetches, so mu makes nobody wait longer.
type keySet struct {
	source *jwtutil.JWKSKeySource
	next   http.RoundTripper

	mu      sync.Mutex
	req     *http.Request // the last request of the fetch in this call, nil: none
	status  int
	err     error
	failing bool // the latest fetch failed
}

// noKeyID is a key id nobody publishes.
const noKeyID = "-"

func (s *keySet) PublicKey(kid string) (*rsa.PublicKey, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.req = nil
	key, err := s.source.PublicKey(kid)
	if s.req != nil {
		s.noteFetch()
	}
	return key, err
}

// noteFetch logs a fetch that gave no key set. An answer of 200 can still be none:
// then the source is asked for a key nobody has, and only behind a good fetch does it
// say that a set lacks it (KeySetLacksKey). It does not fetch again for that within
// its interval.
func (s *keySet) noteFetch() {
	if s.err == nil && s.status == http.StatusOK {
		if _, err := s.source.PublicKey(noKeyID); KeySetLacksKey(err) {
			s.failing = false
			return
		}
	}
	level := slog.LevelWarn
	if s.failing {
		level = slog.LevelDebug
	}
	s.failing = true
	if s.err != nil {
		slog.LogAttrs(s.req.Context(), level, "auth.key_set_fetch_failed",
			slog.String("subsystem", "auth"), redact.UpstreamErr(s.err))
		return
	}
	slog.LogAttrs(s.req.Context(), level, "auth.key_set_fetch_failed",
		slog.String("subsystem", "auth"), slog.Int("http_status", s.status))
}

// RoundTrip notes the answer. It runs inside PublicKey, under mu.
func (s *keySet) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := s.next.RoundTrip(req)
	s.req, s.status, s.err = req, 0, err
	if resp != nil {
		s.status = resp.StatusCode
	}
	return resp, err
}

// KeySetLacksKey reports whether err says that a key set which was fetched does
// not hold the token's key. For any other error the key set itself is missing.
func KeySetLacksKey(err error) bool {
	// NotPublished changes this one error only, for a token older than the set.
	return errors.Is(jwtutil.NotPublished(err, time.Unix(1, 0)), jwtutil.ErrKeyNotPublished)
}
