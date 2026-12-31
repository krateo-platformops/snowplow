// secrets_watch_stream.go — whether the Secrets are being followed right now, for
// the one question whose answer must not come from an old copy (SecretsCurrent;
// docs/howto-frontend-live-refresh-sse.md §12).
//
// It looks at the requests themselves, because client-go doesn't report every break:
// after a refused
// connection or a 429 it tries the watch again and again, and after a connection
// that is closed at once it hands out an empty watch without an error
// (rest.Request.Watch). And a new
// list is a watch as well (sendInitialEvents): until its closing bookmark the copy is
// the one from before. The copy counts as followed while:
//
//   - the answer to the watch is being read now (secretsStream), and
//   - since the copy was made no request failed, no watch ended other than by the
//     server's own orderly end, and no new list was asked for (secretsGap). A watch
//     that goes on after an orderly end is no new list. That state ends as
//     secretsWatchBrokenAt does: with a copy made after the reflector's position
//     has moved on (secretsListedSince).
//
// A connection that dies without a word is ended by client-go's HTTP/2 health check:
// 30 s without a frame, then 15 s for the answer to a ping
// (HTTP2_READ_IDLE_TIMEOUT_SECONDS, HTTP2_PING_TIMEOUT_SECONDS). There is no timer
// here.
//
// Nothing else reads this.
package cache

import (
	"io"
	"net/http"
	"sync/atomic"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"
)

var (
	// secretsStream is the watch's answer while it is being read, else nil.
	secretsStream atomic.Pointer[secretsWatchStream]
	// secretsGap is the reflector's position at the latest break, nil while the
	// published copy has none behind it. Only rebuildSecretsSnapshot clears it.
	secretsGap atomic.Pointer[secretsWatchError]
	// secretsStreamCut: a watch ended early, and the reflector has asked nothing
	// since. Its position is read when it asks again: until then an event that
	// had arrived may still move it.
	secretsStreamCut atomic.Bool
)

// SecretsCurrent reports whether the published copy of the Secrets follows the
// apiserver at this moment: SecretsCacheServable, and the file header's two
// conditions. Ask it BEFORE the copy is read. Lock-free while there was no break.
func SecretsCurrent() bool {
	if !SecretsCacheServable() || secretsStream.Load() == nil {
		return false
	}
	gap := secretsGap.Load()
	if gap == nil {
		return true
	}
	if secretsListedSince(secretsInformerHandlePtr.Load(), gap) {
		scheduleSecretsRebuild() // a position that moved without a change sends no event
	}
	return false
}

// followSecretsWatch returns a copy of rc whose requests are looked at as the file
// header says. It is for the client of the Secrets informer alone, whose requests
// are its reflector's: one at a time.
func followSecretsWatch(rc *rest.Config) *rest.Config {
	if rc == nil {
		return nil
	}
	cfg := rest.CopyConfig(rc)
	cfg.WrapTransport = transport.Wrappers(cfg.WrapTransport, func(rt http.RoundTripper) http.RoundTripper {
		return &secretsRoundTripper{next: rt}
	})
	return cfg
}

type secretsRoundTripper struct{ next http.RoundTripper }

// WrappedRoundTripper lets client-go unwrap the chain (reflector_path.go).
func (rt *secretsRoundTripper) WrappedRoundTripper() http.RoundTripper { return rt.next }

func (rt *secretsRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	q := req.URL.Query()
	watch := q.Get("watch") == "true"
	list := !watch || q.Get("sendInitialEvents") == "true"
	if cut := secretsStreamCut.Swap(false); cut || list {
		noteSecretsGap()
	}
	resp, err := rt.next.RoundTrip(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		noteSecretsGap()
		return resp, err
	}
	if watch {
		s := &secretsWatchStream{ReadCloser: resp.Body}
		resp.Body = s
		secretsStream.Store(s)
	}
	return resp, nil
}

// noteSecretsGap records a break at the reflector's position.
func noteSecretsGap() {
	if h := secretsInformerHandlePtr.Load(); h != nil && h.received != nil {
		secretsGap.Store(&secretsWatchError{position: h.received()})
	}
}

// secretsWatchStream is the body of a watch's answer. It stops being secretsStream
// with its first error or when it is closed. io.EOF is the server's own end (it
// closes every watch after some minutes): nothing is missing then, and the next
// watch goes on from there. Any other end is a cut.
type secretsWatchStream struct {
	io.ReadCloser
	ended atomic.Bool
}

func (s *secretsWatchStream) Read(p []byte) (int, error) {
	n, err := s.ReadCloser.Read(p)
	if err != nil {
		s.end(err == io.EOF)
	}
	return n, err
}

func (s *secretsWatchStream) Close() error {
	s.end(false)
	return s.ReadCloser.Close()
}

func (s *secretsWatchStream) end(orderly bool) {
	if s.ended.Swap(true) {
		return
	}
	if !orderly {
		secretsStreamCut.Store(true) // before the stream goes, so that the next one finds it
	}
	secretsStream.CompareAndSwap(s, nil)
}

// resetSecretsStreamForTest forgets what was seen; followed says whether the watch
// counts as being read, for a test without a connection. TEST-ONLY.
func resetSecretsStreamForTest(followed bool) {
	secretsStreamCut.Store(false)
	secretsGap.Store(nil)
	if followed {
		secretsStream.Store(&secretsWatchStream{})
		return
	}
	secretsStream.Store(nil)
}

// SetSecretsFollowedForTest is resetSecretsStreamForTest for other packages.
// TEST-ONLY.
func SetSecretsFollowedForTest(followed bool) { resetSecretsStreamForTest(followed) }
