//go:build !(js && wasm)

package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// gatewayKeepsUnused is how long agentgateway keeps an unused connection by
// default (crates/agentgateway/src/lib.rs, pool_idle_timeout).
const gatewayKeepsUnused = 90 * time.Second

// Both sides of an unused connection close it after a while. The gateway must be
// the first: a request it sends while the server closes is lost.
func TestIdleTimeout_IsLongerThanTheGatewayKeepsAConnection(t *testing.T) {
	if got := newServer(0, nil).IdleTimeout; got <= gatewayKeepsUnused {
		t.Fatalf("RED: the server closes an unused connection after %s, the gateway keeps it for %s", got, gatewayKeepsUnused)
	}
}

// The heartbeat of the live updates is for the gateway and for the browser. It
// does not follow the server's idle timeout.
func TestIdleTimeout_TheHeartbeatStays(t *testing.T) {
	if cache.RefreshLivenessInterval != 20*time.Second {
		t.Fatalf("RED: the heartbeat is %s, want 20s", cache.RefreshLivenessInterval)
	}
}

// idleServer serves h with the pod's server and the given idle timeout. closed
// gets a value for each connection that the server closed.
func idleServer(t *testing.T, idle time.Duration, h http.HandlerFunc) (addr string, closed chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closed = make(chan struct{}, 16)
	srv := newServer(0, h)
	srv.IdleTimeout = idle
	srv.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateClosed {
			closed <- struct{}{}
		}
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return ln.Addr().String(), closed
}

// rawConn is one connection of a sender that reuses it without looking first
// whether the server closed it: the moment in which the two cross.
type rawConn struct {
	net.Conn
	r *bufio.Reader
}

func dialRaw(t *testing.T, addr string) *rawConn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	return &rawConn{Conn: c, r: bufio.NewReader(c)}
}

// get sends a request and reads the answer. sent is when the request was written.
func (c *rawConn) get() (sent time.Time, body string, err error) {
	if _, err = io.WriteString(c, "GET / HTTP/1.1\r\nHost: snowplow\r\n\r\n"); err != nil {
		return time.Now(), "", err
	}
	sent = time.Now()
	resp, err := http.ReadResponse(c.r, nil)
	if err != nil {
		return sent, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return sent, string(b), err
}

func answerOK(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok") }

// The pod's idle timeout against the gateway's, both 100 times shorter. A
// connection used again at the last moment the gateway still keeps it answers.
func TestIdleTimeout_AConnectionTheGatewayStillKeepsAnswers(t *testing.T) {
	const scale = 100
	idle, keeps := newServer(0, nil).IdleTimeout/scale, gatewayKeepsUnused/scale
	addr, _ := idleServer(t, idle, answerOK)
	for range 5 {
		c := dialRaw(t, addr)
		before := time.Now()
		if _, body, err := c.get(); err != nil || body != "ok" {
			t.Fatalf("the first request: %q, %v", body, err)
		}
		time.Sleep(keeps)
		sent, body, err := c.get()
		if err == nil && body == "ok" {
			return
		}
		// The machine stood still past the server's own timeout: that proves nothing.
		if late := sent.Sub(before); idle > keeps && late >= idle {
			t.Logf("the second request left %s after the first: again", late)
			continue
		}
		t.Fatalf("RED: the request on a connection unused for %s was lost: %v (the server closes after %s)", keeps, err, idle)
	}
	t.Fatal("the machine was too slow five times")
}

// The other way round, as it was: a server that closes first loses the request
// of a sender that still keeps the connection.
func TestIdleTimeout_AServerThatClosesFirstLosesTheRequest(t *testing.T) {
	addr, closed := idleServer(t, 50*time.Millisecond, answerOK)
	c := dialRaw(t, addr)
	if _, body, err := c.get(); err != nil || body != "ok" {
		t.Fatalf("the first request: %q, %v", body, err)
	}
	select {
	case <-closed:
	case <-time.After(20 * time.Second):
		t.Fatal("the server did not close the unused connection")
	}
	if _, body, err := c.get(); err == nil {
		t.Fatalf("the request on a closed connection was answered: %q", body)
	}
}

// Go applies the idle timeout between requests only: a request that is silent for
// longer, as a stream of live updates between two heartbeats, is not cut.
func TestIdleTimeout_DoesNotCutARunningRequest(t *testing.T) {
	const idle = 50 * time.Millisecond
	addr, _ := idleServer(t, idle, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, "one ")
		_ = http.NewResponseController(w).Flush()
		time.Sleep(5 * idle)
		_, _ = fmt.Fprint(w, "two")
	})
	if _, body, err := dialRaw(t, addr).get(); err != nil || body != "one two" {
		t.Fatalf("got %q, %v; want both parts", body, err)
	}
}
