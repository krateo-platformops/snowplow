package credhttp

// caller_left_test.go: a caller that leaves is not a page budget that ran out.
// Send returns the cancellation, sends nothing more and notes no result, wherever
// the caller leaves. A budget that ran out reads as it always did. Real servers and
// transports; one answer that a real server cannot time is scripted. A failure of
// the rule starts with "RED:".

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

// heldServer accepts every request and holds its answer until its client leaves or
// the test ends. /warm is answered at once.
type heldServer struct {
	*httptest.Server
	requests atomic.Int32
	arrived  chan string // the client's address, once the request is read
}

func newHeldServer(t *testing.T, h2 bool) *heldServer {
	t.Helper()
	s := &heldServer{arrived: make(chan string, 16)}
	release := make(chan struct{})
	s.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Path == "/warm" {
			s.arrived <- r.RemoteAddr
			_, _ = io.WriteString(w, `{}`)
			return
		}
		s.requests.Add(1)
		s.arrived <- r.RemoteAddr
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	if h2 {
		s.EnableHTTP2 = true
		s.StartTLS()
	} else {
		s.Start()
	}
	t.Cleanup(func() { close(release); s.Close() })
	return s
}

func (s *heldServer) next(t *testing.T) string {
	t.Helper()
	select {
	case a := <-s.arrived:
		return a
	case <-time.After(10 * time.Second):
		t.Fatal("SETUP: no request reached the server")
	}
	return ""
}

// sendCounts is what Send counts about budgets and retries.
type sendCounts struct {
	exchanges []pagebudget.ExchangeCount
	retries   []EndpointRetryCount
}

func countsNow() sendCounts {
	return sendCounts{exchanges: pagebudget.ExchangesSnapshot(), retries: EndpointRetriesSnapshot()}
}

// wantLeft: err is the cancellation, and since before nothing was counted.
func (before sendCounts) wantLeft(t *testing.T, ctx context.Context, err error) {
	t.Helper()
	var e *pagebudget.ExhaustedError
	if errors.As(err, &e) {
		t.Errorf("RED: the caller left, reported as: %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("RED: the caller left, the error is %v (%T), want the cancellation", err, err)
	}
	now := countsNow()
	if !slices.Equal(now.exchanges, before.exchanges) {
		t.Errorf("RED: the caller left, an exchange was counted: %v -> %v", before.exchanges, now.exchanges)
	}
	if !slices.Equal(now.retries, before.retries) {
		t.Errorf("RED: the caller left, another attempt was made: %v -> %v", before.retries, now.retries)
	}
	if got := pagebudget.Outcome(ctx); got > pagebudget.Within {
		t.Errorf("RED: the caller left, the request's result is %v", got)
	}
}

// wantExhausted: the budget ended the send with this result and text, counted once.
func (before sendCounts) wantExhausted(t *testing.T, ctx context.Context, err error, result pagebudget.Result, text string) {
	t.Helper()
	e := asExhausted(t, err)
	if e.Result != result || e.Error() != text {
		t.Errorf("RED: the budget ran out: %v %q, want %v %q", e.Result, e.Error(), result, text)
	}
	for i, c := range pagebudget.ExchangesSnapshot() {
		want := before.exchanges[i].Count
		if c.Result == result {
			want++
		}
		if c.Count != want {
			t.Errorf("RED: the budget ran out: %v counted %d, want %d", c.Result, c.Count, want)
		}
	}
	if got := pagebudget.Outcome(ctx); got != result {
		t.Errorf("RED: the budget ran out: the request's result is %v, want %v", got, result)
	}
}

// goSend sends in the background.
func goSend(cli *http.Client, req *http.Request) <-chan error {
	ch := make(chan error, 1)
	go func() {
		resp, err := Send(SendSiteStage, cli, req)
		if resp != nil && err == nil {
			_ = resp.Body.Close()
		}
		ch <- err
	}()
	return ch
}

func sendEnds(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("RED: the send did not end")
	}
	return nil
}

// onClose is a transport that calls f when an answer's body is closed: between two
// attempts that is the moment before the wait.
type onClose struct {
	next   http.RoundTripper
	f      func()
	closed atomic.Int32
}

func (c *onClose) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := c.next.RoundTrip(req)
	if err == nil {
		resp.Body = &closeHook{ReadCloser: resp.Body, c: c}
	}
	return resp, err
}

type closeHook struct {
	io.ReadCloser
	once sync.Once
	c    *onClose
}

func (b *closeHook) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { b.c.closed.Add(1); b.c.f() })
	return err
}

// setBudgetNow replaces the budget clock for the test.
func setBudgetNow(t *testing.T) func(func() time.Time) {
	prev := budgetNow
	t.Cleanup(func() { budgetNow = prev })
	return func(f func() time.Time) { budgetNow = f }
}

func TestCallerLeft_WhileTheAnswerIsAwaited(t *testing.T) {
	for _, c := range []struct {
		name       string
		h2, reused bool
	}{
		{"HTTP/1.1, a fresh connection", false, false},
		{"HTTP/1.1, a reused connection", false, true},
		{"HTTP/2, a fresh connection", true, false},
		{"HTTP/2, a reused connection", true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			seedReserve(t, 50*time.Millisecond)
			srv := newHeldServer(t, c.h2)
			cli := &http.Client{Transport: &http.Transport{}}
			if c.h2 {
				cli = h2EndpointClient(t, srv.Server)
			}
			warm := ""
			if c.reused {
				resp, err := Send(SendSiteStage, cli, getReq(t, budgetLeft(9*time.Second), srv.URL+"/warm"))
				if err != nil {
					t.Fatalf("SETUP: %v", err)
				}
				_, _ = io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				warm = srv.next(t)
			}
			ctx, cancel := context.WithCancel(budgetLeft(9 * time.Second))
			defer cancel()
			before := countsNow()
			ch := goSend(cli, getReq(t, ctx, srv.URL+"/held"))
			if from := srv.next(t); c.reused != (from == warm) {
				t.Fatalf("SETUP: the request came from %s, the first one from %q", from, warm)
			}
			cancel()
			before.wantLeft(t, ctx, sendEnds(t, ch))
			if n := srv.requests.Load(); n != 1 {
				t.Errorf("RED: the server got %d requests, want 1", n)
			}
		})
	}
}

func TestCallerLeft_BeforeTheRetry(t *testing.T) {
	for _, c := range []struct {
		name       string
		code       int
		retryAfter string
		close      bool // the server closes the connection: it is going away
		pastToo    bool // right after the caller, the deadline passes too
	}{
		{"503", http.StatusServiceUnavailable, "", false, false},
		{"503, then the deadline passes", http.StatusServiceUnavailable, "", false, true},
		{"429", http.StatusTooManyRequests, "2", false, false},
		{"429 of a server that is leaving", http.StatusTooManyRequests, "2", true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			seedReserve(t, 50*time.Millisecond)
			setNow := setBudgetNow(t)
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				if c.retryAfter != "" {
					w.Header().Set("Retry-After", c.retryAfter)
				}
				if c.close {
					w.Header().Set("Connection", "close")
				}
				w.WriteHeader(c.code)
			}))
			t.Cleanup(srv.Close)
			ctx, cancel := context.WithCancel(budgetLeft(9 * time.Second))
			defer cancel()
			rt := &onClose{next: &http.Transport{}, f: func() {
				cancel()
				if c.pastToo {
					setNow(func() time.Time { return time.Now().Add(time.Hour) })
				}
			}}
			before := countsNow()
			err := sendEnds(t, goSend(&http.Client{Transport: rt}, getReq(t, ctx, srv.URL)))
			before.wantLeft(t, ctx, err)
			if n := requests.Load(); n != 1 || rt.closed.Load() != 1 {
				t.Errorf("RED: %d requests and %d closed bodies, want 1 and 1", n, rt.closed.Load())
			}
		})
	}
}

// answers429 is the answer of a server whose HTTP/2 connection is closed already, with
// a Retry-After that does not fit; the next one is a 200.
type answers429 struct {
	conn  net.Conn
	calls atomic.Int32
}

func (a *answers429) RoundTrip(req *http.Request) (*http.Response, error) {
	resp := &http.Response{StatusCode: http.StatusOK, Proto: "HTTP/2.0", ProtoMajor: 2, Header: http.Header{}, Body: http.NoBody, Request: req}
	if a.calls.Add(1) == 1 {
		httptrace.ContextClientTrace(req.Context()).GotConn(httptrace.GotConnInfo{Conn: a.conn})
		resp.StatusCode = http.StatusTooManyRequests
		resp.Header.Set("Retry-After", "60")
	}
	return resp, nil
}

func TestCallerLeft_BeforeARedoThatIsMadeAtOnce(t *testing.T) {
	for _, leaves := range []bool{false, true} {
		seedReserve(t, 50*time.Millisecond)
		here, there := net.Pipe()
		_ = there.Close()
		conn := newEndpointConn(here)
		_ = conn.Close()
		ctx, cancel := context.WithCancel(budgetLeft(9 * time.Second))
		defer cancel()
		script := &answers429{conn: conn}
		rt := &onClose{next: script, f: func() {
			if leaves {
				cancel()
			}
		}}
		before := countsNow()
		err := sendEnds(t, goSend(&http.Client{Transport: rt}, getReq(t, ctx, "http://127.0.0.1:1/x")))
		if !leaves {
			if err != nil || script.calls.Load() != 2 {
				t.Fatalf("CONTROL: a caller that stays gets the second answer: %v after %d attempts", err, script.calls.Load())
			}
			continue
		}
		before.wantLeft(t, ctx, err)
		if n := script.calls.Load(); n != 1 {
			t.Errorf("RED: %d attempts, want 1", n)
		}
	}
}

func TestCallerLeft_BeforeAnyConnection(t *testing.T) {
	for _, c := range []struct {
		name  string
		gone  bool // before the send
		dials int32
	}{{"while connecting", false, 1}, {"before the send", true, 0}} {
		t.Run(c.name, func(t *testing.T) {
			srv, served := okServer(t)
			seedReserve(t, 50*time.Millisecond)
			d := newScriptedDialer(t, srv.Listener.Addr().String(), "hang", "ok")
			ctx, cancel := context.WithCancel(budgetLeft(9 * time.Second))
			defer cancel()
			if c.gone {
				cancel()
			}
			before := countsNow()
			ch := goSend(clientOn(d), getReq(t, ctx, srv.URL))
			for end := time.Now().Add(10 * time.Second); d.dials.Load() < c.dials; time.Sleep(time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("SETUP: no connect was started")
				}
			}
			cancel()
			before.wantLeft(t, ctx, sendEnds(t, ch))
			if n := d.dials.Load(); n != c.dials || served.Load() != 0 {
				t.Errorf("RED: %d connects and %d requests, want %d and 0", n, served.Load(), c.dials)
			}
		})
	}
}

// The counter-test: in each phase a budget that really ran out says so.
func TestCallerLeft_ABudgetThatRanOutStillSaysSo(t *testing.T) {
	busy := func(t *testing.T) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	t.Run("while connecting", func(t *testing.T) {
		srv, _ := okServer(t)
		seedReserve(t, 0)
		ctx, before := budgetLeft(300*time.Millisecond), countsNow()
		err := sendEnds(t, goSend(clientOn(newScriptedDialer(t, srv.Listener.Addr().String(), "hang")), getReq(t, ctx, srv.URL)))
		before.wantExhausted(t, ctx, err, pagebudget.ExhaustedConnect, "the page's 10s budget ran out while connecting (dial) after 1 attempt(s)")
	})
	t.Run("while waiting for the answer", func(t *testing.T) {
		seedReserve(t, 10*time.Millisecond)
		srv := newHeldServer(t, false)
		ctx, before := budgetLeft(time.Second), countsNow()
		err := sendEnds(t, goSend(&http.Client{Transport: &http.Transport{}}, getReq(t, ctx, srv.URL+"/held")))
		before.wantExhausted(t, ctx, err, pagebudget.ExhaustedAnswer, "the page's 10s budget ran out while waiting for the answer (connection) after 1 attempt(s)")
	})
	t.Run("between two attempts", func(t *testing.T) {
		fastRetries(t, "5")
		seedReserve(t, 10*time.Millisecond)
		setNow := setBudgetNow(t)
		rt := &onClose{next: &http.Transport{}, f: func() { setNow(func() time.Time { return time.Now().Add(time.Hour) }) }}
		ctx, before := budgetLeft(9*time.Second), countsNow()
		err := sendEnds(t, goSend(&http.Client{Transport: rt}, getReq(t, ctx, busy(t))))
		before.wantExhausted(t, ctx, err, pagebudget.ExhaustedConnect, "the page's 10s budget ran out while connecting (status_5xx) after 1 attempt(s)")
	})
	t.Run("between two attempts, then the caller leaves", func(t *testing.T) {
		t.Setenv("CLIENT_BASE_BACKOFF", "20s")
		t.Setenv("CLIENT_MAX_BACKOFF", "20s")
		seedReserve(t, 10*time.Millisecond)
		// The budget's clock is behind, so a wait longer than what is left begins.
		setBudgetNow(t)(func() time.Time { return time.Now().Add(-time.Minute) })
		ctx, cancel := context.WithCancel(budgetLeft(time.Second))
		defer cancel()
		b, _ := pagebudget.From(ctx)
		rt := &onClose{next: &http.Transport{}, f: func() {
			time.AfterFunc(time.Until(b.Deadline())+200*time.Millisecond, cancel)
		}}
		before := countsNow()
		err := sendEnds(t, goSend(&http.Client{Transport: rt}, getReq(t, ctx, busy(t))))
		before.wantExhausted(t, ctx, err, pagebudget.ExhaustedConnect, "the page's 10s budget ran out while connecting (status_5xx) after 1 attempt(s)")
	})
	t.Run("before the send, and the caller has left", func(t *testing.T) {
		srv, served := okServer(t)
		ctx, cancel := context.WithCancel(budgetLeft(-time.Second))
		cancel()
		before := countsNow()
		err := sendEnds(t, goSend(srv.Client(), getReq(t, ctx, srv.URL)))
		before.wantExhausted(t, ctx, err, pagebudget.NotSent, "the page's 10s budget ran out before the request was sent; nothing was sent")
		if served.Load() != 0 {
			t.Errorf("RED: a request without a budget left was sent")
		}
	})
}

// The other ways a request is sent, and the read of a body.
func TestCallerLeft_OnTheOtherPaths(t *testing.T) {
	seedReserve(t, 50*time.Millisecond)
	plain := func() *http.Client { return &http.Client{Transport: &http.Transport{}} }

	t.Run("a write", func(t *testing.T) {
		for _, leaves := range []bool{true, false} {
			srv := newHeldServer(t, false)
			ctx, cancel := context.WithCancel(budgetLeft(2 * time.Second))
			defer cancel()
			actx, answer := WithAnswer(ctx)
			req, err := http.NewRequestWithContext(actx, http.MethodPut, srv.URL+"/held", strings.NewReader(`{}`))
			if err != nil {
				t.Fatal(err)
			}
			before := countsNow()
			ch := goSend(plain(), req)
			srv.next(t)
			want := audit.MessageBudgetMayBeApplied
			if leaves {
				want = audit.MessageNoResponse
				cancel()
			}
			err = sendEnds(t, ch)
			if leaves {
				before.wantLeft(t, ctx, err)
			} else {
				before.wantExhausted(t, ctx, err, pagebudget.ExhaustedAnswer,
					"the page's 10s budget ran out while waiting for the answer after 1 attempt(s); the write was sent and may have been applied")
			}
			if outcome, code, msg := answer.Outcome(); outcome != audit.OutcomeFailure || code != 0 || msg != want || answer.CallerLeft() != leaves {
				t.Errorf("RED: leaves=%v: the write's record: %s %d %q, caller left: %v; want %q", leaves, outcome, code, msg, answer.CallerLeft(), want)
			}
			if n := srv.requests.Load(); n != 1 {
				t.Errorf("RED: the write was sent %d times", n)
			}
		}
	})
	t.Run("the read of a body", func(t *testing.T) {
		srv := halfServer(t)
		ctx, cancel := context.WithCancel(budgetLeft(9 * time.Second))
		defer cancel()
		resp, err := Send(SendSiteStage, plain(), getReq(t, ctx, srv.URL+"/200/hang"))
		if err != nil {
			t.Fatalf("SETUP: %v", err)
		}
		defer resp.Body.Close()
		before := countsNow()
		cancel()
		_, err = io.ReadAll(resp.Body)
		before.wantLeft(t, ctx, err)
	})
	t.Run("a client that does not use Send", func(t *testing.T) {
		srv := newHeldServer(t, false)
		ctx, cancel := context.WithCancel(budgetLeft(9 * time.Second))
		defer cancel()
		before := countsNow()
		ch := make(chan error, 1)
		req := getReq(t, ctx, srv.URL+"/held")
		go func() {
			resp, err := Client(plain()).Do(req)
			if err == nil {
				_ = resp.Body.Close()
			}
			ch <- err
		}()
		srv.next(t)
		cancel()
		before.wantLeft(t, ctx, sendEnds(t, ch))
	})
	t.Run("no budget", func(t *testing.T) {
		fastRetries(t, "5")
		srv := newHeldServer(t, false)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		before := countsNow()
		ch := goSend(plain(), getReq(t, ctx, srv.URL+"/held"))
		srv.next(t)
		cancel()
		before.wantLeft(t, ctx, sendEnds(t, ch))
		if n := srv.requests.Load(); n != 1 {
			t.Errorf("RED: %d requests, want 1", n)
		}
	})
}

// The connect cut is the budget's doing only if it ended the attempt.
func TestCallerLeft_ACutAfterTheCallerLeftIsNone(t *testing.T) {
	for _, leavesFirst := range []bool{true, false} {
		ctx, cancel := context.WithCancel(budgetLeft(9 * time.Second))
		defer cancel()
		b, _ := pagebudget.From(ctx)
		x, actx := beginBudgetedAttempt(ctx, b)
		if leavesFirst {
			cancel()
		}
		x.cutConnectAt(time.Now().Add(50 * time.Millisecond))
		time.Sleep(200 * time.Millisecond) // the cut's moment passes
		<-actx.Done()
		cancel()
		before := countsNow()
		_, err := sendBudgetedFailed(context.Cause(actx), x, &attemptObserver{attempts: 1, prevCause: RetryCauseDial}, b, http.MethodGet)
		if leavesFirst {
			before.wantLeft(t, ctx, err)
			continue
		}
		before.wantExhausted(t, ctx, err, pagebudget.ExhaustedConnect, "the page's 10s budget ran out while connecting (dial) after 1 attempt(s)")
	}
}
