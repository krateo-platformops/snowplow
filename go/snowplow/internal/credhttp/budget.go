package credhttp

// budget.go — #1115: credhttp runs every outbound exchange of a customer
// request inside the request's page budget (internal/pagebudget).
//
// credhttp builds every client the module uses (#723 guard), so this is the one
// layer that sees every exchange:
//   - Send (the stage fetch and the /call passthrough) applies the budget with
//     its own attempt policy (send.go);
//   - every other exchange — client-go clients (Harden) and http clients
//     (Client) — goes through budgetTransport, which runs each round trip under
//     the deadline, so it ends by it and one started after it is never sent.
//
// It also owns the dialer of the transports snowplow builds itself (the stage
// endpoint clients, #1101): every connect gives up PageMaxGoal after it starts,
// whoever started it, instead of client-go's 30 s. A dial is shared — another
// request may be waiting on it — so it is never cut at one customer's deadline;
// each waiter stops waiting at its own. That dialer carries the destination
// policy (#1131, destination.go).
//
// And the retry reserve: how long a fresh connection needs to answer, measured
// on the attempts that opened one.

import (
	"context"
	"crypto/tls"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptrace"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/plumbing/dialguard"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/transport"
)

// --- the exchange deadline --------------------------------------------------

// budgetedExchangeKey marks a request context whose exchange already runs under
// its budget (Send's attempts), so budgetTransport does not apply it twice.
type budgetedExchangeKey struct{}

// BudgetTransport runs every round trip of a budgeted request under the
// request's deadline (see the file comment). Requests without a budget pass
// through unchanged.
func BudgetTransport(rt http.RoundTripper) http.RoundTripper {
	if rt == nil {
		rt = guardedTransport
	}
	if _, ok := rt.(*budgetTransport); ok {
		return rt
	}
	return &budgetTransport{next: rt}
}

type budgetTransport struct{ next http.RoundTripper }

func (t *budgetTransport) WrappedRoundTripper() http.RoundTripper { return t.next }

func (t *budgetTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	b, ok := pagebudget.From(ctx)
	if !ok || ctx.Value(budgetedExchangeKey{}) != nil {
		return t.next.RoundTrip(req)
	}
	if !budgetNow().Before(b.Deadline()) {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		b.Note(pagebudget.NotSent)
		return nil, &pagebudget.ExhaustedError{Result: pagebudget.NotSent}
	}
	x, actx := beginBudgetedAttempt(ctx, b)
	resp, err := t.next.RoundTrip(req.WithContext(actx))
	if err != nil {
		if e := x.exhausted(err, 1, "", req.Method); e != nil {
			b.Note(e.Result)
			x.end()
			return nil, e
		}
		x.end()
		return nil, err
	}
	withholdUnaffordableRetryAfter(resp, b)
	x.boundBody(resp, b, req.Method)
	return resp, nil
}

// withholdUnaffordableRetryAfter (#1115 review R1) removes the Retry-After of
// an answer client-go would retry (a 429 or a 5xx that carries one: its
// rest.Request retries only then, after sleeping Retry-After on the request's
// context, which has no deadline) when the sleep plus the retry reserve does
// not fit the remaining budget. client-go then returns the answer at once
// instead of sleeping past the deadline for an attempt that could only be
// not_sent. A Retry-After that fits is left alone: the retry is taken.
func withholdUnaffordableRetryAfter(resp *http.Response, b *pagebudget.Budget) {
	if resp.Header.Get("Retry-After") == "" || (resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode < 500) {
		return
	}
	reserve, _ := freshAnswers.reserve()
	if b.Deadline().Sub(budgetNow()) < retryAfter(resp)+reserve {
		resp.Header.Del("Retry-After")
	}
}

// BindRequestBudget returns rc for clients built for ONE customer request:
// when ctx carries a page budget, every round trip of a client built from the
// returned copy runs under that budget, including those client-go sends on a
// context of its own (discovery and the RESTMapper behind a dynamic client use
// context.TODO(), so the request's ctx can never reach them). A round trip
// whose ctx already carries a budget keeps it. Without a budget rc is returned
// unchanged.
func BindRequestBudget(ctx context.Context, rc *rest.Config) *rest.Config {
	b, ok := pagebudget.From(ctx)
	if !ok || rc == nil {
		return rc
	}
	cp := rest.CopyConfig(rc)
	noClientRateLimit(cp) // #920: a config credhttp returns never carries a client-side limiter
	// The bound wrapper enforces too (BudgetTransport under it), so the copy is
	// bounded even if rc was not hardened; a hardened one does not apply it twice.
	cp.Wrap(func(rt http.RoundTripper) http.RoundTripper { return &boundBudget{next: BudgetTransport(rt), b: b} })
	return cp
}

type boundBudget struct {
	next http.RoundTripper
	b    *pagebudget.Budget
}

func (t *boundBudget) WrappedRoundTripper() http.RoundTripper { return t.next }

func (t *boundBudget) RoundTrip(req *http.Request) (*http.Response, error) {
	if _, ok := pagebudget.From(req.Context()); !ok {
		req = req.WithContext(pagebudget.Rebind(req.Context(), t.b))
	}
	return t.next.RoundTrip(req)
}

// budgetedAttempt is one attempt of a budgeted exchange: its context (the
// budget's deadline, plus an optional connect cut), and what httptrace saw of
// its connection, which decides how a cut is reported.
type budgetedAttempt struct {
	cancelD   context.CancelFunc
	cancelCut context.CancelCauseFunc
	ctx       context.Context
	mu        sync.Mutex
	gotConn   bool
	wrote     bool
	timer     *time.Timer
	// conn is the connection httptrace reported (GotConnInfo.Conn); nil for an
	// attempt answered by a request already on the wire (#1320). #1509 reads
	// whether it closes (leaving_1509.go).
	conn net.Conn
}

// connection is the attempt's connection, if httptrace reported one.
func (x *budgetedAttempt) connection() net.Conn {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.conn
}

// errConnectCut is the cause of an attempt Send stopped waiting on because it
// had no connection by the cut point (deadline − reserve).
var errConnectCut = &connectCutError{}

type connectCutError struct{}

func (*connectCutError) Error() string {
	return "connection attempt abandoned to leave the page budget's retry reserve"
}

func beginBudgetedAttempt(ctx context.Context, b *pagebudget.Budget) (*budgetedAttempt, context.Context) {
	x := &budgetedAttempt{}
	dctx, cancelD := context.WithDeadlineCause(ctx, b.Deadline(), pagebudget.ErrExhausted)
	cctx, cancelCut := context.WithCancelCause(dctx)
	x.cancelD, x.cancelCut = cancelD, cancelCut
	// x.shared: the same two facts for an attempt answered by a request
	// already on the wire (#1320, shared_attempt.go).
	x.ctx = httptrace.WithClientTrace(withSharedAttemptSink(context.WithValue(cctx, budgetedExchangeKey{}, true), x.shared), &httptrace.ClientTrace{
		GotConn: func(i httptrace.GotConnInfo) {
			x.mu.Lock()
			x.gotConn = true
			x.conn = i.Conn
			x.mu.Unlock()
		},
		WroteHeaders: func() {
			x.mu.Lock()
			x.wrote = true
			x.mu.Unlock()
		},
	})
	return x, x.ctx
}

// cutConnectAt stops the attempt's wait at `at` if it has no connection by
// then. The dial itself is not cut (it is shared; the dialer bounds it).
func (x *budgetedAttempt) cutConnectAt(at time.Time) {
	d := at.Sub(budgetNow())
	if d <= 0 {
		return
	}
	x.timer = time.AfterFunc(d, func() {
		x.mu.Lock()
		cut := !x.gotConn
		x.mu.Unlock()
		if cut {
			x.cancelCut(errConnectCut)
		}
	})
}

func (x *budgetedAttempt) stopCut() {
	if x.timer != nil {
		x.timer.Stop()
	}
}

func (x *budgetedAttempt) end() {
	x.stopCut()
	x.cancelCut(nil)
	x.cancelD()
}

func (x *budgetedAttempt) connected() bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	return x.gotConn
}

// wasCut reports whether the connect cut is what ended the attempt: not when the
// deadline or the caller leaving came first.
func (x *budgetedAttempt) wasCut() bool { return context.Cause(x.ctx) == errConnectCut }

// callerLeft is the error of ctx, the request's own context, when its caller left
// before the page's deadline passed; nil otherwise. x's context keeps whichever
// came first, so it is asked before end.
func (x *budgetedAttempt) callerLeft(ctx context.Context) error {
	if context.Cause(x.ctx) == pagebudget.ErrExhausted {
		return nil
	}
	return pagebudget.CallerLeft(ctx)
}

// exhausted turns a failed attempt the budget's DEADLINE ended into its
// *ExhaustedError (nil for any other failure, a connect cut included: the cut
// leaves the retry to Send). cause is the attempt's #1101 cause.
func (x *budgetedAttempt) exhausted(err error, attempts int, cause, method string) *pagebudget.ExhaustedError {
	if err == nil || context.Cause(x.ctx) != pagebudget.ErrExhausted {
		return nil
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	e := &pagebudget.ExhaustedError{Result: pagebudget.ExhaustedConnect, Cause: cause, Attempts: attempts}
	if x.gotConn {
		e.Result = pagebudget.ExhaustedAnswer
		e.MayHaveBeenApplied = x.wrote && !SafeMethod(method)
	}
	return e
}

// boundBody ends the attempt's context when resp's body is closed: the deadline
// bounds the body read too, and nothing outlives it. A read the deadline ended
// fails with the exchange's *ExhaustedError, like a send it ended.
func (x *budgetedAttempt) boundBody(resp *http.Response, b *pagebudget.Budget, method string) {
	x.stopCut()
	if resp.Body == nil {
		x.end()
		return
	}
	resp.Body = &budgetedBody{
		ReadCloser: &endOnClose{ReadCloser: resp.Body, end: x.end}, x: x, budget: b,
		// The status line is known: a write refused with a 4xx was not applied.
		mayHaveBeenApplied: !SafeMethod(method) && (resp.StatusCode < 400 || resp.StatusCode >= 500),
	}
}

type budgetedBody struct {
	io.ReadCloser
	x                  *budgetedAttempt
	budget             *pagebudget.Budget
	mayHaveBeenApplied bool
	cut                *pagebudget.ExhaustedError // set by the first read the deadline ended
}

// Read is the body's. A cut body counts exhausted_answer, once, besides what
// Send counted when the status line came.
func (b *budgetedBody) Read(p []byte) (int, error) {
	if b.cut != nil {
		return 0, b.cut
	}
	n, err := b.ReadCloser.Read(p)
	if err == nil || err == io.EOF || context.Cause(b.x.ctx) != pagebudget.ErrExhausted {
		return n, err
	}
	b.cut = &pagebudget.ExhaustedError{Result: pagebudget.ExhaustedAnswer, MayHaveBeenApplied: b.mayHaveBeenApplied}
	b.budget.Note(b.cut.Result)
	return n, b.cut
}

type endOnClose struct {
	io.ReadCloser
	once sync.Once
	end  func()
}

func (b *endOnClose) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(b.end)
	return err
}

// budgetNow is the budget clock (seamed in tests).
var budgetNow = time.Now

// --- the owned dialer ----------------------------------------------------------

// EndpointDialHolder is the dialer of every stage endpoint transport snowplow
// builds (#1101's client-go branch). One holder for all, so the transports stay
// exactly as cacheable as before (each still has its own explicit Proxy).
var EndpointDialHolder = &transport.DialHolder{Dial: endpointDial}

// endpointDialer is the dialer of every stage endpoint transport snowplow builds.
// KeepAlive is client-go's; the 30 s Timeout is gone: endpointDial's bound
// replaces it. Control is the destination policy (#1131): it runs on each
// address, immediately before the connect.
var endpointDialer = &net.Dialer{KeepAlive: 30 * time.Second, Control: dialguard.Control}

// endpointDialFn is the dial the bound wraps (seamed in tests). #1509: one
// call per racing attempt (race_1509.go).
var endpointDialFn = endpointDialer.DialContext

// dialNow is the dial clock (seamed in tests).
var dialNow = time.Now

// endpointDial bounds one connect at its start + PageMaxGoal: a connect slower
// than the page max cannot serve any page in time, and the refresh it may serve
// keeps #710's stale-to-push max ≤ 10 s only if it connects within it. The dial
// ctx carries the triggering request's values but not its cancellation (net/http
// detaches dials); that request's own budget is NOT applied here, because other
// requests may be waiting on this connection.
func endpointDial(ctx context.Context, network, addr string) (net.Conn, error) {
	dctx, cancel := context.WithDeadline(ctx, dialNow().Add(pagebudget.PageMaxGoal))
	defer cancel()
	// #1509 (b) — a late connect is raced by another socket (race_1509.go),
	// every attempt under this same bound and through the same guarded dialer.
	// The connection is wrapped so an attempt can tell when it closes (#1509 a,
	// leaving_1509.go).
	return raceDial(dctx, network, addr)
}

// endpointDialTLS is endpointDial for an https connection: the connect AND the
// TLS handshake (cfg), raced as one setup (#1509 b) under the same bound. A
// connection is usable only once its handshake is done, so a handshake that
// never answers is raced like a connect that never answers. It returns the
// *tls.Conn net/http's TLSNextProto (HTTP/2) needs.
func endpointDialTLS(ctx context.Context, network, addr string, cfg *tls.Config) (net.Conn, error) {
	dctx, cancel := context.WithDeadline(ctx, dialNow().Add(pagebudget.PageMaxGoal))
	defer cancel()
	return raceDialTLS(dctx, network, addr, cfg)
}

// --- the retry reserve -----------------------------------------------------------

// reserveQuantile is the goal's own quantile (pagebudget.PageGoalQuantile):
// the reserve is the time within which that share of recent fresh attempts
// answered, as the goal bounds that share of pages by its typical bound.
const reserveQuantile = pagebudget.PageGoalQuantile

// reserveWindow is derived from the quantile: the fewest recent samples in
// which the quantile is not the window's maximum, i.e. one slow outlier does
// not set the reserve: 1 / (1 − q) = 20 for q = 0.95. The smallest window
// with that property is also the one that follows a network change fastest.
// (Exact: untyped constant arithmetic.)
const reserveWindow = int(1 / (1 - reserveQuantile))

type reserveRing struct {
	mu      sync.Mutex
	samples [reserveWindow]time.Duration
	n       int // samples recorded, capped at reserveWindow
	next    int
	total   atomic.Uint64
}

var freshAnswers = &reserveRing{}

// record adds one fresh-connection attempt's time from asking for a connection
// to its first response byte.
func (r *reserveRing) record(d time.Duration) {
	if d <= 0 {
		return
	}
	r.mu.Lock()
	r.samples[r.next] = d
	r.next = (r.next + 1) % reserveWindow
	if r.n < reserveWindow {
		r.n++
	}
	r.mu.Unlock()
	r.total.Add(1)
}

// reserve is the retry reserve: the goal-quantile (p95) of the recent fresh attempts, or — with
// none measured yet — PageP95Goal, the time the goal allows a healthy call to
// answer in. measured reports which.
func (r *reserveRing) reserve() (d time.Duration, measured bool) {
	r.mu.Lock()
	n := r.n
	s := slices.Clone(r.samples[:n])
	r.mu.Unlock()
	if n == 0 {
		return pagebudget.PageP95Goal, false
	}
	slices.Sort(s)
	return s[n-1-quantileAbove(n)], true
}

// quantileAbove is how many of n sorted samples lie above the goal quantile's
// sample: the share above it, rounded down, so a partial window reads its
// maximum.
func quantileAbove(n int) int {
	return int(math.Floor(float64(n)*(1-reserveQuantile) + 1e-9))
}

// count is how many samples the ring holds (at most reserveWindow).
func (r *reserveRing) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n
}

func (r *reserveRing) resetForTest() {
	r.mu.Lock()
	r.n, r.next = 0, 0
	r.mu.Unlock()
}

// ResetRetryReserveForTest forgets the reserve's samples, for a cross-package
// test that measures one (#1320: one shared request feeds it once). Production
// MUST NOT use it.
func ResetRetryReserveForTest() { freshAnswers.resetForTest() }

// RetryReserve is the current retry reserve and whether it is measured (expvar).
func RetryReserve() (time.Duration, bool) { return freshAnswers.reserve() }

// RetryReserveSamples is how many fresh-connection attempts were ever measured.
func RetryReserveSamples() uint64 { return freshAnswers.total.Load() }
