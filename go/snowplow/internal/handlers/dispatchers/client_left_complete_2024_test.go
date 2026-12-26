package dispatchers

// client_left_complete_2024_test.go — #2024: the answer of a client that left is
// stored when every read of it had ended, and only then. Real restActionHandler,
// resolver, key derivation and L1 (the #681 / #1902 harness).
//
// The final filter is reached exactly: the resolver writes its "resolved api" line
// after the last stage and before the filter, so a test leaves on that line.
//
//   F   leaves during the final filter: 499, no body, silent, counted as no serve;
//       stored with the edges and the announcement of an ordinary call; the next
//       call is a hit with the same bytes. (RED before #2024)
//   W   two identical calls, the first leaves during the filter: the second, which
//       waits for it, is answered from its cell. (RED before #2024)
//   I   a person with other permissions gets nothing from the stored answer.
//   P   leaves at every other place: nothing is stored, and the next call is whole.
//       Each place has a control in which nobody leaves and the answer is stored.
//   S   the store's rules stay: a complete answer with a failed stage is not stored.
//   N   storing would have to start an informer: nothing is stored, none starts.
//   C   a widget call whose client left is no serve either. (RED before #2024)
//
// Mutations (logic-only): ReadsComplete always true → P/last stage RED; never true
// → F, W, I RED; ctx not freed from the cancel → F, W, I RED; the IsRegistered check
// dropped → N RED; clientLeft's `left` dropped → F and C RED; endBuild before the
// Put → W RED.

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"go.opentelemetry.io/otel/trace"
	"k8s.io/client-go/rest"
)

const (
	beforeFilter2024 = "resolved api"
	storeLine2024    = "the client left after the last read; its answer went through the store rules"
)

// onLine2024 records every line and runs on[message] when that line is written.
type onLine2024 struct {
	*c1705Records
	on map[string]func(ctx context.Context)
}

func (h onLine2024) Handle(ctx context.Context, r slog.Record) error {
	if fn := h.on[r.Message]; fn != nil {
		fn(ctx)
	}
	return h.c1705Records.Handle(ctx, r)
}
func (h onLine2024) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h onLine2024) WithGroup(string) slog.Handler      { return h }

// serve2024 is one /call of id under ctx, answered whatever its status.
func (e *c681Env) serve2024(ctx context.Context, id ident681, on map[string]func(context.Context)) (*httptest.ResponseRecorder, *c1705Records) {
	recs := &c1705Records{}
	ctx = xcontext.BuildContext(ctx,
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: id.user, Groups: id.groups}),
		xcontext.WithLogger(slog.New(onLine2024{recs, on})))
	h := &restActionHandler{authnNS: c681AuthnNS, saRC: &rest.Config{Host: e.user.URL}}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
	return w, recs
}

// leaveAtFilter2024 is one /call of id whose client leaves as the filter starts.
func (e *c681Env) leaveAtFilter2024(t *testing.T, id ident681) (*httptest.ResponseRecorder, *c1705Records) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w, recs := e.serve2024(ctx, id, map[string]func(context.Context){beforeFilter2024: func(context.Context) { cancel() }})
	if ctx.Err() == nil {
		t.Fatalf("PRE: the resolver never wrote %q, so nobody left", beforeFilter2024)
	}
	return w, recs
}

// fetch2024 makes every /call read e.ra, for the length of the test.
func (e *c681Env) fetch2024(t *testing.T) {
	t.Helper()
	t.Cleanup(setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
	}))
}

func (e *c681Env) watchRestactions2024(t *testing.T) {
	t.Helper()
	if _, ch := e.rw.EnsureResourceType(h1RAGVR); ch != nil {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("SETUP: the restactions informer did not sync")
		}
	}
}

func edges2024(key string) []string {
	var out []string
	for _, dk := range cache.Deps().EdgesUnder(key) {
		out = append(out, fmt.Sprintf("%+v", dk))
	}
	slices.Sort(out)
	return out
}

func TestIssue2024_F_LeftDuringTheFinalFilter_NextCallIsAHit(t *testing.T) {
	e := setup1902(t, nestedStage1902(""), cmStage1902("nested"))
	e.fetch2024(t)
	calls := nested1902(t, func(context.Context, int64) string { return "one" })
	t.Setenv("REFRESH_COALESCE_WINDOW_MS", "0")
	cache.ResetRefreshBroadcasterForTest()
	t.Cleanup(cache.ResetRefreshBroadcasterForTest)
	key := e.key(t, c681A)
	st := cache.SubscribeRefreshStream(map[string]struct{}{key: {}})
	t.Cleanup(st.Unsub)

	span := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx, cancel := context.WithCancel(trace.ContextWithSpanContext(context.Background(), span))
	defer cancel()
	var storeCtx context.Context
	before := s1265Snap(t)
	w, recs := e.serve2024(ctx, c681A, map[string]func(context.Context){
		beforeFilter2024: func(context.Context) { cancel() },
		storeLine2024:    func(c context.Context) { storeCtx = c },
	})
	if w.Code != 499 || w.Body.Len() != 0 || w.Header().Get(ServeOutcomeHeader) != "" {
		t.Fatalf("a client that left must get 499, no body and no outcome header: code=%d body=%q outcome=%q",
			w.Code, w.Body.String(), w.Header().Get(ServeOutcomeHeader))
	}
	if l := recs.loud(); len(l) != 0 || recs.debugWithReason("client_canceled") != 1 {
		t.Fatalf("want no WARN/ERROR and one client_canceled line, got %q and %d", l, recs.debugWithReason("client_canceled"))
	}
	stored, ok := e.cell(c681A, t)
	if !ok {
		t.Fatal("#2024 RED: every read of the answer had ended when the client left, and it was thrown away")
	}
	if got := status1902(t, stored); !strings.Contains(got, `"one"`) || !strings.Contains(got, data1902) {
		t.Fatalf("RED: the stored answer is not whole: %s", got)
	}
	s1265AssertDelta(t, "the call of a client that left", before, map[string]uint64{})

	// The store chain ran under the caller's own values, without the cancel.
	if storeCtx == nil || storeCtx.Err() != nil {
		t.Fatalf("the store chain must run on a context without the cancel (%v)", storeCtx)
	}
	if ui, err := xcontext.UserInfo(storeCtx); err != nil || ui.Username != c681A.user || !slices.Equal(ui.Groups, c681A.groups) {
		t.Fatalf("the store chain lost the caller's identity: %+v (%v)", ui, err)
	}
	if got := trace.SpanContextFromContext(storeCtx); got.TraceID() != span.TraceID() {
		t.Fatalf("the store chain lost the trace: %s", got.TraceID())
	}
	frames := 0
	for more := true; more; {
		select {
		case <-st.Keys:
			frames++
		default:
			more = false
		}
	}
	if frames != 1 {
		t.Fatalf("the stored answer must be announced once, as after an ordinary call; got %d", frames)
	}
	edges := edges2024(key)

	before = s1265Snap(t)
	w2, _ := e.serve2024(context.Background(), c681A, nil)
	if w2.Code != http.StatusOK || calls.Load() != 1 {
		t.Fatalf("RED: the next call must be a hit: code=%d, resolves=%d", w2.Code, calls.Load())
	}
	s1265AssertDelta(t, "the next call", before, map[string]uint64{"restactions|fresh": 1})

	// The oracle: the same call on an empty cache, by a client that stayed.
	cache.ResetResolvedCacheForTest()
	w3, _ := e.serve2024(context.Background(), c681A, nil)
	if w3.Code != http.StatusOK || calls.Load() != 2 {
		t.Fatalf("PRE: the reference call must resolve: code=%d, resolves=%d", w3.Code, calls.Load())
	}
	if w2.Body.String() != w3.Body.String() {
		t.Fatalf("RED: the stored answer differs from an ordinary one:\n%s\n%s", s425Trunc(w2.Body.Bytes()), s425Trunc(w3.Body.Bytes()))
	}
	if want := edges2024(key); len(want) == 0 || !slices.Equal(edges, want) {
		t.Fatalf("RED: the stored answer's dependency records differ from an ordinary call's:\n%q\n%q", edges, want)
	}
}

func TestIssue2024_W_AWaitingCallFindsTheAnswerOfTheOneThatLeft(t *testing.T) {
	e := setup1902(t, nestedStage1902(""), cmStage1902("nested"))
	e.fetch2024(t)
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	calls := nested1902(t, func(context.Context, int64) string { return "one" })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	second := make(chan *httptest.ResponseRecorder, 1)
	waited := false
	w1, _ := e.serve2024(ctx, c681A, map[string]func(context.Context){beforeFilter2024: func(context.Context) {
		go func() {
			w, _ := e.serve2024(context.Background(), c681A, nil)
			second <- w
		}()
		waited = k547WaitFor(t, 10*time.Second, "the second call waits", func() bool { return buildJoinWaiting.Load() == 1 })
		cancel()
	}})
	var w2 *httptest.ResponseRecorder
	select {
	case w2 = <-second:
	case <-time.After(30 * time.Second):
		t.Fatal("RED: the waiting call was never answered")
	}
	if !waited || w1.Code != 499 {
		t.Fatalf("PRE: the second call must wait (%v) while the first leaves (code %d)", waited, w1.Code)
	}
	if w2.Code != http.StatusOK || !strings.Contains(status1902(t, w2.Body.Bytes()), data1902) {
		t.Fatalf("RED: the waiting call must get the whole answer: %d %s", w2.Code, s425Trunc(w2.Body.Bytes()))
	}
	if calls.Load() != 1 || buildJoinFellThrough.Load() != 0 {
		t.Fatalf("#2024 RED: the waiting call resolved the answer again (resolves %d, fell through %d)", calls.Load(), buildJoinFellThrough.Load())
	}
}

func TestIssue2024_I_APersonWithOtherPermissionsGetsNothingFromIt(t *testing.T) {
	e := c681Setup(t)
	e.watchRestactions2024(t)
	e.fetch2024(t)
	if e.key(t, c681A) == e.key(t, c681B) {
		t.Fatal("PRE: B must have another key")
	}
	// B may read x/y, A may not. B leaves: A must not see what B may.
	if w, _ := e.leaveAtFilter2024(t, c681B); w.Code != 499 {
		t.Fatalf("PRE: code=%d", w.Code)
	}
	b, ok := e.cell(c681B, t)
	if !ok || !strings.Contains(string(b), c681SecretY) {
		t.Fatalf("#2024 RED: B's complete answer was not stored (%v): %s", ok, s425Trunc(b))
	}
	if _, ok := e.cell(c681A, t); ok {
		t.Fatal("RED: B's answer is stored under A's key")
	}
	w, _ := e.serve2024(context.Background(), c681A, nil)
	if w.Code != http.StatusOK || strings.Contains(w.Body.String(), c681SecretY) || !strings.Contains(w.Body.String(), "PUBDATA-681") {
		t.Fatalf("RED: A must get A's own answer: %d %s", w.Code, s425Trunc(w.Body.Bytes()))
	}
	c681NoIdentity(t, "B's stored answer", b)
}

func TestIssue2024_P_LeftAnywhereElse_NothingStored(t *testing.T) {
	iterated := nestedStage1902("cm")
	iterated["dependsOn"].(map[string]any)["iterator"] = "[1,2,3]"
	for _, c := range []struct {
		name     string
		stages   []any
		leaveAt  int64 // the nested read during which the client leaves; 0: before the first stage
		cutsRead bool  // that read fails with the cancel, else it still ends whole
		reads    int64 // nested reads of a call nobody leaves
	}{
		{"before the first stage", []any{nestedStage1902(""), cmStage1902("nested")}, 0, false, 1},
		{"first stage, another follows", []any{nestedStage1902(""), cmStage1902("nested")}, 1, false, 1},
		{"first stage, its read is cut", []any{nestedStage1902(""), cmStage1902("nested")}, 1, true, 1},
		{"last stage", []any{cmStage1902(""), nestedStage1902("cm")}, 1, false, 1},
		{"last stage, its read is cut", []any{cmStage1902(""), nestedStage1902("cm")}, 1, true, 1},
		{"second item of three", []any{cmStage1902(""), iterated}, 2, false, 3},
		{"second item of three, its read is cut", []any{cmStage1902(""), iterated}, 2, true, 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := setup1902(t, c.stages...)
			e.ra.Object["spec"].(map[string]any)["filter"] = `{nested: .nested, cm: .cm.data.v}`
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var leaving atomic.Bool
			leaving.Store(true)
			var reads atomic.Int64
			restactionsapi.RegisterNestedCallResolver(func(context.Context, templatesv1.ObjectReference, int, int, map[string]any) ([]byte, error) {
				if n := reads.Add(1); leaving.Load() && n == c.leaveAt {
					cancel()
					if c.cutsRead {
						return nil, fmt.Errorf("nested resolve: %w", context.Canceled)
					}
				}
				return []byte(`{"v":"one"}`), nil
			})
			t.Cleanup(func() { restactionsapi.RegisterNestedCallResolver(nil) })
			t.Cleanup(setFetchObjectForTest(func(*http.Request) objects.Result {
				if leaving.Load() && c.leaveAt == 0 {
					cancel()
				}
				return objects.Result{GVR: h1RAGVR, Unstructured: e.ra.DeepCopy()}
			}))

			before := s1265Snap(t)
			w, _ := e.serve2024(ctx, c681A, nil)
			if !errors.Is(ctx.Err(), context.Canceled) {
				t.Fatalf("PRE: the client never left (reads %d)", reads.Load())
			}
			if w.Code != 499 || w.Body.Len() != 0 {
				t.Fatalf("code=%d body=%q, want 499 and no body", w.Code, w.Body.String())
			}
			if body, ok := e.cell(c681A, t); ok {
				t.Fatalf("RED: an answer that is not proven complete was stored: %s", status1902(t, body))
			}
			s1265AssertDelta(t, "the call of a client that left", before, map[string]uint64{})

			// Control: the same call by a client that stays is whole, and stored.
			leaving.Store(false)
			reads.Store(0)
			w, _ = e.serve2024(context.Background(), c681A, nil)
			if w.Code != http.StatusOK || reads.Load() != c.reads || !strings.Contains(status1902(t, w.Body.Bytes()), data1902) {
				t.Fatalf("CONTROL: code=%d reads=%d (want %d) body=%s", w.Code, reads.Load(), c.reads, s425Trunc(w.Body.Bytes()))
			}
			if _, ok := e.cell(c681A, t); !ok {
				t.Fatal("CONTROL: the answer of a client that stayed was not stored")
			}
		})
	}
}

func TestIssue2024_S_TheStoreRulesStay(t *testing.T) {
	e := c681Setup(t)
	e.watchRestactions2024(t)
	// A 403 of A's own is storable; the 500 beside it is not.
	e.ra = c681RAObj("/api/v1/namespaces/x/configmaps/y", "/api/v1/namespaces/pub/configmaps/boom")
	e.fetch2024(t)
	if w, _ := e.leaveAtFilter2024(t, c681A); w.Code != 499 {
		t.Fatalf("PRE: code=%d", w.Code)
	}
	if body, ok := e.cell(c681A, t); ok {
		t.Fatalf("RED: an answer with a failed stage was stored because its client left: %s", s425Trunc(body))
	}
}

func TestIssue2024_N_NothingIsStoredThatNeedsANewInformer(t *testing.T) {
	e := c681Setup(t)
	e.fetch2024(t)
	if e.rw.IsRegistered(h1RAGVR) {
		t.Fatal("PRE: the restactions informer must not run yet")
	}
	if w, _ := e.leaveAtFilter2024(t, c681A); w.Code != 499 {
		t.Fatalf("PRE: code=%d", w.Code)
	}
	if e.rw.IsRegistered(h1RAGVR) {
		t.Fatal("RED: an informer was started for a client that had left")
	}
	if _, ok := e.cell(c681A, t); ok {
		t.Fatal("RED: an answer was stored that nothing keeps fresh")
	}
	w, _ := e.serve2024(context.Background(), c681A, nil)
	if _, ok := e.cell(c681A, t); w.Code != http.StatusOK || !ok {
		t.Fatalf("CONTROL: the next call, by a client that stays, must store its answer (code %d, stored %v)", w.Code, ok)
	}
}

func TestIssue2024_C_AWidgetCallWhoseClientLeftIsNoServe(t *testing.T) {
	before := s1265Snap(t)
	got := c1705Serve(t, func(cancel context.CancelFunc) error { cancel(); return nil })
	if got.code != 499 || got.cached {
		t.Fatalf("PRE: code=%d cached=%v", got.code, got.cached)
	}
	s1265AssertDelta(t, "a widget call whose client left", before, map[string]uint64{})

	before = s1265Snap(t)
	if got := c1705Serve(t, func(context.CancelFunc) error { return nil }); got.code != http.StatusOK {
		t.Fatalf("CONTROL: code=%d", got.code)
	}
	if d := s1265Delta(t, before); d["widgets|cold"] != 1 {
		t.Fatalf("CONTROL: a client that stayed must count one cold serve, got %v", d)
	}
}
