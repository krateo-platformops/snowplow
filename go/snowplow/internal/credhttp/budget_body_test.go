package credhttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/ptr"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

// budget_body_test.go — the page budget (#1115) bounds the body too. A budget
// that ends while the body is arriving is the same 504 Timeout as one that ends
// before the status line; an upstream that breaks off is not.

// halfServer answers with the start of a body and then either hangs or breaks
// the connection off.
func halfServer(t *testing.T) *httptest.Server {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(r.URL.Path, "/404") {
			w.WriteHeader(http.StatusNotFound)
		}
		if strings.HasPrefix(r.URL.Path, "/503") {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_, _ = w.Write([]byte(`{"a":`))
		w.(http.Flusher).Flush()
		if strings.HasSuffix(r.URL.Path, "/broken") {
			panic(http.ErrAbortHandler)
		}
		<-release
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	return srv
}

func TestBudgetBody_ABodyTheBudgetCutIsExhausted(t *testing.T) {
	seedReserve(t, 10*time.Millisecond)
	srv := halfServer(t)
	for _, tc := range []struct {
		method, path string
		mayBeApplied bool
	}{
		{http.MethodGet, "/200/hang", false},
		{http.MethodPut, "/200/hang", true},
		{http.MethodPut, "/503/hang", true},
		{http.MethodPut, "/404/hang", false}, // refused: it was not applied
	} {
		method := tc.method + " " + tc.path
		ctx := budgetLeft(400 * time.Millisecond)
		req, err := http.NewRequestWithContext(ctx, tc.method, srv.URL+tc.path, strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := Send(SendSiteStage, &http.Client{Transport: &http.Transport{}}, req)
		if err != nil {
			t.Fatalf("SETUP: %s: no status line: %v", method, err)
		}
		if got := pagebudget.Outcome(ctx); got != pagebudget.Within {
			t.Fatalf("SETUP: %s: outcome %v before the body is read", method, got)
		}
		dat, err := io.ReadAll(resp.Body)
		var e *pagebudget.ExhaustedError
		if !errors.As(err, &e) {
			t.Fatalf("RED budget: %s: a body cut by the budget reads %q and fails with %v (%T), want a *pagebudget.ExhaustedError", method, dat, err, err)
		}
		if e.Result != pagebudget.ExhaustedAnswer || e.MayHaveBeenApplied != tc.mayBeApplied {
			t.Errorf("%s: %+v, want exhausted_answer, may have been applied = %v", method, e, tc.mayBeApplied)
		}
		before := pagebudget.ExchangesSnapshot()
		if _, again := resp.Body.Read(make([]byte, 1)); again != err {
			t.Errorf("%s: the next read fails with %v, want the same error", method, again)
		}
		for i, c := range pagebudget.ExchangesSnapshot() {
			if c != before[i] {
				t.Errorf("%s: the next read counted the exchange again: %v -> %v", method, before[i], c)
			}
		}
		if got := pagebudget.Outcome(ctx); got != pagebudget.ExhaustedAnswer {
			t.Errorf("%s: the request's outcome is %v, want exhausted_answer", method, got)
		}
		_ = resp.Body.Close()
	}
}

func TestBudgetBody_AnUpstreamThatBreaksOffIsNot(t *testing.T) {
	seedReserve(t, 10*time.Millisecond)
	srv := halfServer(t)
	ctx := budgetLeft(pagebudget.PageMaxGoal)
	resp, err := Send(SendSiteStage, &http.Client{Transport: &http.Transport{}}, getReq(t, ctx, srv.URL+"/200/broken"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	var e *pagebudget.ExhaustedError
	if err == nil || errors.As(err, &e) {
		t.Fatalf("a connection broken off by the upstream reads as %v, want its own error", err)
	}
	if got := pagebudget.Outcome(ctx); got != pagebudget.Within {
		t.Fatalf("outcome %v, want within: the budget had time left", got)
	}
}

// client-go reads its bodies itself, behind the same budget (BudgetTransport): Do
// wraps the error of the read, DoRaw returns it as it is.
func TestBudgetBody_AClientGoBodyIsExhaustedToo(t *testing.T) {
	srv := halfServer(t)
	cfg := Harden(&rest.Config{Host: srv.URL})
	cfg.APIPath, cfg.GroupVersion = "/api", &corev1.SchemeGroupVersion
	cfg.NegotiatedSerializer = scheme.Codecs.WithoutConversion()
	cli, err := rest.RESTClientFor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for name, read := range map[string]func(ctx context.Context, path string) error{
		"Do":    func(ctx context.Context, path string) error { return cli.Get().AbsPath(path).Do(ctx).Error() },
		"DoRaw": func(ctx context.Context, path string) error { _, err := cli.Get().AbsPath(path).DoRaw(ctx); return err },
	} {
		ctx := budgetLeft(400 * time.Millisecond)
		err := read(ctx, "/200/hang")
		if st, ok := BudgetStatus(err); !ok || st.Code != http.StatusGatewayTimeout {
			t.Errorf("RED budget: %s: a body cut by the budget fails with %v (%T), want the budget's 504", name, err, err)
		}
		if got := pagebudget.Outcome(ctx); got != pagebudget.ExhaustedAnswer {
			t.Errorf("RED budget: %s: the request's outcome is %v, want exhausted_answer", name, got)
		}
		err = read(budgetLeft(pagebudget.PageMaxGoal), "/200/broken")
		if _, ok := BudgetStatus(err); err == nil || ok {
			t.Errorf("%s: a connection broken off by the upstream fails with %v, want its own error", name, err)
		}
	}
}

// The /call passthrough reads its bodies itself, a 2xx in the caller's handler.
func TestBudgetBody_ThePassthroughAnswers504(t *testing.T) {
	seedReserve(t, 10*time.Millisecond)
	srv := halfServer(t)
	call := func(ctx context.Context, path string) *response.Status {
		return Do(ctx, request.RequestOptions{
			RequestInfo: request.RequestInfo{Path: path, Verb: ptr.To(http.MethodGet)},
			Endpoint:    &endpoints.Endpoint{ServerURL: srv.URL},
			ResponseHandler: func(rc io.ReadCloser) error {
				_, err := io.ReadAll(rc)
				return err
			},
		})
	}
	for _, path := range []string{"/200/hang", "/404/hang"} {
		if st := call(budgetLeft(400*time.Millisecond), path); st.Code != http.StatusGatewayTimeout || st.Reason != BudgetStatusReason {
			t.Errorf("RED budget: %s: %d %s %q, want 504 Timeout", path, st.Code, st.Reason, st.Message)
		}
	}
	for _, path := range []string{"/200/broken", "/404/broken"} {
		if st := call(budgetLeft(pagebudget.PageMaxGoal), path); st.Code != http.StatusInternalServerError {
			t.Errorf("%s: %d %s, want 500: the upstream broke off", path, st.Code, st.Reason)
		}
	}
}
