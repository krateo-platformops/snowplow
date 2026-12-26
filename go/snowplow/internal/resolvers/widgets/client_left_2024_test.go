package widgets

// client_left_2024_test.go — #2024: what Resolve reports as complete, and the
// context its computing steps run on. The whole path is in
// handlers/dispatchers/client_left_widget_2024_test.go.

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
)

func TestIssue2024_ReadsComplete(t *testing.T) {
	for _, c := range []struct {
		name            string
		leaves, reports bool // the caller leaves inside the apiRef step; that step reports its reads as ended
		apiRefErr       error
		validateErr     error
		noTemplate      bool
		want            bool
		wantErr         bool
	}{
		{name: "the caller stays", want: true},
		{name: "leaves after the last read", leaves: true, reports: true, want: true},
		{name: "leaves before", leaves: true, wantErr: true},
		{name: "leaves before, and nothing is left to compute", leaves: true, noTemplate: true},
		{name: "the apiRef fails", leaves: true, reports: true, apiRefErr: errors.New("boom"), wantErr: true},
		{name: "the status check fails", leaves: true, reports: true, validateErr: context.Canceled, wantErr: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(hermeticCtx(t))
			defer cancel()
			orig := resolveApiRefFn
			t.Cleanup(func() { resolveApiRefFn = orig })
			resolveApiRefFn = func(_ context.Context, o ResolveOptions) (map[string]any, error) {
				if c.leaves {
					cancel()
				}
				*o.apiRefReads = c.reports
				return map[string]any{"v": "one"}, c.apiRefErr
			}
			stubValidate(t, c.validateErr)
			w := baseWidget()
			if !c.noTemplate {
				w.Object["spec"].(map[string]any)["widgetDataTemplate"] = []any{
					map[string]any{"forPath": "label", "expression": "${ .v }"}}
			}
			got := false
			_, err := Resolve(ctx, ResolveOptions{In: w, ReadsComplete: &got})
			if got != c.want || (err != nil) != c.wantErr {
				t.Fatalf("RED: ReadsComplete=%v err=%v, want %v and an error: %v", got, err, c.want, c.wantErr)
			}
		})
	}
}

func TestIssue2024_WithoutTheOptionACancelledResolveStops(t *testing.T) {
	ctx, cancel := context.WithCancel(hermeticCtx(t))
	defer cancel()
	orig := resolveApiRefFn
	t.Cleanup(func() { resolveApiRefFn = orig })
	resolveApiRefFn = func(_ context.Context, o ResolveOptions) (map[string]any, error) {
		cancel()
		*o.apiRefReads = true
		return map[string]any{"v": "one"}, nil
	}
	stubValidate(t, nil)
	w := baseWidget()
	w.Object["spec"].(map[string]any)["widgetDataTemplate"] = []any{map[string]any{"forPath": "label", "expression": "${ .v }"}}
	if _, err := Resolve(ctx, ResolveOptions{In: w}); !errors.Is(err, context.Canceled) {
		t.Fatalf("RED: nobody asked for the finished answer, so the resolve must stop: %v", err)
	}
}

func TestIssue2024_ComputeCtx(t *testing.T) {
	asked := ResolveOptions{ReadsComplete: new(bool)}
	ctx, cancel := context.WithCancel(pagebudget.WithCustomer(context.Background(), time.Now()))
	calc, end := computeCtx(ctx, asked)
	defer end()
	cancel()
	if calc.Err() != nil {
		t.Fatal("RED: computing stops with the caller")
	}
	if _, ok := pagebudget.From(calc); !ok {
		t.Fatal("RED: the page budget is lost, so a read on this context would have no bound")
	}
	d, ok := calc.Deadline()
	if left := time.Until(d); !ok || left <= 0 || left > cache.DemandRevalidationDeadline() {
		t.Fatalf("RED: computing has no bound (%v, %v)", ok, left)
	}
	if got, _ := computeCtx(ctx, ResolveOptions{}); got != ctx {
		t.Fatal("RED: a caller that did not ask must keep its context")
	}
	own, cancelOwn := context.WithTimeout(context.Background(), time.Minute)
	defer cancelOwn()
	if got, _ := computeCtx(own, asked); got != own {
		t.Fatal("RED: a context with a deadline of its own must keep it")
	}
}
