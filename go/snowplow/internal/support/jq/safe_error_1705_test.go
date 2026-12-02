package jq

// safe_error_1705_test.go — #1705: a context error is not a jq fault, and a
// gojq error keeps its class and types whatever wraps it.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/itchyny/gojq"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
)

// gojqRuntimeError runs a query that fails on a string, as a real jq type error.
func gojqRuntimeError(t *testing.T) error {
	t.Helper()
	q, err := gojq.Parse(`keys`)
	if err != nil {
		t.Fatal(err)
	}
	v, _ := q.Run("secret-value-1705").Next()
	e, isErr := v.(error)
	if !isErr {
		t.Fatal("expected a jq runtime error")
	}
	return e
}

func TestIssue1705_ContextErrorsPassThroughSanitizeError(t *testing.T) {
	for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
		for name, in := range map[string]error{
			"bare":    want,
			"wrapped": fmt.Errorf("unable to resolve filter: %w", want),
			"text":    fmt.Errorf("fetch https://secret-host/%s: %w", "tok-1705", want),
		} {
			got := SanitizeError(in)
			if !errors.Is(got, want) {
				t.Errorf("%v/%s: errors.Is lost: %v", want, name, got)
			}
			var re *RuntimeError
			if errors.As(got, &re) {
				t.Errorf("%v/%s: sanitized into a RuntimeError: %v", want, name, got)
			}
			if strings.Contains(got.Error(), "tok-1705") {
				t.Errorf("%v/%s: wrapper text escaped: %v", want, name, got)
			}
		}
	}
}

// The page budget's own exhaustion answers Is(DeadlineExceeded) but is not the
// sentinel: it must not be flattened into one.
func TestIssue1705_PageBudgetIsNotFlattened(t *testing.T) {
	var be error = &pagebudget.ExhaustedError{}
	got := SanitizeError(fmt.Errorf("x: %w", be))
	if got == context.DeadlineExceeded {
		t.Fatalf("snowplow's own budget error became the context sentinel")
	}
}

func TestIssue1705_WrappedGojqErrorKeepsClassAndTypes(t *testing.T) {
	base := gojqRuntimeError(t)
	plain := toRuntimeError(base)
	if plain.Class == "" || len(plain.Types) == 0 {
		t.Fatalf("baseline lost class/types: %+v", plain)
	}
	cases := map[string]error{
		"single %w": fmt.Errorf("a: %w", base),
		"two %w":    fmt.Errorf("a: %w, b: %w", base, errors.New("other")),
		"join":      errors.Join(errors.New("first"), fmt.Errorf("a: %w", base)),
		"nested":    fmt.Errorf("outer: %w", errors.Join(errors.New("x"), base)),
	}
	for name, in := range cases {
		got := toRuntimeError(in)
		if got.Class != plain.Class || strings.Join(got.Types, ",") != strings.Join(plain.Types, ",") {
			t.Errorf("%s: got %+v, want %+v", name, got, plain)
		}
		if !strings.Contains(got.Error(), "(got string)") || strings.Contains(got.Error(), "secret-value-1705") {
			t.Errorf("%s: rendered %q", name, got.Error())
		}
	}
}

// #1705 review B1: IterateValues built its error with toRuntimeError directly,
// so a cancelled ctx became "jq runtime error: errorString". It keeps the
// context error now, and a real failure is still a *RuntimeError.
func TestIssue1705_IterateValuesKeepsAContextError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	data := map[string]any{"items": []any{map[string]any{"a": "x"}}}
	_, err := IterateValues(ctx, `[.items[] | .a | ascii_downcase]`, data, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("#1705 RED: err=%v, want context.Canceled preserved", err)
	}
	var re *RuntimeError
	if errors.As(err, &re) {
		t.Fatalf("#1705 RED: a cancelled iterator became a RuntimeError: %v", err)
	}
	_, err = IterateValues(context.Background(), `.a | keys`, map[string]any{"a": "text"}, nil)
	if !errors.As(err, &re) || !strings.Contains(err.Error(), "(got string)") {
		t.Fatalf("a real iterator error must stay a RuntimeError with its types: %v", err)
	}
}
