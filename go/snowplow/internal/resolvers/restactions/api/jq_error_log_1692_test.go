package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/redact"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

// #1692 — a jq runtime error quotes the data the filter read (`keys cannot be
// applied to: string ("alice@corp.example")`), and a skip line used to log the
// error's text. Whatever the data holds, no skip line carries it; the line
// carries the class of the failure and the filter's digest.
func TestIssue1692_JQSkipLineNeverCarriesAValueTheFilterRead(t *testing.T) {
	const canary = "alice-the-identity@corp.example"
	for _, c := range []struct {
		name, class string
		mk          func(filter string) *templates.API
		filter      string
	}{
		{"path", reasonJQPathError, func(f string) *templates.API { return &templates.API{Name: "s", Path: f} }, `${ "/v2/" + (.user | keys) }`},
		{"payload", reasonJQPayloadError, func(f string) *templates.API { return &templates.API{Name: "s", Path: "/v2/x", Payload: ptr.To(f)} }, `${ .user | keys }`},
		{"header", reasonJQHeaderError, func(f string) *templates.API { return &templates.API{Name: "s", Path: "/v2/x", Headers: []string{f}} }, `${ .user | keys }`},
		// error(<data>) renders as the data's own string; one that starts like
		// the sanitizer's own wrappers must not pass for a query-derived error.
		{"payload error(data)", reasonJQPayloadError, func(f string) *templates.API { return &templates.API{Name: "s", Path: "/v2/x", Payload: ptr.To(f)} }, `${ error(.mimic) }`},
	} {
		t.Run(c.name, func(t *testing.T) {
			dict := map[string]any{"user": canary, "mimic": "invalid jq query " + canary}
			var buf bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
			opts, skips, err := createRequestOptionsWithSkips(context.Background(), log, c.mk(c.filter), dict, false)
			if err != nil {
				t.Fatal(err)
			}
			if len(opts) != 0 || len(skips) != 1 || skips[0].reason.class != c.class {
				t.Fatalf("PRE: planned %+v, skips %+v, want one %s", opts, skips, c.class)
			}
			got := buf.String()
			if !strings.Contains(got, "skipping api call") {
				t.Fatalf("PRE: no skip line to read: %q", got)
			}
			if strings.Contains(got, canary) {
				t.Fatalf("RED: a value the filter read is on the skip line: %s", got)
			}
			if strings.Contains(skips[0].reason.logText(), canary) {
				t.Fatalf("RED: logText quotes the data: %q", skips[0].reason.logText())
			}
			// The detail is the (sanitized) error text kept for inspect: no log
			// line may carry it, so a line that restores it goes RED even when
			// the sanitizer removed every value from it.
			if d := skips[0].reason.detail; !strings.Contains(d, "errored") || strings.Contains(got, d) || strings.Contains(got, "errored") {
				t.Fatalf("RED: the skip line carries the jq error text %q: %s", d, got)
			}
			for _, want := range []string{
				`"jq_phase":"runtime"`,
				`"jq_class":"`,
				`"filter_sha256":"` + redact.TextDigest(c.filter) + `"`,
				`"reason_class":"` + c.class + `"`,
			} {
				if !strings.Contains(got, want) {
					t.Errorf("the skip line lacks %s: %s", want, got)
				}
			}
		})
	}
}

// The class of a failed filter is the gojq type, whatever the data; a parse
// error is a parse error, and a message that merely starts like a wrapper is a
// runtime error (#1692).
func TestIssue1692_FaultOfNamesPhaseAndClassNeverMessage(t *testing.T) {
	if p, c := jqsupport.FaultOf(nil); p != "" || c != "" {
		t.Fatalf("nil: %q %q", p, c)
	}
	_, perr := jqsupport.Eval(context.Background(), jqsupport.EvalOptions{Query: ".a |", Data: map[string]any{}})
	if p, c := jqsupport.FaultOf(perr); p != jqsupport.FaultParse || c != "ParseError" {
		t.Fatalf("parse error: phase %q class %q (%v)", p, c, perr)
	}
	_, rerr := jqsupport.Eval(context.Background(), jqsupport.EvalOptions{Query: ".u | keys", Data: map[string]any{"u": "bob@corp.example"}})
	p, c := jqsupport.FaultOf(rerr)
	if p != jqsupport.FaultRuntime || c == "" || strings.Contains(c, "bob") {
		t.Fatalf("runtime error: phase %q class %q", p, c)
	}
	// gojq itself prefixes error(<data>) with "error: ", so no data string can
	// start like a wrapper today; the sanitizer must not depend on that: only an
	// error that WRAPS a cause is a query wrapper, whatever its message says.
	mimic := errors.New("invalid jq query bob@corp.example")
	if got := jqsupport.SanitizeError(mimic); strings.Contains(got.Error(), "bob@corp.example") {
		t.Fatalf("RED: a data string that starts like a wrapper passed the sanitizer: %q", got)
	}
	wrapped := fmt.Errorf("invalid jq query %q: %w", ".a |", errors.New("syntax"))
	if got := jqsupport.SanitizeError(wrapped); got != wrapped {
		t.Fatalf("PRE: a real wrapper must pass unchanged, got %v", got)
	}
	if p, _ := jqsupport.FaultOf(mimic); p != jqsupport.FaultRuntime {
		t.Fatalf("RED: the mimic's phase = %q, want runtime", p)
	}
}
