package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"k8s.io/client-go/rest"
)

// stepOver is stage410 over the items of a jq array; path is a jq text of one item.
func stepOver(id, verb, items, path string) *templates.API {
	s := stage410(id, verb, "${ "+path+" }")
	s.DependsOn = &templates.Dependency{Iterator: ptr.To(items)}
	return s
}

const (
	appsJQ  = `"/apis/composition.krateo.io/v1alpha1/namespaces/team-a/fireworksapps"`
	inNSJQ  = `"/apis/composition.krateo.io/v1alpha1/namespaces/" + .ns + "/fireworksapps/" + .name`
	namedJQ = appsJQ + ` + "/" + .name`
)

// A write stage that is not sent is one decision and one record, however many items
// it has: the body says how many, and the target is what all of them have in common.
// A stage of one item is recorded with its own target, as a stage without items is.
func TestSkippedStep_IsOneRecord(t *testing.T) {
	const refused = "not sent: snowplow refused the request"
	type want struct {
		n                                    int // the items the body says, 0 for none
		reason, verb, resource, ns, name, ep string
	}
	const dry, export, path, tmpl = audit.DenialDryRunNotExecuted, audit.DenialWriteRefused, audit.DenialInvalidPath, audit.DenialTemplateError
	external := stepOver("s", http.MethodPost, `[range(5)|{n:.}]`, `"/render/" + (.n|tostring)`)
	external.EndpointRef = extStage410("s", "", "").EndpointRef
	for name, c := range map[string]struct {
		mark   func(context.Context) context.Context
		stages []*templates.API
		want   []want
	}{
		"20,000 creates": {cache.WithInert, []*templates.API{stepOver("s", http.MethodPost, `[range(20000)|{n:.}]`, appsJQ)},
			[]want{{20000, dry, "create", "fireworksapps", "team-a", "", ""}}},
		"20,000 objects": {cache.WithInert, []*templates.API{stepOver("s", http.MethodDelete, `[range(20000)|{name:"a\(.)"}]`, namedJQ)},
			[]want{{20000, dry, "delete", "fireworksapps", "team-a", "", ""}}},
		"one item": {cache.WithInert, []*templates.API{stepOver("s", http.MethodDelete, `[{name:"a"}]`, namedJQ)},
			[]want{{0, dry, "delete", "fireworksapps", "team-a", "a", ""}}},
		"no items": {cache.WithInert, []*templates.API{stage410("s", http.MethodDelete, base22+"/a")},
			[]want{{0, dry, "delete", "fireworksapps", "team-a", "a", ""}}},
		"two steps": {cache.WithInert, []*templates.API{stepOver("s", http.MethodPost, `[range(3)|{n:.}]`, appsJQ), stepOver("t", http.MethodDelete, `[range(4)|{name:"a\(.)"}]`, namedJQ)},
			[]want{{3, dry, "create", "fireworksapps", "team-a", "", ""}, {4, dry, "delete", "fireworksapps", "team-a", "", ""}}},
		"one name in two namespaces": {cache.WithInert, []*templates.API{stepOver("s", http.MethodDelete, `[{ns:"team-a",name:"a"},{ns:"team-b",name:"a"},{ns:"team-b",name:"a"}]`, inNSJQ)},
			[]want{{3, dry, "delete", "fireworksapps", "", "", ""}}},
		"two kinds": {cache.WithInert, []*templates.API{stepOver("s", http.MethodDelete, `[{r:"configmaps"},{r:"pods"}]`, `"/api/v1/namespaces/team-a/" + .r + "/a"`)},
			[]want{{2, dry, "delete", "", "", "", ""}}},
		"a named endpoint": {cache.WithInert, []*templates.API{external},
			[]want{{5, dry, "post", "", "", "", extRef410}}},
		"an export": {cache.WithExportRead, []*templates.API{stepOver("s", http.MethodPost, `[range(300)|{n:.}]`, appsJQ)},
			[]want{{300, export, "create", "fireworksapps", "team-a", "", ""}}},
		"background work": {cache.WithBackgroundResolve, []*templates.API{stepOver("s", http.MethodPost, `[range(3)|{n:.}]`, appsJQ)}, nil},
		"paths that are refused": {nil, []*templates.API{stepOver("s", http.MethodDelete, `[range(200)|{name:"a%2Fb\(.)"}]`, namedJQ)},
			[]want{{200, path, "delete", "", "", "", ""}}},
		"templates that fail": {nil, []*templates.API{stepOver("s", http.MethodDelete, `[range(200)|{n:.}]`, `error("x")`)},
			[]want{{200, tmpl, "delete", "", "", "", ""}}},
	} {
		t.Run(name, func(t *testing.T) {
			recs := resolve22(t, c.mark, c.stages...)
			if len(recs) != len(c.want) {
				t.Fatalf("RED: %d records, want %d", len(recs), len(c.want))
			}
			for i, w := range c.want {
				checkSkipped(t, recs[i], refused, w.n, map[string]string{
					krateoaudit.KeyRESTActionStage: c.stages[i].Name,
					krateoaudit.KeyOutcome:         krateoaudit.OutcomeDenied,
					krateoaudit.KeyDenialReason:    w.reason,
					krateoaudit.KeyVerb:            w.verb,
					krateoaudit.KeyObjectResource:  w.resource,
					krateoaudit.KeyNamespace:       w.ns,
					krateoaudit.KeyObjectName:      w.name,
					krateoaudit.KeyEndpointRefName: w.ep,
				})
			}
		})
	}
}

func checkSkipped(t *testing.T, r sdklog.Record, body string, items int, want map[string]string) {
	t.Helper()
	if items > 0 {
		body += fmt.Sprintf(" (%d items)", items)
	}
	if got := r.Body().AsString(); got != body {
		t.Errorf("RED: the body is %q, want %q", got, body)
	}
	a := attrs22(r)
	for k, v := range want {
		if a[k] != v {
			t.Errorf("RED: %s is %q, want %q", k, a[k], v)
		}
	}
	var opts []audittest.Option
	if a[krateoaudit.KeyObjectResource] == "" && a[krateoaudit.KeyServerAddress] == "" {
		opts = append(opts, audittest.AllowIncomplete(krateoaudit.RuleTarget))
	}
	conforms22(t, r, opts...)
}

// The caller is still told of each item, and each write that is sent is a record of
// its own.
func TestSkippedStep_TheAnswerAndTheSentWritesStay(t *testing.T) {
	const items = 300
	for name, c := range map[string]struct {
		mark    func(context.Context) context.Context
		records int
		errors  int
	}{
		"a dry run": {cache.WithInert, 1, items},
		"sent":      {nil, items, 0},
	} {
		t.Run(name, func(t *testing.T) {
			api := upstream22(t)
			env22(t, api.URL)
			rec := audittest.NewRecorder(t)
			audit.SetDefault(audit.New(rec.Logger(audit.Scope)))
			t.Cleanup(func() { audit.SetDefault(nil) })
			ctx := ctxWithUser(user410, group410)
			if c.mark != nil {
				ctx = c.mark(ctx)
			}
			dict := Resolve(ctx, ResolveOptions{RC: &rest.Config{Host: api.URL}, AuthnNS: raNS410,
				Items:               []*templates.API{stepOver("s", http.MethodPost, fmt.Sprintf(`[range(%d)|{n:.}]`, items), appsJQ)},
				RESTActionNamespace: raNS410, RESTActionName: raName410})
			if n := len(rec.Records()); n != c.records {
				t.Errorf("RED: %d records, want %d", n, c.records)
			}
			errs, _ := dict["sErr"].([]any)
			if len(errs) != c.errors {
				t.Fatalf("RED: the answer has %d errors (%T), want %d", len(errs), dict["sErr"], c.errors)
			}
			for _, e := range errs {
				if s := fmt.Sprint(e); !strings.Contains(s, StageReasonNotExecuted) || !strings.Contains(s, `dry-run: stage "s" verb POST is not executed`) {
					t.Fatalf("RED: an item's error is %s", s)
				}
			}
		})
	}
}
