// issue1725_caller_decline_test.go — #1725: the caller-class dimension on
// customer serves and the closed decline reason of a refused Put, driven
// through the REAL restactions and widgets ServeHTTP (the s1265 harness) and the
// real store.
//
// MEASUREMENT ONLY. Nothing here may move a key, a cell read or a cell write:
// the key-freeze arms pin that (and cache/key_freeze_1725_test.go pins
// ComputeKey and its inputs).
//
// MUTANTS (run through scripts in the PR body):
//   - m1 drop the F6 noteDeclined (widgets.go)      -> TestIssue1725_F6_*,
//     TestIssue1725_Census_F6BranchRecordsItsDecline
//   - m2 map controller -> browser (caller_class.go) -> TestIssue1725_CallerClass_*
package dispatchers

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func ctx1725(ui jwtutil.UserInfo) context.Context {
	return xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(ui))
}

// --- the classifier ----------------------------------------------------------

func TestIssue1725_CallerClass_PrincipalTable(t *testing.T) {
	for _, tc := range []struct {
		name string
		ui   jwtutil.UserInfo
		want callerClass
	}{
		{"human", jwtutil.UserInfo{Username: "u", Principal: jwtutil.PrincipalHuman}, callerBrowser},
		{"controller", jwtutil.UserInfo{Username: "u", Principal: jwtutil.PrincipalController}, callerMachine},
		{"service", jwtutil.UserInfo{Username: "u", Principal: jwtutil.PrincipalService}, callerMachine},
		{"agent", jwtutil.UserInfo{Username: "u", Principal: jwtutil.PrincipalAgent}, callerMachine},
		{"no claim", jwtutil.UserInfo{Username: "u"}, callerUnknown},
		{"unknown kind reads empty", jwtutil.UserInfo{Username: "u", Principal: jwtutil.Principal("wizard")}, callerUnknown},
		// A delegated token's ACTOR decides: a controller acting for a person is a
		// machine, a person acting through a service token is a browser.
		{"delegated controller for a human", jwtutil.UserInfo{Username: "p", Principal: jwtutil.PrincipalHuman,
			Act: &jwtutil.Actor{Sub: "c", Principal: jwtutil.PrincipalController}}, callerMachine},
		{"delegated human actor, service subject", jwtutil.UserInfo{Username: "s", Principal: jwtutil.PrincipalService,
			Act: &jwtutil.Actor{Sub: "p", Principal: jwtutil.PrincipalHuman}}, callerBrowser},
		{"delegated actor with no claim", jwtutil.UserInfo{Username: "p", Principal: jwtutil.PrincipalHuman,
			Act: &jwtutil.Actor{Sub: "x"}}, callerUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := callerClassOf(ctx1725(tc.ui)); got != tc.want {
				t.Fatalf("callerClassOf = %s, want %s", callerClassNames[got], callerClassNames[tc.want])
			}
		})
	}
	if got := callerClassOf(context.Background()); got != callerUnknown {
		t.Fatalf("no verified user on ctx = %s, want unknown (never defaulted)", callerClassNames[got])
	}
}

func TestIssue1725_CallerClass_ClosedSetCensus(t *testing.T) {
	if len(callerClassNames) != int(numCallerClasses) || len(CallerClasses) != int(numCallerClasses) {
		t.Fatalf("callerClassNames %d / CallerClasses %d / numCallerClasses %d disagree", len(callerClassNames), len(CallerClasses), numCallerClasses)
	}
	seen := map[string]bool{}
	for c := callerClass(0); c < numCallerClasses; c++ {
		n := callerClassNames[c]
		if n == "" || seen[n] {
			t.Fatalf("class %d name %q is empty or duplicated", c, n)
		}
		seen[n] = true
	}
	for _, n := range CallerClasses {
		if !seen[n] {
			t.Fatalf("CallerClasses lists %q, which has no class", n)
		}
	}
	// Every principal kind plumbing knows is decided on purpose (a new kind that
	// falls to unknown must be a decision, not an accident).
	for _, p := range []jwtutil.Principal{jwtutil.PrincipalHuman, jwtutil.PrincipalAgent, jwtutil.PrincipalController, jwtutil.PrincipalService} {
		if !p.Known() {
			t.Fatalf("%q is not a known principal", p)
		}
		if callerClassOfPrincipal(p) == callerUnknown {
			t.Fatalf("the known principal kind %q classifies as unknown: decide it in caller_class.go", p)
		}
	}
}

// The class is read from the claim and nothing else: not the user name, not the
// groups (a group is configurable), not the User-Agent.
func TestIssue1725_CallerClass_OnlyThePrincipalClaimDecides(t *testing.T) {
	ctx := ctx1725(jwtutil.UserInfo{Username: "keycloak-config-kog-observe", Groups: []string{"krateo:rdc"}})
	if got := callerClassOf(ctx); got != callerUnknown {
		t.Fatalf("a machine-looking name and group with no claim = %s, want unknown", callerClassNames[got])
	}
	ctx = ctx1725(jwtutil.UserInfo{Username: "alice", Groups: []string{"devs"}, Principal: jwtutil.PrincipalController})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/call", nil).WithContext(ctx)
	req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh) Chrome/159")
	_ = rec
	if got := callerClassOf(req.Context()); got != callerMachine {
		t.Fatalf("a browser User-Agent changed a controller token's class to %s", callerClassNames[got])
	}
}

// --- counters, span, and the unchanged maps ---------------------------------

func c1725Snap() (by, cold map[string]uint64, dec map[string]uint64) {
	by, cold, dec = map[string]uint64{}, map[string]uint64{}, map[string]uint64{}
	for _, c := range CustomerServesByCallerSnapshot() {
		by[c.Handler+"|"+c.Outcome+"|"+c.CallerClass] = c.Count
	}
	for _, c := range CustomerColdServesByCallerSnapshot() {
		cold[c.Handler+"|"+c.Cause+"|"+c.CallerClass] = c.Count
	}
	for _, c := range CustomerDeclinedServesSnapshot() {
		dec[c.Handler+"|"+c.CallerClass+"|"+c.DeclineReason] = c.Count
	}
	return
}

func d1725(before, after map[string]uint64) map[string]uint64 {
	out := map[string]uint64{}
	for k, v := range after {
		if v != before[k] {
			out[k] = v - before[k]
		}
	}
	return out
}

func eq1725(t *testing.T, what string, got, want map[string]uint64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: moved %v, want %v", what, got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("%s: moved %v, want %v", what, got, want)
		}
	}
}

func TestIssue1725_CallerClass_CountedOnEveryHandlerAndOutcome(t *testing.T) {
	for _, tg := range s1265Targets {
		h := tg.name
		for _, tc := range []struct {
			name      string
			principal jwtutil.Principal
			class     string
		}{
			{"human", jwtutil.PrincipalHuman, "browser"},
			{"controller", jwtutil.PrincipalController, "machine"},
			{"none", "", "unknown"},
		} {
			t.Run(h+"/"+tc.name, func(t *testing.T) {
				e := s1265Setup(t, tg)
				ctx := ctx1725(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}, Principal: tc.principal})
				by0, cold0, _ := c1725Snap()
				plain0 := s1265Snap(t)
				e.serve(ctx, nil) // cold
				e.serve(ctx, nil) // fresh
				by1, cold1, _ := c1725Snap()
				eq1725(t, "by-caller serves", d1725(by0, by1), map[string]uint64{
					h + "|cold|" + tc.class: 1, h + "|fresh|" + tc.class: 1})
				eq1725(t, "by-caller cold", d1725(cold0, cold1), map[string]uint64{h + "|never_stored|" + tc.class: 1})
				// The existing maps keep their shape and sum every caller.
				s1265AssertDelta(t, "the unchanged maps", plain0,
					map[string]uint64{h + "|cold": 1, h + "|fresh": 1, "cold|" + h + "|" + coldCauseNeverStored: 1})
			})
		}
	}
}

func TestIssue1725_CallerClass_SpanAttributeCarriesTheClassAndNoIdentity(t *testing.T) {
	tg := s1265Targets[0]
	e := s1265Setup(t, tg)
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	base := ctx1725(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}, Principal: jwtutil.PrincipalController})
	ctx, span := tp.Tracer("t").Start(base, "GET /call")
	e.serve(ctx, nil)
	span.End()
	spans := exp.GetSpans()
	got := map[attribute.Key]string{}
	for _, kv := range spans[len(spans)-1].Attributes {
		got[kv.Key] = kv.Value.Emit()
	}
	if got[spanAttrServeCallerClass] != "machine" {
		t.Fatalf("span %s = %q, want machine: %v", spanAttrServeCallerClass, got[spanAttrServeCallerClass], got)
	}
	for k, v := range got {
		if strings.Contains(v, h1User) || strings.Contains(v, "devs") {
			t.Fatalf("span attribute %s carries identity: %q", k, v)
		}
	}
}

// --- the decline reason ------------------------------------------------------

func serveDecline1725(t *testing.T, e *s1265Env, ctx context.Context, edit func(*http.Request)) (cause, reason string) {
	t.Helper()
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	defer func() { _ = tp.Shutdown(context.Background()) }()
	sctx, span := tp.Tracer("t").Start(ctx, "GET /call")
	rec := e.serve(sctx, edit)
	span.End()
	spans := exp.GetSpans()
	for _, kv := range spans[len(spans)-1].Attributes {
		if kv.Key == spanAttrServeDeclineReason {
			reason = kv.Value.Emit()
		}
	}
	return rec.Header().Get(ServeCauseHeader), reason
}

// A request whose own resolve was refused a Put names the reason on that very
// serve (never_stored cause, no ledger record yet), and the next cold serve of
// the key reads the same reason from the ledger (cause declined).
func TestIssue1725_Decline_OwnThenLedger(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			ctx := ctx1725(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}, Principal: jwtutil.PrincipalHuman})
			e.requesterDialled.Store(true) // an external touch: the Put-gate declines it
			_, dec0 := func() (a, b map[string]uint64) { _, _, d := c1725Snap(); return nil, d }()
			cause, reason := serveDecline1725(t, e, ctx, nil)
			if cause != coldCauseNeverStored || reason == "" {
				t.Fatalf("first visit: cause %q reason %q, want never_stored and a reason", cause, reason)
			}
			cause2, reason2 := serveDecline1725(t, e, ctx, nil)
			if cause2 != coldCauseDeclined || reason2 != reason {
				t.Fatalf("after the decline: cause %q reason %q, want declined and %q", cause2, reason2, reason)
			}
			_, _, dec1 := c1725Snap()
			moved := d1725(dec0, dec1)
			if moved[tg.name+"|browser|"+reason] != 2 || len(moved) != 1 {
				t.Fatalf("declined counter moved %v, want only %s|browser|%s +2", moved, tg.name, reason)
			}
		})
	}
}

// F6: the undeclared-extras quarantine is a decline like the others. Its cold
// serve names undeclared_extras, and the NEXT cold serve of the key reads
// declined (not never_stored) from the ledger. Mutant m1 (drop the F6
// noteDeclined) turns the second read back into never_stored.
func TestIssue1725_F6_UndeclaredExtrasIsRecordedInTheLedger(t *testing.T) {
	tg := s1265Targets[1]
	tg.cr = func() *unstructured.Unstructured {
		return h1WidgetUnstructured(map[string]any{
			"widgetDataTemplate": []any{map[string]any{"forPath": "foo", "expression": "${ .foo }"}},
		})
	}
	e := s1265Setup(t, tg)
	ctx := ctx1725(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}, Principal: jwtutil.PrincipalHuman})
	withExtras := func(r *http.Request) {
		q := r.URL.Query()
		q.Set("extras", `{"foo":"bar"}`)
		r.URL.RawQuery = q.Encode()
	}
	cause, reason := serveDecline1725(t, e, ctx, withExtras)
	if cause != coldCauseNeverStored || reason != "undeclared_extras" {
		t.Fatalf("first visit: cause %q reason %q, want never_stored and undeclared_extras", cause, reason)
	}
	cause, reason = serveDecline1725(t, e, ctx, withExtras)
	if cause != coldCauseDeclined || reason != "undeclared_extras" {
		t.Fatalf("second visit: cause %q reason %q, want declined and undeclared_extras (the F6 decline must be in the ledger)", cause, reason)
	}
}

// A decline by a non-customer writer is read by the next customer cold serve:
// the ledger record names it even though the customer's own resolve declined
// nothing.
func TestIssue1725_Decline_RefresherDeclineIsNamedByTheNextCustomerServe(t *testing.T) {
	tg := s1265Targets[0]
	e := s1265Setup(t, tg)
	ctx := ctx1725(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}, Principal: jwtutil.PrincipalHuman})
	key, handle, _ := e.key(t, ctx)
	store, ok := handle.(*cache.ResolvedCacheStore)
	if !ok {
		t.Fatalf("setup: handle is %T", handle)
	}
	store.NoteDeclined(key, cache.DeclineRefresherOrSeed)
	cause, reason := serveDecline1725(t, e, ctx, nil)
	if cause != coldCauseDeclined || reason != "refresher_or_seed" {
		t.Fatalf("cause %q reason %q, want declined and refresher_or_seed", cause, reason)
	}
}

func TestIssue1725_Decline_NoteDeclinedAttributesANonCustomerWriter(t *testing.T) {
	var got cache.DeclineReason
	h := declineSpy{note: func(_ string, why cache.DeclineReason) { got = why }}
	noteDeclined(context.Background(), h, "k", cache.DeclineOther) // a customer-less ctx: workclass is not Customer
	if got != cache.DeclineRefresherOrSeed {
		t.Fatalf("a non-customer writer's unattributable decline = %s, want refresher_or_seed", got)
	}
	noteDeclined(context.Background(), h, "k", cache.DeclineDeclaredWrite)
	if got != cache.DeclineDeclaredWrite {
		t.Fatalf("a base reason was rewritten to %s", got)
	}
}

type declineSpy struct {
	note func(string, cache.DeclineReason)
}

func (s declineSpy) NoteDeclined(key string, why cache.DeclineReason) { s.note(key, why) }

// --- the key stays frozen ----------------------------------------------------

// The caller class and the decline reason are measurement: the same identity
// derives the same key whatever principal its token carries.
func TestIssue1725_KeyFreeze_PrincipalDoesNotMoveTheKey(t *testing.T) {
	for _, tg := range s1265Targets {
		t.Run(tg.name, func(t *testing.T) {
			e := s1265Setup(t, tg)
			var keys []string
			for _, p := range []jwtutil.Principal{"", jwtutil.PrincipalHuman, jwtutil.PrincipalController, jwtutil.PrincipalService, jwtutil.PrincipalAgent} {
				k, _, _ := e.key(t, ctx1725(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}, Principal: p}))
				keys = append(keys, k)
			}
			for _, k := range keys[1:] {
				if k != keys[0] || k == "" {
					t.Fatalf("the key moved with the principal kind: %v", keys)
				}
			}
		})
	}
}

// A machine and a browser caller of the same identity share one cell: the
// browser's cold fill is the machine's fresh hit. The dimension changes no read.
func TestIssue1725_KeyFreeze_MachineReadsTheCellABrowserWrote(t *testing.T) {
	e := s1265Setup(t, s1265Targets[0])
	browser := ctx1725(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}, Principal: jwtutil.PrincipalHuman})
	machine := ctx1725(jwtutil.UserInfo{Username: h1User, Groups: []string{"devs"}, Principal: jwtutil.PrincipalController})
	e.serve(browser, nil)
	rec := e.serve(machine, nil)
	s1265Header(t, "the machine's read of the browser's cell", rec, "fresh")
	e.wantResolves(t, "one resolve for both callers", 1)
}

// --- censuses ---------------------------------------------------------------

func parseDispatchers1725(t *testing.T, file string) (*token.FileSet, *ast.File) {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, file, nil, parser.ParseComments)
	if err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	return fset, f
}

func callName1725(c *ast.CallExpr) string {
	switch fn := c.Fun.(type) {
	case *ast.Ident:
		return fn.Name
	case *ast.SelectorExpr:
		if id, ok := fn.X.(*ast.Ident); ok {
			return id.Name + "." + fn.Sel.Name
		}
		return fn.Sel.Name
	}
	return ""
}

func blockHasCall1725(b *ast.BlockStmt, names ...string) bool {
	found := false
	ast.Inspect(b, func(n ast.Node) bool {
		if c, ok := n.(*ast.CallExpr); ok {
			for _, nm := range names {
				if callName1725(c) == nm {
					found = true
				}
			}
		}
		return !found
	})
	return found
}

// enclosing1725 returns the innermost BlockStmt holding the statement that
// contains pos.
func enclosing1725(f *ast.File, pos token.Pos) *ast.BlockStmt {
	var best *ast.BlockStmt
	ast.Inspect(f, func(n ast.Node) bool {
		if b, ok := n.(*ast.BlockStmt); ok && b.Pos() <= pos && pos <= b.End() {
			if best == nil || (b.End()-b.Pos()) < (best.End()-best.Pos()) {
				best = b
			}
		}
		return true
	})
	return best
}

// Every noteDeclined call states its reason: a cache.Decline* constant, a
// cache.DeclineReasonOf* mapping, or the helper's own parameter.
func TestIssue1725_Census_EveryNoteDeclinedNamesAReason(t *testing.T) {
	files, _ := dispatcherSources1725(t)
	calls := 0
	for _, file := range files {
		_, f := parseDispatchers1725(t, file)
		ast.Inspect(f, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok || callName1725(c) != "noteDeclined" {
				return true
			}
			calls++
			if len(c.Args) != 4 {
				t.Errorf("%s: noteDeclined has %d args, want 4 (ctx, handle, key, reason)", file, len(c.Args))
				return true
			}
			switch a := c.Args[3].(type) {
			case *ast.SelectorExpr: // cache.DeclineX
				if id, ok := a.X.(*ast.Ident); !ok || id.Name != "cache" || !strings.HasPrefix(a.Sel.Name, "Decline") {
					t.Errorf("%s: noteDeclined reason %v is not a cache.Decline* constant", file, a.Sel.Name)
				}
			case *ast.CallExpr: // cache.DeclineReasonOfPut(...)
				if !strings.HasPrefix(callName1725(a), "cache.DeclineReasonOf") {
					t.Errorf("%s: noteDeclined reason call %s is not a cache.DeclineReasonOf* mapping", file, callName1725(a))
				}
			default:
				t.Errorf("%s: noteDeclined reason is %T, want a cache.Decline* constant or mapping", file, a)
			}
			return true
		})
	}
	if calls < 4 {
		t.Fatalf("the census found %d noteDeclined calls, want at least 4 (evict helpers x2, class drift x2, F6): the scan is blind", calls)
	}
}

// The F6 omission #1725 fixed: the undeclared-extras branch bumps its counter,
// so it must record its decline in the same block.
func TestIssue1725_Census_F6BranchRecordsItsDecline(t *testing.T) {
	_, f := parseDispatchers1725(t, "widgets.go")
	found := false
	ast.Inspect(f, func(n ast.Node) bool {
		c, ok := n.(*ast.CallExpr)
		if !ok || callName1725(c) != "bumpWidgetSkippedUndeclaredExtrasPut" {
			return true
		}
		found = true
		b := enclosing1725(f, c.Pos())
		if b == nil || !blockHasCall1725(b, "noteDeclined") || !blockHasCall1725(b, "serve.declinedBy") {
			t.Errorf("the undeclared-extras branch does not record its decline (noteDeclined + serve.declinedBy)")
		}
		return true
	})
	if !found {
		t.Fatalf("the census did not find the undeclared-extras branch: the scan is blind")
	}
}

// Every Put-chain decline site in the two handlers records the request's own
// reason on the serve recorder.
func TestIssue1725_Census_EveryDeclineSiteNamesItsReasonOnTheServe(t *testing.T) {
	for _, file := range []string{"restactions.go", "widgets.go"} {
		_, f := parseDispatchers1725(t, file)
		sites := 0
		ast.Inspect(f, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch callName1725(c) {
			case "evictUnstorable", "evictOnPermanentDecline", "noteDeclined":
				sites++
				// The branch body, or the body one level out when the call sits in
				// the branch's own eligibility guard (the F6 site).
				b := enclosing1725(f, c.Pos())
				ok := b != nil && blockHasCall1725(b, "serve.declinedBy")
				if !ok && b != nil {
					if outer := enclosing1725(f, b.Pos()-1); outer != nil && outer != b {
						ok = blockHasCall1725(outer, "serve.declinedBy") && outer.End()-outer.Pos() < 20000
					}
				}
				if !ok {
					t.Errorf("%s: a %s site does not record serve.declinedBy in its branch", file, callName1725(c))
				}
			}
			return true
		})
		if sites < 4 {
			t.Fatalf("%s: the census found %d decline sites, want at least 4: the scan is blind", file, sites)
		}
	}
}

// dispatcherSources1725 lists the package's non-test sources.
func dispatcherSources1725(t *testing.T) ([]string, error) {
	t.Helper()
	all, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	var out []string
	for _, f := range all {
		if !strings.HasSuffix(f, "_test.go") {
			out = append(out, f)
		}
	}
	return out, nil
}
