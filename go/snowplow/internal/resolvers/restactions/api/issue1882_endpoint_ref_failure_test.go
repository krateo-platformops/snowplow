package api

// issue1882_endpoint_ref_failure_test.go — #1882: a stage's endpointRef Secret
// that cannot be read logs once at ERROR and then at DEBUG while the failure is
// unchanged, although such an answer is never stored; every occurrence is still a
// stage error; and no line carries the Secret's name or namespace.
//
// Through the real ResolveWithFailure over a fake apiserver that answers the
// Secret read (L arms); on the resolve's own decision and on the notes for what a
// resolve cannot show (N arms). No cell is ever stored here, so a line at DEBUG
// can only come from the note.

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
)

const (
	secretName1882 = "topsecretname1882"
	secretNS1882   = "topsecretns1882"
	line1882       = "unable to resolve api endpoint reference"
)

// api1882 answers every Secret read with status (200: a usable Secret; 1: a
// Secret without its server-url) and any other path with an empty list.
type api1882 struct {
	srv    *httptest.Server
	status atomic.Int64
	reads  atomic.Int64
}

func newAPI1882(t *testing.T) *api1882 {
	t.Helper()
	a := &api1882{}
	a.status.Store(http.StatusNotFound)
	a.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		if !strings.Contains(r.URL.Path, "/secrets/") {
			_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"List","items":[]}`)
			return
		}
		a.reads.Add(1)
		name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		data := `"server-url":"` + base64.StdEncoding.EncodeToString([]byte("http://"+r.Host)) + `"`
		switch code := a.status.Load(); code {
		case 1:
			data = `"other":"eA=="`
			fallthrough
		case http.StatusOK:
			_, _ = io.WriteString(w, `{"apiVersion":"v1","kind":"Secret","metadata":{"name":"`+name+`","namespace":"`+secretNS1882+`"},"data":{`+data+`}}`)
		default:
			w.WriteHeader(int(code))
			_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"secrets %s in %s","reason":"%s","code":%d}`,
				name, secretNS1882, map[int64]string{404: "NotFound", 403: "Forbidden"}[code], code)
		}
	}))
	t.Cleanup(a.srv.Close)
	env410(t, a.srv.URL, a.srv.URL)
	ResetEndpointRefFailuresForTest()
	t.Cleanup(ResetEndpointRefFailuresForTest)
	return a
}

// refStage1882 is a GET stage through the endpointRef named name.
func refStage1882(id, name string) *templates.API {
	return &templates.API{Name: id, Path: "/apis/example.io/v1/things", Verb: ptr.To(http.MethodGet),
		ContinueOnError: ptr.To(true), ErrorKey: ptr.To(id + "Err"),
		EndpointRef: &templates.Reference{Name: name, Namespace: secretNS1882}}
}

// visit1882 resolves RESTAction ra once, under its own cell key, and returns the
// number of stage errors it recorded.
func visit1882(t *testing.T, host string, rec *rec1477, ra string, extras map[string]any, stages ...*templates.API) int64 {
	t.Helper()
	ctx := xcontext.BuildContext(ctxWithUser(user410, group410), xcontext.WithLogger(slog.New(rec)))
	ctx = cache.WithL1KeyContext(ctx, "cell-1882-"+ra)
	ctx, sink := cache.WithStageErrorSink(ctx)
	_, _ = ResolveWithFailure(ctx, ResolveOptions{RC: &rest.Config{Host: host}, AuthnNS: raNS410, Items: stages,
		RESTActionNamespace: raNS410, RESTActionName: ra, Extras: extras})
	return sink.Count()
}

// levels1882 is the levels of the endpointRef failure lines, in order.
func levels1882(rec *rec1477) []slog.Level {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	var out []slog.Level
	for _, r := range rec.recs {
		if r.Message == line1882 {
			out = append(out, r.Level)
		}
	}
	return out
}

func want1882(t *testing.T, what string, rec *rec1477, want ...slog.Level) {
	t.Helper()
	if got := levels1882(rec); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("#1882 RED: %s: the endpointRef failure logged at %v, want %v", what, got, want)
	}
}

// L1 — 100 visits with a missing Secret: one line above DEBUG, 100 stage errors.
func TestIssue1882_L1_HundredVisits_OneErrorLine_EveryOneCounted(t *testing.T) {
	a := newAPI1882(t)
	rec := &rec1477{}
	const visits = 100
	for i := 0; i < visits; i++ {
		if n := visit1882(t, a.srv.URL, rec, "ra-l1", nil, refStage1882("spoke", secretName1882)); n != 1 {
			t.Fatalf("visit %d recorded %d stage errors, want 1: the answer must stay unstored", i, n)
		}
	}
	if a.reads.Load() < visits {
		t.Fatalf("PRECONDITION: %d Secret reads for %d visits: a visit did not look for the Secret", a.reads.Load(), visits)
	}
	if got := levels1882(rec); len(got) != visits {
		t.Fatalf("%d lines for %d failures: every one is written, the repeats at DEBUG", len(got), visits)
	}
	if above := rec.atOrAbove(slog.LevelWarn); len(above) != 1 || above[0] != "ERROR "+line1882 {
		t.Fatalf("#1882 RED: %d visits wrote %d lines above DEBUG: %v", visits, len(above), above)
	}
}

// L2 — once the Secret was read, its next failure is new.
func TestIssue1882_L2_RecoveryThenRelapse_LogsAgain(t *testing.T) {
	a := newAPI1882(t)
	rec := &rec1477{}
	visit := func(status int64) int64 {
		a.status.Store(status)
		return visit1882(t, a.srv.URL, rec, "ra-l2", nil, refStage1882("spoke", secretName1882))
	}
	visit(404)
	visit(404)
	if n := visit(200); n != 0 {
		t.Fatalf("PRECONDITION: with the Secret there, the visit recorded %d stage errors, want 0", n)
	}
	if len(endpointRefFailures.held) != 0 || endpointRefFailures.size.Load() != 0 {
		t.Fatalf("a stage whose Secret can be read holds a note: %v", endpointRefFailures.held)
	}
	visit(404)
	visit(404)
	want1882(t, "missing twice, there, missing twice", rec,
		slog.LevelError, slog.LevelDebug, slog.LevelError, slog.LevelDebug)
}

// L3 — a different failure of the same Secret logs again, each time it changes.
func TestIssue1882_L3_AnotherClass_LogsAgain(t *testing.T) {
	a := newAPI1882(t)
	rec := &rec1477{}
	for _, status := range []int64{404, 403, 403, 1, 1, 404} {
		a.status.Store(status)
		visit1882(t, a.srv.URL, rec, "ra-l3", nil, refStage1882("spoke", secretName1882))
	}
	want1882(t, "404 403 403 malformed malformed 404", rec, slog.LevelError, slog.LevelError, slog.LevelDebug,
		slog.LevelError, slog.LevelDebug, slog.LevelError)
}

// L4 — another RESTAction, another stage and another endpointRef each log their
// own first failure.
func TestIssue1882_L4_AnotherRESTActionStageOrRef_LogsItsOwn(t *testing.T) {
	a := newAPI1882(t)
	rec := &rec1477{}
	visit := func(ra, stage, secret string) {
		visit1882(t, a.srv.URL, rec, ra, nil, refStage1882(stage, secret))
	}
	visit("ra-l4", "spoke", secretName1882)
	visit("ra-l4-other", "spoke", secretName1882)
	visit("ra-l4", "hub", secretName1882)
	visit("ra-l4", "hub", secretName1882+"b") // the spec was edited
	visit("ra-l4", "hub", secretName1882+"b")
	want1882(t, "another RESTAction, stage, ref, then a repeat", rec,
		slog.LevelError, slog.LevelError, slog.LevelError, slog.LevelError, slog.LevelDebug)
}

// L5 — the line names the RESTAction and the stage, and no line of the resolve,
// at any level, carries the Secret's name or namespace: with the apiserver's
// answer (whose message names both), a Secret without its server-url, and a read
// that got no answer (whose error is the request's URL).
func TestIssue1882_L5_NoLineNamesTheSecret(t *testing.T) {
	dead := httptest.NewServer(http.NotFoundHandler())
	dead.Close()
	for _, tc := range []struct {
		name, host, cause string
		status            int64
	}{
		{name: "missing", status: 404, cause: "NotFound"},
		{name: "forbidden", status: 403, cause: "Forbidden"},
		{name: "malformed", status: 1, cause: "server-url"},
		{name: "no answer", status: 404, host: dead.URL, cause: "refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPI1882(t)
			a.status.Store(tc.status)
			host := a.srv.URL
			if tc.host != "" {
				host = tc.host
			}
			rec := &rec1477{}
			visit1882(t, host, rec, "ra-l5", nil, refStage1882("spoke", secretName1882))
			want1882(t, tc.name, rec, slog.LevelError)
			for _, r := range rec.recs {
				var line strings.Builder
				_ = slog.NewJSONHandler(&line, &slog.HandlerOptions{Level: slog.LevelDebug}).Handle(context.Background(), r)
				for _, secret := range []string{secretName1882, secretNS1882} {
					if strings.Contains(line.String(), secret) {
						t.Fatalf("#1882 RED: a line carries the Secret's name or namespace: %s", line.String())
					}
				}
				if r.Message != line1882 {
					continue
				}
				for _, want := range []string{`"name":"spoke"`, `"restaction_name":"ra-l5"`, `"restaction_namespace":"` + raNS410 + `"`, tc.cause} {
					if !strings.Contains(line.String(), want) {
						t.Fatalf("the failure line does not say %s: %s", want, line.String())
					}
				}
			}
		})
	}
}

// L6 — a templated endpointRef.name: however many names the requests' extras
// render, there is one note and one ERROR line; and only the noted name ends it.
func TestIssue1882_L6_TemplatedName_OneNote_EndedByTheNotedNameOnly(t *testing.T) {
	a := newAPI1882(t)
	rec := &rec1477{}
	visit := func(status int64, cluster string) {
		a.status.Store(status)
		visit1882(t, a.srv.URL, rec, "ra-l6", map[string]any{"cluster": cluster}, refStage1882("spoke", `${ .cluster }`))
	}
	const names = 50
	want := []slog.Level{slog.LevelError}
	for i := 0; i < names; i++ {
		visit(404, fmt.Sprintf("spoke-%d", i))
		if i > 0 {
			want = append(want, slog.LevelDebug)
		}
	}
	if n := endpointRefFailures.size.Load(); n != 1 {
		t.Fatalf("#1882 RED: %d rendered names left %d notes, want 1", names, n)
	}
	visit(200, "spoke-7") // another name can be read: the noted one still cannot
	visit(404, "spoke-0")
	want = append(want, slog.LevelDebug)
	visit(200, "spoke-0") // the noted name can be read
	visit(404, "spoke-0")
	want = append(want, slog.LevelError)
	want1882(t, "a templated name", rec, want...)
}

// L8 — a dry run (cache.Inert) of the stored RESTAction neither writes a note nor
// ends one: it cannot hide the first real failure, nor make a repeat log again. Its
// own failure keeps its level every time, as every line of a dry run does.
func TestIssue1882_L8_DryRun_NeitherWritesNorEndsANote(t *testing.T) {
	a := newAPI1882(t)
	rec, dryRec := &rec1477{}, &rec1477{}
	visit := func() {
		t.Helper()
		a.status.Store(404)
		visit1882(t, a.srv.URL, rec, "ra-l8", nil, refStage1882("spoke", secretName1882))
	}
	dry := func(status int64) {
		t.Helper()
		a.status.Store(status)
		before := a.reads.Load()
		ctx := xcontext.BuildContext(ctxWithUser(user410, group410), xcontext.WithLogger(slog.New(dryRec)))
		_, _ = ResolveWithFailure(cache.WithInert(ctx), ResolveOptions{RC: &rest.Config{Host: a.srv.URL}, AuthnNS: raNS410,
			Items: []*templates.API{refStage1882("spoke", secretName1882)}, RESTActionNamespace: raNS410, RESTActionName: "ra-l8"})
		if a.reads.Load() == before {
			t.Fatal("PRECONDITION: the dry run did not look for the Secret")
		}
	}
	dry(404)
	dry(404)
	if n := endpointRefFailures.size.Load(); n != 0 {
		t.Fatalf("#1882 RED: a dry run wrote %d notes", n)
	}
	visit() // the first real failure
	dry(200)
	if n := endpointRefFailures.size.Load(); n != 1 {
		t.Fatalf("#1882 RED: %d notes after a dry run that read the Secret, want the one real note", n)
	}
	visit() // an unchanged repeat
	want1882(t, "real visits around dry runs", rec, slog.LevelError, slog.LevelDebug)
	want1882(t, "the dry runs' own failures", dryRec, slog.LevelError, slog.LevelError)
}

// run1882 is a resolve of RESTAction ra at the moment one stage's endpointRef was
// looked up.
func run1882(ctx context.Context, ra string, prov Provenance) *resolveRun {
	return &resolveRun{ctx: ctx, opts: ResolveOptions{RESTActionNamespace: raNS410, RESTActionName: ra, Provenance: prov,
		Items: []*templates.API{refStage1882("spoke", secretName1882)}}}
}

var missing1882 = apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, secretName1882)

// N1 — what is not followed keeps its own level every time and leaves no note:
// the caller's own credential (another caller's failure is another failure), a
// caller-supplied draft, a dry run, and a process without the cache.
func TestIssue1882_N1_NotFollowed_KeepsItsLevel(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ctx   context.Context
		prov  Provenance
		own   bool
		cache string
	}{
		{name: "the caller's own credential", ctx: context.Background(), own: true, cache: "true"},
		{name: "a caller-supplied draft", ctx: context.Background(), prov: ProvenanceCallerSupplied, cache: "true"},
		{name: "a dry run", ctx: cache.WithInert(context.Background()), cache: "true"},
		{name: "no cache", ctx: context.Background(), cache: "false"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CACHE_ENABLED", tc.cache)
			ResetEndpointRefFailuresForTest()
			t.Cleanup(ResetEndpointRefFailuresForTest)
			r := run1882(tc.ctx, "ra-n1", tc.prov)
			stage := refStage1882("spoke", secretName1882)
			ref := stage.EndpointRef
			if tc.own {
				stage.EndpointRef, ref = nil, nil
			}
			for i := 0; i < 2; i++ {
				if got := r.endpointRefFailureLevel("spoke", stage, ref, missing1882); got != slog.LevelError {
					t.Fatalf("failure %d logged at %v, want ERROR", i, got)
				}
			}
			if n := endpointRefFailures.size.Load(); n != 0 {
				t.Fatalf("it left %d notes, want none", n)
			}
		})
	}
	// CONTROL: the same calls with nothing in the way are followed.
	t.Setenv("CACHE_ENABLED", "true")
	t.Cleanup(ResetEndpointRefFailuresForTest)
	r, stage := run1882(context.Background(), "ra-n1", ProvenanceStored), refStage1882("spoke", secretName1882)
	r.endpointRefFailureLevel("spoke", stage, stage.EndpointRef, missing1882)
	if got := r.endpointRefFailureLevel("spoke", stage, stage.EndpointRef, missing1882); got != slog.LevelDebug {
		t.Fatalf("CONTROL: a followed repeat logged at %v, want DEBUG", got)
	}
	// A dry run that reads the Secret does not end the stored RESTAction's note.
	dry := run1882(cache.WithInert(context.Background()), "ra-n1", ProvenanceStored)
	dry.endpointRefResolved("spoke", stage, stage.EndpointRef)
	if n := endpointRefFailures.size.Load(); n != 1 {
		t.Fatalf("a dry run changed the notes: %d held, want 1", n)
	}
}

// N2 — a cancelled request is no failure: DEBUG, and the first real one after it
// still logs.
func TestIssue1882_N2_CancelledRequest_IsNeverNoted(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	ResetEndpointRefFailuresForTest()
	t.Cleanup(ResetEndpointRefFailuresForTest)
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	stage := refStage1882("spoke", secretName1882)
	level := func(ctx context.Context, err error) slog.Level {
		return run1882(ctx, "ra-n2", ProvenanceStored).endpointRefFailureLevel("spoke", stage, stage.EndpointRef, err)
	}
	if got := level(gone, fmt.Errorf("get: %w", context.Canceled)); got != slog.LevelDebug {
		t.Fatalf("a cancelled request logged at %v, want DEBUG", got)
	}
	// The class a cancelled read would have been noted under.
	if got := level(context.Background(), errors.New("connection reset")); got != slog.LevelError {
		t.Fatalf("#1882 RED: the first real failure logged at %v, want ERROR", got)
	}
}

// N3 — what is held is the stages that fail now, of the RESTActions that exist.
func TestIssue1882_N3_HeldNotes_AreBoundedByTheRESTActions(t *testing.T) {
	deleted := map[string]bool{}
	e := newEndpointRefNotes(func(_, name string) bool { return deleted[name] })
	fail := func(ra, stage string) {
		e.failed(types.NamespacedName{Namespace: "ns", Name: ra}, []*templates.API{{Name: stage}}, stage, endpointRefNote{class: "404"})
	}
	const n = 500
	for i := 0; i < n; i++ {
		fail(fmt.Sprintf("old-%d", i), "s")
	}
	if got := e.size.Load(); got != n {
		t.Fatalf("PRECONDITION: %d failing RESTActions hold %d notes", n, got)
	}
	for i := 0; i < n; i++ {
		deleted[fmt.Sprintf("old-%d", i)] = true
	}
	fail("new", "s")
	if got := e.size.Load(); got != 1 || len(e.held) != 1 {
		t.Fatalf("#1882 RED: the notes of %d deleted RESTActions are still held: %d notes, %d RESTActions", n, got, len(e.held))
	}
	// A stage the spec no longer has.
	for i := 0; i < n; i++ {
		fail("new", fmt.Sprintf("renamed-%d", i))
	}
	if got := e.size.Load(); got != 1 {
		t.Fatalf("#1882 RED: %d renames of one failing stage hold %d notes, want 1", n, got)
	}
}

// N4 — many first failures at once write one ERROR line; no race (-race); the
// count matches what is held.
func TestIssue1882_N4_Concurrent_OneFirstFailure(t *testing.T) {
	e := newEndpointRefNotes(func(string, string) bool { return false })
	ra := types.NamespacedName{Namespace: "ns", Name: "ra"}
	spec := []*templates.API{{Name: "a"}, {Name: "b"}}
	var first atomic.Int64
	run := func(f func(g int)) {
		var wg sync.WaitGroup
		for g := 0; g < 32; g++ {
			wg.Add(1)
			go func() { defer wg.Done(); f(g) }()
		}
		wg.Wait()
	}
	run(func(int) {
		if !e.failed(ra, spec, "a", endpointRefNote{class: "404"}) {
			first.Add(1)
		}
	})
	if first.Load() != 1 {
		t.Fatalf("#1882 RED: %d of 32 concurrent failures logged as the first", first.Load())
	}
	run(func(g int) {
		for i := 0; i < 200; i++ {
			stage := []string{"a", "b"}[(g/2+i)%2]
			if g%2 == 0 {
				e.failed(ra, spec, stage, endpointRefNote{class: "404"})
			} else {
				e.resolved(ra, stage, failureTarget{}, failureTarget{})
			}
		}
	})
	held := 0
	for _, m := range e.held {
		held += len(m)
	}
	if got := e.size.Load(); got != int64(held) {
		t.Fatalf("the count reads %d, %d notes are held", got, held)
	}
}

// L7 — the two other lines about a stage's endpointRef, the refusal of a per-user
// credential (#1025) and a name whose jq fails (#341), name the RESTAction, never
// the Secret, its namespace or the name as the spec has it.
func TestIssue1882_L7_RefusalAndNameErrorLines_NameTheRESTActionOnly(t *testing.T) {
	for _, tc := range []struct{ name, ref, msg, level string }{
		{"refusal", secretName1882 + "-clientconfig", "endpointRef refused: it names a per-user credential Secret", "ERROR"},
		{"jq error", `${ "` + secretName1882 + `" | error("boom") }`, "endpoint_ref.name.jq_error", "DEBUG"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPI1882(t)
			rec := &rec1477{}
			visit1882(t, a.srv.URL, rec, "ra-l7", nil, refStage1882("spoke", tc.ref))
			found := false
			for _, r := range rec.recs {
				if r.Message != tc.msg {
					continue
				}
				found = true
				var line strings.Builder
				_ = slog.NewJSONHandler(&line, &slog.HandlerOptions{Level: slog.LevelDebug}).Handle(context.Background(), r)
				if r.Level.String() != tc.level || !strings.Contains(line.String(), `"restaction_name":"ra-l7"`) ||
					!strings.Contains(line.String(), `"restaction_namespace":"`+raNS410+`"`) {
					t.Fatalf("the line must be %s and name the RESTAction: %s", tc.level, line.String())
				}
				for _, secret := range []string{secretName1882, secretNS1882} {
					if strings.Contains(line.String(), secret) {
						t.Fatalf("#1882 RED: the line carries the Secret's name or namespace: %s", line.String())
					}
				}
			}
			if !found {
				t.Fatalf("PRECONDITION: no %q line", tc.msg)
			}
		})
	}
}

// N5 — a caller-supplied draft's refusal says why, never which Secret.
func TestIssue1882_N5_DraftRefusal_DoesNotNameTheSecret(t *testing.T) {
	m := &endpointReferenceMapper{provenance: ProvenanceCallerSupplied}
	ref := &templates.Reference{Name: secretName1882, Namespace: secretNS1882}
	for name, ctx := range map[string]context.Context{
		"internal rest config": cache.WithInternalRESTConfig(context.Background(), &rest.Config{Host: "https://10.0.0.1"}),
		"no caller endpoint":   context.Background(),
	} {
		_, _, err := m.resolveOne(ctx, ref)
		if !errors.Is(err, errInternalIdentityContext) {
			t.Fatalf("%s: err = %v, want the refusal", name, err)
		}
		if strings.Contains(err.Error(), secretName1882) || strings.Contains(err.Error(), secretNS1882) {
			t.Fatalf("#1882 RED: %s: the refusal names the Secret: %v", name, err)
		}
	}
}
