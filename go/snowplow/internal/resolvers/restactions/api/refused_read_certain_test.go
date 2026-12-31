package api

// refused_read_certain_test.go: which refused items count as certain, so that the
// answer may be stored (refusalIsCertain), through the real resolve and the real Put
// verdict.
//
//	K1  a read of this cluster with continueOnError whose rendered path is refused: one
//	    row for each class of refusal. The answer is stored.
//	K2  everything else is declined: no continueOnError, a jq error, a write, a named
//	    endpoint.
//	K3  an earlier stage fails for a while and its missing value makes the later path
//	    invalid: declined, and the sample names the earlier stage.
//	K4  a refused read beside a read of a named endpoint: declined.
//	K5  the refused read comes first and the other failure later: the sample names the
//	    other failure.
//	K6  one refused item of an iterator is one certain error.

import (
	"context"
	"net/http"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/client-go/rest"
)

type rrcOut struct {
	sinks    cache.PutGateSinks
	verdict  cache.PutVerdict
	outcomes string
}

func rrcResolve(t *testing.T, extras map[string]any, stages ...*templates.API) rrcOut {
	t.Helper()
	ctx := xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: x1106User, Groups: []string{"tenants"}}))
	ctx, _ = cache.WithStageErrorSink(ctx)
	ctx, _ = cache.WithPerIdentityForbiddenSink(ctx)
	ctx, _ = cache.WithExternalTouchedSink(ctx)
	ctx, oc := WithStageOutcomes(ctx)
	_, _ = ResolveWithFailure(ctx, ResolveOptions{
		RC: &rest.Config{Host: "http://127.0.0.1:1"}, AuthnNS: x1106NS, Items: stages, Extras: extras,
		RESTActionNamespace: x1106NS, RESTActionName: "reads",
	})
	g := cache.PutGateSinksFromContext(ctx)
	return rrcOut{sinks: g, verdict: cache.PutGateVerdict(g, "restactions"), outcomes: oc.HeaderValue()}
}

// rrcServers is this cluster and a named endpoint. A path with "boom" answers 500.
func rrcServers(t *testing.T) (own, named *x1106Srv) {
	t.Helper()
	answer := func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "boom") {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"InternalError","code":500,"message":"boom"}`))
			return
		}
		x1106OK(w, r)
	}
	own, named = newX1106Srv(t, false, answer), newX1106Srv(t, false, answer)
	x1106Env(t, own.srv.URL, map[string]map[string]string{x1106Ref: x1106Secret(named.srv.URL)})
	return own, named
}

func rrcGet(name, path string) *templates.API {
	return &templates.API{Name: name, Verb: ptr.To(http.MethodGet), Path: path,
		ErrorKey: ptr.To(name + "Err"), ContinueOnError: ptr.To(true)}
}

const rrcCM = `${ "/api/v1/namespaces/team-a/configmaps/" + .v }`

func TestRefusedReadCertain_K1_ARefusedPathIsStored(t *testing.T) {
	for _, tc := range []struct {
		name, path, v, class, reason string
	}{
		{"empty_segment", rrcCM, "", reasonEmptyInterp, StageReasonInvalidPath},
		{"no_object_name", rrcCM, "Ab_12", reasonEmptyInterp, StageReasonInvalidPath},
		{"value_of_two_segments", rrcCM, "a/b", reasonPathValueRefused, StageReasonInvalidPath},
		{"not_as_served", "/api/v1/namespaces/team-a//configmaps/cm", "", reasonPathNotAsServed, StageReasonInvalidPath},
		{"unrendered_template", "/api/v1/namespaces/team-a/configmaps/${.missing", "", reasonUnrenderedTemplate, StageReasonTemplateError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			own, _ := rrcServers(t)
			skipped := MalformedDialSkippedByReason(tc.class)
			o := rrcResolve(t, map[string]any{"v": tc.v}, rrcGet("cm", tc.path))
			if n := len(own.all()); n != 0 {
				t.Fatalf("PRE: the refused read was sent %d time(s)", n)
			}
			if d := MalformedDialSkippedByReason(tc.class) - skipped; d != 1 {
				t.Fatalf("PRE: %d refusal(s) of class %s, want 1", d, tc.class)
			}
			x1106WantReason(t, o.outcomes, "cm", tc.reason)
			if o.sinks.Stage.Count() != 1 || o.sinks.Forbidden.Refused() != 1 || o.sinks.Forbidden.Stage() != 0 {
				t.Errorf("stage errors %d, refused %d, denials %d, want 1, 1, 0",
					o.sinks.Stage.Count(), o.sinks.Forbidden.Refused(), o.sinks.Forbidden.Stage())
			}
			if !o.verdict.Store() || !o.verdict.DenialOnly() {
				t.Errorf("RED: an answer whose only failure is a refused path is declined (%s)", o.verdict.Reason())
			}
		})
	}
}

func TestRefusedReadCertain_K2_EveryOtherRefusalIsDeclined(t *testing.T) {
	noContinue := rrcGet("cm", rrcCM)
	noContinue.ContinueOnError = nil
	write := rrcGet("cm", rrcCM)
	write.Verb = ptr.To(http.MethodPut)
	named := rrcGet("cm", rrcCM)
	named.EndpointRef = &templates.Reference{Name: x1106Ref, Namespace: x1106NS}
	header := rrcGet("cm", "/api/v1/namespaces/team-a/configmaps/cm")
	header.Headers = []string{`${ "X-A: " + 1 }`}
	for _, tc := range []struct {
		name  string
		stage *templates.API
	}{
		{"without_continueOnError", noContinue},
		{"jq_error_in_the_path", rrcGet("cm", `${ "/api/v1/namespaces/team-a/configmaps/" + (1/0|tostring) }`)},
		{"jq_error_in_a_header", header},
		{"write", write},
		{"named_endpoint", named},
	} {
		t.Run(tc.name, func(t *testing.T) {
			own, ep := rrcServers(t)
			o := rrcResolve(t, map[string]any{"v": ""}, tc.stage)
			if n := len(own.all()) + len(ep.all()); n != 0 {
				t.Fatalf("PRE: the refused item was sent %d time(s)", n)
			}
			if o.sinks.Stage.Count() != 1 {
				t.Fatalf("PRE: %d stage errors, want 1", o.sinks.Stage.Count())
			}
			if n := o.sinks.Forbidden.Certain(); n != 0 {
				t.Errorf("RED: %d stage error(s) counted as certain, want 0", n)
			}
			if o.verdict.Store() {
				t.Error("RED: the answer may be stored")
			}
		})
	}
}

func TestRefusedReadCertain_K3_AnEarlierFailureThatPassesIsDeclined(t *testing.T) {
	own, _ := rrcServers(t)
	second := rrcGet("second", `${ "/api/v1/namespaces/team-a/configmaps/" + (.first.data.next // "") }`)
	second.DependsOn = &templates.Dependency{Name: "first"}
	o := rrcResolve(t, map[string]any{}, rrcGet("first", "/api/v1/namespaces/team-a/configmaps/boom"), second)
	if n := len(own.all()); n != 1 {
		t.Fatalf("PRE: %d requests sent, want 1 (the failing read)", n)
	}
	x1106WantReason(t, o.outcomes, "second", StageReasonInvalidPath)
	if o.sinks.Stage.Count() != 2 || o.sinks.Forbidden.Certain() != 1 {
		t.Fatalf("stage errors %d, certain %d, want 2 and 1", o.sinks.Stage.Count(), o.sinks.Forbidden.Certain())
	}
	if o.verdict.Store() {
		t.Error("RED: an answer built around a failure that passes may be stored")
	}
	if stage, _ := o.sinks.Stage.Sample(); stage != "first" {
		t.Errorf("the sample names %q, want first", stage)
	}
}

func TestRefusedReadCertain_K4_ANamedEndpointReadIsDeclined(t *testing.T) {
	_, ep := rrcServers(t)
	ext := x1106Stage("ext", http.MethodGet, "/v2/tickets")
	o := rrcResolve(t, map[string]any{"v": ""}, ext, rrcGet("cm", rrcCM))
	if n := len(ep.all()); n != 1 {
		t.Fatalf("PRE: the named endpoint got %d requests, want 1", n)
	}
	if o.sinks.Stage.Count() != 1 || o.sinks.Forbidden.Refused() != 1 {
		t.Fatalf("PRE: stage errors %d, refused %d, want 1 and 1", o.sinks.Stage.Count(), o.sinks.Forbidden.Refused())
	}
	if o.verdict.Store() || !o.verdict.Permanent() {
		t.Errorf("RED: an answer with a named endpoint's data: store=%v permanent=%v, want a permanent decline",
			o.verdict.Store(), o.verdict.Permanent())
	}
}

func TestRefusedReadCertain_K5_TheSampleNamesTheFailureThatDeclines(t *testing.T) {
	rrcServers(t)
	later := rrcGet("later", "/api/v1/namespaces/team-a/configmaps/boom")
	later.DependsOn = &templates.Dependency{Name: "cm"}
	o := rrcResolve(t, map[string]any{"v": ""}, rrcGet("cm", rrcCM), later)
	if o.sinks.Stage.Count() != 2 {
		t.Fatalf("PRE: %d stage errors, want 2", o.sinks.Stage.Count())
	}
	if stage, _ := o.sinks.Stage.Sample(); stage != "later" {
		t.Errorf("RED: the sample names %q, a failure that declines nothing; want later", stage)
	}
}

func TestRefusedReadCertain_K6_OneRefusedItemOfAnIterator(t *testing.T) {
	own, _ := rrcServers(t)
	each := rrcGet("each", `${ "/api/v1/namespaces/" + .ns + "/configmaps/cm" }`)
	each.DependsOn = &templates.Dependency{Iterator: ptr.To(`[ .nss[] | {ns: .} ]`)}
	o := rrcResolve(t, map[string]any{"nss": []any{"team-a", "", "team-b"}}, each)
	if n := len(own.all()); n != 2 {
		t.Fatalf("PRE: %d items sent, want 2", n)
	}
	if o.sinks.Stage.Count() != 1 || o.sinks.Forbidden.Refused() != 1 {
		t.Errorf("stage errors %d, refused %d, want 1 and 1", o.sinks.Stage.Count(), o.sinks.Forbidden.Refused())
	}
}
