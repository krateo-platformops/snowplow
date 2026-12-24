package middleware

// credential_status_upstream_causes_1681_internal_test.go — #1681: an upstream's error body
// can never present a cause snowplow produces itself. credhttp.DecodeUpstreamStatus keeps only
// the 13 documented metav1.CauseType reasons; every cause name snowplow writes (the pre-dispatch
// 401 closed set, ReservedExtrasKey, TypeNotInstalled) is taken from its SOURCE here, not
// retyped, and is dropped when an upstream sends it.

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"strconv"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/statusdetails"
)

// snowplowCauseNames is every cause reason snowplow writes into an answer's details.
func snowplowCauseNames() []string {
	var names []string
	for k := range preDispatchCauses {
		names = append(names, k)
	}
	names = append(names, dispatchers.CauseReservedExtrasKey, statusdetails.CauseTypeNotInstalled)
	sort.Strings(names)
	return names
}

// The documented set is pinned inside credhttp (documented_causes_1681_test.go); from here it is seen
// through the decoder: the documented ones survive, and none of snowplow's own names does.
func decodeCauses1681(t *testing.T, reason string) *response.StatusDetails {
	t.Helper()
	body, _ := json.Marshal(map[string]any{
		"kind": "Status", "apiVersion": "v1", "status": "Failure", "message": "m", "reason": "Unauthorized", "code": 401,
		"details": map[string]any{"causes": []map[string]string{{"reason": reason, "message": "x", "field": "f"}}},
	})
	st := credhttp.DecodeUpstreamStatus(body)
	if st == nil {
		t.Fatalf("%s: body did not decode as a Status", reason)
	}
	return st.Details
}

func TestUpstreamCauses_1681_NoSnowplowCauseNameSurvivesAnUpstream(t *testing.T) {
	names := snowplowCauseNames()
	if len(names) != len(preDispatchCauses)+2 || len(preDispatchCauses) != 10 {
		t.Fatalf("expected the 10 pre-dispatch causes plus 2 others; got %d names, %d pre-dispatch", len(names), len(preDispatchCauses))
	}
	for _, n := range names {
		if d := decodeCauses1681(t, n); d != nil {
			t.Errorf("an upstream's %q cause survived: %+v", n, d)
		}
	}
	// and the documented ones do survive the same path
	for _, c := range []metav1.CauseType{metav1.CauseTypeFieldValueInvalid, metav1.CauseTypeFieldManagerConflict} {
		if d := decodeCauses1681(t, string(c)); d == nil || len(d.Causes) != 1 {
			t.Errorf("documented cause %q did not survive: %+v", c, d)
		}
	}
}

// The browser bridge (js/wasm only, no other snowplow import) writes snowplow's closed set of 401
// causes as a literal: it must equal preDispatchCauses. The declaration is read from its source.
func TestUpstreamCauses_1681_BridgeClosedSetEqualsPreDispatchCauses(t *testing.T) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "../../browserbridge/bridge.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	ast.Inspect(f, func(n ast.Node) bool {
		vs, ok := n.(*ast.ValueSpec)
		if !ok || len(vs.Names) != 1 || vs.Names[0].Name != "preDispatchCauseReasons" || len(vs.Values) != 1 {
			return true
		}
		cl, ok := vs.Values[0].(*ast.CompositeLit)
		if !ok {
			t.Fatalf("preDispatchCauseReasons is not a composite literal")
		}
		for _, e := range cl.Elts {
			kv := e.(*ast.KeyValueExpr)
			s, err := strconv.Unquote(kv.Key.(*ast.BasicLit).Value)
			if err != nil {
				t.Fatal(err)
			}
			got[s] = true
		}
		return false
	})
	if len(got) != len(preDispatchCauses) {
		t.Fatalf("bridge set %v has %d members, middleware has %d", got, len(got), len(preDispatchCauses))
	}
	for k := range preDispatchCauses {
		if !got[k] {
			t.Errorf("bridge's closed set lacks %q", k)
		}
	}
}
