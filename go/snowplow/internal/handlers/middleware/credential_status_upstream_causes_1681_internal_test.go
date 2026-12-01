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

func TestUpstreamCauses_1681_TheDocumentedSetIsExactlyThe13MetaV1CauseTypes(t *testing.T) {
	want := []string{
		string(metav1.CauseTypeFieldValueNotFound), string(metav1.CauseTypeFieldValueRequired),
		string(metav1.CauseTypeFieldValueDuplicate), string(metav1.CauseTypeFieldValueInvalid),
		string(metav1.CauseTypeFieldValueNotSupported), string(metav1.CauseTypeForbidden),
		string(metav1.CauseTypeTooLong), string(metav1.CauseTypeTooMany), string(metav1.CauseTypeInternal),
		string(metav1.CauseTypeTypeInvalid), string(metav1.CauseTypeUnexpectedServerResponse),
		string(metav1.CauseTypeFieldManagerConflict), string(metav1.CauseTypeResourceVersionTooLarge),
	}
	sort.Strings(want)
	// The literals too: the constants could drift in a bump, and the ruling names these 13.
	literals := []string{"FieldValueNotFound", "FieldValueRequired", "FieldValueDuplicate", "FieldValueInvalid",
		"FieldValueNotSupported", "FieldValueForbidden", "FieldValueTooLong", "FieldValueTooMany", "InternalError",
		"FieldValueTypeInvalid", "UnexpectedServerResponse", "FieldManagerConflict", "ResourceVersionTooLarge"}
	sort.Strings(literals)
	got := credhttp.DocumentedCauseTypes()
	for _, set := range [][]string{want, literals} {
		if len(got) != 13 || len(set) != 13 {
			t.Fatalf("documented set has %d, expected %d; want exactly 13: got %v", len(got), len(set), got)
		}
		for i := range set {
			if got[i] != set[i] {
				t.Fatalf("documented set differs at %d: got %v want %v", i, got, set)
			}
		}
	}
}

func TestUpstreamCauses_1681_NoSnowplowCauseNameIsDocumentedOrSurvivesAnUpstream(t *testing.T) {
	names := snowplowCauseNames()
	if len(names) != len(preDispatchCauses)+2 || len(preDispatchCauses) != 9 {
		t.Fatalf("expected the 9 pre-dispatch causes plus 2 others; got %d names, %d pre-dispatch", len(names), len(preDispatchCauses))
	}
	documented := map[string]bool{}
	for _, d := range credhttp.DocumentedCauseTypes() {
		documented[d] = true
	}
	for _, n := range names {
		if documented[n] {
			t.Errorf("snowplow's own cause %q is also a documented upstream cause", n)
		}
		body, _ := json.Marshal(map[string]any{
			"kind": "Status", "apiVersion": "v1", "status": "Failure", "message": "m", "reason": "Unauthorized", "code": 401,
			"details": map[string]any{"causes": []map[string]string{{"reason": n, "message": "forged", "field": "f"}}},
		})
		st := credhttp.DecodeUpstreamStatus(body)
		if st == nil {
			t.Fatalf("%s: body did not decode as a Status", n)
		}
		if st.Details != nil {
			t.Errorf("an upstream's %q cause survived: %+v", n, st.Details)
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
