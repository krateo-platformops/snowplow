// stage_filter_1915_test.go — #1915: a stage over many items compiles its filter once.
//
// THE REFERENCE for every answer and error is the same resolve done one item at a
// time: a stage with one item compiles its own filter and runs alone, which is what
// every item did before.
//
//	F1  one compile per stage; values, errorKey entries and the number of recorded
//	    stage errors equal the reference, for filters that work, fail for one item,
//	    fail for all, yield nothing or several values, do not parse, do not compile
//	F2  a stage with no items compiles nothing and stays silent, broken filter or not
//	F3  items share the program's constants, and nothing changes them: not another
//	    jq program that assigns into one item's value, not a caller that changes the
//	    whole answer of an earlier resolve
//
// Mutations (logic-only): compile in evalFilter for every item, or take the program
// from the process-wide cache (jqsupport.Compile) → F1 RED; change a constant in the
// value a filter returned → F1 RED; swallow the compile error → F1 RED.
package api

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
	"k8s.io/client-go/rest"
)

// constFilter1915 yields an object made mostly of the program's own constants.
const constFilter1915 = `{n: .items.name, c: {list: [1, {deep: true}], text: "same"}}`

func resolve1915(url, filter string, vals []any) (map[string]any, int64) {
	ctx, sink := cache.WithStageErrorSink(cache.WithInternalEndpoint(iterResolveCtx(), &endpoints.Endpoint{ServerURL: url}))
	dict, _ := ResolveWithFailure(ctx, ResolveOptions{
		RC:                  &rest.Config{},
		Items:               []*templates.API{order1713Stage(ptr.To(filter), nil)},
		Extras:              map[string]any{"vals": vals, "suffix": "-x"},
		RESTActionNamespace: "default",
		RESTActionName:      "filter-1915",
	})
	return dict, sink.Count()
}

func json1915(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestIssue1915_F1_OneCompilePerStageAndTheSameAnswers(t *testing.T) {
	const n = 40
	iterFailFastRetries(t)
	srv := jitterServer(t, map[int]int{7: 403})
	for _, c := range []struct {
		name, filter string
		errs         int64 // of n items; item 7 always fails before its filter runs
	}{
		{"list", `[.items.name]`, 1},
		{"constants", constFilter1915, 1},
		{"extras", `.items.name + .extras.suffix`, 1},
		{"one item fails", `if .items.name == "v3" then error("no v3") else .items.name end`, 2},
		{"every item fails", `.items.name + 1`, n},
		{"one item yields nothing", `.items | select(.name != "v2") | .name`, 2},
		{"several values", `.items.name, 1`, n},
		{"does not parse", `[.items`, n},
		{"does not compile", `nosuchfunction(.items)`, n},
	} {
		t.Run(c.name, func(t *testing.T) {
			// The reference: every item alone, folded in item order.
			want, wantErrs := map[string]any{}, int64(0)
			for _, v := range iterStageVals(n) {
				one, e := resolve1915(srv.URL, c.filter, []any{v})
				wantErrs += e
				if got, ok := one["items"]; ok {
					mergeStageValue(want, "items", got, true)
				}
				for _, e := range asSlice1915(one["error"]) {
					accumulateErrorKey(want, "error", e)
				}
			}
			if wantErrs != c.errs {
				t.Fatalf("PRECONDITION: the reference recorded %d stage errors, want %d", wantErrs, c.errs)
			}
			t.Setenv("RESOLVER_ITER_PARALLELISM", "8")
			before := JQCompileCountForTest()
			dict, errs := resolve1915(srv.URL, c.filter, iterStageVals(n))
			if got := JQCompileCountForTest() - before; got != 1 {
				t.Errorf("RED #1915: the filter was compiled %d times for a stage of %d items, want once", got, n)
			}
			for _, k := range []string{"items", "error"} {
				if got, w := json1915(t, dict[k]), json1915(t, want[k]); got != w {
					t.Errorf("%s differs from the items resolved one by one:\n got %.600s\nwant %.600s", k, got, w)
				}
			}
			if errs != wantErrs {
				t.Errorf("%d stage errors recorded, want %d", errs, wantErrs)
			}
		})
	}
}

func asSlice1915(v any) []any {
	s, _ := v.([]any)
	return s
}

func TestIssue1915_F2_NoItemsCompilesNothing(t *testing.T) {
	srv := jitterServer(t, nil)
	for _, filter := range []string{`[.items.name]`, `[.items`, `nosuchfunction(.items)`} {
		before := JQCompileCountForTest()
		dict, errs := resolve1915(srv.URL, filter, []any{})
		if got := JQCompileCountForTest() - before; got != 0 {
			t.Errorf("%s: compiled %d times for no item", filter, got)
		}
		if _, ok := dict["error"]; ok || errs != 0 {
			t.Errorf("%s: a stage with no items recorded an error: %v (%d)", filter, dict["error"], errs)
		}
	}
}

func TestIssue1915_F3_NothingChangesTheSharedConstants(t *testing.T) {
	const n = 12
	iterFailFastRetries(t)
	srv := jitterServer(t, nil)
	first, _ := resolve1915(srv.URL, constFilter1915, iterStageVals(n))
	pristine := json1915(t, first["items"])

	// Another jq program assigns into one item's value.
	v, ok, err := EvalValue(context.Background(),
		`.items[0].c.list[1].deep = "changed" | [.items[] | .c.list[1].deep]`, first, jqsupport.ModuleLoader())
	if err != nil || !ok {
		t.Fatalf("PRECONDITION: %v %v", ok, err)
	}
	if deep := asSlice1915(v); len(deep) != n || deep[0] != "changed" || deep[1] != true || deep[n-1] != true {
		t.Errorf("an assignment to one item reached another: %v", deep)
	}
	if got := json1915(t, first["items"]); got != pristine {
		t.Errorf("an assignment in jq changed the stage's own values:\n got %.400s\nwant %.400s", got, pristine)
	}

	// A caller changes the whole answer: the next resolve must not see it.
	var spoil func(any)
	spoil = func(x any) {
		switch x := x.(type) {
		case map[string]any:
			for k, e := range x {
				spoil(e)
				x[k] = fmt.Sprintf("spoiled %s", k)
			}
		case []any:
			for i, e := range x {
				spoil(e)
				x[i] = "spoiled"
			}
		}
	}
	spoil(first["items"])
	second, _ := resolve1915(srv.URL, constFilter1915, iterStageVals(n))
	if got := json1915(t, second["items"]); got != pristine {
		t.Errorf("the next resolve got values an earlier caller had changed:\n got %.400s\nwant %.400s", got, pristine)
	}
}
