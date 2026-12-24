// construct_1719_test.go — #1719: the label of an analysis the analyzer gave up
// on is a closed set, and every way to give up has one.

package jqinterest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The cache folds these onto its own reasons before it asks for a construct.
var foldedByTheCache1719 = []string{"list_level_read", "query_unapplied", "parse"}

// Census: every top() call in the package has a row. A new one without a row
// would be counted as "other", which says nothing.
func TestIssue1719_EveryTopCallHasAConstruct(t *testing.T) {
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	labels := Constructs()
	calls := 0
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".go") || strings.HasSuffix(f.Name(), "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, f.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) == 0 {
				return true
			}
			if id, ok := call.Fun.(*ast.Ident); !ok || id.Name != "top" {
				return true
			}
			calls++
			lit, ok := call.Args[0].(*ast.BasicLit)
			if !ok {
				t.Errorf("%s: top() with a format that is not a literal: its construct cannot be checked", fset.Position(call.Pos()))
				return true
			}
			why, err := strconv.Unquote(lit.Value)
			if err != nil {
				t.Fatal(err)
			}
			if slices.ContainsFunc(foldedByTheCache1719, func(p string) bool { return strings.HasPrefix(why, p) }) {
				return true
			}
			if strings.HasPrefix(why, "builtin ") {
				why = strings.Replace(why, "%s", "now", 1)
			}
			got := ConstructOf(why)
			if got == ConstructOther {
				t.Errorf("%s: top(%q) has no construct: add a row to constructs", fset.Position(call.Pos()), why)
			}
			if !slices.Contains(labels, got) {
				t.Errorf("ConstructOf(%q) = %q is not in Constructs()", why, got)
			}
			return true
		})
	}
	if calls < 20 {
		t.Fatalf("PRE: only %d top() calls found: the census reads the wrong files", calls)
	}
}

// A label never carries a name out of a template.
func TestIssue1719_ConstructOfRealAnalyses(t *testing.T) {
	for _, tc := range []struct{ filter, want string }{
		{`[.s.items[] | {name: .metadata.name, at: now}]`, "now"},
		{`input`, "input"},
		{`.s.items | myOwnName`, "unknown_function"},
		{`.s.items | $myOwnName`, "unbound_variable"},
		{`.s.items | (label $myOwnName | break $myOwnName)`, "label_break"},
	} {
		in := Analyze(oneStage(tc.filter, ""), nil)
		if !in.All {
			t.Errorf("PRE: %q does not read everything: %s", tc.filter, in)
			continue
		}
		if got := ConstructOf(in.Why); got != tc.want {
			t.Errorf("%q: Why=%q gives %q, want %q", tc.filter, in.Why, got, tc.want)
		}
	}
	for _, why := range []string{"", "builtin myOwnName/0 is not a function of the input", "myOwnName"} {
		if got := ConstructOf(why); got != ConstructOther {
			t.Errorf("ConstructOf(%q) = %q, want %q", why, got, ConstructOther)
		}
	}
}
