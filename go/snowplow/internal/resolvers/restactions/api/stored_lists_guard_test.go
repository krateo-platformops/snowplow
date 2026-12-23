package api

// stored_lists_guard_test.go — no code grows, sorts or assigns into a list it
// did not make.
//
// A []any obtained by a type assertion comes out of a value somebody else built:
// a decoded response, a cached list item, a jq result. It may be shared, and it
// may have room behind its last element, so even an append can write into it.
// The guard reads the source of internal/: such a slice is never the first
// argument of append, copy or an in-place sort, and never assigned into. To
// extend one, make a new slice (or slices.Clip / slices.Clone it into a new
// name).
//
// WHAT IT DOES NOT SEE: a slice handed to another function, one reached through a
// range or an index, slices of other element types, and writes into maps.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// storedListWritesAllowed are the functions that may write into a slice they read
// back out of a value, and why.
var storedListWritesAllowed = map[string]string{
	"resolvers/restactions/api/handler.go:mergeStageValue":    "the slice was stored by its own first branch, clipped, or grown by it",
	"resolvers/restactions/api/resolve.go:accumulateErrorKey": "the slice is its own, or was stored clipped by mergeStageValue",
	"sandbox/fakeapiserver/reviews.go:stampAt":                "sets a field of the document its caller has just rebuilt; it never appends",
}

// writesInPlace are the functions of sort and slices that write their argument.
var writesInPlace = map[string]bool{
	"sort.Slice": true, "sort.SliceStable": true, "sort.Sort": true, "sort.Stable": true, "sort.Strings": true,
	"slices.Sort": true, "slices.SortFunc": true, "slices.SortStableFunc": true, "slices.Reverse": true,
	"slices.Delete": true, "slices.DeleteFunc": true, "slices.Insert": true, "slices.Replace": true,
	"slices.Compact": true, "slices.CompactFunc": true, "slices.Grow": true,
}

func isAnySlice(e ast.Expr) bool {
	a, ok := e.(*ast.ArrayType)
	if !ok || a.Len != nil {
		return false
	}
	switch el := a.Elt.(type) {
	case *ast.Ident:
		return el.Name == "any"
	case *ast.InterfaceType:
		return len(el.Methods.List) == 0
	}
	return false
}

func assertsAnySlice(e ast.Expr) bool {
	ta, ok := ast.Unparen(e).(*ast.TypeAssertExpr)
	return ok && ta.Type != nil && isAnySlice(ta.Type)
}

// storedListWrites returns, per function of f, the writes into a []any that a
// type assertion produced there.
func storedListWrites(fset *token.FileSet, f *ast.File) map[string][]string {
	out := map[string][]string{}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		type binding struct {
			name     string
			from, to token.Pos
		}
		var bound []binding
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.AssignStmt: // s, ok := v.([]any)
				if len(x.Rhs) == 1 && assertsAnySlice(x.Rhs[0]) {
					if id, ok := x.Lhs[0].(*ast.Ident); ok {
						bound = append(bound, binding{id.Name, x.End(), fn.Body.End()})
					}
				}
			case *ast.ValueSpec: // var s, ok = v.([]any)
				if len(x.Values) == 1 && assertsAnySlice(x.Values[0]) {
					bound = append(bound, binding{x.Names[0].Name, x.End(), fn.Body.End()})
				}
			case *ast.TypeSwitchStmt: // switch s := v.(type) { case []any:
				as, ok := x.Assign.(*ast.AssignStmt)
				if !ok {
					break
				}
				id, ok := as.Lhs[0].(*ast.Ident)
				if !ok {
					break
				}
				for _, c := range x.Body.List {
					if cc := c.(*ast.CaseClause); len(cc.List) == 1 && isAnySlice(cc.List[0]) {
						bound = append(bound, binding{id.Name, cc.Colon, cc.End()})
					}
				}
			}
			return true
		})
		var stored func(ast.Expr) bool
		stored = func(e ast.Expr) bool {
			switch x := ast.Unparen(e).(type) {
			case *ast.Ident:
				for _, b := range bound {
					if b.name == x.Name && b.from <= x.Pos() && x.Pos() < b.to {
						return true
					}
				}
			case *ast.SliceExpr:
				return stored(x.X)
			case *ast.TypeAssertExpr:
				return assertsAnySlice(x)
			}
			return false
		}
		report := func(n ast.Node, what string) {
			out[fn.Name.Name] = append(out[fn.Name.Name], fset.Position(n.Pos()).String()+": "+what)
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				name := ""
				switch f := x.Fun.(type) {
				case *ast.Ident:
					name = f.Name
				case *ast.SelectorExpr:
					if pkg, ok := f.X.(*ast.Ident); ok {
						name = pkg.Name + "." + f.Sel.Name
					}
				}
				if (name == "append" || name == "copy" || writesInPlace[name]) && len(x.Args) > 0 && stored(x.Args[0]) {
					report(x, name)
				}
			case *ast.AssignStmt:
				for _, l := range x.Lhs {
					if ix, ok := l.(*ast.IndexExpr); ok && stored(ix.X) {
						report(ix, "assignment into an element")
					}
				}
			}
			return true
		})
	}
	return out
}

func TestStoredListWrites_Guard(t *testing.T) {
	root := filepath.Join("..", "..", "..") // internal/
	used, files := map[string]bool{}, 0
	err := filepath.WalkDir(root, func(file string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(file, ".go") || strings.HasSuffix(file, "_test.go") {
			return nil
		}
		fset := token.NewFileSet()
		f, perr := parser.ParseFile(fset, file, nil, 0)
		if perr != nil {
			return perr
		}
		files++
		rel, rerr := filepath.Rel(root, file)
		if rerr != nil {
			return rerr
		}
		for fn, writes := range storedListWrites(fset, f) {
			id := filepath.ToSlash(rel) + ":" + fn
			if _, ok := storedListWritesAllowed[id]; ok {
				used[id] = true
				continue
			}
			for _, w := range writes {
				t.Errorf("%s (%s) writes into a list it did not make: extend a new slice instead", w, fn)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files < 100 {
		t.Fatalf("the guard read %d files: it is not looking at internal/", files)
	}
	for id, why := range storedListWritesAllowed {
		if !used[id] {
			t.Errorf("%s is allowed (%s) but writes nothing: remove the exception, or the guard has gone blind", id, why)
		}
	}
}

func TestStoredListWrites_GuardSeesEachShape(t *testing.T) {
	for _, c := range []struct {
		body string
		want bool
	}{
		{`s, _ := v.([]any); s = append(s, 1)`, true},
		{`s := v.([]interface{}); _ = append(s[:1], 1)`, true},
		{`_ = append(v.([]any), 1)`, true},
		{`var s = v.([]any); s[0] = 1`, true},
		{`s := v.([]any); sort.Slice(s, func(i, j int) bool { return false })`, true},
		{`s := v.([]any); copy(s, s[1:])`, true},
		{`s := v.([]any); _ = slices.Delete(s, 0, 1)`, true},
		{`switch s := v.(type) { case []any: _ = append(s, 1) }`, true},
		{`if s, ok := v.([]any); ok { func() { s[0] = 1 }() }`, true},
		// Not writes into it.
		{`s := v.([]any); _ = append([]any{}, s...)`, false},
		{`s := v.([]any); n := make([]any, 0, len(s)); n = append(n, s...); n[0] = 1`, false},
		{`s := v.([]any); _ = append(slices.Clip(s), 1)`, false},
		{`switch s := v.(type) { case map[string]any: s["k"] = 1; case []any: _ = len(s) }`, false},
		{`s := v.([]string); _ = append(s, "")`, false},
	} {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, "x.go", "package x\nfunc f(v any) {\n"+c.body+"\n}\n", 0)
		if err != nil {
			t.Fatalf("SETUP: %q: %v", c.body, err)
		}
		if got := len(storedListWrites(fset, f)) > 0; got != c.want {
			t.Errorf("%q: seen as a write = %v, want %v", c.body, got, c.want)
		}
	}
}
