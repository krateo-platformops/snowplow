package jq

// builtins_guard_1664_test.go — #1664 guard. A jq program compiled outside the
// shared helper (CompileQuery, builtins.go) lacks the shared builtin set, so a
// function such as sha256 would exist at one site and not another. The guard
// fails when any NON-TEST source file
//   - references gojq.Compile (called, or taken as a value: `c := gojq.Compile`),
//     under whatever local name it imports gojq as (alias or dot import), or
//   - calls plumbing's jqutil.Eval / ForEach / Extract, which compile inside
//     plumbing with no way to pass the shared set,
//
// outside builtins.go. EncodeValue (builtins.go) is the one place that runs
// jqutil.Eval, over the identity program only.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const (
	gojqPath   = "github.com/itchyny/gojq"
	jqutilPath = "github.com/krateo-platformops/plumbing/jqutil"
)

// sharedHelperFile is the one file allowed to compile.
const sharedHelperFile = "builtins.go"

// compileSitesIn returns the offending references in one source file.
func compileSitesIn(fset *token.FileSet, f *ast.File) []string {
	local := map[string]string{} // local import name -> import path (gojq / jqutil)
	var out []string
	for _, imp := range f.Imports {
		p, _ := strconv.Unquote(imp.Path.Value)
		if p != gojqPath && p != jqutilPath {
			continue
		}
		name := filepath.Base(p)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		switch name {
		case "_":
			continue
		case ".":
			out = append(out, fset.Position(imp.Pos()).String()+": dot-import of "+p+" hides compile sites")
			continue
		}
		local[name] = p
	}
	if len(local) == 0 {
		return out
	}
	ast.Inspect(f, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		id, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}
		switch local[id.Name] {
		case gojqPath:
			if sel.Sel.Name == "Compile" {
				out = append(out, fset.Position(sel.Pos()).String()+": gojq.Compile outside the shared helper")
			}
		case jqutilPath:
			switch sel.Sel.Name {
			case "Eval", "ForEach", "Extract":
				out = append(out, fset.Position(sel.Pos()).String()+": jqutil."+sel.Sel.Name+" compiles without the shared builtins")
			}
		}
		return true
	})
	return out
}

func TestGuard1664_EveryCompileSiteUsesTheSharedBuiltins(t *testing.T) {
	root := filepath.Join("..", "..", "..") // go/snowplow
	var bad []string
	seen := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case "vendor", "node_modules", ".git", "testdata":
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		if filepath.Base(path) == sharedHelperFile && filepath.Base(filepath.Dir(path)) == "jq" {
			return nil
		}
		fset := token.NewFileSet()
		f, perr := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if perr != nil {
			t.Fatalf("parse %s: %v", path, perr)
		}
		seen++
		bad = append(bad, compileSitesIn(fset, f)...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen < 100 {
		t.Fatalf("the guard walked only %d files: wrong root", seen)
	}
	if len(bad) > 0 {
		t.Fatalf("jq compiled outside support/jq CompileQuery (the shared builtin set):\n%s", strings.Join(bad, "\n"))
	}
}

// TestGuard1664_DetectsEveryShape proves the guard sees an aliased import, a
// function value, a dot import and the jqutil entry points.
func TestGuard1664_DetectsEveryShape(t *testing.T) {
	for name, src := range map[string]string{
		"direct":  `package x; import "github.com/itchyny/gojq"; func f(q *gojq.Query) { gojq.Compile(q) }`,
		"alias":   `package x; import g "github.com/itchyny/gojq"; func f(q *g.Query) { g.Compile(q) }`,
		"value":   `package x; import "github.com/itchyny/gojq"; var c = gojq.Compile`,
		"dot":     `package x; import . "github.com/itchyny/gojq"; func f(q *Query) { Compile(q) }`,
		"jqeval":  `package x; import "github.com/krateo-platformops/plumbing/jqutil"; var _ = jqutil.Eval`,
		"jqalias": `package x; import u "github.com/krateo-platformops/plumbing/jqutil"; var _ = u.ForEach`,
	} {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, "x.go", src, 0)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(compileSitesIn(fset, f)) == 0 {
			t.Errorf("%s: the guard missed a compile site: %s", name, src)
		}
	}
	// no false positive: Parse alone, or an unrelated Compile, is fine.
	for name, src := range map[string]string{
		"parse": `package x; import "github.com/itchyny/gojq"; func f() { gojq.Parse("."); _ = gojq.Code{} }`,
		"other": `package x; import "regexp"; func f() { regexp.Compile("a") }`,
	} {
		fset := token.NewFileSet()
		f, _ := parser.ParseFile(fset, "x.go", src, 0)
		if got := compileSitesIn(fset, f); len(got) != 0 {
			t.Errorf("%s: false positive %v", name, got)
		}
	}
}
