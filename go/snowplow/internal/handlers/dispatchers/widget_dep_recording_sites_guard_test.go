// widget_dep_recording_sites_guard_test.go — every function that resolves a
// widget CELL (widgetsResolveFn / widgets.Resolve) must also record the cell's
// declarative dep edges (recordWidgetDeps), or be listed here with the reason it
// does not own a cell.
//
// THE DEFECT THIS PINS (#1642). The refresh path (resolveWidgetForRefresh) resolved
// a widget and re-Put its cell without ever calling recordWidgetDeps, so a refresh
// that GREW status.resourcesRefs (a new visible row) left the new target with no
// edge: a later change to it marked nothing. Three other cell writers did record.
// A new cell writer that forgets it fails here instead of in production.
package dispatchers

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"sort"
	"strings"
	"testing"
)

// widgetResolveNonCellSites: functions that call widgets.Resolve but do not own a
// cell's edges, with the reason. Everything else must call recordWidgetDeps.
var widgetResolveNonCellSites = map[string]string{
	"phase1_walk.go:walk": "hands the resolved widget to populateWidgetContentL1, which Puts the content cell " +
		"and records its edges (checked below)",
	"nested_call.go:ResolveNestedCall": "an inline child resolved under its PARENT's key: the parent's Put " +
		"records the parent's edges, and the child's refs ride its path-decode union (#61, widgets_inline.go)",
}

func TestWidgetCellWritersRecordDeclarativeDeps(t *testing.T) {
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, ".", func(fi fs.FileInfo) bool {
		return !strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	var bad []string
	seen, records := map[string]bool{}, map[string]bool{}
	for _, p := range pkgs {
		for fname, f := range p.Files {
			for _, d := range f.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Body == nil {
					continue
				}
				resolves, rec := false, false
				ast.Inspect(fd.Body, func(n ast.Node) bool {
					c, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					switch fx := c.Fun.(type) {
					case *ast.Ident:
						resolves = resolves || fx.Name == "widgetsResolveFn"
						rec = rec || fx.Name == "recordWidgetDeps"
					case *ast.SelectorExpr:
						if x, ok := fx.X.(*ast.Ident); ok && x.Name == "widgets" && fx.Sel.Name == "Resolve" {
							resolves = true
						}
					}
					return true
				})
				id := fname + ":" + fd.Name.Name
				if resolves {
					seen[id] = true
				}
				records[id] = rec
				if resolves && !rec {
					if _, waived := widgetResolveNonCellSites[id]; !waived {
						bad = append(bad, id)
					}
				}
			}
		}
	}
	sort.Strings(bad)
	if len(bad) > 0 {
		t.Fatalf("these functions resolve a widget but never call recordWidgetDeps; a cell they write has no edge "+
			"on a resourcesRefs target that appears after its cold fill (#1642). Record the deps, or list the "+
			"function in widgetResolveNonCellSites with the reason it owns no cell: %v", bad)
	}
	if !records["widget_content.go:populateWidgetContentL1"] {
		t.Fatalf("populateWidgetContentL1 must record the content cell's edges (the phase1_walk.go waiver relies on it)")
	}
	if !seen["resolve_populate.go:resolveWidgetForRefresh"] || !seen["widgets.go:ServeHTTP"] {
		t.Fatalf("the guard no longer sees the refresh/dispatch resolve sites (renamed?): %v", seen)
	}
}
