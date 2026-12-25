package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// main() takes over what client-go logs, before the first client or informer
// exists: internal/clientgolog's own tests hold what it then writes.
func TestMain_TakesOverClientGosLogFirst(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "main.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, d := range f.Decls {
		fd, ok := d.(*ast.FuncDecl)
		if !ok || fd.Name.Name != "main" || fd.Recv != nil {
			continue
		}
		ast.Inspect(fd.Body, func(n ast.Node) bool {
			c, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := c.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if x, ok := sel.X.(*ast.Ident); ok {
				switch name := x.Name + "." + sel.Sel.Name; name {
				case "slog.SetDefault", "clientgolog.Install", "credhttp.InClusterConfig":
					order = append(order, name)
				}
			}
			return true
		})
	}
	if len(order) < 3 || order[0] != "slog.SetDefault" || order[1] != "clientgolog.Install" {
		t.Fatalf("RED: want slog.SetDefault, clientgolog.Install, then the first client in main(), got %v", order)
	}
}
