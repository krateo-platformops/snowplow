package dispatchers

// issue1699_put_site_guard_test.go — #1699: every site that takes the Put-gate
// verdict is known, and every one that attempts a Put counts its decline.
//
// The store refuses a declined verdict at the write itself (put_gated.go; the
// cache package's reads_clock arm drives every gated write), so a reads_clock cell
// cannot be stored by a site that takes the verdict. What a NEW site could still
// get wrong is the verdict's inputs (a sink that is not the resolve's) and the
// decline accounting. This guard enumerates the callers of cache.PutGateVerdict
// over the production tree by AST, the way the UAF guard enumerates ResolvedEntry
// literals: a caller that is not in the table below fails the test on the day it
// is written, and the author must add it here and say how its verdict covers a
// nested resolve's mark.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// putGateVerdictCallers maps "file:function" to how the site reads the clock
// mark and where it counts a decline.
var putGateVerdictCallers = map[string]string{
	"handlers/dispatchers/restactions.go:ServeHTTP":                           "customer /call, RESTAction: the request's ExternalTouchedSink (child sinks of nested resolves forward to it); NotePutDecline inline",
	"handlers/dispatchers/widgets.go:ServeHTTP":                               "customer /call, widget: the request's sink; NotePutDecline inline; WithExternalTTL cannot turn reads_clock into a store",
	"handlers/dispatchers/resolve_populate.go:resolveAndPopulateL1":           "refresher / keep-warm / demand re-put: the re-resolve's sink; NotePutDecline inline",
	"handlers/dispatchers/phase1_pip_seed.go:seedRestactionResolveAndPutProd": "boot seed, RESTAction: the seed's sink; NotePutDecline in declineSeedPutOnError",
	"handlers/dispatchers/phase1_pip_seed.go:seedOneWidget":                   "boot seed, widget: the seed's sink; NotePutDecline in declineSeedPutOnError",
	"handlers/dispatchers/widget_content.go:populateWidgetContentL1":          "prewarm walker, widgetContent shell: the walk's sinks off ctx; NotePutDecline inline",
	"handlers/dispatchers/walk_declined_external.go:walkMarkDeclinedExternal": "mark only, stores nothing (permanent decline marks the key)",
	"resolvers/widgets/apiref/ra_full_list.go:raFullListVerdict":              "raFullList cell: the full list's CHILD sinks (a mark forwards to the widget's); NotePutDecline in raFullListDeclines / raFullListPermanentDecline",
}

// putDeclineAccounting are the functions that must call NotePutDecline, directly.
var putDeclineAccounting = map[string]bool{
	"handlers/dispatchers/restactions.go:ServeHTTP":                       true,
	"handlers/dispatchers/widgets.go:ServeHTTP":                           true,
	"handlers/dispatchers/resolve_populate.go:resolveAndPopulateL1":       true,
	"handlers/dispatchers/phase1_pip_seed.go:declineSeedPutOnError":       true,
	"handlers/dispatchers/widget_content.go:populateWidgetContentL1":      true,
	"resolvers/widgets/apiref/ra_full_list.go:raFullListDeclines":         true,
	"resolvers/widgets/apiref/ra_full_list.go:raFullListPermanentDecline": true,
}

func TestIssue1699_EveryPutGateVerdictCallerIsKnownAndCountsItsDecline(t *testing.T) {
	root := "../.." // internal/
	callers := map[string]bool{}
	notes := map[string]bool{}
	seen := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		fset := token.NewFileSet()
		f, perr := parser.ParseFile(fset, path, src, 0)
		if perr != nil {
			t.Fatalf("parse %s: %v", path, perr)
		}
		seen++
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		for _, decl := range f.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			key := rel + ":" + fd.Name.Name
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				c, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := c.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				// outside the cache package the call is cache.PutGateVerdict
				switch sel.Sel.Name {
				case "PutGateVerdict":
					if !strings.HasPrefix(rel, "cache/") {
						callers[key] = true
					}
				case "NotePutDecline":
					notes[key] = true
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen < 200 {
		t.Fatalf("the guard walked only %d files: wrong root", seen)
	}
	var unknown, missing []string
	for k := range callers {
		if _, ok := putGateVerdictCallers[k]; !ok {
			unknown = append(unknown, k)
		}
	}
	for k := range putGateVerdictCallers {
		if !callers[k] {
			missing = append(missing, k)
		}
	}
	sort.Strings(unknown)
	sort.Strings(missing)
	if len(unknown) > 0 {
		t.Errorf("#1699: a Put site takes the Put-gate verdict and is not in putGateVerdictCallers: %v — add it, and state how its "+
			"verdict covers the mark a nested resolve records (the sink it reads), and where it counts its decline", unknown)
	}
	if len(missing) > 0 {
		t.Errorf("#1699: putGateVerdictCallers names a site that no longer calls cache.PutGateVerdict (update the table): %v", missing)
	}
	for k := range putDeclineAccounting {
		if !notes[k] {
			t.Errorf("#1699 RED: %s attempts a Put on the verdict and never calls cache.NotePutDecline — a reads_clock decline there is invisible", k)
		}
	}
}
