package jq

// clock_census_1699_test.go — #1699: every production site that evaluates a jq
// program has a TestClockSite_<row> test that runs a `now` program through it
// under a Put-gate sink and asserts the mark.
//
// The sites are DERIVED, not listed: the walk finds every call, in production
// code, to one of the evaluator entry points (the ones that run a Program), keyed
// "file:enclosing function→callee". A site not in clockSites fails here, so a new
// evaluator cannot land without a row; a row whose test does not exist fails too.
// The row tests are in the packages of the sites (they need their unexported
// functions). A site that is not part of any resolve (the /jq and export
// handlers: no Put-gate sink, nothing is stored) is waived with its reason, pinned
// to the NAMED function it covers: a new evaluation in another function of the same
// file is a new site and fails.
//
// Why the rows matter: the filter, stage filter, payload/headers and path render
// run on context.Background() (the one context the gojq fork does not poll,
// run 23), so the resolve's context reaches them only as the argument of the
// report. A refactor that hands Background instead leaves everything green but
// the sink unmarked: the cell is stored with a frozen timestamp.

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

// clockEvaluators are the entry points that run a compiled program. Qualified
// ones are matched only on their package qualifier.
var clockEvaluators = map[string]string{
	"Eval": "jq", "EvalDetached": "jq", "IterateValues": "jq", // support/jq, as jqsupport / jq
	"EvalValue": "", "EvalValueDetached": "", "EvalValueCompiled": "", // restactions/api
	"evalJQE": "", "evalJQStringCompiled": "", "evalJQString": "",
	"evalFilter": "", "evalFilterOn": "",
	"Render": "", "RenderDetached": "", // pathtemplate
	// the Program run methods themselves: a new function that compiles and runs a
	// program directly, bypassing every wrapper above, is a site too
	"RunWithContext": "", "RunDetached": "", "RunOn": "",
}

// clockSites maps a site to the rows (TestClockSite_<row>) that drive it, or to
// "waive: <reason>".
var clockSites = map[string][]string{
	// RESTAction resolver
	"resolvers/restactions/restactions.go:resolve→evalFilterOn":                             {"spec_filter"},
	"resolvers/restactions/restactions.go:evalFilter→evalFilterOn":                          {"spec_filter"},
	"resolvers/restactions/api/handler.go:jsonHandlerCore→EvalValueDetached":                {"stage_filter"},
	"resolvers/restactions/api/setup.go:stagePlanElements→IterateValues":                    {"iterator"},
	"resolvers/restactions/api/setup.go:createRequestOptionWith→RenderDetached":             {"stage_path"},
	"resolvers/restactions/api/setup.go:createRequestOptionWith→evalJQE":                    {"stage_payload", "stage_headers"},
	"resolvers/restactions/api/setup.go:evalJQE→EvalDetached":                               {"stage_payload", "stage_headers", "endpointRef_name"},
	"resolvers/restactions/api/resolve.go:evalEndpointRef→evalJQE":                          {"endpointRef_name"},
	"resolvers/restactions/api/access_stage.go:renderAccessField→evalJQE":                   {"access_field"},
	"resolvers/restactions/api/cluster_list.go:deriveClusterListTarget→IterateValues":       {"cluster_list_iterator"},
	"resolvers/restactions/api/cluster_list.go:clusterListElementTargetWith→RenderDetached": {"cluster_list_path"},
	"resolvers/restactions/api/refilter.go:uafResourceSet→EvalValue":                        {"uaf_resourcesFrom"},
	"resolvers/restactions/api/refilter.go:evalJQString→EvalValue":                          {"uaf_namespaceFrom", "uaf_nameFrom"},
	"resolvers/restactions/api/refilter.go:evalJQStringCompiled→EvalValueCompiled":          {"uaf_namespaceFrom", "uaf_nameFrom"},
	"resolvers/restactions/api/refilter_plainpath.go:eval→evalJQStringCompiled":             {"uaf_namespaceFrom", "uaf_nameFrom"},
	"resolvers/restactions/api/jqvalue.go:EvalValue→EvalValueCompiled":                      {"uaf_resourcesFrom"},
	// widgets
	"resolvers/widgets/widgetdatatemplate/resolve.go:Resolve→Eval":                                          {"widgetDataTemplate"},
	"resolvers/widgets/resourcesrefstemplate/resolve.go:createResourceReferencesFromTemplate→IterateValues": {"resourcesRefsTemplate_iterator"},
	"resolvers/widgets/resourcesrefstemplate/resolve.go:createResourceRef→evalJQE":                          {"resourcesRefsTemplate_fields"},
	"resolvers/widgets/resourcesrefstemplate/resolve.go:evalJQE→Eval":                                       {"resourcesRefsTemplate_fields"},
	// the Program run methods, called directly (outside support/jq)
	"resolvers/restactions/restactions.go:evalFilterOn→RunOn":               {"spec_filter"},
	"resolvers/restactions/api/jqvalue.go:EvalValueCompiled→RunWithContext": {"uaf_namespaceFrom", "uaf_nameFrom", "uaf_resourcesFrom"},
	"resolvers/restactions/api/jqvalue.go:EvalValueDetached→RunDetached":    {"stage_filter"},
	"pathtemplate/pathtemplate.go:Render→RunWithContext":                    {"pathtemplate"},
	"pathtemplate/pathtemplate.go:RenderDetached→RunDetached":               {"pathtemplate"},
	// path templates
	"pathtemplate/pathtemplate.go:Render→Render": {"pathtemplate"},
	// not a resolve: no Put-gate sink, nothing is stored
	"handlers/export.go:extractRows→Eval": {"waive: the export handler evaluates a user-supplied filter over a list response; it is not a resolve and stores nothing"},
	"handlers/jq.go:JQ→Eval":              {"waive: the /jq debug endpoint evaluates a user-supplied query; it is not a resolve and stores nothing"},
}

func TestClockSiteCensus_1699(t *testing.T) {
	root := filepath.Join("..", "..") // internal/
	found := map[string]bool{}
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
		fset := token.NewFileSet()
		f, perr := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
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
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				c, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				name, qual := "", ""
				switch fn := c.Fun.(type) {
				case *ast.Ident:
					name = fn.Name
				case *ast.SelectorExpr:
					name = fn.Sel.Name
					if x, ok := fn.X.(*ast.Ident); ok {
						qual = x.Name
					}
				}
				want, isEval := clockEvaluators[name]
				if !isEval {
					return true
				}
				if want != "" && qual != "jqsupport" && qual != "jq" {
					return true
				}
				// the definitions of the evaluators themselves live in support/jq
				if strings.HasPrefix(rel, "support/jq/") {
					return true
				}
				key := rel + ":" + fd.Name.Name + "→" + name
				found[key] = true
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen < 200 {
		t.Fatalf("the census walked only %d files: wrong root", seen)
	}
	var unknown, stale []string
	for k := range found {
		if _, ok := clockSites[k]; !ok {
			unknown = append(unknown, k)
		}
	}
	for k := range clockSites {
		if !found[k] {
			stale = append(stale, k)
		}
	}
	sort.Strings(unknown)
	sort.Strings(stale)
	if len(unknown) > 0 {
		t.Errorf("#1699 RED: production code evaluates jq at a site with no row in clockSites: %v — add a TestClockSite_<row> that runs a "+
			"`now` program through it under a sink and asserts the mark, and list the site here (or waive it with its reason)", unknown)
	}
	if len(stale) > 0 {
		t.Errorf("#1699: clockSites names a site that no longer exists (update the table): %v", stale)
	}

	// every row has its test
	tests := map[string]bool{}
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		src, rerr := os.ReadFile(path)
		if rerr != nil {
			return nil
		}
		for _, line := range strings.Split(string(src), "\n") {
			if strings.HasPrefix(line, "func TestClockSite_") {
				name := strings.TrimPrefix(line, "func TestClockSite_")
				if i := strings.Index(name, "("); i > 0 {
					tests[name[:i]] = true
				}
			}
		}
		return nil
	})
	for site, rows := range clockSites {
		for _, r := range rows {
			if strings.HasPrefix(r, "waive:") {
				if len(strings.TrimSpace(strings.TrimPrefix(r, "waive:"))) < 20 {
					t.Errorf("%s: a waiver needs its reason", site)
				}
				continue
			}
			if !tests[r] {
				t.Errorf("#1699 RED: site %s names row %q but there is no TestClockSite_%s", site, r, r)
			}
		}
	}
}
