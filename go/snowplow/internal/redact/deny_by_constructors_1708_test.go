package redact

// deny_by_constructors_1708_test.go — #1708 completeness by ERROR TYPE, not by
// log site. Every place snowplow constructs a Status or an error with an HTTP
// status (response.New, apierrors.NewForbidden/NewUnauthorized, a StatusError or
// metav1.Status literal) is listed here with the mechanism that carries who
// decided it, and a new constructor that is not listed fails the build. A
// refusal snowplow decides must implement redact.SnowplowDecider (or be carried
// by the Result/StageFailure flag that re-applies it); a Status that is the
// apiserver's own says so. The behaviour of each mechanism is pinned by the
// arms named in the table.

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// constructors1708 maps "file:function" to how the decider is carried.
var constructors1708 = map[string]string{
	// snowplow-decided refusals
	"internal/resolvers/restactions/api/internal_dispatch_predial.go:newRegateForbiddenVerb": "regateDeniedError implements SnowplowDecided (deny_by_1708_test.go, api)",
	"internal/objects/get.go:regateForbidden":                                                "Result.SnowplowDenied, re-applied by ErrAttr/AsError (get_deny_by_1708_test.go)",
	"internal/objects/get.go:getFromAPIServer":                                               "401 for no user endpoint: Result.SnowplowDenied; 403 from the apiserver's own error: apiserver (get_deny_by_1708_test.go)",
	"internal/resolvers/restactions/api/stage_failure.go:StatusError":                        "StageFailure.snowplowDecided, re-applied by Err (deny_by_1708_test.go, api)",
	"internal/handlers/dispatchers/restactions.go:ServeHTTP":                                 "answer to the client; its log line carries redact.SnowplowForbiddenAttr",
	"internal/handlers/dispatchers/widgets.go:ServeHTTP":                                     "answer to the client; its log line carries redact.SnowplowForbiddenAttr",
	"internal/handlers/middleware/credential_status.go:preDispatchUnauthorized":              "answer to the client, never logged as an error value",
	// a Status rebuilt from a recorded code or response: the decider is re-applied by the caller
	"internal/resolvers/widgets/apiref/support.go:statusErrorFromResponse":        "Result.AsError (apiref)",
	"internal/handlers/dispatchers/phase1_seed_classify.go:statusErrFromResponse": "Result.AsError via statusErrFromResult",
	// a code-derived body or reason, not a refusal snowplow decides
	"internal/credhttp/reason.go:": "reason/status helpers: the code is the upstream's or snowplow's own 4xx/5xx; a snowplow 401/403 is never built here",
	"internal/resolvers/restactions/api/per_identity_forbidden.go:canonicalStatusBody": "identity-free errorKey body (a map, never an error value); the deny itself is recorded via recordRBACDeny (regateDeniedError)",
	"internal/resolvers/restactions/api/undialled_write.go:failUndialledWrite":         "400 or 500 only (undialledWriteCode)",
	"internal/resolvers/widgets/resourcesrefs/failed.go:failure":                       "response body of a failed resourceRef from the apiserver's status in the chain; not logged as an error value",
	// not a 401 or 403
	"internal/statusdetails/statusdetails.go:":      "type-not-installed (424)",
	"internal/resolvers/crds/schema/schema.go:":     "400",
	"internal/resolvers/widgets/resolve.go:Resolve": "400 for a schema-validation failure",
	"internal/handlers/plurals.go:":                 "404",
}

func TestDenyBy1708_EveryStatusConstructorCarriesItsDecider(t *testing.T) {
	root := filepath.Join("..", "..")
	fset := token.NewFileSet()
	seen := map[string]bool{}
	var unlisted []string
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			switch info.Name() {
			case "vendor", "testdata", ".git", "node_modules", "testsupport", "sandbox":
				return filepath.SkipDir
			}
			return nil
		}
		slash := filepath.ToSlash(path)
		i := strings.Index(slash, "internal/")
		if i < 0 || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		slash = slash[i:]
		f, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			return nil
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok {
				continue
			}
			if !constructsStatus1708(fd) {
				continue
			}
			key := slash + ":" + fd.Name.Name
			generic := slash + ":"
			if _, ok := constructors1708[key]; ok {
				seen[key] = true
				continue
			}
			if _, ok := constructors1708[generic]; ok {
				seen[generic] = true
				continue
			}
			unlisted = append(unlisted, key)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(unlisted)
	if len(unlisted) > 0 {
		t.Fatalf("a function constructs a Status or error with an HTTP status and is not listed with its deny_by mechanism (#1708); add it to constructors1708 once it implements redact.SnowplowDecider (or is re-applied by a flag), or is the apiserver's own:\n%s", strings.Join(unlisted, "\n"))
	}
	var stale []string
	for k := range constructors1708 {
		if !seen[k] {
			stale = append(stale, k)
		}
	}
	sort.Strings(stale)
	if len(stale) > 0 {
		t.Fatalf("constructors1708 lists a constructor that no longer exists: %v", stale)
	}
}

// constructsStatus1708 reports whether fd builds a Status or an error that
// carries an HTTP status: response.New, apierrors.NewForbidden/NewUnauthorized,
// or a StatusError / metav1.Status literal.
func constructsStatus1708(fd *ast.FuncDecl) bool {
	found := false
	ast.Inspect(fd, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CallExpr:
			if sel, ok := x.Fun.(*ast.SelectorExpr); ok {
				id, _ := sel.X.(*ast.Ident)
				switch {
				case id != nil && id.Name == "response" && sel.Sel.Name == "New":
					found = found || isDenyArg1708(x.Args)
				case id != nil && id.Name == "apierrors" && (sel.Sel.Name == "NewForbidden" || sel.Sel.Name == "NewUnauthorized"):
					found = true
				}
			}
		case *ast.CompositeLit:
			if sel, ok := x.Type.(*ast.SelectorExpr); ok && (sel.Sel.Name == "StatusError" || (sel.Sel.Name == "Status" && fmt.Sprint(sel.X) == "metav1")) {
				found = true
			}
		}
		return true
	})
	return found
}

// isDenyArg1708 reports whether response.New's first argument can be a 401 or
// 403: the named constants, a literal, or any non-constant code (which may be).
func isDenyArg1708(args []ast.Expr) bool {
	if len(args) == 0 {
		return false
	}
	switch a := args[0].(type) {
	case *ast.SelectorExpr:
		return a.Sel.Name == "StatusUnauthorized" || a.Sel.Name == "StatusForbidden"
	case *ast.BasicLit:
		return a.Value == "401" || a.Value == "403"
	}
	return true
}
