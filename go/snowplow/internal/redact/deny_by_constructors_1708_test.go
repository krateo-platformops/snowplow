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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// constructors1708 maps "file:function" to how the decider is carried.
var constructors1708 = map[string]string{
	// snowplow-decided refusals
	"internal/resolvers/restactions/api/internal_dispatch_predial.go:newRegateForbiddenVerb": "regateDeniedError implements SnowplowDecided (deny_by_1708_test.go, api)",
	"internal/resolvers/restactions/api/no_caller.go:refuseWithoutCaller":                    "401 for a call that is not sent: noCallerError implements SnowplowDecided (no_caller_1870_test.go, api)",
	"internal/objects/get.go:regateForbidden":                                                "Result.SnowplowDenied, re-applied by ErrAttr/AsError (get_deny_by_1708_test.go)",
	"internal/objects/get.go:getFromAPIServer":                                               "401 for no user endpoint: Result.SnowplowDenied; 403 from the apiserver's own error: apiserver (get_deny_by_1708_test.go)",
	"internal/resolvers/restactions/api/stage_failure.go:StatusError":                        "StageFailure.snowplowDecided, re-applied by Err (deny_by_1708_test.go, api)",
	"internal/handlers/dispatchers/restactions.go:ServeHTTP":                                 "answer to the client; its log line carries redact.SnowplowForbiddenAttr",
	"internal/handlers/dispatchers/widgets.go:ServeHTTP":                                     "answer to the client; its log line carries redact.SnowplowForbiddenAttr",
	"internal/handlers/middleware/credential_status.go:preDispatchUnauthorized":              "answer to the client, never logged as an error value",
	// a Status rebuilt from a recorded code or response: the decider is re-applied by the caller
	"internal/resolvers/widgets/apiref/support.go:statusErrorFromResponse":        "Result.AsError (apiref)",
	"internal/handlers/dispatchers/phase1_seed_classify.go:statusErrFromResponse": "Result.AsError via statusErrFromResult",
	// answers to the client built by plumbing's response.Unauthorized/Forbidden: the
	// body is the client's; a line reporting the outcome carries the decider through
	// the error it logs (redact.UpstreamErr) or SnowplowForbiddenAttr
	"internal/handlers/call.go:ServeHTTP":                                             "401 answer for a caller with no user endpoint; its log line carries an own-error string, no status",
	"internal/handlers/jq.go:JQ":                                                      "401 answer for a caller with no user endpoint; own-error string on the line",
	"internal/handlers/refreshes.go:refreshes":                                        "401 answer for a caller with no user endpoint; own-error string on the line",
	"internal/handlers/list.go:List":                                                  "401 answer (no user endpoint); 403 answer when the apiserver refused the list (apiserver's own)",
	"internal/handlers/middleware/debugauthz.go:DebugAuthz":                           "403 snowplow decides (RBAC evaluation): its line carries redact.SnowplowForbiddenAttr",
	"internal/handlers/dispatchers/widgets_resolve_error.go:encodeWidgetResolveError": "answer rebuilt from the resolve's error for the client; the error's own log line carries its deny_by",
	"internal/credhttp/do.go:nonOKEnvelope":                                           "envelope of an upstream's non-2xx answer: the upstream's own status (apiserver)",
	"internal/credhttp/upstream_refusal.go:RefusalStatus":                             "envelope of an apiserver 401, 403 or 429 a client-go read returned: the apiserver's own code (apiserver), status text only",
	"internal/resolvers/restactions/api/external_fetch.go:failureStatus":              "envelope of an upstream's non-2xx answer: the upstream's own status (apiserver)",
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
			if !constructsStatus1708(f, fd) {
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

// Package paths of the constructors the census recognises. The callee is
// resolved from the file's IMPORT (path, whatever the local alias), never from
// the spelling of the qualifier.
const (
	pathResponse = "github.com/krateo-platformops/plumbing/http/response"
	pathCredhttp = "github.com/krateo-platformops/snowplow/internal/credhttp"
	pathAPIErrs  = "k8s.io/apimachinery/pkg/api/errors"
	pathMetaV1   = "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// importsOf1708 maps the local name of each import of f to its path (the last
// path element when the import has no alias).
func importsOf1708(f *ast.File) map[string]string {
	m := map[string]string{}
	for _, im := range f.Imports {
		p, err := strconv.Unquote(im.Path.Value)
		if err != nil {
			continue
		}
		name := p[strings.LastIndex(p, "/")+1:]
		if im.Name != nil {
			name = im.Name.Name
		}
		m[name] = p
	}
	return m
}

// constructsStatus1708 reports whether fd builds a Status or an error that
// carries an HTTP status, by callee package path:
//
//   - plumbing response.New / credhttp.FailureStatus / apierrors.
//     NewGenericServerResponse with a code that can be 401 or 403 (a named
//     constant of those, a literal, or any non-constant code);
//   - plumbing response.Unauthorized / response.Forbidden;
//   - apierrors.NewForbidden / NewUnauthorized;
//   - an apierrors.StatusError or metav1.Status composite literal.
//
// Inside package credhttp the unqualified FailureStatus is the same callee.
// WHAT IT CANNOT SEE: a Status built by another helper that wraps one of these
// (the helper itself is found, its callers are not), a Status decoded from the
// wire (an apiserver's own), and an error whose origin is lost between the
// constructor and the line: those are the type-based arms'
// (deny_by_1708_test.go, get_deny_by_1708_test.go).
func constructsStatus1708(f *ast.File, fd *ast.FuncDecl) bool {
	imp := importsOf1708(f)
	pkg := f.Name.Name
	found := false
	ast.Inspect(fd, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CallExpr:
			var path, name string
			switch fn := x.Fun.(type) {
			case *ast.SelectorExpr:
				if id, ok := fn.X.(*ast.Ident); ok {
					path, name = imp[id.Name], fn.Sel.Name
				}
			case *ast.Ident:
				if pkg == "credhttp" && fn.Name == "FailureStatus" {
					path, name = pathCredhttp, fn.Name
				}
			}
			switch {
			case path == pathResponse && name == "New", path == pathCredhttp && name == "FailureStatus":
				found = found || isDenyArg1708(x.Args)
			case path == pathAPIErrs && name == "NewGenericServerResponse":
				found = found || isDenyArg1708(x.Args)
			case path == pathResponse && (name == "Unauthorized" || name == "Forbidden"):
				found = true
			case path == pathAPIErrs && (name == "NewForbidden" || name == "NewUnauthorized"):
				found = true
			}
		case *ast.CompositeLit:
			if sel, ok := x.Type.(*ast.SelectorExpr); ok {
				if id, ok := sel.X.(*ast.Ident); ok {
					p := imp[id.Name]
					if (p == pathAPIErrs && sel.Sel.Name == "StatusError") || (p == pathMetaV1 && sel.Sel.Name == "Status") {
						found = true
					}
				}
			}
		}
		return true
	})
	return found
}

// isDenyArg1708 reports whether a constructor's first argument can be a 401 or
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
