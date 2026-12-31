package redact

// deny_by_1708_test.go — #1708: err.deny_by names who decided a 401 or 403.
//
//   - the value is derived from the ERROR (its type), never from a call site;
//   - the group carries it for every 401 and 403 and for no other status, on
//     every constructor of the group, so a line cannot report a 401/403
//     without it;
//   - the set is closed: snowplow, apiserver.
//
// The census (TestDenyBy1708_EveryErrStatusIsWrittenByTheOneFunction) walks every
// non-test file of the module and fails on a log attribute that names an HTTP
// status outside statusAttrs, so a new site cannot report a status of its own
// and leave deny_by out.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// snowplowDeny1708 is a stand-in for a typed deny snowplow builds (the api
// package's regateDeniedError): a StatusError that decides itself.
type snowplowDeny1708 struct{ st *apierrors.StatusError }

func (e *snowplowDeny1708) Error() string         { return e.st.Error() }
func (e *snowplowDeny1708) Unwrap() error         { return e.st }
func (e *snowplowDeny1708) SnowplowDecided() bool { return true }

func errGroup1708(t *testing.T, a slog.Attr) map[string]any {
	t.Helper()
	var b bytes.Buffer
	slog.New(slog.NewJSONHandler(&b, nil)).Error("m", a)
	var rec map[string]any
	if err := json.Unmarshal(b.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	g, _ := rec["err"].(map[string]any)
	if g == nil {
		t.Fatalf("err is not a group: %s", b.String())
	}
	return g
}

func status1708(code int, reason metav1.StatusReason) *apierrors.StatusError {
	return &apierrors.StatusError{ErrStatus: metav1.Status{Code: int32(code), Reason: reason, Message: "refused"}}
}

func TestDenyBy1708_DerivedFromTheErrorValue(t *testing.T) {
	gr := schema.GroupResource{Resource: "configmaps"}
	own := &snowplowDeny1708{st: apierrors.NewForbidden(gr, "x", errors.New("user not authorized to get ns/x"))}
	for name, c := range map[string]struct {
		err  error
		want string
	}{
		"apiserver 403":              {apierrors.NewForbidden(gr, "x", errors.New("no")), DenyByApiserver},
		"apiserver 401":              {status1708(401, metav1.StatusReasonUnauthorized), DenyByApiserver},
		"snowplow deny":              {own, DenyBySnowplow},
		"snowplow deny, %w wrapped":  {fmt.Errorf("stage s: %w", own), DenyBySnowplow},
		"snowplow deny, joined":      {errors.Join(errors.New("other"), own), DenyBySnowplow},
		"marked by SnowplowDeny":     {SnowplowDeny(status1708(403, metav1.StatusReasonForbidden)), DenyBySnowplow},
		"apiserver, wrapped":         {fmt.Errorf("stage s: %w", apierrors.NewForbidden(gr, "x", errors.New("no"))), DenyByApiserver},
		"unrelated error (no group)": {errors.New("dial tcp: refused"), DenyByApiserver},
	} {
		if got := DenyBy(c.err); got != c.want {
			t.Errorf("%s: DenyBy=%q, want %q", name, got, c.want)
		}
	}
	if SnowplowDeny(nil) != nil {
		t.Error("SnowplowDeny(nil) must stay nil")
	}
}

// The group carries deny_by on a 401 or 403 and on no other status, whichever
// constructor wrote it.
func TestDenyBy1708_EveryConstructorWritesItOn401And403Only(t *testing.T) {
	own := &snowplowDeny1708{st: status1708(403, metav1.StatusReasonForbidden)}
	for code := 100; code < 600; code++ {
		reason := metav1.StatusReason("X")
		attrs := map[string]slog.Attr{
			"UpstreamStatus": UpstreamStatus(code, string(reason), "m"),
			"UpstreamErr":    UpstreamErr(status1708(code, reason)),
			"StatusSample":   StatusSample(code, string(reason), "m").LogAttr(),
			"ErrSample":      ErrSample(status1708(code, reason)).LogAttr(),
			"SnowplowSample": SnowplowDenySample(code, string(reason)).LogAttr(),
			"DecidedBy":      StatusSample(code, string(reason), "m").DecidedBySnowplow().LogAttr(),
		}
		wantKey := code == 401 || code == 403
		for name, a := range attrs {
			g := errGroup1708(t, a)
			by, has := g[DenyByKey].(string)
			if has != wantKey {
				t.Fatalf("%s status %d: deny_by present=%v, want %v: %v", name, code, has, wantKey, g)
			}
			if has && by != DenyBySnowplow && by != DenyByApiserver {
				t.Fatalf("%s status %d: deny_by=%q is outside the closed set", name, code, by)
			}
		}
		if wantKey {
			if by := errGroup1708(t, UpstreamErr(own))[DenyByKey]; by != DenyBySnowplow {
				t.Fatalf("UpstreamErr of a snowplow deny at %d: deny_by=%v", code, by)
			}
			if by := errGroup1708(t, UpstreamStatus(code, "", "m"))[DenyByKey]; by != DenyByApiserver {
				t.Fatalf("UpstreamStatus at %d: deny_by=%v, want apiserver", code, by)
			}
		}
	}
	if g := errGroup1708(t, SnowplowForbiddenAttr()); g["status"] != float64(403) || g[DenyByKey] != DenyBySnowplow {
		t.Fatalf("SnowplowForbiddenAttr: %v", g)
	}
}

// A prefixed status key gets a prefixed deny_by, and a non-deny status none.
func TestDenyBy1708_PrefixedStatusDenyBy(t *testing.T) {
	if a := StatusDenyByPrefixed("slow_", 403, DenyByApiserver); a.Key != "slow_deny_by" || a.Value.String() != DenyByApiserver {
		t.Fatalf("got %v", a)
	}
	if a := StatusDenyByPrefixed("slow_", 200, DenyByApiserver); a.Key != "" {
		t.Fatalf("a 200 must carry none, got %v", a)
	}
}

// The sample the stage-error sink keeps carries the decider to the decline line.
func TestDenyBy1708_TheSampleCarriesItToALaterLine(t *testing.T) {
	own := &snowplowDeny1708{st: status1708(403, metav1.StatusReasonForbidden)}
	if g := errGroup1708(t, ErrSample(own).LogAttr()); g[DenyByKey] != DenyBySnowplow {
		t.Fatalf("sample of a snowplow deny: %v", g)
	}
	if g := errGroup1708(t, ErrSample(status1708(403, metav1.StatusReasonForbidden)).LogAttr()); g[DenyByKey] != DenyByApiserver {
		t.Fatalf("sample of an apiserver 403: %v", g)
	}
}

// statusKeyRe matches a log key that names an HTTP status or code, by token and
// case-insensitively: any key containing "status" (status, statuscode,
// upstream_status, httpStatus, status_code), and a "code" token (code,
// resp_code, http_code, respCode). Not "barcode" or "decode".
var statusKeyRe1708 = regexp.MustCompile(`(?i:status|(^|[_\-.])code($|[_\-.]))|[a-z]Code($|[_\-.])`)

func isStatusKey1708(k string) bool { return statusKeyRe1708.MatchString(k) }

// census1708Allow names, with a reason, the files whose status attribute is not
// a dispatched call's outcome.
var census1708Allow = map[string]string{
	"internal/credhttp/key_set.go:noteFetch":   "authn's answer to the fetch of its key set, not a dispatched call",
	"internal/telemetry/rum/handler.go:refuse": "RUM ingest refusal to its own client, not a dispatched call",
}

// carriesDecider1708 reports whether one of a log call's arguments is a call
// into redact that carries deny_by.
func carriesDecider1708(args []ast.Expr) bool {
	for _, a := range args {
		c, ok := a.(*ast.CallExpr)
		if !ok {
			continue
		}
		if sel, ok := c.Fun.(*ast.SelectorExpr); ok {
			switch sel.Sel.Name {
			case "UpstreamErr", "UpstreamStatus", "StatusDenyBy", "StatusDenyByPrefixed", "SnowplowForbiddenAttr", "LogAttr":
				return true
			}
		}
	}
	return false
}

// TestDenyBy1708_EveryErrStatusIsWrittenByTheOneFunction is the census: every
// err.status is written by statusAttrs, and no other non-test file in the module
// logs a numeric attribute naming an HTTP status unless the same log call also
// carries the decider (the err group, or redact.StatusDenyBy). A new site that
// logs a 401/403 by its own key, or builds an err group by hand, fails here.
//
// WHAT IT CATCHES, exactly: a slog.Int/Int64/Any call (or element of a
// []slog.Attr literal) whose literal key matches statusKeyRe1708 (a "status"
// substring or a "code" token, any case: statuscode, upstream_status, resp_code,
// httpStatus), and a slog.Int/Int64 with
// a non-literal key whose value names a status or a code, in a call or literal
// that does not also carry redact.UpstreamErr/UpstreamStatus/StatusDenyBy/
// SnowplowForbiddenAttr; and an err group built outside LogAttr. WHAT IT CANNOT
// SEE: a value-derivation hole (an error whose origin is lost on the way to the
// line, as StageFailure.Err and the 401 of objects.Get were). Those are pinned by
// the type-based arms (deny_by_1708_test.go, get_deny_by_1708_test.go) and the
// constructor census (deny_by_constructors_1708_test.go).
func TestDenyBy1708_EveryErrStatusIsWrittenByTheOneFunction(t *testing.T) {
	root := filepath.Join("..", "..") // go/snowplow
	fset := token.NewFileSet()
	var sites, bad []string
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			switch info.Name() {
			case "vendor", "testdata", ".git", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			return nil
		}
		slash := filepath.ToSlash(path)
		inRedact := strings.Contains(slash, "internal/redact/")
		var fn string
		ast.Inspect(f, func(n ast.Node) bool {
			if d, ok := n.(*ast.FuncDecl); ok {
				fn = d.Name.Name
				return true
			}
			var args []ast.Expr
			switch x := n.(type) {
			case *ast.CallExpr:
				args = x.Args
				// (a) an err group built by hand.
				if sel, ok := x.Fun.(*ast.SelectorExpr); ok && isSlogPkg(sel.X) && (sel.Sel.Name == "Group" || sel.Sel.Name == "GroupAttrs") && len(x.Args) > 0 {
					if keyIsErr(x.Args[0]) && !(inRedact && fn == "LogAttr") {
						bad = append(bad, fmt.Sprintf("%s:%d: an err group built outside redact.UpstreamSample.LogAttr", slash, fset.Position(x.Pos()).Line))
					}
				}
			case *ast.CompositeLit: // a []slog.Attr literal
				args = x.Elts
			default:
				return true
			}
			where := fmt.Sprintf("%s:%d", slash, fset.Position(n.Pos()).Line)
			// (b) a numeric status attribute among a call's arguments (or a
			// []slog.Attr's elements).
			for _, arg := range args {
				c, ok := arg.(*ast.CallExpr)
				if !ok {
					continue
				}
				sel, ok := c.Fun.(*ast.SelectorExpr)
				if !ok || !isSlogPkg(sel.X) || len(c.Args) == 0 || (sel.Sel.Name != "Int" && sel.Sel.Name != "Int64" && sel.Sel.Name != "Any") {
					continue
				}
				k, ok := stringLit1708(c.Args[0])
				if !ok {
					// A key that is not a literal cannot be read: an int attribute
					// under it whose VALUE is a status or a code is refused the same way.
					if sel.Sel.Name == "Any" || len(c.Args) < 2 || !mentionsStatus1708(c.Args[1]) {
						continue
					}
					k = "<non-literal key>"
				} else if !isStatusKey1708(k) {
					continue
				}
				allowed := false
				for a := range census1708Allow {
					if strings.HasSuffix(slash+":"+fn, a) {
						allowed = true
					}
				}
				if inRedact && fn == "statusAttrs" && k == "status" {
					sites = append(sites, where)
					continue
				}
				if allowed || carriesDecider1708(args) {
					continue
				}
				bad = append(bad, fmt.Sprintf("%s: slog.%s(%q) names an HTTP status; report it through redact.UpstreamErr/UpstreamStatus (or add redact.StatusDenyBy) so deny_by rides on it", where, sel.Sel.Name, k))
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(sites) != 1 {
		t.Fatalf("PRECONDITION: the census must find err.status written in exactly one place (statusAttrs), found %v", sites)
	}
	if len(bad) > 0 {
		t.Fatalf("a log site reports an HTTP status outside the one function that writes err.deny_by (#1708):\n%s", strings.Join(bad, "\n"))
	}
}

func isSlogPkg(e ast.Expr) bool {
	id, ok := e.(*ast.Ident)
	return ok && id.Name == "slog"
}

func stringLit1708(e ast.Expr) (string, bool) {
	bl, ok := e.(*ast.BasicLit)
	if !ok || bl.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(bl.Value)
	return s, err == nil
}

func keyIsErr(e ast.Expr) bool {
	if s, ok := stringLit1708(e); ok {
		return s == "err"
	}
	if sel, ok := e.(*ast.SelectorExpr); ok {
		return sel.Sel.Name == "ErrKey"
	}
	if id, ok := e.(*ast.Ident); ok {
		return id.Name == "ErrKey"
	}
	return false
}

// mentionsStatus1708 reports whether an expression names a status or a code
// (resp.StatusCode, st.Code, status).
func mentionsStatus1708(e ast.Expr) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok {
			l := strings.ToLower(id.Name)
			if strings.Contains(l, "status") || l == "code" {
				found = true
			}
		}
		return !found
	})
	return found
}
