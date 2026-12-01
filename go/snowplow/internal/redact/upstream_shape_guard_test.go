package redact

// upstream_shape_guard_test.go (#1688): an upstream Status has ONE log shape,
// the group `err` = {status, reason, msg_sha256, service_accounts}, written by
// UpstreamStatus (UpstreamErr calls it). Observability writes alert rules
// against err.status, so a line that carries msg_sha256 or service_accounts
// anywhere else is a second shape.
//
// The two building blocks are unexported (upstreamText, serviceAccountsAttr),
// so no other package can emit them. This guard closes the in-package gap and
// the string-literal route: in production code, the attribute keys
// "msg_sha256" and "service_accounts" may appear only inside upstreamText and
// serviceAccountsAttr, and those two may be called only from UpstreamStatus.
//
// ONE KEY. An error on a log line has the key "err" (redact.ErrKey), fixed
// inside UpstreamErr/UpstreamStatus, which take no key. The second route to a
// second key is a redact string form under another name:
// slog.String("error", redact.Err(e)), or a kv pair "cause", redact.ErrorText(e).
// That is flagged too. The one exception is stageErrKeyExceptions, with its
// reason.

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

var shapeKeys = map[string]bool{"msg_sha256": true, "service_accounts": true}

var shapeBlocks = map[string]bool{"upstreamText": true, "serviceAccountsAttr": true}

// redactErrForms are the redact calls that render an error as a string or a
// scrubbed error.
var redactErrForms = map[string]bool{"Err": true, "ErrorText": true, "ErrorURL": true}

// stageErrKeyExceptions are the keys a redact error form may carry besides err.
var stageErrKeyExceptions = map[string]string{
	"stage_err_sample": "the first stage-error TEXT a StageErrorSink recorded (a string, not an error value), beside stage_err_stage; " +
		"RESIDUAL tracked for follow-up: the sink can hold an upstream message (Bump(id, res.Message) in absence_answer.go and resolve.go)",
}

var logMethodNames = map[string]bool{"Debug": true, "Info": true, "Warn": true, "Error": true,
	"DebugContext": true, "InfoContext": true, "WarnContext": true, "ErrorContext": true, "Log": true}

func isRedactErrForm(e ast.Expr) bool {
	c, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := c.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	id, ok := sel.X.(*ast.Ident)
	return ok && id.Name == "redact" && redactErrForms[sel.Sel.Name]
}

func stringLit(e ast.Expr) (string, bool) {
	bl, ok := e.(*ast.BasicLit)
	if !ok || bl.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(bl.Value)
	return s, err == nil
}

// shapeViolations scans one parsed file.
func shapeViolations(fset *token.FileSet, f *ast.File) []string {
	var out []string
	for _, d := range f.Decls {
		fd, isFn := d.(*ast.FuncDecl)
		owner := ""
		if isFn {
			owner = fd.Name.Name
		}
		inRedact := f.Name.Name == "redact"
		ast.Inspect(d, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.BasicLit:
				if v.Kind != token.STRING {
					return true
				}
				if s, err := strconv.Unquote(v.Value); err == nil && shapeKeys[s] && !(inRedact && shapeBlocks[owner]) {
					out = append(out, fset.Position(v.Pos()).String()+": the key "+v.Value+
						" outside redact.UpstreamStatus's building blocks: log the upstream Status through redact.UpstreamStatus/UpstreamErr (group err)")
				}
			case *ast.CallExpr:
				// an error's redact string form under a key other than err
				if sel, ok := v.Fun.(*ast.SelectorExpr); ok {
					isSlog := false
					if x, ok := sel.X.(*ast.Ident); ok && x.Name == "slog" && (sel.Sel.Name == "String" || sel.Sel.Name == "Any") {
						isSlog = true
					}
					if isSlog && len(v.Args) == 2 && isRedactErrForm(v.Args[1]) {
						if k, ok := stringLit(v.Args[0]); ok && k != ErrKey && stageErrKeyExceptions[k] == "" {
							out = append(out, fset.Position(v.Pos()).String()+": an error under the key "+strconv.Quote(k)+": use redact.UpstreamErr(err) (key err)")
						}
					}
					if !isSlog && logMethodNames[sel.Sel.Name] {
						for i := 0; i+1 < len(v.Args); i++ {
							if k, ok := stringLit(v.Args[i]); ok && k != ErrKey && stageErrKeyExceptions[k] == "" && isRedactErrForm(v.Args[i+1]) {
								out = append(out, fset.Position(v.Pos()).String()+": an error under the key "+strconv.Quote(k)+": use redact.UpstreamErr(err) (key err)")
							}
						}
					}
				}
				if id, ok := v.Fun.(*ast.Ident); ok && shapeBlocks[id.Name] && inRedact && owner != "UpstreamStatus" {
					out = append(out, fset.Position(v.Pos()).String()+": "+id.Name+" called outside UpstreamStatus")
				}
			}
			return true
		})
	}
	return out
}

func TestUpstreamStatusIsTheOnlyShape1688(t *testing.T) {
	root := filepath.Join("..", "..")
	fset := token.NewFileSet()
	n := 0
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "vendor" || d.Name() == "testdata" || d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			t.Fatalf("parse %s: %v", path, perr)
		}
		n++
		for _, v := range shapeViolations(fset, f) {
			t.Error("#1688 second upstream-status shape: " + v)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if n < 100 {
		t.Fatalf("NON-VACUITY: scanned %d production files", n)
	}
}

// TestUpstreamStatusShapeGuardDetects is the non-vacuity arm: each second shape
// is reported, the building blocks and UpstreamStatus are not.
func TestUpstreamStatusShapeGuardDetects(t *testing.T) {
	check := func(name, src string, want int) {
		t.Helper()
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, name+".go", src, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(shapeViolations(fset, f)); got != want {
			t.Errorf("%s: %d violations, want %d", name, got, want)
		}
	}
	check("toplevel_digest", `package p
func f() { log.Info("m", slog.String("msg_sha256", h)) }`, 1)
	check("toplevel_sa", `package p
func f() { log.Info("m", "service_accounts", sa) }`, 1)
	check("in_package_digest", `package redact
func other() slog.Attr { return upstreamText(m) }`, 1)
	check("in_package_sa", `package redact
func other() slog.Attr { return slog.Group("x", serviceAccountsAttr(m)) }`, 1)
	check("in_package_literal", `package redact
func other() slog.Attr { return slog.String("msg_sha256", h) }`, 1)
	check("other_key_slog", `package p
func f() { log.Info("m", slog.String("error", redact.Err(e))) }`, 1)
	check("other_key_any", `package p
func f() { log.Info("m", slog.Any("cause", redact.ErrorURL(e))) }`, 1)
	check("other_key_kv", `package p
func f() { log.Info("m", "cause", redact.ErrorText(e)) }`, 1)
	check("err_key_ok", `package p
func f() { log.Info("m", slog.String("err", redact.Err(e)), "err", redact.ErrorText(e)) }`, 0)
	check("sample_exception", `package p
func f() { log.Info("m", slog.String("stage_err_sample", redact.ErrorText(e))) }`, 0)
	check("clean_building_blocks", `package redact
func upstreamText(m string) slog.Attr { return slog.String("msg_sha256", h) }
func serviceAccountsAttr(m string) slog.Attr { return slog.String("service_accounts", s) }
func UpstreamStatus(k string) slog.Attr { return slog.Group(k, upstreamText(m), serviceAccountsAttr(m)) }`, 0)
	check("clean_caller", `package p
func f() { log.Info("m", redact.UpstreamStatus(403, "", m)) }`, 0)
}
