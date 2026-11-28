package api

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// The unresolved-reason tokens are a closed set that core-provider switches on
// exhaustively, so the set is restated in four places that must not drift: the
// const block, api/rbac/unresolved-reasons.json (generated), the enums tag on
// Unresolved.Reason (what swag turns into the swagger enum) and the prose on the
// GET /rbac swagger comment. The const block is the source of truth; every test
// here compares one restatement to it, and each reports the missing and the
// extra token separately so a failure says which way it differs.

const regenerate = "run: go generate ./internal/resolvers/restactions/api"

// constBlockReasons parses inspect_reasons.go and returns the string value of
// every Reason* const: the set that exists, independent of UnresolvedReasons.
func constBlockReasons(t *testing.T) []string {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "inspect_reasons.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, d := range f.Decls {
		gd, ok := d.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST {
			continue
		}
		for _, sp := range gd.Specs {
			vs := sp.(*ast.ValueSpec)
			for i, n := range vs.Names {
				if !strings.HasPrefix(n.Name, "Reason") || i >= len(vs.Values) {
					continue
				}
				lit, ok := vs.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				v, err := strconv.Unquote(lit.Value)
				if err != nil {
					t.Fatal(err)
				}
				out = append(out, v)
			}
		}
	}
	return out
}

// diffSets reports tokens of want missing from got and tokens of got not in want.
func diffSets(t *testing.T, what string, want, got []string) {
	t.Helper()
	for _, w := range want {
		if !slices.Contains(got, w) {
			t.Errorf("%s lacks token %q that the const block declares", what, w)
		}
	}
	for _, g := range got {
		if !slices.Contains(want, g) {
			t.Errorf("%s has token %q that the const block does not declare", what, g)
		}
	}
}

func TestUnresolvedReasonsMatchConstBlock(t *testing.T) {
	consts := constBlockReasons(t)
	if len(consts) == 0 {
		t.Fatal("parsed no Reason* consts: the guard would pass on nothing")
	}
	diffSets(t, "UnresolvedReasons", consts, UnresolvedReasons)
	if len(slices.Compact(slices.Sorted(slices.Values(UnresolvedReasons)))) != len(UnresolvedReasons) {
		t.Error("UnresolvedReasons holds a duplicate token")
	}
	var info []string
	for k, m := range UnresolvedReasonInfo {
		info = append(info, k)
		if strings.TrimSpace(m.Meaning) == "" {
			t.Errorf("UnresolvedReasonInfo[%q] has no meaning", k)
		}
	}
	diffSets(t, "UnresolvedReasonInfo", consts, info)
}

func TestUnresolvedReasonsContractFile(t *testing.T) {
	path := filepath.Join("..", "..", "..", "..", "api", "rbac", "unresolved-reasons.json")
	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("the contract file is missing: %v; %s", err, regenerate)
	}
	var doc struct {
		Reasons []struct {
			Reason string `json:"reason"`
		} `json:"reasons"`
	}
	if err := json.Unmarshal(onDisk, &doc); err != nil {
		t.Fatalf("the contract file is not valid JSON: %v", err)
	}
	var inFile []string
	for _, r := range doc.Reasons {
		inFile = append(inFile, r.Reason)
	}
	// Token-level diff first, so the failure names the token.
	diffSets(t, "unresolved-reasons.json", constBlockReasons(t), inFile)
	// Then the whole file, so a changed meaning or retryable flag is caught too.
	want, err := UnresolvedReasonsContractJSON()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(onDisk, want) {
		t.Errorf("unresolved-reasons.json differs from what UnresolvedReasons and UnresolvedReasonInfo generate; %s", regenerate)
	}
}

func TestUnresolvedReasonEnumsTag(t *testing.T) {
	f, ok := reflect.TypeOf(Unresolved{}).FieldByName("Reason")
	if !ok {
		t.Fatal("Unresolved.Reason is gone")
	}
	tag, ok := f.Tag.Lookup("enums")
	if !ok {
		t.Fatal(`Unresolved.Reason has no enums:"..." tag: swag would not declare the reason as an enum`)
	}
	diffSets(t, "the enums tag on Unresolved.Reason", constBlockReasons(t), strings.Split(tag, ","))
}

func TestUnresolvedReasonsSwaggerComment(t *testing.T) {
	src, err := os.ReadFile(filepath.Join("..", "..", "..", "handlers", "rbac.go"))
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`(?m)^// @Description reason is a stable token.*: ([A-Za-z, ]+)\.$`)
	m := re.FindSubmatch(src)
	if m == nil {
		t.Fatal("the GET /rbac swagger comment no longer has its '@Description reason is a stable token ...: a, b, c.' line")
	}
	var got []string
	for _, s := range strings.Split(string(m[1]), ",") {
		got = append(got, strings.TrimSpace(s))
	}
	diffSets(t, "the GET /rbac swagger comment", constBlockReasons(t), got)
}
