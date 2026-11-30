package jqinterest

import "testing"

// #1664 — sha256/0 is a shared jq builtin (support/jq Builtins). The analysis
// must read it as a deterministic function of its input, or every RA that
// hashes an identity key (the S7 per-user path) turns opaque and loses its
// read-set narrowing.
func TestIssue1664_Sha256IsAGenericBuiltin(t *testing.T) {
	if !genericBuiltins["sha256/0"] {
		t.Fatal("sha256/0 is not a generic builtin of the analysis")
	}
}

func TestIssue1664_Sha256ExpressionIsClassified(t *testing.T) {
	in := AnalyzeProgram(`[.items[] | select(.metadata.name == (.metadata.namespace | sha256))]`, nil)
	if in.All {
		t.Fatalf("an expression using sha256 is opaque: %s", in.Why)
	}
	bad := AnalyzeProgram(`[.items[] | select(.metadata.name == (.metadata.namespace | no_such_fn))]`, nil)
	if !bad.All {
		t.Fatal("control: an unknown function must stay opaque")
	}
}
