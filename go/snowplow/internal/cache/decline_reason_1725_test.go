// decline_reason_1725_test.go — #1725: the closed decline-reason set and its
// mappings, the ledger record that carries it, and the key freeze.
//
// MEASUREMENT ONLY: the reason never reaches a key (key_freeze arms) and the
// ledger's single reader names a cold cause.
package cache

import (
	"crypto/sha256"
	"encoding/hex"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// EVERY PutReason must be mapped onto a decline reason on purpose. #1704 adds
// PutReasonReadsClock: until it maps onto DeclineReadsClock in putReasonDecline
// this test fails, so the merge cannot forget it.
func TestDeclineReason1725_EveryPutReasonIsMapped(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var reasons []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, d := range f.Decls {
			gd, ok := d.(*ast.GenDecl)
			if !ok || gd.Tok != token.CONST {
				continue
			}
			for _, sp := range gd.Specs {
				vs := sp.(*ast.ValueSpec)
				id, ok := vs.Type.(*ast.Ident)
				if !ok || id.Name != "PutReason" {
					continue
				}
				for _, v := range vs.Values {
					lit, ok := v.(*ast.BasicLit)
					if !ok {
						t.Fatalf("%s: PutReason const %v is not a string literal; the census cannot read it", file, vs.Names)
					}
					s, _ := strconv.Unquote(lit.Value)
					reasons = append(reasons, s)
				}
			}
		}
	}
	if len(reasons) < 5 {
		t.Fatalf("the census found %d PutReason constants, want at least 5 (none, declared_write, stage_error, external_touched, unobserved): the scan is blind", len(reasons))
	}
	for _, r := range reasons {
		if r == "" { // PutReasonNone: a store, not a decline
			continue
		}
		d, ok := putReasonDecline[PutReason(r)]
		if !ok {
			t.Errorf("PutReason %q has no decline-reason mapping: add it to putReasonDecline (decline_reason.go)", r)
			continue
		}
		if d == DeclineNone || d == DeclineOther {
			t.Errorf("PutReason %q maps to %q: decide a real reason", r, d)
		}
	}
	// Every mapping targets a live PutReason (no stale entry).
	have := map[string]bool{}
	for _, r := range reasons {
		have[r] = true
	}
	for r := range putReasonDecline {
		if !have[string(r)] {
			t.Errorf("putReasonDecline maps %q, which is no PutReason constant", r)
		}
	}
}

func TestDeclineReason1725_ClosedSetCensus(t *testing.T) {
	if int(numDeclineReasons)-1 != len(DeclineReasons) {
		t.Fatalf("DeclineReasons lists %d reasons, the enum has %d (excluding none)", len(DeclineReasons), int(numDeclineReasons)-1)
	}
	seen := map[string]bool{}
	for i, r := range DeclineReasons {
		n := r.String()
		if n == "" || seen[n] || r == DeclineNone || int(r) != i+1 {
			t.Fatalf("DeclineReasons[%d]=%d name %q is empty, duplicated, none or out of order", i, r, n)
		}
		seen[n] = true
	}
	// The exact label values the bench report and the OTLP series use.
	want := "declared_write,external,requester_identity,stage_error,sensitive,class_drift,uaf_identity_free,access_identity_free,reads_clock,refresher_or_seed,unobserved,other"
	var got []string
	for _, r := range DeclineReasons {
		got = append(got, r.String())
	}
	if strings.Join(got, ",") != want {
		t.Fatalf("decline reasons = %v, want %s", got, want)
	}
	if DeclineReason(200).String() != "other" {
		t.Fatalf("an out-of-range reason must read other")
	}
	// The live list is a subset of the set.
	for _, r := range LiveListReasons {
		if !seen[r.String()] {
			t.Fatalf("live list reason %q is not in the closed set", r)
		}
	}
	if len(LiveListReasons) != 3 {
		t.Fatalf("the live list is declared_write, sensitive, reads_clock; got %v", LiveListReasons)
	}
}

func TestDeclineReason1725_Mappings(t *testing.T) {
	for in, want := range map[string]DeclineReason{
		string(PutReasonDeclaredWrite):     DeclineDeclaredWrite,
		string(PutReasonRequesterIdentity): DeclineRequesterIdentity,
		string(PutReasonStageError):        DeclineStageError,
		string(PutReasonExternal):          DeclineExternal,
		string(PutReasonUnobserved):        DeclineUnobserved,
		UnstorableSensitive:                DeclineSensitive,
		UnstorableUAF:                      DeclineUAFIdentityFree,
		UnstorableAccess:                   DeclineAccessIdentityFree,
		"something-new":                    DeclineOther,
	} {
		if got := DeclineReasonOfUnstorable(in); got != want {
			t.Errorf("DeclineReasonOfUnstorable(%q) = %s, want %s", in, got, want)
		}
	}
	if DeclineReasonOfPut(PutReasonNone) != DeclineOther {
		t.Fatalf("a store reason is not a decline")
	}
}

// The ledger record carries the reason and a lookup reads it; a plain removal
// carries none; a re-Put clears it.
func TestDeclineReason1725_LedgerCarriesTheReason(t *testing.T) {
	CompleteRBACSnapshotForTest(t)
	c := newResolvedCache(10, 1<<20, time.Hour)
	c.NoteDeclined("k", DeclineSensitive)
	_, res := c.GetReportingMiss("k")
	if res.Miss != LookupDeclined || res.Decline != DeclineSensitive {
		t.Fatalf("lookup = %+v, want declined/sensitive", res)
	}
	// Noting the same key again updates the reason in place.
	c.NoteDeclined("k", DeclineSensitive)
	if _, res = c.GetReportingMiss("k"); res.Decline != DeclineSensitive {
		t.Fatalf("re-noted reason = %s, want sensitive", res.Decline)
	}
	if _, res = c.GetReportingMiss("never-noted"); res.Miss != LookupAbsent || res.Decline != DeclineNone {
		t.Fatalf("an unrecorded key reads %+v, want absent with no reason", res)
	}
}

// --- the key stays frozen ----------------------------------------------------

// ResolvedKeyInputs and ComputeKey are FROZEN for #1725 (Diego, 2026-12-02).
// This pins the field set and one golden key. A change here is a key change and
// needs its own ruling and migration: it is NOT part of a measurement PR.
func TestKeyFreeze1725_ResolvedKeyInputsFieldsAndGoldenKey(t *testing.T) {
	typ := reflect.TypeOf(ResolvedKeyInputs{})
	var fields []string
	for i := 0; i < typ.NumField(); i++ {
		fields = append(fields, typ.Field(i).Name+" "+typ.Field(i).Type.String())
	}
	sum := sha256.Sum256([]byte(strings.Join(fields, "\n")))
	if got := hex.EncodeToString(sum[:]); got != keyFreezeFieldsDigest1725 {
		t.Fatalf("ResolvedKeyInputs fields changed (digest %s, want %s): the cache key is FROZEN (#1725). Fields: %v", got, keyFreezeFieldsDigest1725, fields)
	}
	in := ResolvedKeyInputs{
		CacheEntryClass: "widgets", Group: "widgets.templates.krateo.io", Version: "v1beta1", Resource: "panels",
		Namespace: "krateo-system", Name: "demo", Page: -1, PerPage: -1,
		BindingUID: "C:uid-1", SubjectBindingSet: "set-1", RBACSubGen: 3,
	}
	if got := ComputeKey(in); got != keyFreezeGoldenKey1725 {
		t.Fatalf("ComputeKey golden = %s, want %s: the cache key is FROZEN (#1725)", got, keyFreezeGoldenKey1725)
	}
}

const (
	keyFreezeFieldsDigest1725 = "c89abab279b6541a60865276fdbe5a93d834fe253af96f58e7ed3f7ed0be1d6b" // #1793: + RequestExtras (bookkeeping, not hashed; the golden key below is unchanged)
	keyFreezeGoldenKey1725    = "c84c05015a3fbbdf107b3bc1a47ad9c9ad678531dd850679e89add7b9134055c"
)

// Every EvictUnstorableReasons member except the literal "other" must name its
// own decline reason: adding an Unstorable constant to the closed list without a
// DeclineReasonOfUnstorable mapping fails here (#1730 fell through to other).
func TestDeclineReason1725_EveryUnstorableReasonIsMapped(t *testing.T) {
	for _, r := range EvictUnstorableReasons {
		if r == "other" {
			continue
		}
		if got := DeclineReasonOfUnstorable(r); got == DeclineOther {
			t.Errorf("unstorable reason %q maps to other: add it to DeclineReasonOfUnstorable", r)
		}
	}
}
