//go:build unit
// +build unit

// nondial_jq_error_falsifier_341_test.go — #341 falsifier for the NON-dial
// evalJQ-swallow site now routed through evalJQE + SURFACED (a per-site counter
// + DEBUG). Per the #341 framing: assert the jq error is SURFACED/COUNTED and
// the non-dial fail-safe behaviour is UNCHANGED (a byte-identical name-miss) —
// NOT that a bad dial is prevented (the site never dials). #1815 removed the
// second site, the cluster-list collapse's GVR probe, with the collapse.
package api

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/kubeutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

func nondial341Logger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestFalsifier341_EndpointRefName_JQError_Surfaced — a jq error in a templated
// endpointRef.name must SURFACE (bump the per-site counter) while the behaviour
// stays BYTE-IDENTICAL: the §1.2 honest-error posture — the same sanitized name
// (from the error string) → a downstream Secret miss, no new error class. A
// valid template does NOT bump.
func TestFalsifier341_EndpointRefName_JQError_Surfaced(t *testing.T) {
	r := newResolveRun(context.Background(), ResolveOptions{}, nondial341Logger(), jwtutil.UserInfo{})

	before := NondialJQErrorByReason(nondialEndpointRefName)
	// #1025: evalEndpointRef no longer returns an error at all, so a jq-error
	// name cannot become a new error class there.
	got, templated := r.evalEndpointRef(&templates.Reference{Name: "${1/0}"})

	if !templated {
		t.Fatalf("#341: a templated name must report templated=true")
	}
	if d := NondialJQErrorByReason(nondialEndpointRefName) - before; d != 1 {
		t.Fatalf("#341 (RED pre-fix): a jq error in a templated endpointRef.name must SURFACE — bump %q by 1; got delta %d (pre-#341 evalJQ swallowed it silently)", nondialEndpointRefName, d)
	}
	// Byte-identical: the returned name is the SAME sanitized error-string name as
	// pre-#341 (MakeDNS1123Compatible(evalJQ(...))) — pure observability, no
	// behaviour change.
	wantName := kubeutil.MakeDNS1123Compatible(evalJQ("${1/0}", r.dict))
	if got == nil || got.Name != wantName {
		t.Fatalf("#341 byte-identical: the errored name must equal the pre-#341 sanitized value %q; got %+v", wantName, got)
	}

	// Control: a VALID templated name does not bump; resolves normally.
	beforeOK := NondialJQErrorByReason(nondialEndpointRefName)
	gotOK, _ := r.evalEndpointRef(&templates.Reference{Name: `${ "resolved-name" }`})
	if d := NondialJQErrorByReason(nondialEndpointRefName) - beforeOK; d != 0 {
		t.Fatalf("#341 control: a VALID templated name must NOT bump the jq-error counter; got delta %d", d)
	}
	if gotOK == nil || gotOK.Name != "resolved-name" {
		t.Fatalf("#341 control: valid name must resolve to \"resolved-name\"; got %+v", gotOK)
	}
}
