package apiref

// issue1730_access_sink_bump_test.go — #1730: the declaration limb of the access
// observed-sink. An apiRef'd RESTAction that declares an access stage bumps the
// ACCESS sink (so an identity-free Put declines) and does NOT bump the UAF sink
// (which would cap the cell by time: a TTL backstop for a window the key
// rotation already closes).

import (
	"context"
	"os"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1730_AccessDeclarationBumpsTheAccessSinkNotTheUAFSink(t *testing.T) {
	accessRA := &templatesv1.RESTAction{Spec: templatesv1.RESTActionSpec{API: []*templatesv1.API{
		{Name: "perm", Access: &templatesv1.AccessSpec{Verb: "list", Resource: "pods"}},
	}}}
	plainRA := &templatesv1.RESTAction{Spec: templatesv1.RESTActionSpec{API: []*templatesv1.API{{Name: "a", Path: "/x"}}}}

	ctx, access := cache.WithAccessTouchedSink(context.Background())
	ctx, uaf := cache.WithUAFTouchedSink(ctx)
	bumpAccessSinkIfDeclared(ctx, accessRA)
	if access.Count() != 1 {
		t.Fatalf("an RA declaring an access stage must bump the access sink, count=%d", access.Count())
	}
	if uaf.Count() != 0 {
		t.Fatalf("the access verdict must NOT feed the UAF sink (it drives the UAF short TTL), count=%d", uaf.Count())
	}

	ctx2, access2 := cache.WithAccessTouchedSink(context.Background())
	bumpAccessSinkIfDeclared(ctx2, plainRA)
	bumpAccessSinkIfDeclared(ctx2, nil)
	if access2.Count() != 0 {
		t.Fatalf("CONTROL: an RA with no access stage must not bump, count=%d", access2.Count())
	}
	bumpAccessSinkIfDeclared(context.Background(), accessRA) // no sink installed: must not panic
}

// TestIssue1730_ApirefResolveCallsTheAccessDeclarationBump pins the CALL SITE,
// the twin of TestA1_ApirefResolveCallsTheBump. The helper above is tested in
// isolation, but the call in Resolve is what matters: the execution bump in
// runAccessStage does not run on a path that serves without executing the stage
// (an raFullList or memo hit), so this declaration bump is the only thing that
// marks a widgetContent resolve there. Driving Resolve end-to-end needs a live
// objects.Get (no seam), so the wiring is asserted at the source.
func TestIssue1730_ApirefResolveCallsTheAccessDeclarationBump(t *testing.T) {
	raw, err := os.ReadFile("resolve.go")
	if err != nil {
		t.Fatalf("read resolve.go: %v", err)
	}
	if !strings.Contains(string(raw), "bumpAccessSinkIfDeclared(ctx, &ra)") {
		t.Fatal("#1730 wiring: apiref.Resolve must call bumpAccessSinkIfDeclared(ctx, &ra) right after it " +
			"converts the apiRef'd RESTAction. Without it a resolve that serves an access verdict without " +
			"running the stage (memo / raFullList hit) leaves the access sink empty, and an identity-free " +
			"widgetContent cell stores one caller's verdict for every caller.")
	}
}
