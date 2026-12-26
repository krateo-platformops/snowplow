package resourcesrefs

// client_left_2024_test.go — #2024: the caller leaves before or during the
// references. What is in memory is still answered; anything that would be read, or
// whose answer the leaving may have cut, fails the step instead of becoming a
// failure entry or a "not allowed".

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/rbac"
)

func setup2024(t *testing.T) (ctx context.Context, asked *atomic.Int64) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	prev := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prev) })
	asked = &atomic.Int64{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"left2024.example.io/v1","resources":[{"name":"things","singularName":"thing","namespaced":true,"kind":"Thing","verbs":["get"]}]}`))
	}))
	t.Cleanup(srv.Close)
	return xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: "u-2024"}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: srv.URL, Token: "tok"})), asked
}

func swapUserCan2024(t *testing.T, fn func(ctx context.Context, o rbac.UserCanOptions) (bool, error)) {
	t.Helper()
	prev := userCanFn
	userCanFn = fn
	t.Cleanup(func() { userCanFn = prev })
}

var (
	known2024   = templatesv1.ResourceRef{ID: "known", APIVersion: "v1", Resource: "configmaps", Namespace: "n", Name: "c", Verb: "GET"}
	unknown2024 = templatesv1.ResourceRef{ID: "unknown", APIVersion: "left2024.example.io/v1", Resource: "things", Namespace: "n", Name: "c", Verb: "GET"}
)

func TestIssue2024_AKindThatIsNotKnownIsNotAskedForACallerThatLeft(t *testing.T) {
	ctx, asked := setup2024(t)
	swapUserCan2024(t, func(context.Context, rbac.UserCanOptions) (bool, error) { return true, nil })
	left, cancel := context.WithCancel(ctx)
	cancel()

	res, err := Resolve(left, []templatesv1.ResourceRef{known2024, unknown2024})
	if !errors.Is(err, context.Canceled) || res != nil {
		t.Fatalf("RED: want the step to fail with the cancellation and no entry, got %+v, %v", res, err)
	}
	if n := asked.Load(); n != 0 {
		t.Fatalf("RED: %d request(s) sent for a caller that had left", n)
	}
	// What is in memory is answered for a caller that left.
	if res, err := Resolve(left, []templatesv1.ResourceRef{known2024}); err != nil || len(res) != 1 || !res[0].Allowed || res[0].Path == "" {
		t.Fatalf("a reference of a known kind reads nothing: %+v, %v", res, err)
	}
	// CONTROL: a caller that stays asks once, and the kind is then known to anybody.
	if res, err := Resolve(ctx, []templatesv1.ResourceRef{known2024, unknown2024}); err != nil || len(res) != 2 || asked.Load() != 1 {
		t.Fatalf("CONTROL: %+v, %v, asked %d", res, err, asked.Load())
	}
	if res, err := Resolve(left, []templatesv1.ResourceRef{unknown2024}); err != nil || len(res) != 1 || asked.Load() != 1 {
		t.Fatalf("CONTROL: the kind is in memory now: %+v, %v, asked %d", res, err, asked.Load())
	}
	// A deadline is no leaving: discovery is asked as before.
	cache.ResetPluralsStoreForTest()
	late, cancelLate := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancelLate()
	if _, err := Resolve(late, []templatesv1.ResourceRef{unknown2024}); err != nil || asked.Load() != 2 {
		t.Fatalf("a deadline that passed changes nothing here: %v, asked %d", err, asked.Load())
	}
}

func TestIssue2024_ACutPermissionCheckIsNotANo(t *testing.T) {
	ctx, _ := setup2024(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	swapUserCan2024(t, func(context.Context, rbac.UserCanOptions) (bool, error) {
		cancel()
		return false, fmt.Errorf("access review: %w", context.Canceled)
	})
	if res, err := Resolve(ctx, []templatesv1.ResourceRef{known2024}); !errors.Is(err, context.Canceled) || res != nil {
		t.Fatalf("RED: a check cut by the leaving was given as an answer: %+v, %v", res, err)
	}
	// CONTROL: for a caller that stays, a check that fails reads as "not allowed", as before.
	ctx2, _ := setup2024(t)
	swapUserCan2024(t, func(context.Context, rbac.UserCanOptions) (bool, error) { return false, errors.New("no snapshot") })
	if res, err := Resolve(ctx2, []templatesv1.ResourceRef{known2024}); err != nil || len(res) != 1 || res[0].Allowed || res[0].Error != nil {
		t.Fatalf("CONTROL: %+v, %v", res, err)
	}
}
