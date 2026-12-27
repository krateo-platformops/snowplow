package middleware_test

// group_names_as_they_come_test.go — group names are used exactly as they come: the
// handler behind either sign-in check sees the groups the token carries. See the file of
// the same name in internal/rbac/evaltest.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

func TestGroupNamesAsTheyCome_Token(t *testing.T) {
	names := []string{"/a/admins", "/admins", "admins", "/A/admins", "/a/admins/", "a/admins"}

	t.Setenv("CACHE_ENABLED", "true")
	reset := func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() }
	reset()
	t.Cleanup(reset)
	t.Cleanup(cache.SetSecretsClientForTest(fake.NewSimpleClientset(&corev1.Secret{
		ObjectMeta: authnMeta(testAuthnNS, testUsername+"-clientconfig", testUsername),
		Data:       map[string][]byte{"server-url": []byte("https://alice.example/k8s"), "token": []byte("t")},
	})))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cache.StartSecretsInformer(ctx, nil, testAuthnNS); err != nil {
		t.Fatalf("StartSecretsInformer: %v", err)
	}

	token, err := signedtoken.Create(jwtutil.CreateTokenOptions{
		Username: testUsername, Groups: names, Duration: time.Hour, KeyID: testKeyID, PrivateKey: testPrivateKey,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	for route, check := range map[string]func(http.Handler) http.Handler{
		"UserConfig":  middleware.UserConfig(testKeys, testAuthnNS),
		"RefreshAuth": middleware.RefreshAuth(testKeys),
	} {
		t.Run(route, func(t *testing.T) {
			var got []string
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			req.Header.Set("Authorization", "Bearer "+token)
			rec := httptest.NewRecorder()
			check(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				user, err := xcontext.UserInfo(r.Context())
				if err != nil {
					t.Errorf("PRECONDITION: no user in the request: %v", err)
				}
				got = user.Groups
			})).ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("PRECONDITION: status %d: %s", rec.Code, rec.Body)
			}
			if !slices.Equal(got, names) {
				t.Errorf("RED: the token carries the groups %q, the handler sees %q", names, got)
			}
		})
	}
}
