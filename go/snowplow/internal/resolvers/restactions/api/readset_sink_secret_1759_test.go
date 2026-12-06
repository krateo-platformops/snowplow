package api

// readset_sink_secret_1759_test.go — #1759: a stage that reads a user's clientconfig Secret DOES
// record an exact edge (resolve.go's innerCall site records every parsed GET path, whatever the
// resource: a Secret read is sensitive for storage, not exempt from dependency recording). So the
// edge can reach the read-set observer, whose dispatcher scrubs the name with redact's rule
// (dispatchers readset_observer_1759 tests). The resolver's own clientconfig lookup (cache.ClientConfigFor,
// the secrets snapshot) records none; this test pins the stage read.

import (
	"testing"

	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/kubeutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

func TestReadSetSink1759_AStageReadOfAClientconfigSecretRecordsItsEdge(t *testing.T) {
	srv, _ := userAPI681(t)
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	watcher1080(t)
	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	secret := kubeutil.MakeDNS1123Compatible(snt681User) + "-clientconfig"
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		secret: {ObjectMeta: authnMeta("krateo-system", secret, snt681User),
			Data: map[string][]byte{"server-url": []byte(srv.URL), "token": []byte("tok")}},
	}})
	cache.ForceSecretsCacheReadyForTest("krateo-system")
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })

	ctx := cache.WithL1KeyContext(ctxWithUser(snt681User, snt681Group), "readset-1759-secret-key")
	Resolve(ctx, ResolveOptions{RC: &rest.Config{Host: srv.URL}, AuthnNS: "krateo-system",
		RESTActionNamespace: "krateo-system", RESTActionName: "ra1759",
		Items: []*templates.API{stage681("cc", "/api/v1/namespaces/krateo-system/secrets/"+secret)}})

	edges, _, ok := cache.DepGenDepsFromContext(ctx)
	if !ok {
		t.Fatal("the resolve carries no dep-gen sink")
	}
	want := cache.DepKey{GVR: schema.GroupVersionResource{Version: "v1", Resource: "secrets"}, Namespace: "krateo-system", Name: secret}
	for _, e := range edges {
		if e == want {
			return
		}
	}
	t.Fatalf("a stage read of a clientconfig Secret recorded no edge: %v", edges)
}
