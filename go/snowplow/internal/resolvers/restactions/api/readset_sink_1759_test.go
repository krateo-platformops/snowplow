package api

// readset_sink_1759_test.go — #1759: the read-set observer reads a resolve's dep-gen sink. This arm
// proves, through the REAL api.Resolve, that the sink holds every stage read's coordinate however
// the stage ended, with a version on each edge:
//
//   - a continueOnError stage whose object the informer does not hold (the 404 is swallowed);
//   - a stage without continueOnError whose read fails the same way;
//   - a LIST stage (a list edge, name "*").
//
// The oracle is the stages' own coordinates, not another reading of the sink.

import (
	"net/http"
	"testing"

	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
)

func TestReadSetSink1759_EveryStageReadIsRecordedWithAVersionHoweverTheStageEnded(t *testing.T) {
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

	const key = "readset-1759-key"
	ctx := cache.WithL1KeyContext(ctxWithUser(snt681User, snt681Group), key)
	strict := &templates.API{Name: "strict", Path: "/api/v1/namespaces/team-a/configmaps/ghost-strict", Verb: ptr.To(http.MethodGet), ErrorKey: ptr.To("strictErr")}
	Resolve(ctx, ResolveOptions{RC: &rest.Config{Host: srv.URL}, AuthnNS: "krateo-system",
		RESTActionNamespace: "krateo-system", RESTActionName: "ra1759",
		Items: []*templates.API{
			stage681("coe", "/api/v1/namespaces/team-a/configmaps/ghost"), // continueOnError, informer miss
			strict, // no continueOnError
			stage681("list", "/api/v1/namespaces/team-a/configmaps"), // a list edge
		}})

	edges, _, ok := cache.DepGenDepsFromContext(ctx)
	if !ok {
		t.Fatal("the resolve carries no dep-gen sink")
	}
	has := func(name string) bool {
		for _, e := range edges {
			if e.GVR == cmGVR677 && e.Namespace == "team-a" && e.Name == name {
				return true
			}
		}
		return false
	}
	for _, want := range []string{"ghost", "ghost-strict", "*"} {
		if !has(want) {
			t.Errorf("the sink lacks the stage read of %q: %v", want, edges)
		}
	}
	for _, e := range edges {
		if e.GVR.Version == "" || e.GVR.Resource == "" {
			t.Errorf("an edge without a version or resource: %+v", e)
		}
	}
}
