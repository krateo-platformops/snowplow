package metrics

// secrets_watch_broken_otlp_1959_test.go — #1959: whether the in-memory
// credential lookup is off after a watch error is on OTLP, as one more state of
// snowplow_informer_servable, through the real registration and informer.

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestIssue1959_SecretsWatchBrokenReachesOTLP(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	reset := func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() }
	reset()
	t.Cleanup(reset)
	state := func() int64 {
		t.Helper()
		for _, p := range pointsFor(flatten(collectViaRealCallback(t, "deadbeef")), "snowplow_informer_servable") {
			if p.attrs["state"] == "secrets_watch_broken" {
				return p.value
			}
		}
		t.Fatal("no series with state=secrets_watch_broken")
		return -1
	}
	if got := state(); got != 0 {
		t.Fatalf("no Secrets informer: %d, want 0", got)
	}

	var refuse atomic.Bool
	refuse.Store(true)
	cli := fake.NewSimpleClientset()
	cli.PrependReactor("list", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if refuse.Load() {
			return true, nil, errors.New("synthetic: the LIST fails")
		}
		return true, &corev1.SecretList{ListMeta: metav1.ListMeta{ResourceVersion: "7"}}, nil
	})
	t.Cleanup(cache.SetSecretsClientForTest(cli))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	started := make(chan error, 1)
	go func() { started <- cache.StartSecretsInformer(ctx, nil, "krateo-system") }()

	deadline := time.Now().Add(20 * time.Second)
	for state() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("the LIST fails, but secrets_watch_broken stays 0")
		}
		time.Sleep(50 * time.Millisecond)
	}
	refuse.Store(false)
	if err := <-started; err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(20 * time.Second)
	for state() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the LIST works again, but secrets_watch_broken stays 1")
		}
		time.Sleep(50 * time.Millisecond)
	}
}
