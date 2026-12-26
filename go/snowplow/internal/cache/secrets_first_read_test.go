package cache

// secrets_first_read_test.go — when the Secrets count as read
// (SecretsSnapshot.Synced): with the first copy made from the whole list, not
// before, and then for good. What the routes answer meanwhile is in
// main_sign_in_unknown_test.go.

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/env"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	clientcache "k8s.io/client-go/tools/cache"
)

// The list completes while a rebuild walks the store: that copy does not count as
// the whole list, and the cache does not vouch for it.
func TestSecretsFirstRead_ACopyTakenWhileTheListArrivesDoesNotCount(t *testing.T) {
	var listed atomic.Bool
	setup687(t, func() {})
	idx := clientcache.NewIndexer(clientcache.MetaNamespaceKeyFunc, clientcache.Indexers{})
	secretsInformerHandlePtr.Store(&secretsInformerHandle{
		indexer:   &watchedIndexer687{idx, func() { listed.Store(true) }},
		hasSynced: listed.Load,
	})
	secretsInformerStarted.Store(true)

	publishSecretsSnapshotUnderSlot()
	if !listed.Load() {
		t.Fatal("PRE: the list completed during the walk")
	}
	s := SecretsSnapshotLoad()
	if s == nil {
		t.Fatal("PRE: the copy is published")
	}
	if s.Synced {
		t.Error("RED: a copy whose walk began before the list was complete counts as the whole list")
	}
	if SecretsCacheServable() {
		t.Error("RED: the cache vouches for a copy that is not the whole list")
	}

	publishSecretsSnapshotUnderSlot()
	if s := SecretsSnapshotLoad(); !s.Synced || !SecretsCacheServable() {
		t.Error("RED: the next copy is the whole list, and does not count")
	}
	// A watch that breaks later takes the credentials away, not the read.
	secretsWatchErrorHandler(func() string { return "" })(nil, errors.New("synthetic watch error"))
	publishSecretsSnapshotUnderSlot()
	if s := SecretsSnapshotLoad(); !s.Synced {
		t.Error("RED: a broken watch made the Secrets unread")
	}
	if SecretsCacheServable() {
		t.Error("CONTROL: the cache still vouches for credentials after its watch broke")
	}
}

// A namespace without a Secret sends no event, so the end of a late list must be
// noticed by itself; a list in time counts when the start returns.
func TestSecretsFirstRead_ANamespaceWithoutASecret(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(map[bool]string{false: "in time", true: "late"}[late], func(t *testing.T) {
			setup687(t, func() {})
			resetSecretsForTest(t)
			cli := fake.NewSimpleClientset()
			arrives := make(chan struct{})
			if late {
				t.Cleanup(SetSecretsInitialSyncWaitForTest(200 * time.Millisecond))
				cli.PrependReactor("list", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
					<-arrives
					return false, nil, nil
				})
			} else {
				close(arrives)
			}
			t.Cleanup(SetSecretsClientForTest(cli))
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			if err := StartSecretsInformer(ctx, nil, "ns"); err != nil {
				t.Fatal(err)
			}
			s := SecretsSnapshotLoad()
			if s == nil {
				t.Fatal("PRE: the start publishes a copy")
			}
			if s.Synced == late {
				t.Errorf("RED: after the start Synced is %v", s.Synced)
			}
			if !late {
				return
			}
			close(arrives)
			for deadline := time.Now().Add(20 * time.Second); !SecretsSnapshotLoad().Synced; time.Sleep(5 * time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("RED: the late list never counts: no event asks for a new copy")
				}
			}
		})
	}
}

// The first list is complete, the watch after it fails, and every later list
// answers at the position of that error: nothing says that it is a new one, so
// the cache must not vouch for credentials (#1959). The Secrets were read all the
// same.
func TestSecretsFirstRead_AWatchThatFailsAfterTheListIsBroken(t *testing.T) {
	setup687(t, func() {})
	resetSecretsForTest(t)
	cli := fake.NewSimpleClientset()
	// A real list has a resourceVersion; the fake clientset's has none.
	cli.PrependReactor("list", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &corev1.SecretList{ListMeta: metav1.ListMeta{ResourceVersion: "7"}, Items: []corev1.Secret{*mkSecret("ns", "s", nil)}}, nil
	})
	var watches atomic.Int32
	cli.PrependWatchReactor("secrets", func(k8stesting.Action) (bool, watch.Interface, error) {
		watches.Add(1)
		return true, nil, apierrors.NewForbidden(corev1.Resource("secrets"), "", errors.New("synthetic"))
	})
	t.Cleanup(SetSecretsClientForTest(cli))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := StartSecretsInformer(ctx, nil, "ns"); err != nil {
		t.Fatal(err)
	}
	// The second watch is asked for after a second complete list.
	for deadline := time.Now().Add(30 * time.Second); watches.Load() < 2; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("PRE: the list is not read again")
		}
	}
	for until := time.Now().Add(200 * time.Millisecond); time.Now().Before(until); time.Sleep(5 * time.Millisecond) {
		publishSecretsSnapshotUnderSlot() // as any Secrets event would
		if s := SecretsSnapshotLoad(); s == nil || !s.Synced {
			t.Fatal("RED: a broken watch made the Secrets unread")
		}
		if SecretsCacheServable() {
			t.Fatal("RED: the cache vouches for credentials although its watch does not work")
		}
	}
}

// The client cannot be built: the namespace is known all the same, and the boot
// check names the right reason.
func TestSecretsFirstRead_TheNamespaceIsKnownWhenTheClientCannotBeBuilt(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	resetSecretsForTest(t)
	t.Cleanup(func() { resetSecretsForTest(t) })
	prev := env.TestMode()
	env.SetTestMode(false)
	t.Cleanup(func() { env.SetTestMode(prev) })

	if err := StartSecretsInformer(context.Background(), nil, "ns"); err == nil {
		t.Fatal("PRE: without a rest config there is no client")
	}
	if got := SecretsCacheNamespace(); got != "ns" {
		t.Errorf("RED: the namespace to read is %q, want ns", got)
	}
	if SecretsSnapshotLoad() != nil {
		t.Error("CONTROL: nothing was read")
	}
	before := SecretsAssertionViolationsTotal()
	AssertSecretsInformerWired()
	if n := SecretsAssertionViolationsTotal() - before; n != 1 {
		t.Errorf("the boot check counted %d violations, want 1", n)
	}
}

// Nothing is to be read with the cache off, or without a namespace.
func TestSecretsFirstRead_NothingToRead(t *testing.T) {
	resetSecretsForTest(t)
	t.Cleanup(func() { resetSecretsForTest(t) })
	t.Setenv("CACHE_ENABLED", "false")
	SetSecretsNamespace("ns")
	if got := SecretsCacheNamespace(); got != "" {
		t.Errorf("RED: cache off, and the namespace to read is %q", got)
	}
	t.Setenv("CACHE_ENABLED", "true")
	SetSecretsNamespace("")
	if got := SecretsCacheNamespace(); got != "" {
		t.Errorf("RED: no namespace, and the namespace to read is %q", got)
	}
}
