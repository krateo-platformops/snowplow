package middleware_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
)

func siuSettle(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("RED: timed out waiting for %s", what)
		}
	}
}

func siuIdle() bool {
	running, pending := cache.SecretsRebuildStateForTest()
	return !running && !pending
}

// siuLateStart prepares a start that does not wait long for its first list.
func siuLateStart(t *testing.T) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	t.Setenv("TEST_MODE", "true")
	reset := func() {
		cache.ResetSecretsInformerForTest()
		siuSettle(t, "the rebuild to end", siuIdle)
		cache.ResetSecretsSnapshotForTest()
	}
	reset()
	t.Cleanup(reset)
	t.Cleanup(cache.SetSecretsInitialSyncWaitForTest(200 * time.Millisecond))
}

// The informer has its whole first list, and the copy in memory was made before
// that. The end of the sign-in behind a delegated token is written on the person's
// session Secret, which is not in the copy: /call asks the apiserver for it.
func TestSignInUnknown_ADelegatedTokenIsNotJudgedByAPartialCopy(t *testing.T) {
	end := s1934End()
	act := &jwtutil.Actor{Sub: d1560Actor, Principal: "agent"}
	session := s1934Ended(su994Secret(credsecret.SessionNames(su994User)[0], su994Session), endpoints.FormatValidAfter(end))
	again := d1560Secret(t, d1560Actor, d1560Delegated, []string{su994Group}, time.Time{}, time.Time{})
	old, fresh := s1934Token(t, end.Add(-time.Minute), act, su994Group), s1934Token(t, end.Add(time.Minute), act, su994Group)

	siuLateStart(t)
	// The first list is late, so the start publishes an empty copy. Then the list
	// arrives, and no copy is made of it until copied is closed.
	arrives, copied := make(chan struct{}), make(chan struct{})
	arrive, makeCopies := sync.OnceFunc(func() { close(arrives) }), sync.OnceFunc(func() { close(copied) })
	cli := fake.NewSimpleClientset(session.DeepCopy(), again.DeepCopy())
	cli.PrependReactor("list", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-arrives
		return false, nil, nil
	})
	t.Cleanup(cache.SetSecretsClientForTest(cli))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		arrive()
		makeCopies()
		siuSettle(t, "the rebuild to end", siuIdle)
		cache.SetSecretsRebuildHookForTest(nil)
	})
	if err := cache.StartSecretsInformer(ctx, nil, su994SecretsNS); err != nil {
		t.Fatal(err)
	}
	cache.SetSecretsRebuildHookForTest(func() { <-copied })
	arrive()
	siuSettle(t, "the informer to have its list", cache.SecretsInformerSyncedForTest)

	for name, part := range map[string]map[string]*corev1.Secret{
		"the copy is empty":                     {},
		"the copy holds the token's own Secret": {again.Name: again},
	} {
		cache.PublishPartialSecretsSnapshotForTest(part)
		asked := su994APIServer(t, session, again)
		if res := su994Serve(t, old); res.reached || !s1934IsRefusal(res.code, res.body) {
			t.Errorf("RED: %s: a token of the ended sign-in: code=%d reached=%v, want 401 SessionEnded", name, res.code, res.reached)
		}
		if got := asked(); !slices.Contains(got, session.Name) {
			t.Errorf("RED: %s: nobody asked the apiserver for the person's session Secret (%d reads)", name, len(got))
		}
		if res := su994Serve(t, fresh); !res.reached || res.ep.ServerURL != d1560Delegated {
			t.Errorf("CONTROL: %s: a token of the new sign-in: code=%d, want it served", name, res.code)
		}
	}

	// The copy of the whole list decides from memory.
	makeCopies()
	siuSettle(t, "the whole list to be copied", cache.SecretsCacheServable)
	asked := su994APIServer(t)
	if res := su994Serve(t, old); res.reached || !s1934IsRefusal(res.code, res.body) {
		t.Errorf("RED: from memory: a token of the ended sign-in: code=%d reached=%v, want 401 SessionEnded", res.code, res.reached)
	}
	if n := len(asked()); n != 0 {
		t.Errorf("RED: from memory: %d reads of the apiserver, want none", n)
	}
}

// The first list fails and a later one succeeds. From then on /call finds an
// ordinary session's credential in memory, as after any other start: it does not
// ask the apiserver for the rest of the pod's life.
func TestSignInUnknown_AfterAFailedFirstListCallAnswersFromMemory(t *testing.T) {
	siuLateStart(t)
	session := su994Secret(credsecret.SessionNames(su994User)[0], su994Session)
	tok := su994Token(t, su994Group)
	var healed atomic.Bool
	cli := fake.NewSimpleClientset(session.DeepCopy())
	cli.PrependReactor("list", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if healed.Load() { // a real list has a resourceVersion; the fake clientset's has none
			return true, &corev1.SecretList{ListMeta: metav1.ListMeta{ResourceVersion: "7"}, Items: []corev1.Secret{*session.DeepCopy()}}, nil
		}
		return true, nil, apierrors.NewInternalError(errors.New("synthetic"))
	})
	t.Cleanup(cache.SetSecretsClientForTest(cli))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := cache.StartSecretsInformer(ctx, nil, su994SecretsNS); err != nil {
		t.Fatal(err)
	}
	asked := su994APIServer(t, session)
	if res := su994Serve(t, tok); !res.reached || !slices.Contains(asked(), session.Name) {
		t.Errorf("CONTROL: before the list: code=%d, want it served from the apiserver", res.code)
	}

	healed.Store(true)
	siuSettle(t, "/call to answer from memory", func() bool {
		before := len(asked())
		if res := su994Serve(t, tok); !res.reached {
			t.Fatalf("RED: until then: code=%d, want it served from the apiserver", res.code)
		}
		return len(asked()) == before
	})
	asked = su994APIServer(t, session)
	for range 3 {
		if res := su994Serve(t, tok); !res.reached || res.ep.ServerURL != su994Session {
			t.Errorf("RED: after the list: code=%d, want it served its own credential", res.code)
		}
	}
	if n := len(asked()); n != 0 {
		t.Errorf("RED: after the list: %d reads of the apiserver for 3 requests, want none", n)
	}
}
