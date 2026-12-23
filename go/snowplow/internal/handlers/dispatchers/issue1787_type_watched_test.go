package dispatchers

// issue1787_type_watched_test.go — #1787: a stored answer that read a type before
// snowplow watched it is corrected once it does. The harness is #677's: the REAL
// refresher pool -> resolveAndPopulateL1 -> restactions.Resolve against an httptest
// apiserver, real informers, real RBAC snapshot. The new type is configmaps; its first
// LIST is held until the arm releases it. The object the arm waits for is in that LIST,
// so it raises no event of its own. Both arms are RED ON MAIN.
//
//	A  the read got a 404 (the object did not exist yet): the refresh is declined
//	   and the page keeps its old answer, retries spent. The object is created
//	   before the first LIST. The page shows it, and its open tab is told.
//	B  the read got an object, which was stored and is served (#1844 PR 2 changes
//	   that part). The object changed before the first LIST. The page shows the
//	   change, and its open tab is told.
//
// What the event costs is counted in issue1787_type_watched_count_test.go. This file uses
// only what main has too: it is also run there, to see it fail.

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

const t1787New = "IN-THE-FIRST-LIST-1787"

// t1787Setup builds a page whose only stage reads team-a/<name>. The cluster the
// informer will list already holds the object with the text t1787New; the apiserver the
// refresh dials answers 404 (missing) or an older object.
func t1787Setup(t *testing.T, name string, missing bool) (e *i677Env, frames <-chan string, release func()) {
	t.Helper()
	e = i677SetupCM(t, i677RAObject(i677Stage("obj", "/api/v1/namespaces/team-a/configmaps/"+name)), false)
	e.missing[name] = missing
	if _, err := e.dyn.Resource(i677CMGVR).Namespace("team-a").Create(context.Background(), n1080CM("team-a", name, t1787New), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	gate := make(chan struct{})
	var once sync.Once
	release = func() { once.Do(func() { close(gate) }) }
	t.Cleanup(release)
	e.dyn.(*dynamicfake.FakeDynamicClient).PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, k8sruntime.Object, error) {
		<-gate
		return false, nil, nil
	})
	frames, unsub := cache.SubscribeRefresh(map[string]struct{}{e.key: {}})
	t.Cleanup(unsub)
	return e, frames, release
}

func t1787WantCorrected(t *testing.T, e *i677Env, frames <-chan string) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !strings.Contains(e.body(t), t1787New); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("RED #1787: snowplow has watched the type for 20 s and the page still shows what it read before: %s", s425Trunc([]byte(e.body(t))))
		}
	}
	select {
	case k := <-frames:
		if k != e.key {
			t.Fatalf("a frame for another page: %q", k)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RED #1787: the page was corrected and its open tab was not told")
	}
}

func TestIssue1787_A_TheObjectWasCreatedBeforeTheFirstList(t *testing.T) {
	e, frames, release := t1787Setup(t, "late1787", true)
	e.cycle(t)
	i1126WaitFor(t, 20*time.Second, "the refresh to give up", func() bool {
		_, _, stale := cache.KnownStale(e.key)
		return stale
	})
	if b := e.body(t); b != `{"prior":true}` || cache.Global().IsServable(i677CMGVR) {
		t.Fatalf("PRECONDITION: the type is not watched yet and the page keeps its old answer: %s", b)
	}
	release()
	t1787WantCorrected(t, e, frames)
}

func TestIssue1787_B_TheObjectChangedBeforeTheFirstList(t *testing.T) {
	e, frames, release := t1787Setup(t, "other", false)
	e.cycle(t)
	i1126WaitFor(t, 20*time.Second, "the apiserver's answer to be stored", func() bool { return strings.Contains(e.body(t), `"k":"v"`) })
	if cache.Global().IsServable(i677CMGVR) {
		t.Fatal("PRECONDITION: the type is not watched yet")
	}
	select { // the frame of that first store
	case <-frames:
	case <-time.After(15 * time.Second):
		t.Fatal("PRECONDITION: the first store tells the tab")
	}
	release()
	t1787WantCorrected(t, e, frames)
}
