// watch_signs_order_test.go: the end of a silence never overtakes a change that is in the
// store and that nobody has been told of yet.
package cache

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// askedObj is a store object that tells when it is asked for its version.
type askedObj struct {
	*unstructured.Unstructured
	asked *atomic.Pointer[func(rv string)]
}

func (o *askedObj) GetResourceVersion() string {
	rv := o.Unstructured.GetResourceVersion()
	if f := o.asked.Load(); f != nil {
		(*f)(rv)
	}
	return rv
}

// client-go writes a change to the store, which moves the store's position, and tells the
// listeners after that. On a type that seldom changes the next periodic sign carries the
// position of that very change. So between the two the store has reached the sign's
// position, and the change's marks are not set.
//
// The change is held there: the informer asks an updated object for its version just before
// it tells the listeners (sharedIndexInformer.OnUpdate), when the store already has it.
func TestWatchSigns_4d_AChangeInTheStoreAndNotYetTold(t *testing.T) {
	var asked atomic.Pointer[func(rv string)]
	gvr := swapGVR(t)
	typedResourceOverrides[gvr] = func(u *unstructured.Unstructured) (any, int, int, string, float64) {
		return &askedObj{Unstructured: u, asked: &asked}, 0, 0, "askedObj", 0
	}
	t.Cleanup(func() { delete(typedResourceOverrides, gvr) }) // after the watcher has stopped
	f := newSignFix(t)
	f.goQuiet()

	held, release := make(chan struct{}), make(chan struct{})
	var once, first sync.Once
	let := func() { once.Do(func() { close(release) }) }
	t.Cleanup(let)
	position := f.live().gi.Informer().GetIndexer().LastStoreSyncResourceVersion
	hold := func(rv string) {
		if rv == "5001" && position() == "5001" {
			first.Do(func() { close(held) })
			<-release
		}
	}
	asked.Store(&hold)

	before := DepGenEpochNow()
	f.change("5001", "two")
	select {
	case <-held:
	case <-time.After(30 * time.Second):
		t.Fatal("setup: the change was never held between the store and the listeners")
	}
	f.sign("5001")
	f.stays("the store has reached the sign's position, and nobody has been told of the change")
	if Deps().keyDepsMovedSince(signOwnKey, before) {
		t.Fatal("setup: the marks of the change are set while it is held")
	}
	let()
	f.ends("the change to be told")
	if !Deps().keyDepsMovedSince(signOwnKey, before) {
		t.Fatal("it ended before the marks of the change were set")
	}
}
