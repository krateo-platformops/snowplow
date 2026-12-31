package cache

// spec_answer.go — #1334: a yes or no about an object's spec, kept with the object.
//
// Whether an object's result can depend on page and perPage follows from its stored
// text alone, and is asked on every request that has them, also when its answer is
// stored. So the answer is worked out once per object in memory and written on it. A
// stored object never changes: an edit puts a new one in its place, which has no answer
// yet, and a removed one takes its answer along. There is nothing to clear and no limit
// to choose.

import (
	"context"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// SpecQuestion is what is asked about an object's spec. Its answer must follow from the
// object alone.
type SpecQuestion uint8

const (
	WidgetPages SpecQuestion = iota
	RESTActionPages
	specQuestions // how many there are
)

// specAnswers holds one answer per question: 0 not asked yet, 1 no, 2 yes.
type specAnswers [specQuestions]atomic.Uint32

// specAnswer is ask of the stored text itself; yes when it can't be read.
func (b *bytesObject) specAnswer(q SpecQuestion, ask func(map[string]any) bool) bool {
	switch b.answers[q].Load() {
	case 1:
		return false
	case 2:
		return true
	}
	uns, err := b.Decode()
	yes := err != nil || uns == nil || ask(uns.Object)
	v := uint32(1)
	if yes {
		v = 2
	}
	b.answers[q].Store(v) // two callers at once work out the same answer
	return yes
}

// heldBytes is the object in memory as it is stored, nil when it isn't there or isn't
// stored as bytes.
func (rw *ResourceWatcher) heldBytes(gvr schema.GroupVersionResource, namespace, name string) *bytesObject {
	if rw == nil || rw.mode == modePassthrough {
		return nil
	}
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	gi, ok := rw.servableLocked(gvr)
	if !ok {
		return nil
	}
	key := name
	if namespace != "" {
		key = namespace + "/" + name
	}
	obj, exists, err := gi.Informer().GetIndexer().GetByKey(key)
	if err != nil || !exists {
		return nil
	}
	b, _ := obj.(*bytesObject)
	return b
}

// SpecAnswerOf is ask(obj), taken from the object in memory while obj is that one: the
// same UID and resourceVersion. A copy of another version is asked itself, and so is the
// object of a dry run, which a caller may have written with any UID and version; nothing
// of either is kept.
func (rw *ResourceWatcher) SpecAnswerOf(ctx context.Context, q SpecQuestion, gvr schema.GroupVersionResource, obj map[string]any, ask func(map[string]any) bool) bool {
	if Inert(ctx) {
		return ask(obj)
	}
	uns := unstructured.Unstructured{Object: obj}
	b := rw.heldBytes(gvr, uns.GetNamespace(), uns.GetName())
	if b == nil || b.UID == "" || b.UID != uns.GetUID() || b.ResourceVersion == "" || b.ResourceVersion != uns.GetResourceVersion() {
		return ask(obj)
	}
	return b.specAnswer(q, ask)
}

// HeldSpecAnswer is ask of the object in memory, asked once; held is false when it isn't
// there. It never asks the apiserver, and never without a watcher.
func (rw *ResourceWatcher) HeldSpecAnswer(ctx context.Context, q SpecQuestion, gvr schema.GroupVersionResource, namespace, name string, ask func(map[string]any) bool) (yes, held bool) {
	if rw == nil || rw.mode == modePassthrough {
		return false, false
	}
	if b := rw.heldBytes(gvr, namespace, name); b != nil {
		return b.specAnswer(q, ask), true
	}
	uns, ok := rw.GetObject(ctx, gvr, namespace, name)
	if !ok || uns == nil {
		return false, false
	}
	return ask(uns.Object), true
}
