package cache

// issue1882_install_answer_test.go — #1882: the verdict "this write changed what the CRD
// says" on its way from the informer's handler to the marks. What a page sees of it is in
// handlers/dispatchers/issue1882_not_installed_answer_test.go.

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var answer1882Type = schema.GroupVersionResource{Group: "kagent.dev", Version: "v1alpha2", Resource: "agents"}

func answer1882CRD(label string, accepted bool) *unstructured.Unstructured {
	status := "False"
	if accepted {
		status = "True"
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "agents.kagent.dev", "labels": map[string]any{"l": label}},
		"spec": map[string]any{"group": "kagent.dev", "names": map[string]any{"plural": "agents"},
			"versions": []any{map[string]any{"name": "v1alpha2", "served": true}}},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "NamesAccepted", "status": status}}}}}
}

func answer1882Reset(t *testing.T) (d *DepTracker, crd string) {
	t.Helper()
	resetDepWatchForTest()
	ResetDepsForTest()
	t.Cleanup(func() { resetDepWatchForTest(); ResetDepsForTest() })
	crd, _ = installNames(answer1882Type)
	return Deps(), crd
}

// A resolve that read the old answer and is stored after the change is refreshed: the
// change moves the answer's coordinate. A write that changes no answer doesn't.
func TestIssue1882_K5_AResolveUnderWay(t *testing.T) {
	d, crd := answer1882Reset(t)
	d.RecordInstall(context.Background(), "page", answer1882Type)
	began := DepGenEpochNow()
	d.onObjectEventMasked(crdGVR, "", crd, objExists, nil, 0)
	if d.depMovedSince(installAnswerDep(crdGVR, crd), began) {
		t.Error("RED #1882: a write that changed no answer moved the answer")
	}
	d.onObjectEventMasked(crdGVR, "", crd, objExists, nil, typeAnswerMoved)
	if !d.depMovedSince(installAnswerDep(crdGVR, crd), began) {
		t.Error("RED #1882: the answer changed, and a page computed from the old one does not learn it")
	}
}

// Whoever has not recorded a dependency yet may have read the old state: every write is a
// change until somebody has. Then the states decide.
func TestIssue1882_K6_NobodyDependsOnItYet(t *testing.T) {
	d, crd := answer1882Reset(t)
	a, b := answer1882CRD("a", true), answer1882CRD("b", true)
	if installAnswerMoved(crdGVR, crd, a, b)&typeAnswerMoved == 0 {
		t.Error("RED #1882: nobody depends on the CRD yet, and a page may be on its way with the old answer")
	}
	d.RecordInstall(context.Background(), "page", answer1882Type)
	for _, tc := range []struct {
		what          string
		before, after any
		want          bool
	}{
		{"a label", a, b, false},
		{"the names are accepted", answer1882CRD("a", false), b, true},
		{"a new CRD, accepted", nil, b, true},
		{"a new CRD, not accepted", nil, answer1882CRD("a", false), false},
		{"a delete", a, nil, true},
		{"a delete that brought no object", nil, nil, true},
		{"a state nobody can read", a, "?", true},
		{"a state nobody could read", "?", a, true},
	} {
		if got := installAnswerMoved(crdGVR, crd, tc.before, tc.after)&typeAnswerMoved != 0; got != tc.want {
			t.Errorf("RED #1882: %s: changed %v, want %v", tc.what, got, tc.want)
		}
	}
	if installAnswerMoved(answer1882Type, "one", nil, nil) != 0 {
		t.Error("another type has no such answer")
	}
	if _, kept := installFacts.Load(installFactKey{crdGVR, crd}); !kept {
		t.Error("SETUP: the last state is kept beside the object")
	}
	installAnswerMoved(crdGVR, crd, b, nil)
	if _, kept := installFacts.Load(installFactKey{crdGVR, crd}); kept {
		t.Error("the fact of a deleted CRD is kept, and the CRD with it")
	}
}

// The event waits because the informer cannot be asked: the verdict waits with it, also
// when a write that changed nothing joins it.
func TestIssue1882_K7_TheVerdictStaysWithTheEvent(t *testing.T) {
	_, crd := answer1882Reset(t)
	w := &depWatch{}
	w.queue.Store(newDepQueue()) // and no worker: the arm takes its turns
	t.Cleanup(w.stopWorker)
	w.startOnce.Do(func() {})
	k := depEventKey{gvr: crdGVR, name: crd}
	w.submitDepEventMask(nil, k, dmSourceWatch, nil, typeAnswerMoved)
	w.submitDepEventMask(nil, k, dmSourceWatch, nil, 0)
	w.handleDepEvent(k) // no informer: tried again later
	if n := w.counters.probeUnknown.Load(); n != 1 || w.counters.probeUnknownDegraded.Load() != 0 {
		t.Fatalf("SETUP: the event must be put off once: %d", n)
	}
	if w.takeInstallMoved(k) != typeAnswerMoved {
		t.Error("RED #1882: the event is tried again, and that it changed the answer is forgotten")
	}
	if w.takeInstallMoved(k) != 0 {
		t.Error("the verdict of one event counts for the next one too")
	}
}
