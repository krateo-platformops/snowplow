// unserved_group_answer_fortest.go — #1817 test seams: the number of resources
// held as "not served" answers, and a CRD ADD delivered synchronously. It lives outside _test.go so the
// cross-package arms (dispatchers) can read it. Production code MUST NOT call
// it; it only observes.

package cache

import (
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// UnservedAnswersRegisteredForTest returns how many resources the registry
// holds as answered "not served". Tests only.
func UnservedAnswersRegisteredForTest() int {
	unservedMu.Lock()
	defer unservedMu.Unlock()
	return len(unservedAnswered)
}

// DeliverCRDAddForTest applies a CRD ADD on the caller's goroutine, as the
// CRD-lifecycle worker does, and returns a func that forgets the CRD's
// served-version record (the bridge's DELETE does). Tests only.
func DeliverCRDAddForTest(u *unstructured.Unstructured) (forget func()) {
	triggerCRDDiscovery(u, crdLifecycleAdd)
	return func() { crdDiscoverySingleton().forgetServedVersions(u) }
}

// DeliverCRDUpdateForTest applies a CRD UPDATE on the caller's goroutine, as
// the CRD-lifecycle worker does. Tests only.
func DeliverCRDUpdateForTest(u *unstructured.Unstructured) {
	triggerCRDDiscovery(u, crdLifecycleUpdate)
}

// WaitServedGroupsReadsForTest waits until every discovery read started has
// finished and delivered its dirty-marks: the observation starts its read and
// does not wait for it. Tests only.
func WaitServedGroupsReadsForTest() { waitServedGroupsReadsDone() }

// waitServedGroupsReadsDone waits for the last read started, and for any read
// it started after it (a rerun), to deliver its marks, then for every mark
// started on a goroutine of its own (a late note's, a CRD event's) to finish.
func waitServedGroupsReadsDone() {
	defer waitUnservedMarksDone()
	for {
		servedReadMu.Lock()
		r := servedLastRead
		servedReadMu.Unlock()
		if r == nil {
			return
		}
		<-r.finished
		servedReadMu.Lock()
		done := servedLastRead == r && servedReadInFlight == nil
		servedReadMu.Unlock()
		if done {
			return
		}
	}
}

// waitUnservedMarksDone waits for every mark started on a goroutine of its own
// (goMark: a late note's, a CRD event's) to finish. A mark only walks the
// dependency tracker and enqueues, so this never waits on discovery.
// ResetDepsForTest calls it before it replaces the tracker those marks read.
// Tests only: production never waits for a mark.
func waitUnservedMarksDone() {
	for unservedMarksInFlight.Load() != 0 {
		time.Sleep(time.Millisecond)
	}
}
