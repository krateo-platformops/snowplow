// unserved_group_answer_fortest.go — #1817 test seams: the number of resources
// held as "not served" answers, and a CRD ADD delivered synchronously. It lives outside _test.go so the
// cross-package arms (dispatchers) can read it. Production code MUST NOT call
// it; it only observes.

package cache

import "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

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
