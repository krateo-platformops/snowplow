// unserved_group_answer_fortest.go — #1817 test seam: the number of resources
// held as "not served" answers. It lives outside _test.go so the
// cross-package arms (dispatchers) can read it. Production code MUST NOT call
// it; it only observes.

package cache

// UnservedAnswersRegisteredForTest returns how many resources the registry
// holds as answered "not served". Tests only.
func UnservedAnswersRegisteredForTest() int {
	servedGroupsMu.Lock()
	defer servedGroupsMu.Unlock()
	n := 0
	for _, byGVR := range unservedAnswered {
		n += len(byGVR)
	}
	return n
}
