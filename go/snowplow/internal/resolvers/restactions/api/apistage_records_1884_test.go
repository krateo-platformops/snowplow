package api

// apistage_records_1884_test.go — #1884: a content entry's record is made after the entry
// was read or stored, when another write may have evicted it. Only RecordOfStored
// releases such a record again, so apistage.go uses nothing else for a content key.

import (
	"os"
	"regexp"
	"testing"
)

func TestApistage1884_ContentRecordsAreMadeForStoredEntries(t *testing.T) {
	src, err := os.ReadFile("apistage.go")
	if err != nil {
		t.Fatal(err)
	}
	if bad := regexp.MustCompile(`\.Record(List\w*)?\(ctx, contentKey`).FindAll(src, -1); len(bad) != 0 {
		t.Errorf("RED: %q in apistage.go: nothing takes the record away if the entry has been evicted", bad)
	}
	if n := len(regexp.MustCompile(`\.RecordOfStored\(ctx, contentKey, gvr, ns, name\)`).FindAll(src, -1)); n != 4 {
		t.Errorf("RED: %d records of a content entry, want 4: a list hit, an object hit, a joined fill, an own fill", n)
	}
}
