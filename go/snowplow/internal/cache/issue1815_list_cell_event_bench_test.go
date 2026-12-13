// issue1815_list_cell_event_bench_test.go — #1815 S2: what one informer event
// costs in noteListCellsPending when its GVR has 1,000 namespace list cells
// (plus the cluster-wide one). Option B serves an iterated stage from one
// incremental cell per namespace, so a GVR can hold that many; every event of
// the GVR visits each of them.
//
//	go test -tags unit -run '^$' -bench Issue1815_NoteListCellsPending -benchmem ./internal/cache/
package cache

import (
	"fmt"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func BenchmarkIssue1815_NoteListCellsPending_1000NamespaceCells(b *testing.B) {
	ResetListCellsForTest()
	b.Cleanup(ResetListCellsForTest)
	gvr := schema.GroupVersionResource{Group: "bench1815.io", Version: "v1", Resource: "things"}
	for i := 0; i < 1000; i++ {
		watchListCell(&ListCell{gvr: gvr, namespace: fmt.Sprintf("ns-%04d", i), pending: map[listObjKey]struct{}{}})
	}
	watchListCell(&ListCell{gvr: gvr, pending: map[listObjKey]struct{}{}}) // the cluster-wide cell
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		noteListCellsPending(gvr, "ns-0500", "obj")
	}
}
