package dispatchers

// issue1892_no_request_value_stored_test.go — #1892: the body a customer's
// /call stores holds nothing of that one request, so a refresh without a
// change stores the same bytes.
//
// Through the REAL widgetsHandler.ServeHTTP, the REAL L1 and the refresher's
// own re-resolve (the #1319 harness), with the trace id use.TraceId puts on
// every request.

import (
	"bytes"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
)

func TestIssue1892_ARefreshWithoutAChangeStoresTheSameBytes(t *testing.T) {
	const traceID = "trace1892"
	e := w1319Setup(t, "/api/v1/namespaces/pub/configmaps/p")
	ctx := xcontext.BuildContext(e.ctx(), xcontext.WithTraceId(traceID))

	cold, _ := e.call(t, ctx)
	w1319Served(t, "cold", cold, "cold")
	stored, ok := e.cell(t, ctx)
	if !ok {
		t.Fatal("SETUP: the cold /call must store the widget")
	}
	before := bytes.Clone(stored.RawJSON)
	if !bytes.Contains(before, []byte("PUBDATA-681")) {
		t.Fatalf("SETUP: the stored body must carry the RESTAction's data: %s", s425Trunc(before))
	}
	if bytes.Contains(before, []byte(traceID)) {
		t.Errorf("#1892 RED: the stored body carries the trace id of the request that built it: %s", s425Trunc(before))
	}
	if !bytes.Equal(cold.Body.Bytes(), before) {
		t.Errorf("the cold answer and the stored body differ\nanswer: %s\nstored: %s", s425Trunc(cold.Body.Bytes()), s425Trunc(before))
	}
	digest := stored.ContentDigest()

	e.refresh(t, ctx)
	after, _ := e.cell(t, ctx)
	if !bytes.Equal(after.RawJSON, before) || after.ContentDigest() != digest {
		t.Errorf("#1892 RED: a refresh without a change stored other bytes\nbefore: %s\nafter:  %s", s425Trunc(before), s425Trunc(after.RawJSON))
	}
}
