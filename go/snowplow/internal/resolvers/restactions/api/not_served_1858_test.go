package api

// not_served_1858_test.go — #1858 item 1a: notServedOf adds discovery's typed
// not-served verdict (cache.KindForGVR, #1564) to a stage read's NotFound ONLY
// when discovery is authoritative that the type is not served, and leaves
// every other error (a missing object of a served type, an unreadable
// discovery, a non-404) exactly as it was. A built-in type, or one discovery
// already listed, costs no request. StageFailure.Err carries the verdict to the resolve's
// caller (the seed's classifier).

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// discoveryFake answers one group/version's discovery document with status
// and body, and counts the reads.
func discoveryFake(t *testing.T, gvPath string, status int, body string) (*rest.Config, *atomic.Int64) {
	t.Helper()
	var reads atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != gvPath {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		reads.Add(1)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return &rest.Config{Host: srv.URL}, &reads
}

var gvr1858 = schema.GroupVersionResource{Group: "agents.example.io", Version: "v1alpha2", Resource: "agents"}

const notFoundStatus1858 = `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`

func readNotFound1858() error {
	return apierrors.NewNotFound(gvr1858.GroupResource(), "")
}

func TestNotServedOf_1858(t *testing.T) {
	listing := func(names ...string) string {
		out := `{"kind":"APIResourceList","groupVersion":"agents.example.io/v1alpha2","resources":[`
		for i, n := range names {
			if i > 0 {
				out += ","
			}
			out += `{"name":"` + n + `","namespaced":true,"kind":"X","verbs":["list"]}`
		}
		return out + `]}`
	}
	const gvPath = "/apis/agents.example.io/v1alpha2"
	cases := []struct {
		name          string
		status        int
		body          string
		readErr       error
		wantNotServed bool
		wantReads     int64
	}{
		{"group/version document is a 404: not served", http.StatusNotFound, notFoundStatus1858, readNotFound1858(), true, 1},
		{"document read, resource not listed: not served", http.StatusOK, listing("models"), readNotFound1858(), true, 1},
		{"document lists the resource: a missing OBJECT, unchanged", http.StatusOK, listing("agents"), readNotFound1858(), false, 1},
		{"discovery unreadable (503): unknown, unchanged", http.StatusServiceUnavailable, `{}`, readNotFound1858(), false, 1},
		{"not a NotFound: unchanged, discovery not read", http.StatusNotFound, notFoundStatus1858,
			apierrors.NewInternalError(errors.New("boom")), false, 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cache.ResetPluralsStoreForTest()
			t.Cleanup(cache.ResetPluralsStoreForTest)
			rc, reads := discoveryFake(t, gvPath, c.status, c.body)
			got := notServedOf(context.Background(), rc, gvr1858, c.readErr)
			var nse *dynamic.NotServedError
			if errors.As(got, &nse) != c.wantNotServed {
				t.Fatalf("not-served verdict on the chain = %v, want %v (err %v)", !c.wantNotServed, c.wantNotServed, got)
			}
			if c.wantNotServed && nse.GVR != gvr1858 {
				t.Fatalf("verdict names %v, want %v", nse.GVR, gvr1858)
			}
			if !c.wantNotServed && got != c.readErr {
				t.Fatalf("an error discovery does not settle must come back UNCHANGED (same value); got %#v", got)
			}
			// The read's own error is unchanged in text and status either way.
			if got.Error() != c.readErr.Error() {
				t.Fatalf("text changed: %q, want %q", got.Error(), c.readErr.Error())
			}
			if apierrors.IsNotFound(got) != apierrors.IsNotFound(c.readErr) {
				t.Fatalf("status mapping changed")
			}
			if n := reads.Load(); n != c.wantReads {
				t.Fatalf("discovery document reads = %d, want %d", n, c.wantReads)
			}
		})
	}
}

// Served answers cost no discovery request: a built-in type (a missing
// ConfigMap) is answered from KindForGVR's built-in table, and a type
// discovery already listed in this process from its cache. Mutant killed:
// asking discovery on every NotFound (reads would be 1, then 2).
func TestNotServedOf_ServedAnswersFromMemory_1858(t *testing.T) {
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	rc, reads := discoveryFake(t, "/api/v1", http.StatusOK, `{"kind":"APIResourceList","groupVersion":"v1","resources":[]}`)
	cm := schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	missing := apierrors.NewNotFound(cm.GroupResource(), "gone")
	if got := notServedOf(context.Background(), rc, cm, missing); got != missing || reads.Load() != 0 {
		t.Fatalf("a built-in type's NotFound: want it unchanged with no discovery read; got %v, %d reads", got, reads.Load())
	}

	rc, reads = discoveryFake(t, "/apis/agents.example.io/v1alpha2", http.StatusOK,
		`{"kind":"APIResourceList","groupVersion":"agents.example.io/v1alpha2","resources":[{"name":"agents","namespaced":true,"kind":"Agent","verbs":["list"]}]}`)
	for i := 0; i < 2; i++ {
		if got := notServedOf(context.Background(), rc, gvr1858, readNotFound1858()); dynamic.IsNotServed(got) {
			t.Fatalf("read %d: a listed type is served; got a not-served verdict", i+1)
		}
	}
	if n := reads.Load(); n != 1 {
		t.Fatalf("a type discovery listed once is answered from memory after: want 1 discovery read in total, got %d", n)
	}
}

// StageFailure.Err keeps the verdict on the error it rebuilds (the code, reason
// and message stay the apiserver's 404), and only when the stage's item error
// carried it.
func TestStageFailureErr_CarriesNotServed_1858(t *testing.T) {
	item := withNotServed(readNotFound1858(), &dynamic.NotServedError{GVR: gvr1858})
	sf := newStageItemFailure("agents", nil, item).failure
	err := sf.Err("ns", "ra")
	if !dynamic.IsNotServed(err) {
		t.Fatalf("StageFailure.Err must carry the not-served verdict; got %v", err)
	}
	if !apierrors.IsNotFound(err) {
		t.Fatalf("StageFailure.Err must still be the apiserver's 404; got %v", err)
	}
	plain := newStageItemFailure("agents", nil, readNotFound1858()).failure
	if dynamic.IsNotServed(plain.Err("ns", "ra")) {
		t.Fatalf("a plain 404 must not gain a not-served verdict")
	}
}
