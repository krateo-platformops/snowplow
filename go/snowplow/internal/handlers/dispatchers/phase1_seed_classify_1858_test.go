package dispatchers

// phase1_seed_classify_1858_test.go — #1858 item 1a: classifySeedErr's
// not-served class is decided by TYPE only. Both sides: the typed family is a
// permanent answer; a plain 404 (a missing object, which may appear later) and
// a ctx cut stay operational.

import (
	"context"
	"fmt"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/statusdetails"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestClassifySeedErr_NotServed_1858(t *testing.T) {
	gvr := schema.GroupVersionResource{Group: "agents.example.io", Version: "v1alpha2", Resource: "agents"}
	notFound := apierrors.NewNotFound(gvr.GroupResource(), "")
	cases := []struct {
		name string
		err  error
		want seedFailClass
	}{
		{"objects.Get's TypeNotInstalledError (#1429), wrapped",
			fmt.Errorf("resolve widget ns/w: %w", &statusdetails.TypeNotInstalledError{GVR: gvr, Message: "m"}), seedFailNotServed},
		{"discovery's NotServedError beside the apiserver 404 (a RESTAction stage)",
			fmt.Errorf("resolve RESTAction ns/ra: %w", fmt.Errorf("%w %w", notFound, &dynamic.NotServedError{GVR: gvr})), seedFailNotServed},
		{"discovery's KindNotServedError (#1564)",
			fmt.Errorf("kind: %w", &cache.KindNotServedError{GVR: gvr}), seedFailNotServed},
		{"a plain 404 (a missing OBJECT): operational, retried",
			fmt.Errorf("resolve RESTAction ns/ra: %w", notFound), seedFailOperational},
		{"an upstream 424 status (not snowplow's typed decision): operational",
			fmt.Errorf("x: %w", apierrors.NewGenericServerResponse(424, "get", gvr.GroupResource(), "", "", 0, false)), seedFailOperational},
		{"a ctx cut wrapping a not-served verdict: operational (the cut decided nothing)",
			fmt.Errorf("%w %w", context.DeadlineExceeded, &dynamic.NotServedError{GVR: gvr}), seedFailOperational},
	}
	for _, c := range cases {
		if got := classifySeedErr(context.Background(), c.err); got != c.want {
			t.Errorf("%s: classifySeedErr = %d, want %d", c.name, got, c.want)
		}
	}
}
