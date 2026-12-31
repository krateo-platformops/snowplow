package dynamic

// counted_name_1334_test.go: a counter goes on naming a type after discovery's answer
// was dropped, and no read does (notedScopes.last).

import (
	"context"
	"errors"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
)

func TestIssue1334_TheLastReadingNamesACounter(t *testing.T) {
	installFakeCachedDiscovery(t, &namesDiscovery{})
	things := schema.GroupVersionResource{Group: "g.example", Version: "v1", Resource: "things"}
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: "u1334"}))
	mapper, err := sharedSAMapper(&rest.Config{Host: "https://discovery.example"})
	if err != nil {
		t.Fatal(err)
	}
	if got := cache.CountedType(ctx, things.String()); got != cache.UnlistedGVR {
		t.Fatalf("PRE: nothing was read yet and the type counts as %q", got)
	}
	if _, err := ScopeForGVR(mapper, things); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	InvalidateSADiscovery()
	if _, _, known := ServedName(things); known {
		t.Error("RED: a read goes by an answer that was dropped")
	}
	if got := cache.CountedType(ctx, things.GroupVersion().WithResource("thing").String()); got != things.String() {
		t.Errorf("RED: after the drop the type counts as %q, want %q", got, things)
	}
	if got := cache.CountedType(ctx, things.GroupVersion().WithResource("nothings").String()); got != cache.UnlistedGVR {
		t.Errorf("RED: an invented name counts as %q", got)
	}
}

// oneReading1334 answers a reading of discovery, or fails as a whole. Nothing else of
// the interface is called.
type oneReading1334 struct {
	discovery.CachedDiscoveryInterface

	down bool
}

func (d *oneReading1334) ServerGroupsAndResources() ([]*metav1.APIGroup, []*metav1.APIResourceList, error) {
	if d.down {
		return nil, nil, errors.New("discovery is down")
	}
	return nil, []*metav1.APIResourceList{{GroupVersion: "g.example/v1", APIResources: []metav1.APIResource{{Name: "things"}}}}, nil
}

func TestIssue1334_AFailedReadingKeepsTheLastNames(t *testing.T) {
	d := &oneReading1334{}
	n := &notedScopes{CachedDiscoveryInterface: d}
	things := schema.GroupVersionResource{Group: "g.example", Version: "v1", Resource: "things"}
	for _, down := range []bool{false, true} {
		d.down = down
		_, _, _ = n.ServerGroupsAndResources()
		if _, listed, _ := n.last.Load().servedName(things); !listed {
			t.Errorf("RED: discovery down=%v: the last reading doesn't name the type", down)
		}
		if _, _, known := n.held.Load().servedName(things); known == down {
			t.Errorf("RED: discovery down=%v: a read knows the type: %v", down, known)
		}
	}
}
