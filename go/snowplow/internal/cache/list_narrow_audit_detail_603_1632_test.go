package cache

import (
	"sync"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// #1632: a CRD update makes the CRD's registry entries exactly the versions
// the new object serves.

type crdVer1632 struct {
	name   string
	served *bool
}

func crd1632(group, plural string, vers ...crdVer1632) map[string]interface{} {
	oa := map[string]interface{}{"type": "object", "properties": map[string]interface{}{
		"spec": map[string]interface{}{"type": "object"}}}
	vs := []interface{}{}
	for _, v := range vers {
		m := map[string]interface{}{"name": v.name,
			"schema": map[string]interface{}{"openAPIV3Schema": oa}}
		if v.served != nil {
			m["served"] = *v.served
		}
		vs = append(vs, m)
	}
	return map[string]interface{}{"spec": map[string]interface{}{
		"group": group, "names": map[string]interface{}{"plural": plural}, "versions": vs}}
}

func registered1632(gvr schema.GroupVersionResource) bool {
	_, ok := crdPathSchemas.Load(gvr)
	return ok
}

func TestCRDRegistry1632(t *testing.T) {
	const g, p = "reg1632.example", "things"
	gv := func(v string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: g, Version: v, Resource: p}
	}
	yes, no := true, false
	t.Cleanup(func() { forgetCRDPathSchemas(crd1632(g, p)) })

	t.Run("update dropping a version removes it, the other stays", func(t *testing.T) {
		registerCRDPathSchemas(crd1632(g, p, crdVer1632{name: "v1alpha1"}, crdVer1632{name: "v1"}))
		if !registered1632(gv("v1alpha1")) || !registered1632(gv("v1")) {
			t.Fatal("add must register both versions")
		}
		registerCRDPathSchemas(crd1632(g, p, crdVer1632{name: "v1"}))
		if registered1632(gv("v1alpha1")) {
			t.Fatal("1632 RED: the dropped version stays registered")
		}
		if !registered1632(gv("v1")) {
			t.Fatal("the kept version must stay registered")
		}
	})
	t.Run("update un-serving a version removes it", func(t *testing.T) {
		registerCRDPathSchemas(crd1632(g, p, crdVer1632{name: "v1", served: &yes}, crdVer1632{name: "v2", served: &yes}))
		registerCRDPathSchemas(crd1632(g, p, crdVer1632{name: "v1", served: &yes}, crdVer1632{name: "v2", served: &no}))
		if registered1632(gv("v2")) {
			t.Fatal("1632 RED: a version with served:false stays registered")
		}
		if !registered1632(gv("v1")) {
			t.Fatal("the served version must stay registered")
		}
	})
	t.Run("update adding a version adds it", func(t *testing.T) {
		registerCRDPathSchemas(crd1632(g, p, crdVer1632{name: "v1"}))
		registerCRDPathSchemas(crd1632(g, p, crdVer1632{name: "v1"}, crdVer1632{name: "v3"}))
		if !registered1632(gv("v3")) || !registered1632(gv("v1")) {
			t.Fatal("an added version must be registered next to the existing one")
		}
	})
	t.Run("another CRD is untouched by an update", func(t *testing.T) {
		other := schema.GroupVersionResource{Group: g, Version: "v1", Resource: "others"}
		registerCRDPathSchemas(crd1632(g, "others", crdVer1632{name: "v1"}))
		t.Cleanup(func() { crdPathSchemas.Delete(other) })
		registerCRDPathSchemas(crd1632(g, p, crdVer1632{name: "v1"}))
		if !registered1632(other) {
			t.Fatal("an update of one CRD removed another CRD's entry")
		}
	})
	t.Run("delete forgets all versions", func(t *testing.T) {
		c := crd1632(g, p, crdVer1632{name: "v1"}, crdVer1632{name: "v2"})
		registerCRDPathSchemas(c)
		forgetCRDPathSchemas(c)
		if registered1632(gv("v1")) || registered1632(gv("v2")) {
			t.Fatal("delete must forget every version")
		}
	})
	t.Run("a concurrent reader sees the old set or the new one", func(t *testing.T) {
		oldSet := crd1632(g, p, crdVer1632{name: "a"}, crdVer1632{name: "b"})
		newSet := crd1632(g, p, crdVer1632{name: "c"}, crdVer1632{name: "d"})
		registerCRDPathSchemas(oldSet)
		var stop atomic.Bool
		var torn atomic.Int64
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for !stop.Load() {
					// One snapshot per read: the four loads below go through
					// the registry, so check via the snapshot pointer.
					m := crdPathSchemas.snap.Load()
					_, a := (*m)[gv("a")]
					_, b := (*m)[gv("b")]
					_, c := (*m)[gv("c")]
					_, d := (*m)[gv("d")]
					if !((a && b && !c && !d) || (!a && !b && c && d)) {
						torn.Add(1)
					}
				}
			}()
		}
		for i := 0; i < 2000; i++ {
			registerCRDPathSchemas(newSet)
			registerCRDPathSchemas(oldSet)
		}
		stop.Store(true)
		wg.Wait()
		if torn.Load() != 0 {
			t.Fatalf("1632 RED: a reader saw a half-updated set %d times", torn.Load())
		}
	})
}

// Concurrent writers (different CRDs at once) never lose each other's update.
func TestCRDRegistry1632_ConcurrentWritersKeepEveryUpdate(t *testing.T) {
	const g, n = "writers1632.example", 32
	plural := func(i int) string { return "kind" + string(rune('a'+i%26)) + string(rune('a'+i/26)) }
	t.Cleanup(func() {
		for i := 0; i < n; i++ {
			forgetCRDPathSchemas(crd1632(g, plural(i)))
		}
	})
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			c := crd1632(g, plural(i), crdVer1632{name: "v1"})
			registerCRDPathSchemas(c)
			if i%4 == 0 { // some forget what they registered
				forgetCRDPathSchemas(c)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 0; i < n; i++ {
		gvr := schema.GroupVersionResource{Group: g, Version: "v1", Resource: plural(i)}
		if want := i%4 != 0; registered1632(gvr) != want {
			t.Fatalf("1632 RED: %s registered=%v want %v (a concurrent writer lost an update)", plural(i), !want, want)
		}
	}
}
