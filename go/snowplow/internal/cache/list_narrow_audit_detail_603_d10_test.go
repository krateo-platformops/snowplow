package cache

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// D10: the CRD lifecycle bridge feeds and drops the declared-name registry.
func TestAuditDetail603_D10_CRDLifecycleFeedsTheRegistry(t *testing.T) {
	gvr := gvrOf("lifecycle.example", "v1", "gadgets")
	t.Cleanup(func() { crdPathSchemas.Delete(gvr) })
	crd := &unstructured.Unstructured{Object: flexCRD(gvr)}
	crd.SetName("gadgets.lifecycle.example")
	triggerCRDDiscovery(crd, crdLifecycleAdd)
	if seg, _ := triggerSchemaFor(gvr).key("spec"); seg != ".spec" {
		t.Fatalf("D10 RED: an ADDed CRD must register its declared names, spec = %q", seg)
	}
	triggerCRDDelete(crd)
	if seg, _ := triggerSchemaFor(gvr).key("spec"); seg != "[*]" {
		t.Fatalf("D10 RED: a DELETEd CRD must drop its declared names, spec = %q", seg)
	}
}
