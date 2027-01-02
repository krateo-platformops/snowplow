package schema

import (
	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	runtimeschema "k8s.io/apimachinery/pkg/runtime/schema"
)

// lookupCRDSchema is the memo's answer as the tests of the memo itself read it:
// the compiled schema alone.
func lookupCRDSchema(gvr runtimeschema.GroupVersionResource) (*apiextensions.CustomResourceValidation, bool) {
	kept, hit := lookupKeptSchema(gvr)
	if !hit {
		return nil, false
	}
	return kept.crv, true
}
