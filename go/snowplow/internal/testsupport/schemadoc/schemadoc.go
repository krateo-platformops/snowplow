// Package schemadoc builds a schema document, /openapi/v3/apis/<group>/<version>, with the
// API server's own code (apiextensions-apiserver, pkg/controller/openapi/builder), so that a
// test doesn't compare snowplow's reading of a CRD with itself.
package schemadoc

import (
	"encoding/json"
	"fmt"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/controller/openapi/builder"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Build returns the document of gv as the API server builds it from crds
// (pkg/controller/openapiv3/controller.go); nil if none of them is in it.
func Build(gv schema.GroupVersion, crds ...*unstructured.Unstructured) ([]byte, error) {
	doc, err := builder.MergeSpecsV3() // an empty one
	if err != nil {
		return nil, err
	}
	n := 0
	for _, u := range crds {
		raw, err := json.Marshal(u.Object)
		if err != nil {
			return nil, err
		}
		var crd apiextensionsv1.CustomResourceDefinition
		if err := json.Unmarshal(raw, &crd); err != nil {
			return nil, fmt.Errorf("%s is no CRD: %w", u.GetName(), err)
		}
		if crd.Spec.Group != gv.Group || !established(&crd) || !serves(&crd, gv.Version) {
			continue
		}
		one, err := builder.BuildOpenAPIV3(&crd, gv.Version, builder.Options{IncludeSelectableFields: true})
		if err != nil {
			return nil, err
		}
		if n++; n == 1 {
			doc = one
		} else if doc, err = builder.MergeSpecsV3(doc, one); err != nil {
			return nil, err
		}
	}
	if n == 0 {
		return nil, nil
	}
	return json.Marshal(doc)
}

func established(crd *apiextensionsv1.CustomResourceDefinition) bool {
	for _, c := range crd.Status.Conditions {
		if c.Type == apiextensionsv1.Established && c.Status == apiextensionsv1.ConditionTrue {
			return true
		}
	}
	return false
}

func serves(crd *apiextensionsv1.CustomResourceDefinition, version string) bool {
	for _, v := range crd.Spec.Versions {
		if v.Name == version && v.Served {
			return true
		}
	}
	return false
}
