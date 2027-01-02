//go:build !js

// Package crdopenapi makes the OpenAPI v3 document of a group and version of CRDs, with the
// API server's own code (apiextensions-apiserver, pkg/controller/openapiv3).
//
// It is a package of its own because that code brings much of the API server with it, which
// the browser build does without (build_js.go).
//
// THE SAME AS THE CLUSTER'S is what comes from the CRDs: their schemas, and which paths
// there are. The definitions every document shares (io.k8s.*) and the query parameters of
// the paths are those of the Kubernetes version in go.mod.
package crdopenapi

import (
	"encoding/json"

	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/controller/openapi/builder"
	utiljson "k8s.io/apimachinery/pkg/util/json"
	"k8s.io/kube-openapi/pkg/spec3"
)

// Document is /openapi/v3/apis/<group>/<version> as JSON. crds are the CRDs that serve the
// version, each as JSON.
func Document(crds [][]byte, version string) ([]byte, error) {
	specs := make([]*spec3.OpenAPI, 0, len(crds))
	for _, raw := range crds {
		crd := &apiextensionsv1.CustomResourceDefinition{}
		if err := utiljson.Unmarshal(raw, crd); err != nil {
			return nil, err
		}
		spec, err := builder.BuildOpenAPIV3(crd, version, builder.Options{IncludeSelectableFields: true})
		if err != nil {
			return nil, err
		}
		specs = append(specs, spec)
	}
	doc, err := builder.MergeSpecsV3(specs...)
	if err != nil {
		return nil, err
	}
	return json.Marshal(doc)
}
