package builtinkind

import (
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestIs_GroupVersionAndKindAllCount(t *testing.T) {
	cases := map[schema.GroupVersionKind]bool{
		{Version: "v1", Kind: "ConfigMap"}:                                                  true,
		{Group: "apps", Version: "v1", Kind: "Deployment"}:                                  true,
		{Group: "authorization.k8s.io", Version: "v1", Kind: "SelfSubjectAccessReview"}:     true,
		{Group: "authentication.k8s.io", Version: "v1", Kind: "TokenReview"}:                true,
		{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"}:    true,
		{Group: "authorization.k8s.io", Version: "v99", Kind: "SelfSubjectAccessReview"}:    false,
		{Group: "authorization.example.io", Version: "v1", Kind: "SelfSubjectAccessReview"}: false,
		{Group: "authorization.k8s.io", Version: "v1", Kind: "NoSuchReview"}:                false,
		{Group: "composition.krateo.io", Version: "v1alpha1", Kind: "FireworksApp"}:         false,
		{Group: "ext.cattle.io", Version: "v1", Kind: "PasswordChangeRequest"}:              false,
		{Group: "image.openshift.io", Version: "v1", Kind: "ImageStreamImport"}:             false,
		{}: false,
	}
	for gvk, want := range cases {
		if got := Is(gvk); got != want {
			t.Errorf("Is(%v) = %t, want %t", gvk, got, want)
		}
	}
}
