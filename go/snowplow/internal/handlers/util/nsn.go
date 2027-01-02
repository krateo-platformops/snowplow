package util

import (
	"fmt"
	"net/http"

	"github.com/krateo-platformops/snowplow/internal/apipath"
	"k8s.io/apimachinery/pkg/types"
)

// ParseNamespacedName reads the query's `name` and `namespace`. Both are
// required, and each is one segment of an apiserver path (apipath.Segment, the
// rule ParseGVR applies to the type). Kubernetes takes no other name, so the
// refusal comes before any read: it is the same whoever asks, and whether the
// type is in memory or not.
func ParseNamespacedName(req *http.Request) (nsn types.NamespacedName, err error) {
	nsn.Name = req.URL.Query().Get("name")
	if len(nsn.Name) == 0 {
		err = fmt.Errorf("missing 'name' query parameter")
		return
	}

	nsn.Namespace = req.URL.Query().Get("namespace")
	if len(nsn.Namespace) == 0 {
		err = fmt.Errorf("missing 'namespace' query parameter")
		return
	}

	if err = apipath.Segment(apipath.Query("name"), nsn.Name); err != nil {
		return
	}
	err = apipath.Segment(apipath.Query("namespace"), nsn.Namespace)
	return
}
