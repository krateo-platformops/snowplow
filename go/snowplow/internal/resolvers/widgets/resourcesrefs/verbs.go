package resourcesrefs

import (
	"net/http"
	"slices"
	"strings"
)

// verbOrder is the order a reference that names no verb lists its entries in.
// It is fixed (#1888): the entries are part of the stored body, and Go walks a
// map in random order. The read comes first because the frontend takes the
// first allowed entry with the reference's id.
var verbOrder = []string{"get", "create", "update", "patch", "delete"}

// mapVerbs returns the kube verb of a known HTTP method, and every verb, in
// verbOrder, for an empty or unknown one.
func mapVerbs(verb string) []string {
	if x, ok := restToKube[strings.ToUpper(verb)]; ok {
		return []string{x}
	}
	return slices.Clone(verbOrder)
}

var (
	kubeToREST = map[string]string{
		"create": http.MethodPost,
		"update": http.MethodPut,
		"patch":  http.MethodPatch,
		"delete": http.MethodDelete,
		"get":    http.MethodGet,
	}

	restToKube = map[string]string{
		http.MethodPost:   "create",
		http.MethodPut:    "update",
		http.MethodPatch:  "patch",
		http.MethodDelete: "delete",
		http.MethodGet:    "get",
	}
)
