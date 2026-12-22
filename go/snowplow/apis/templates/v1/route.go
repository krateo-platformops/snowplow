package v1

import "k8s.io/apimachinery/pkg/runtime/schema"

// WidgetsGroup is the API group of every widget kind. Each kind is served
// under its own plural (panels, buttons, tables, ...); none has the resource
// "widgets".
const WidgetsGroup = "widgets.templates.krateo.io"

// Route keys of the two resolvers: a GVR is resolved as a RESTAction when its
// RouteKey is RouteRESTActions, as a widget when it is RouteWidgets, and not
// at all otherwise.
const (
	RouteRESTActions = "restactions." + Group
	RouteWidgets     = WidgetsGroup
)

// RouteKey is the key of the resolver that serves gvr: its API group, except
// that resource "restactions" is keyed "restactions.<group>". So every widget
// kind keys RouteWidgets and a RESTAction keys RouteRESTActions.
//
// It is the one decision of "which resolver serves this object". The /call
// dispatcher, a RESTAction stage's resolve:true gate and the in-process nested
// resolve all select by it, so an object is resolved the same way whether its
// own /call serves it or another resolve reaches it (#1795).
func RouteKey(gvr schema.GroupVersionResource) string {
	if gvr.Resource == "restactions" {
		return "restactions." + gvr.Group
	}
	return gvr.Group
}
