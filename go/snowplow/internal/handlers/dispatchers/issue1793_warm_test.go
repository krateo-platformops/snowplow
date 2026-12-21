package dispatchers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/objects"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// k1793Warm serves the widget once, ignoring whether it stored a cell.
func k1793Warm(t *testing.T, e *k1793Env, spec map[string]any) {
	t.Helper()
	cr := h1WidgetUnstructured(spec)
	r1 := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: cr.DeepCopy()}
	})
	defer r1()
	r2 := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	defer r2()
	h := &widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.srvURL}}
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/call", nil).WithContext(e.ctx()))
}
