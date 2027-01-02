package objects

import (
	"net/http"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/testsupport/unservedapi"
)

// A name or a namespace that Kubernetes can't take also gets here from inside an
// answer, e.g. a stage that calls /call with a value of the extras. The read is
// refused before anything is sent, with a 400, and the refusal has no value.
func TestOddNames_AReferenceIsRefusedBeforeAnythingIsSent(t *testing.T) {
	for _, c := range []struct{ value, reason string }{
		{"a/b", "may not contain '/'"},
		{"a%2Fb", "may not contain '%'"},
		{".", "may not be '.'"},
		{"..", "may not be '..'"},
	} {
		for _, field := range []string{"name", "namespace"} {
			ref := ref1414(widgetsGV, "buttons", "x")
			if field == "name" {
				ref.Name = c.value
			} else {
				ref.Namespace = c.value
			}
			a := &unservedapi.Server{}
			res := get1414(t, a, false, ref)
			want := `invalid reference field "` + field + `": ` + c.reason
			if res.Err == nil || res.Err.Code != http.StatusBadRequest || res.Err.Message != want {
				t.Errorf("RED: %s %q: %+v, want 400 %q", field, c.value, res.Err, want)
			}
			if got := a.Paths(); len(got) != 0 {
				t.Errorf("RED: %s %q: the apiserver was asked %v", field, c.value, got)
			}
		}
	}
	for _, name := range []string{"system:node", "a.b", "UPPER"} {
		if res := get1414(t, &unservedapi.Server{}, false, ref1414(widgetsGV, "buttons", name)); res.Err == nil || res.Err.Code != http.StatusNotFound {
			t.Errorf("RED: %q: %+v, want the apiserver's 404", name, res.Err)
		}
	}
}
