package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

// page_budget_body_test.go — TestBudget1115_A4 for a budget that ends while the
// body is arriving: the stage is a 504 Timeout too, whatever its status line
// said. An upstream that breaks its answer off stays a 500 Error.
func TestBudgetBody_AStageCutInItsBodyIsA504Timeout(t *testing.T) {
	release := make(chan struct{})
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/api/v1/namespaces/"+u904AuthnNS+"/secrets/"+u904Secret {
			b, _ := json.Marshal(corev1.Secret{
				TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
				ObjectMeta: metav1.ObjectMeta{Name: u904Secret, Namespace: u904AuthnNS},
				Data:       map[string][]byte{"server-url": []byte(srv.URL)},
			})
			_, _ = w.Write(b)
			return
		}
		if r.URL.Path == "/cut-404" {
			w.WriteHeader(http.StatusNotFound)
		}
		_, _ = w.Write([]byte(`{"rows":[1,`))
		w.(http.Flusher).Flush()
		if r.URL.Path == "/broken" {
			panic(http.ErrAbortHandler)
		}
		<-release
	}))
	t.Cleanup(func() { close(release); srv.Close() })

	for _, tc := range []struct {
		path    string
		code    int
		outcome string
	}{
		{"/cut-200", http.StatusGatewayTimeout, StageReasonTimeout},
		{"/cut-404", http.StatusGatewayTimeout, StageReasonTimeout},
		{"/broken", http.StatusInternalServerError, StageReasonError},
	} {
		ctx := xcontext.BuildContext(context.Background(),
			xcontext.WithUserInfo(jwtutil.UserInfo{Username: "cyberjoker", Groups: []string{"devs"}}))
		ctx = pagebudget.WithCustomer(ctx, time.Now().Add(2*time.Second-pagebudget.PageMaxGoal))
		ctx, outcomes := WithStageOutcomes(ctx)
		dict, failure := ResolveWithFailure(ctx, ResolveOptions{
			RC: &rest.Config{Host: srv.URL}, AuthnNS: u904AuthnNS,
			Items:               []*templates.API{u904Stage("half", http.MethodGet, tc.path)},
			RESTActionNamespace: "ns-body", RESTActionName: "ra-body",
		})
		l, _ := dict["halfErr"].([]any)
		if len(l) != 1 {
			t.Fatalf("%s: errorKey = %v, want one Status", tc.path, dict["halfErr"])
		}
		v, _ := l[0].(map[string]any)
		if statusCodeOf(v["code"]) != tc.code {
			t.Errorf("RED budget: %s: errorKey = %v, want code %d", tc.path, v, tc.code)
		}
		if tc.code == http.StatusGatewayTimeout && v["reason"] != credhttp.BudgetStatusReason {
			t.Errorf("RED budget: %s: reason %v, want %s", tc.path, v["reason"], credhttp.BudgetStatusReason)
		}
		if raw := outcomes.HeaderValue(); !strings.Contains(raw, `"name":"half","ok":false,"reason":"`+tc.outcome+`"`) {
			t.Errorf("RED budget: %s: stage outcomes %s, want %s", tc.path, raw, tc.outcome)
		}
		if failure == nil || failure.Code != tc.code || strings.Contains(failure.Message, "127.0.0.1") {
			t.Errorf("RED budget: %s: StageFailure = %+v, want code %d and no host", tc.path, failure, tc.code)
		}
		if _, ok := dict["half"]; ok {
			t.Errorf("%s: half a body became the stage's value: %v", tc.path, dict["half"])
		}
	}
}
