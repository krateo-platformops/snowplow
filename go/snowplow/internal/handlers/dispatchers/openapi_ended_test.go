package dispatchers

// openapi_ended_test.go: one more arm of openapi_answer_test.go.
//
//	I   a signed-out and a blocked person ask for a stage whose OpenAPI document is in
//	    memory: they get what a stage that reads an object gives them, never the document
//
// Two places end such a request, both before a stage is answered:
//
//	the door    the auth middleware: 401, also where the page is stored
//	the stage   for a request that was past the door when the sign-in ended: a stage without
//	            an endpointRef takes its person's own credential first, and there is none

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path"
	"reflect"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/handlers/util"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// openAPIEndedMark is a field in the document and a value in the object.
const openAPIEndedMark = "onlyForWhoMayReadIt"

// openAPIEndedAnswer is what one request got.
type openAPIEndedAnswer struct {
	Code          int
	Outcomes, Key string
	Body          string         // as sent
	Said          map[string]any // the page's status, or all of a refusal
}

// openAPIEndedPersons are the states of Nora's Secret, as authn writes them: whatever ends
// a sign-in also takes the credential out.
func openAPIEndedPersons(end time.Time) []struct {
	who, cause string
	notes      map[string]string
} {
	const blocked = "authn.krateo.io/blocked"
	at := endpoints.FormatValidAfter(end)
	return []struct {
		who, cause string
		notes      map[string]string
	}{
		{"signed out", middleware.CauseSessionEnded, map[string]string{endpoints.ValidAfterAnnotation: at}},
		{"blocked", middleware.CauseSessionEnded, map[string]string{blocked: at, endpoints.ValidAfterAnnotation: at}},
		{"blocked, the end is not written yet", middleware.CauseSessionCredentialMissing, map[string]string{blocked: at}},
	}
}

// openAPIEndedRun asks for a page with one stage that reads stagePath, as each person, at
// both places. The result is by place and person.
func openAPIEndedRun(t *testing.T, stagePath string) map[string]openAPIEndedAnswer {
	e := openAPISetup(t)
	inner := e.srv.Config.Handler
	e.srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/"+n1882AuthnNS+"/secrets/") {
			inner.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		sec := cache.SecretsSnapshotLoad().ByName[path.Base(r.URL.Path)] // the API server has what memory has
		if sec == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":"secrets not found","reason":"NotFound","code":404}`))
			return
		}
		sec = sec.DeepCopy()
		sec.TypeMeta = metav1.TypeMeta{Kind: "Secret", APIVersion: "v1"}
		_ = json.NewEncoder(w).Encode(sec)
	})
	t.Cleanup(credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) { return &rest.Config{Host: e.srv.URL}, nil }))

	openAPICRD(e, n1882Agents, map[string]string{"v1alpha2": openAPIEndedMark})
	e.api("kagent.dev", "v1alpha2", "true", 100)
	e.set(e.served, n1882Agents, true)
	e.set(e.listed, n1882Agents, true)
	e.apply(n1882Agents, &unstructured.Unstructured{Object: map[string]any{"apiVersion": "kagent.dev/v1alpha2", "kind": "Agent",
		"metadata": map[string]any{"namespace": "team", "name": "one"}, "spec": map[string]any{"before": openAPIEndedMark}}})
	e.docs(map[string]string{"it": stagePath})
	e.watch(n1882CRDs, n1882APIs, h1RAGVR, n1882Agents)
	if raw, state := cache.OpenAPIDocument(context.Background(), schema.GroupVersion{Group: "kagent.dev", Version: "v1alpha2"}); state != cache.Installed || !strings.Contains(string(raw), openAPIEndedMark) {
		t.Fatalf("SETUP: the document is not in memory: %v", state)
	}

	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	issued := end.Add(-time.Minute)
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	token, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{Username: n1882Nora.user, Groups: n1882Nora.groups, Duration: time.Hour, KeyID: "k", PrivateKey: priv}, issued)
	if err != nil {
		t.Fatal(err)
	}
	page := &restActionHandler{authnNS: n1882AuthnNS, saRC: &rest.Config{Host: e.srv.URL}}
	door := middleware.UserConfig(jwtutil.NewStaticKeySource(&priv.PublicKey), n1882AuthnNS)(page)
	ask := func(h http.Handler, r *http.Request) (a openAPIEndedAnswer) {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		a = openAPIEndedAnswer{Code: rec.Code, Outcomes: rec.Header().Get(util.HeaderStageOutcomes), Key: rec.Header().Get(refreshKeyHeader), Body: rec.Body.String()}
		if err := json.Unmarshal(rec.Body.Bytes(), &a.Said); err != nil {
			t.Fatalf("the answer is no JSON: %v: %s", err, s425Trunc(rec.Body.Bytes()))
		}
		if status, ok := a.Said["status"].(map[string]any); ok {
			a.Said = status
		}
		return a
	}
	atTheStage := func() openAPIEndedAnswer {
		t.Helper()
		ctx := xcontext.BuildContext(credsecret.WithIssuedAt(context.Background(), issued), xcontext.WithLogger(slog.New(slog.DiscardHandler)),
			xcontext.WithUserInfo(jwtutil.UserInfo{Username: n1882Nora.user, Groups: n1882Nora.groups}))
		return ask(page, httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(ctx))
	}
	atTheDoor := func() openAPIEndedAnswer {
		t.Helper()
		r := httptest.NewRequest(http.MethodGet, "/call", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		return ask(door, r)
	}

	name := credsecret.SessionNames(n1882Nora.user)[0]
	signedIn := e.secrets[name]
	if signedIn == nil {
		t.Fatal("SETUP: Nora has no Secret under her session's name")
	}
	publish := func(sec *corev1.Secret) {
		byName := map[string]*corev1.Secret{}
		for n, s := range e.secrets {
			byName[n] = s
		}
		byName[name] = sec
		cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: byName})
	}
	ended := func(notes map[string]string) *corev1.Secret {
		sec := signedIn.DeepCopy()
		delete(sec.Data, "token")
		for k, v := range notes {
			sec.Annotations[k] = v
		}
		return sec
	}

	got := map[string]openAPIEndedAnswer{}
	for _, p := range openAPIEndedPersons(end) { // nothing is stored yet: the stage is reached
		publish(ended(p.notes))
		a := atTheStage()
		if strings.Contains(a.Body, openAPIEndedMark) || a.Key != "" {
			t.Errorf("RED: past the door, %s: the answer has what was asked for (%v) or a key (%q)", p.who, strings.Contains(a.Body, openAPIEndedMark), a.Key)
		}
		got["past the door, "+p.who] = a
	}
	// CONTROL: the same token while the sign-in stands. From now on the page is stored.
	publish(signedIn)
	for where, answer := range map[string]func() openAPIEndedAnswer{"at the stage": atTheStage, "at the door": atTheDoor} {
		if a := answer(); a.Code != http.StatusOK || !strings.Contains(a.Body, openAPIEndedMark) || a.Key == "" {
			t.Fatalf("CONTROL: %s a signed-in person gets %d and the key %q: %s", where, a.Code, a.Key, s425Trunc([]byte(a.Body)))
		}
	}
	for _, p := range openAPIEndedPersons(end) {
		publish(ended(p.notes))
		a := atTheDoor()
		if a.Code != http.StatusUnauthorized || !strings.Contains(a.Body, `"`+p.cause+`"`) || strings.Contains(a.Body, openAPIEndedMark) || a.Key != "" {
			t.Errorf("RED: at the door, %s: %d, want 401 %s and nothing else; the key is %q, and the answer has what was asked for: %v",
				p.who, a.Code, p.cause, a.Key, strings.Contains(a.Body, openAPIEndedMark))
		}
		got["at the door, "+p.who] = a
	}
	if n := e.requests(); n != 0 {
		t.Errorf("RED: the document is in memory, and the API server was asked for it %d times", n)
	}
	return got
}

func TestOpenAPI_I_ASignedOutAndABlockedPerson(t *testing.T) {
	var document, object map[string]openAPIEndedAnswer
	t.Run("the_document", func(t *testing.T) { document = openAPIEndedRun(t, openAPIDoc) })
	t.Run("an_object", func(t *testing.T) {
		object = openAPIEndedRun(t, "/apis/kagent.dev/v1alpha2/namespaces/team/agents/one")
	})
	if len(document) != 6 || len(object) != 6 {
		t.Fatalf("SETUP: %d and %d answers, want 6 of each", len(document), len(object))
	}
	for where, d := range document {
		o := object[where]
		if d.Code != o.Code || d.Outcomes != o.Outcomes || !reflect.DeepEqual(d.Said, o.Said) {
			t.Errorf("RED: %s: a stage that reads the document gives %d %q %v, one that reads an object %d %q %v",
				where, d.Code, d.Outcomes, d.Said, o.Code, o.Outcomes, o.Said)
		}
	}
}
