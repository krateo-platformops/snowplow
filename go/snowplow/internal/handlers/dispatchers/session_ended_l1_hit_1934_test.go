// session_ended_l1_hit_1934_test.go — #1934: a token issued before the person's
// sign-in was ended never gets a stored answer. The cell is in L1 for the
// caller's cohort and the Secret holds a credential (the person has signed in
// again); the production chain (cdSetup: UserConfig, then the real RESTAction
// dispatcher) answers 401 SessionEnded with the cell never served and the
// resolver never run.
package dispatchers

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	corev1 "k8s.io/api/core/v1"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

func TestIssue1934_AnEndedTokenNeverGetsAStoredAnswer(t *testing.T) {
	serve, _, key, handle, warm := cdSetup(t)

	ctl := serve(cdAuthThenDispatch)
	if ctl.code != http.StatusOK || ctl.body != string(warm) || ctl.resolves != 0 {
		t.Fatalf("CONTROL: want the warm cell; got code=%d resolves=%d", ctl.code, ctl.resolves)
	}

	name := credsecret.SessionNames(h1User)[0]
	publish := func(validAfter time.Time) {
		sec := cache.SecretsSnapshotLoad().ByName[name].DeepCopy()
		sec.Annotations[endpoints.ValidAfterAnnotation] = endpoints.FormatValidAfter(validAfter)
		cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{name: sec}})
	}
	// CONTROL: an end before the token was issued changes nothing.
	publish(time.Now().Add(-time.Hour))
	if got := serve(cdAuthThenDispatch); got.code != http.StatusOK || got.body != string(warm) {
		t.Fatalf("CONTROL: a newer token must still get the cell; got code=%d", got.code)
	}

	publish(time.Now().Add(time.Minute)) // the token was issued before it
	refused := func(r cdRun) bool {
		return r.code == http.StatusUnauthorized && r.resolves == 0 && !strings.Contains(r.body, "cd-cell") &&
			strings.Contains(r.body, middleware.CauseSessionEnded)
	}
	if got := serve(cdAuthThenDispatch); !refused(got) {
		t.Fatalf("want 401 SessionEnded with no cell and no resolve; got code=%d resolves=%d", got.code, got.resolves)
	}
	if _, ok := handle.Get(key); !ok {
		t.Fatal("the cell must still be in L1: it is the caller that is refused, not the cell that is gone")
	}
	// MUTANT: a hit served ahead of the check must be visible to the assertion.
	if m := serve(cdHitBeforeAuth); refused(m) {
		t.Error("the broken order (hit before the check) was not detected")
	}
}
