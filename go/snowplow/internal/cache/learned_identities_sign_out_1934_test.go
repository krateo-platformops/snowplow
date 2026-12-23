package cache

// learned_identities_sign_out_1934_test.go — #1934: "Sign out" ends all of a
// person's access, and they sign in again right after, many times a day across
// an installation. On the session Secret that is two updates: the end is written
// and the credential taken out, then a credential comes back beside it. Neither
// may read as a person never seen before, or every sign-out would start a
// preparation of pages (the first-login lane, the engine's class-seed scope).
//
// What keeps the class is the person's own use of the portal: a /call registers
// them until their token expires (ObserveLiveIdentity).

import (
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	corev1 "k8s.io/api/core/v1"
)

func TestLearned1934_SignOutAndInAgainPreparesNothing(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	const user = "li1934-ann"
	groups := []string{"devs"}
	name := credsecret.SessionNames(user)[0]
	ResetLearnedIdentitiesForTest()
	t.Cleanup(ResetLearnedIdentitiesForTest)
	var hooks, firstLogins int
	RegisterLearnedClassHook(func() { hooks++ })
	RegisterFirstLoginHook(func(LearnedIdentity) { firstLogins++ })
	at := time.Now().Add(-time.Hour).Truncate(time.Second)
	rv := 0
	sync := func(sec *corev1.Secret, end time.Time) {
		if !end.IsZero() {
			if sec.Annotations == nil {
				sec.Annotations = map[string]string{}
			}
			sec.Annotations[endpoints.ValidAfterAnnotation] = endpoints.FormatValidAfter(end)
		}
		SyncLearnedFromSecretsForTest([]*corev1.Secret{sec})
	}
	next := func() string { rv++; return string(rune('0' + rv)) }

	// CONTROL: the first sign-in ever is one, and starts the preparation.
	sync(liSecret(t, name, user, groups, at, next()), time.Time{})
	if hooks != 1 || firstLogins != 1 {
		t.Fatalf("CONTROL: the first sign-in fired %d/%d hooks, want 1/1", hooks, firstLogins)
	}
	DrainPendingLearnedClasses()
	ObserveLiveIdentity(user, groups, time.Now().Add(8*time.Hour)) // they use the portal

	for i := 1; i <= 3; i++ {
		end := at.Add(time.Duration(i) * time.Minute)
		sync(li1801Stripped(name, next()), end) // signed out
		if n := LearnedStrippedSecrets(); n != 1 || learned.unparseable.Load() != 0 {
			t.Errorf("sign-out %d: stripped=%d unparseable=%d, want 1 and 0 (not format drift)", i, n, learned.unparseable.Load())
		}
		sync(liSecret(t, name, user, groups, end.Add(5*time.Second), next()), end) // signed in again
		ObserveLiveIdentity(user, groups, time.Now().Add(8*time.Hour))
	}
	if hooks != 1 || firstLogins != 1 {
		t.Errorf("three sign-outs fired %d/%d hooks beyond the first sign-in, want 0/0", hooks-1, firstLogins-1)
	}
	if n := len(DrainPendingLearnedClasses()); n != 0 {
		t.Errorf("%d classes wait for a preparation, want 0", n)
	}
	if r, s, _ := LearnedClassCounts(); r != 1 || s != 1 {
		t.Errorf("registered/from_secrets = %d/%d, want 1/1", r, s)
	}
}
